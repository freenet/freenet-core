use anyhow::anyhow;
use either::{Either, Left, Right};
use futures::FutureExt;
use futures::StreamExt;
use std::convert::Infallible;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::mpsc::{self, Receiver, Sender, error::TryRecvError};
use tokio::time::Instant;
use tokio::time::{sleep, timeout};
use tracing::Instrument;

use identity::{BindOutcome, IdentitySource, Release};

use super::{ConnectionError, EventLoopNotificationsReceiver, NetworkBridge};
use crate::contract::{ContractHandlerEvent, WaitingTransaction};
use crate::message::{NetMessageV1, QueryResult};
use crate::node::network_bridge::handshake::{
    Command as HandshakeCommand, CommandSender as HandshakeCommandSender, Event as HandshakeEvent,
    HandshakeHandler, InboundMatch as HandshakeInboundMatch,
};
use crate::node::network_bridge::priority_select;
use crate::operations::connect::ConnectMsg;
use crate::ring::Location;
#[cfg(feature = "simulation_tests")]
use crate::ring::PeerKey;
use crate::transport::{
    CongestionControlConfig, ListenerExit, OutboundConnector, PeerConnectionApi, Socket, StreamId,
    StreamSendOutcome, TransportError, TransportHandle, TransportKeypair, TransportPublicKey,
    UdpTransportConfig, UdpTransportSocket, global_bandwidth::GlobalBandwidthManager,
    open_udp_transport,
};
use crate::util::time_source::{DynTimeSource, InstantTimeSrc};
use crate::{
    client_events::ClientId,
    config::GlobalExecutor,
    contract::{ContractHandlerChannel, ExecutorTransactionStream, SenderHalve, WaitingResolution},
    message::{MessageStats, NetMessage, NodeEvent, Transaction, TransactionType},
    node::{
        NetEventRegister, NodeConfig, OpManager, PeerId, WaiterReply, process_message_decoupled,
    },
    ring::{KnownPeerKeyLocation, PeerConnectionBackoff, PeerKeyLocation},
    tracing::NetEventLog,
};
use freenet_stdlib::client_api::{ContractResponse, HostResponse};

mod broadcast;
mod broadcast_coalescer;
mod connection_lifecycle;
mod connection_map;
mod dispatch;
mod ghost_sweep;
#[cfg(any(test, feature = "testing"))]
pub use ghost_sweep::GhostRemovalTotals;
pub(crate) use ghost_sweep::ghost_removal_totals;
#[cfg(any(test, feature = "testing"))]
pub use ghost_sweep::ghost_ring_entries_removed_this_thread;
mod hosting_coalescer;
mod identity;
#[cfg(all(test, not(feature = "simulation_tests")))]
mod large_state_fanout_tests;
mod zombie_sweep;

use connection_map::ConnectionMap;
use zombie_sweep::ZombieSweepState;
#[cfg(test)]
use zombie_sweep::{TransportActivity, is_zombie};

/// Represents the different ways the event loop can exit.
///
/// This enum is used instead of string-based error matching to provide
/// type-safe handling of shutdown conditions.
#[derive(Debug)]
pub enum EventLoopExitReason {
    /// Graceful shutdown via NodeEvent::Disconnect or ClosedChannel
    GracefulShutdown,
    /// Unexpected stream termination (priority_select returned None)
    UnexpectedStreamEnd,
}

impl std::fmt::Display for EventLoopExitReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EventLoopExitReason::GracefulShutdown => write!(f, "Graceful shutdown"),
            EventLoopExitReason::UnexpectedStreamEnd => {
                write!(f, "Network event stream ended unexpectedly")
            }
        }
    }
}

impl std::error::Error for EventLoopExitReason {}

/// Upper bound on how long the network event listener will wait for the contract
/// handler to answer a *diagnostics* `QuerySubscriptions` query (#4549).
///
/// These queries run inline on the event loop. The handler's own response timeout
/// is `CH_EV_RESPONSE_TIME_OUT` (300s); without an outer bound a saturated handler
/// would stall the entire network event loop for up to 5 minutes per diagnostics
/// poll. A diagnostics query is best-effort, so cap the wait and serve an empty
/// result on timeout rather than freezing (or, previously, killing) the listener.
const QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT: Duration = Duration::from_secs(5);

/// Best-effort, bounded query to the contract handler for application-level
/// subscriptions, used by the diagnostics arms of the network event loop (#4549).
///
/// This runs INLINE on the network event loop, so it must be both bounded and
/// non-fatal: a saturated contract handler previously made the bare
/// `notify_contract_handler(QuerySubscriptions ...).await?` return
/// `NoEvHandlerResponse` only after the 300s handler timeout, which killed the
/// whole network event listener ("Network event listener exited: no response
/// received from handler") and took the gateway network-dead. Here the wait is
/// capped at [`QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT`] and ANY failure (timeout,
/// channel error, missing response) yields an empty list. A genuinely-dead
/// contract handler causes the `contract_executor_task` to exit, which the
/// `run_node` supervisor observes via its `deterministic_select!` and brings the
/// node down — so de-fatalizing this diagnostics query does not mask a dead
/// handler.
async fn query_app_subscriptions_bounded(
    ch_outbound: &ContractHandlerChannel<SenderHalve>,
) -> Vec<crate::message::SubscriptionInfo> {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    match timeout(
        QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT,
        // Diagnostics, so the background lane: it must not take relay-lane
        // room from peers' requests (ANT-2026-K0YQ8CG4). A refusal yields an
        // empty list, like any other failure here.
        ch_outbound.send_to_handler_prioritized(
            ContractHandlerEvent::QuerySubscriptions { callback: tx },
            crate::contract::Priority::Background,
        ),
    )
    .await
    {
        Ok(Ok(_)) => match timeout(Duration::from_secs(1), rx.recv()).await {
            Ok(Some(QueryResult::NetworkDebug(info))) => info.application_subscriptions,
            _ => Vec::new(),
        },
        Ok(Err(err)) => {
            tracing::warn!(
                error = %err,
                "QuerySubscriptions diagnostics: contract handler error; \
                 serving empty app subscriptions"
            );
            Vec::new()
        }
        Err(_elapsed) => {
            tracing::warn!(
                "QuerySubscriptions diagnostics: contract handler did not respond within \
                 timeout; serving empty app subscriptions"
            );
            Vec::new()
        }
    }
}

pub(crate) enum P2pBridgeEvent {
    Message(PeerKeyLocation, Box<NetMessage>),
    NodeAction(NodeEvent),
    StreamSend {
        target_addr: SocketAddr,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        /// Optional completion signal for broadcast queue concurrency control.
        /// Signaled when the actual stream transfer finishes (not just enqueue),
        /// carrying a [`StreamSendOutcome`] so the queue distinguishes a
        /// real delivery from a drop (#4235).
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        /// Optional per-fragment progress handle for the streaming-PUT retry
        /// loop (#4001). Threaded through to `send_stream` so the originator's
        /// retry loop sees liveness ticks; a later PUT relay decides with it
        /// whether to blame a silent next hop (#5446). `None` on every other path.
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        /// Which operation subsystem initiated this stream, for
        /// `outbound_message_mix` byte attribution (#6171).
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    },
    /// Pipe an inbound stream to a target, forwarding fragments incrementally.
    PipeStream {
        target_addr: SocketAddr,
        outbound_stream_id: StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        /// Optional per-fragment progress handle, set by a PUT relay (#5446).
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        /// Which operation subsystem initiated this piped stream, for
        /// `outbound_message_mix` byte attribution (#6171).
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    },
}

impl std::fmt::Debug for P2pBridgeEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(peer, msg) => f.debug_tuple("Message").field(peer).field(msg).finish(),
            Self::NodeAction(action) => f.debug_tuple("NodeAction").field(action).finish(),
            Self::StreamSend {
                target_addr,
                stream_id,
                data,
                metadata,
                stream_kind,
                ..
            } => f
                .debug_struct("StreamSend")
                .field("target_addr", target_addr)
                .field("stream_id", stream_id)
                .field("data_len", &data.len())
                .field("has_metadata", &metadata.is_some())
                .field("stream_kind", stream_kind)
                .finish(),
            Self::PipeStream {
                target_addr,
                outbound_stream_id,
                stream_kind,
                ..
            } => f
                .debug_struct("PipeStream")
                .field("target_addr", target_addr)
                .field("outbound_stream_id", outbound_stream_id)
                .field("stream_kind", stream_kind)
                .finish(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct P2pBridge {
    #[allow(dead_code)]
    accepted_peers: Arc<crate::util::CompactDashSet<SocketAddr>>,
    ev_listener_tx: Sender<P2pBridgeEvent>,
    op_manager: Arc<OpManager>,
    log_register: Arc<dyn NetEventRegister>,
    /// Configured gateways with their public keys, used for key lookup during reconnection.
    gateways: Arc<Vec<PeerKeyLocation>>,
}

impl P2pBridge {
    fn new<EL>(
        sender: Sender<P2pBridgeEvent>,
        op_manager: Arc<OpManager>,
        event_register: EL,
        gateways: Arc<Vec<PeerKeyLocation>>,
    ) -> Self
    where
        EL: NetEventRegister,
    {
        Self {
            accepted_peers: Arc::new(crate::util::CompactDashSet::new()),
            ev_listener_tx: sender,
            op_manager,
            log_register: Arc::new(event_register),
            gateways,
        }
    }

    /// A bridge whose outbound messages land on `sender`, for tests that drive
    /// the real send path and read what it put on the wire.
    #[cfg(test)]
    pub(crate) fn new_for_test(sender: Sender<P2pBridgeEvent>, op_manager: Arc<OpManager>) -> Self {
        Self::new(
            sender,
            op_manager,
            crate::tracing::DynamicRegister::new(vec![]),
            Arc::new(Vec::new()),
        )
    }

    /// Wake any drivers whose downstream peer just disconnected.
    ///
    /// For each orphaned tx, emit `NodeEvent::TransactionOrphaned`. The
    /// event-loop handler delivers `WaiterReply::PeerDisconnected` into the
    /// waiter channel *before* dropping the sender, so the parked driver
    /// reads the cause deterministically and surfaces
    /// `OpError::PeerDisconnected`, which the retry loop advances past to
    /// the next peer (#4313).
    ///
    /// Without the wake at all, a GET issued just before its peer
    /// disconnected stalls for `OPERATION_TTL` (60 s) — see #4154.
    pub(crate) async fn handle_orphaned_transactions(
        &self,
        transactions: Vec<Transaction>,
        disconnected_peer_addr: SocketAddr,
    ) {
        if transactions.is_empty() {
            return;
        }
        tracing::debug!(
            count = transactions.len(),
            peer = %disconnected_peer_addr,
            "Orphaned transactions from pruned connection — waking parked drivers"
        );
        for tx in transactions {
            self.op_manager
                .notify_orphaned_transaction(tx, disconnected_peer_addr);
        }
    }

    /// Send stream data with an explicit completion signal.
    ///
    /// Like `NetworkBridge::send_stream` but allows passing a `completion_tx`
    /// that will be signaled when the actual stream transfer finishes at the
    /// transport layer. Used by the broadcast queue for concurrency control.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_stream_with_completion(
        &self,
        target_addr: SocketAddr,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    ) -> super::ConnResult<()> {
        // channel-safety: ok — sole caller is the broadcast-queue task
        // (broadcast_to_single_peer), a detached spawned task, not the event
        // loop; the StreamSend it enqueues is drained by the loop, so it cannot
        // self-stall it. Grandfathered enqueue; the #4001 `progress` field that
        // brought this statement into the diff does not change the send path.
        self.ev_listener_tx
            .send(P2pBridgeEvent::StreamSend {
                target_addr,
                stream_id,
                data,
                metadata,
                completion_tx,
                progress,
                stream_kind,
            })
            .await
            .map_err(|_| ConnectionError::SendNotCompleted(target_addr))?;
        Ok(())
    }

    /// Resolve the `PeerKeyLocation` to address a message to `target_addr`,
    /// preferring the connection-manager record, then a configured gateway key,
    /// then (as a normal transient fallback during handshake) our own key.
    fn resolve_target(&self, target_addr: SocketAddr) -> PeerKeyLocation {
        if let Some(target) = self
            .op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(target_addr)
        {
            return target;
        }
        if let Some(gw_peer) = self
            .gateways
            .iter()
            .find(|gw| gw.socket_addr() == Some(target_addr))
            .cloned()
        {
            tracing::debug!(
                peer_addr = %target_addr,
                phase = "send",
                "Using gateway public key for reconnection"
            );
            return gw_peer;
        }
        // Truly unknown peer - use own key as last resort. This is a normal
        // transient state during connection handshakes when the peer's public
        // key hasn't been established yet.
        tracing::debug!(
            peer_addr = %target_addr,
            phase = "send",
            "Sending to unknown peer address with no known public key"
        );
        PeerKeyLocation::new(
            (*self.op_manager.ring.connection_manager.pub_key).clone(),
            target_addr,
        )
    }

    /// Non-blocking variant of [`NetworkBridge::send`] for callers that cannot
    /// block on `ev_listener_tx`.
    ///
    /// On-loop callers on `P2pConnManager` should prefer
    /// `P2pConnManager::try_send_to_connected_peer` to dispatch directly to
    /// `self.connections` without looping through `ev_listener_tx`.
    /// Reserves a channel slot first so `sending_transaction` runs before the
    /// message is visible to the receiver (Initialize-Before-Send) and never
    /// runs on a dropped send.
    #[cfg_attr(not(test), allow(dead_code))]
    fn try_send(&self, target_addr: SocketAddr, msg: NetMessage) -> super::ConnResult<()> {
        match self.ev_listener_tx.try_reserve() {
            Ok(permit) => {
                let target = self.resolve_target(target_addr);
                self.op_manager.sending_transaction(&target, &msg);
                permit.send(P2pBridgeEvent::Message(target, Box::new(msg)));
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                tracing::warn!(
                    peer_addr = %target_addr,
                    phase = "backpressure",
                    "Event-loop bridge channel full; dropped outbound message \
                     (will be recovered by op retry / periodic re-sync). \
                     Sustained occurrences indicate fan-out / migration load."
                );
                Err(ConnectionError::SendNotCompleted(target_addr))
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                tracing::debug!(
                    peer_addr = %target_addr,
                    phase = "send",
                    "Event-loop bridge channel closed; dropping outbound message"
                );
                Err(ConnectionError::SendNotCompleted(target_addr))
            }
        }
    }
}

impl NetworkBridge for P2pBridge {
    async fn drop_connection(&mut self, peer_addr: SocketAddr) -> super::ConnResult<()> {
        if self.accepted_peers.remove(&peer_addr).is_some() {
            // channel-safety: ok — pre-existing send (only the reason argument is
            // new); `P2pBridge::drop_connection` is called only from test
            // utilities, never from inside the network event loop.
            self.ev_listener_tx
                .send(P2pBridgeEvent::NodeAction(NodeEvent::DropConnection(
                    peer_addr,
                    crate::tracing::DisconnectReason::Pruned,
                )))
                .await
                .map_err(|_| ConnectionError::SendNotCompleted(peer_addr))?;
            // Log disconnect with PeerKeyLocation if we can construct one
            if let Some(peer_loc) = self
                .op_manager
                .ring
                .connection_manager
                .get_peer_by_addr(peer_addr)
            {
                // Peer from connection manager should have known address
                if let Ok(known_loc) = KnownPeerKeyLocation::try_from(&peer_loc) {
                    use crate::tracing::DisconnectReason;
                    // Capture connection duration before the connection is removed
                    let connection_duration_ms = self
                        .op_manager
                        .ring
                        .connection_manager
                        .get_connection_duration_ms(peer_addr);
                    if let Some(event) = NetEventLog::disconnected_with_context(
                        &self.op_manager.ring,
                        &PeerId::new(peer_loc.pub_key().clone(), known_loc.socket_addr()),
                        DisconnectReason::RemoteDropped,
                        connection_duration_ms,
                        None, // bytes_sent not tracked yet
                        None, // bytes_received not tracked yet
                    ) {
                        self.log_register.register_events(Either::Left(event)).await;
                    }
                }
            }
        }
        Ok(())
    }

    async fn send(&self, target_addr: SocketAddr, msg: NetMessage) -> super::ConnResult<()> {
        // Note: outbound event tracing (UnsubscribeSent, etc.) is handled in the
        // OutboundMessageWithTarget handler in the event loop, not here. All messages
        // from P2pBridge::send() flow through handle_bridge_msg → OutboundMessageWithTarget
        // → the shared handler which calls register_events(from_outbound_msg(...)).
        // Tracing here would cause duplicate events.
        let target = self.resolve_target(target_addr);
        self.op_manager.sending_transaction(&target, &msg);
        // channel-safety: ok — NetworkBridge::send is the OFF-loop producer API
        // (op-driver / contract / broadcast tasks producing INTO the event loop);
        // blocking here is the intended back-pressure on those callers. On-loop
        // callers must use Self::try_send instead (#4145).
        self.ev_listener_tx
            .send(P2pBridgeEvent::Message(target, Box::new(msg)))
            .await
            .map_err(|_| ConnectionError::SendNotCompleted(target_addr))?;
        Ok(())
    }

    async fn send_stream(
        &self,
        target_addr: SocketAddr,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    ) -> super::ConnResult<()> {
        // channel-safety: ok — grandfathered streaming enqueue; callers are
        // off-loop spawned op/relay tasks, not the event loop (which drains
        // StreamSend). The #4001 `progress: None` field that brought this
        // statement into the diff does not change the send path.
        self.ev_listener_tx
            .send(P2pBridgeEvent::StreamSend {
                target_addr,
                stream_id,
                data,
                metadata,
                completion_tx: None,
                progress: None,
                stream_kind,
            })
            .await
            .map_err(|_| ConnectionError::SendNotCompleted(target_addr))?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_stream_with_progress(
        &self,
        target_addr: SocketAddr,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    ) -> super::ConnResult<()> {
        // Enqueues the streaming send carrying the #4001 progress handle so
        // `outbound_stream::send_stream` records a tick per fragment, and the
        // caller's `completion_tx`, which the transport answers when the
        // transfer ends (#6592).
        // channel-safety: ok — sole caller is the PUT relay
        // (drive_relay_put), which runs on a spawned op task, not the event
        // loop; the StreamSend it enqueues is drained by the loop, so it cannot
        // self-stall it. Identical send path to the grandfathered `send_stream`
        // above.
        self.ev_listener_tx
            .send(P2pBridgeEvent::StreamSend {
                target_addr,
                stream_id,
                data,
                metadata,
                completion_tx,
                progress,
                stream_kind,
            })
            .await
            .map_err(|_| ConnectionError::SendNotCompleted(target_addr))?;
        Ok(())
    }

    async fn pipe_stream(
        &self,
        target_addr: SocketAddr,
        outbound_stream_id: StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    ) -> super::ConnResult<()> {
        self.pipe_stream_with_progress(
            target_addr,
            outbound_stream_id,
            inbound_handle,
            metadata,
            None,
            stream_kind,
        )
        .await
    }

    async fn pipe_stream_with_progress(
        &self,
        target_addr: SocketAddr,
        outbound_stream_id: StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    ) -> super::ConnResult<()> {
        // channel-safety: ok - pipe_stream is called from spawned operation
        // tasks (GET/PUT relay), not from the event loop; the event loop drains
        // ev_listener_tx so this send cannot self-stall it.
        self.ev_listener_tx
            .send(P2pBridgeEvent::PipeStream {
                target_addr,
                outbound_stream_id,
                inbound_handle,
                metadata,
                progress,
                stream_kind,
            })
            .await
            .map_err(|_| ConnectionError::SendNotCompleted(target_addr))?;
        Ok(())
    }
}

type PeerConnChannelSender = Sender<Either<NetMessage, ConnEvent>>;
type PeerConnChannelRecv = Receiver<Either<NetMessage, ConnEvent>>;

/// Default (and floor) capacity of the `ev_listener_tx` bridge command channel.
const DEFAULT_BRIDGE_CHANNEL_CAPACITY: usize = 512;

/// Upper bound on connection-scaled `ev_listener_tx` bridge channel capacity.
const MAX_BRIDGE_CHANNEL_CAPACITY: usize = 2048;

/// Derive the `ev_listener_tx` bridge channel capacity from `max_connections`:
/// `64 * 8 = 512` for regular peers, `200 * 8 = 1600` for default gateways,
/// clamped to `[512, 2048]`.
const fn bridge_channel_capacity(max_connections: usize) -> usize {
    let scaled = max_connections.saturating_mul(8);
    if scaled < DEFAULT_BRIDGE_CHANNEL_CAPACITY {
        DEFAULT_BRIDGE_CHANNEL_CAPACITY
    } else if scaled > MAX_BRIDGE_CHANNEL_CAPACITY {
        MAX_BRIDGE_CHANNEL_CAPACITY
    } else {
        scaled
    }
}

/// Outcome of a direct, non-blocking on-loop send to an already-connected peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DirectSendOutcome {
    /// Message was accepted by the peer's outbound connection channel.
    Sent,
    /// Peer is not currently present in `self.connections`.
    NotConnected,
    /// Peer's outbound connection channel is full (backpressure).
    ChannelFull,
    /// Peer's outbound connection channel is closed (shutting down).
    ChannelClosed,
}

/// Returns `true` for best-effort gossip/control variants that always carry
/// `Transaction::NULL` and whose `NetEventLog::from_outbound_msg` is
/// `EventKind::Ignored`.
fn is_gossip_or_control_message(msg: &NetMessage) -> bool {
    matches!(
        msg,
        NetMessage::V1(
            NetMessageV1::NeighborHosting { .. }
                | NetMessageV1::InterestSync { .. }
                | NetMessageV1::ReadyState { .. }
                | NetMessageV1::SubscribeHint(_)
        )
    )
}

/// Entry in the connections HashMap, keyed by SocketAddr.
#[derive(Debug)]
struct ConnectionEntry {
    sender: PeerConnChannelSender,
    /// The peer's identity: the key dialled for an outbound connection, or
    /// the claimed key of an inbound one. Unbound for an inbound connection
    /// until it is first named. Only the `identity` module can change it
    /// (through `P2pConnManager::bind_identity`).
    identity: identity::IdentitySlot,
    /// When the transport last received an authenticated packet on this
    /// connection, if it reports it. A bound connection holds its key against
    /// a newer connection only while this is recent (`identity::HOLD_WINDOW`).
    receipt: Option<crate::transport::ReceiptStamp>,
    /// Unique ID for this connection entry. Used to distinguish stale
    /// TransportClosed events from replaced connections (e.g., a new
    /// connection at the same address).
    connection_id: u64,
    /// When this transport connection was established.
    /// Used for zombie detection: connections not promoted to the ring
    /// within a timeout are considered zombies and dropped.
    created_at: Instant,
    /// When the remote last sent a request over this transport (see
    /// `zombie_sweep::is_link_use_request`), shared with the transport's
    /// `peer_connection_listener`, which stamps each request as it receives it.
    /// The zombie sweep judges a transport that was never promoted to the ring
    /// by this rather than by `created_at`, so a link the remote is still
    /// sending requests over is not collected out from under it (#5654), within
    /// the per-IP and global caps in `zombie_sweep`.
    link_use: zombie_sweep::LinkUseStamp,
    /// The remote peer's negotiated protocol version, if known.
    /// `None` when the version wasn't exchanged (e.g. joiner->gateway path).
    /// Used to gate version-dependent message types (e.g. SubscribeHint).
    remote_version: Option<(u8, u8, u16)>,
    /// Whether this transport is a QUIC-native connection rather than a
    /// legacy UDP one. The survivor rule reads it: when a node holds, or is
    /// handed, a native and a UDP connection to one peer, it keeps the
    /// native one once it has carried a frame from the peer
    /// (`P2pConnManager::promote_held_native`, and
    /// `P2pConnManager::swap_udp_in_beside_native` while it has not).
    native: bool,
    /// Whether this transport has carried a frame from the peer. A UDP
    /// entry is born with one (its handshake was a round trip). A native
    /// entry gets it from the listener's first decoded message
    /// (`ConnEvent::NativeFirstFrame`): until then a UDP connection that
    /// arrives for the same peer is kept beside it (`HeldNative` mirrors
    /// this for the native connection kept beside a UDP entry) rather than
    /// dropped, because only one end may have finished the native setup.
    frame_seen: bool,
    /// Whether this `ConnectionEntry` itself has been promoted into the ring
    /// (`add_connection_reporting_with_tx` accepted it). Distinguishes a live
    /// ring transport from a newly-arrived unpromoted transport sitting at an
    /// address that still holds a pre-existing ghost ring entry (#6686).
    promoted: bool,
    /// Keeps `TRANSPORT_METRICS.per_peer_stats` live until the event loop
    /// finishes `Ring::prune_connection` on `TransportClosed` (which reads
    /// `connection_peer_bytes` after `peer_connection_listener` has already
    /// dropped the transport connection). Dropping both this entry and the
    /// transport connection removes and fences the per-peer stats slot.
    _peer_stats: Option<crate::transport::metrics::PeerStatsGuard>,
}

/// A QUIC-native connection kept beside the UDP entry for the same peer
/// until it has carried a frame from the peer (option (b), 10.4 answer 2).
/// Its listener runs, but nothing is sent over it except the first-frame
/// probe, and the peer's messages it receives are handled by address like
/// any other. The entry swaps to it on `NativeFirstFrame`, or it is
/// dropped when it closes, when `HELD_NATIVE_WINDOW` passes, or when no UDP
/// entry for the same peer remains. Bounded: at most one per address.
struct HeldNative {
    sender: PeerConnChannelSender,
    connection_id: u64,
    receipt: Option<crate::transport::ReceiptStamp>,
    remote_version: Option<(u8, u8, u16)>,
    /// The key the connection proved, which the entry it would replace must
    /// still be bound to.
    key: TransportPublicKey,
    since: Instant,
}

/// How long a native connection is kept beside the UDP entry waiting for a
/// frame from the peer: past the native setup window's start skew, so the
/// peer's own setup can finish and its probe arrive. On expiry the native
/// connection is dropped and UDP stays.
const HELD_NATIVE_WINDOW: Duration = Duration::from_secs(15);

impl ConnectionEntry {
    /// The key bound to this connection, if any.
    fn pub_key(&self) -> Option<&TransportPublicKey> {
        self.identity.key()
    }
}

/// Monotonically increasing counter for generating unique connection IDs.
static NEXT_CONNECTION_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// The local-presence questions the `QueryNodeDiagnostics` handler asks the
/// ring when building `contract_states`. Abstracted into a trait so the
/// presence-filter logic in [`collect_contract_states`] can be unit-tested
/// without standing up a full `Ring`/`OpManager` — the production handler
/// passes `&op_manager.ring`, tests pass a fake oracle.
trait ContractPresenceOracle {
    fn is_hosting_contract(&self, key: &freenet_stdlib::prelude::ContractKey) -> bool;
    fn is_subscribed(&self, key: &freenet_stdlib::prelude::ContractKey) -> bool;
    fn hosting_contract_keys(&self) -> Vec<freenet_stdlib::prelude::ContractKey>;
    fn hosting_contract_size(&self, key: &freenet_stdlib::prelude::ContractKey) -> u64;
}

impl ContractPresenceOracle for crate::ring::Ring {
    fn is_hosting_contract(&self, key: &freenet_stdlib::prelude::ContractKey) -> bool {
        crate::ring::Ring::is_hosting_contract(self, key)
    }
    fn is_subscribed(&self, key: &freenet_stdlib::prelude::ContractKey) -> bool {
        crate::ring::Ring::is_subscribed(self, key)
    }
    fn hosting_contract_keys(&self) -> Vec<freenet_stdlib::prelude::ContractKey> {
        crate::ring::Ring::hosting_contract_keys(self)
    }
    fn hosting_contract_size(&self, key: &freenet_stdlib::prelude::ContractKey) -> u64 {
        crate::ring::Ring::hosting_contract_size(self, key)
    }
}

/// Build the `contract_states` map for a `NodeDiagnostics` response.
///
/// When `contract_keys` is empty, returns ALL hosting contracts. When specific
/// keys are provided, returns ONLY those the node has local presence for —
/// hosts in its store, or holds an active subscription lease for. A requested
/// key with neither is omitted (the `if !is_hosting && !is_subscribed`
/// guard): the explicit-keys branch must NOT echo every requested key back as
/// "present", or the response is useless as a local-presence signal and the
/// web-subresource DoS gate (#3945, see `path_handlers::is_locally_known`)
/// would treat every queried key as locally known. Absence here MUST mean
/// "not locally present".
fn collect_contract_states<O: ContractPresenceOracle + ?Sized>(
    oracle: &O,
    contract_keys: &[freenet_stdlib::prelude::ContractKey],
) -> std::collections::HashMap<String, freenet_stdlib::client_api::ContractState> {
    use freenet_stdlib::client_api::ContractState;

    let mut states = std::collections::HashMap::new();
    // stdlib 0.8.0 keyed contract_states by String
    // (`fix!: stringify NodeDiagnosticsResponse.contract_states keys`).
    if contract_keys.is_empty() {
        for contract_key in oracle.hosting_contract_keys() {
            let is_subscribed = oracle.is_subscribed(&contract_key);
            let subscriber_count = if is_subscribed { 1 } else { 0 };
            states.insert(
                contract_key.to_string(),
                ContractState {
                    subscribers: subscriber_count as u32,
                    subscriber_peer_ids: Vec::new(),
                    size_bytes: oracle.hosting_contract_size(&contract_key),
                },
            );
        }
    } else {
        for contract_key in contract_keys {
            let is_hosting = oracle.is_hosting_contract(contract_key);
            let is_subscribed = oracle.is_subscribed(contract_key);
            // Only report a state entry for a contract the node actually has
            // local presence for. Previously this branch inserted an entry for
            // EVERY requested key unconditionally, which made `contract_states`
            // claim the node hosted contracts it had never seen — and made the
            // response useless as a local-presence signal. The web subresource
            // DoS gate (#3945) relies on this being an accurate "do we know
            // this contract locally" answer, so absence here must mean "not
            // locally present".
            if !is_hosting && !is_subscribed {
                continue;
            }
            let subscriber_count = if is_subscribed { 1 } else { 0 };
            states.insert(
                contract_key.to_string(),
                ContractState {
                    subscribers: subscriber_count as u32,
                    subscriber_peer_ids: Vec::new(),
                    size_bytes: oracle.hosting_contract_size(contract_key),
                },
            );
        }
    }
    states
}

/// Whole seconds elapsed between `started_at` and `clock`'s current instant.
///
/// Backs `NodeInfo::uptime_seconds` in the node-diagnostics reply. Truncates
/// toward zero, so a node younger than one second reports `0` — that is the
/// only case in which a healthy node legitimately reports zero uptime.
///
/// Saturating rather than panicking: `Instant` subtraction underflows if the
/// clock reports an instant before `started_at`. Wall-clock `InstantTimeSrc` is
/// monotonic and cannot do that, but an injected test clock can be constructed
/// at an earlier epoch, and a diagnostics query must never take the node down.
///
/// Measures MONOTONIC time, which does not advance while the host is
/// suspended. A laptop peer resumed after an overnight suspend therefore
/// reports the time it was actually running, not wall-clock time since start.
/// That is the more useful number for "how long has this node been serving",
/// which is what the field is read for.
fn uptime_seconds(clock: &DynTimeSource, started_at: Instant) -> u64 {
    clock.now().saturating_duration_since(started_at).as_secs()
}

pub(in crate::node) struct P2pConnManager {
    pub(in crate::node) gateways: Vec<PeerKeyLocation>,
    pub(in crate::node) bridge: P2pBridge,
    conn_bridge_rx: Receiver<P2pBridgeEvent>,
    event_listener: Box<dyn NetEventRegister>,
    /// Connections indexed by socket address (the transport-level identifier).
    /// This is the source of truth for active connections. Its keys change
    /// only through [`Self::insert_connection`] and [`Self::remove_connection`]
    /// (`connection_map`).
    connections: ConnectionMap,
    /// Reverse lookup: public key -> socket address.
    /// Used to find connections when we only know the peer's identity.
    /// Must be kept in sync with `connections`.
    /// Uses BTreeMap for deterministic iteration order in simulation tests.
    addr_by_pub_key: identity::KeyIndex,
    /// Native connections kept beside a UDP entry until they carry a frame
    /// from the peer (see [`HeldNative`]). Keyed by the entry's address.
    held_native: HashMap<SocketAddr, HeldNative>,
    /// Ring entries with no transport, and the UDP fallbacks owed to them
    /// (`ghost_sweep`, #6666).
    ghost_sweep: ghost_sweep::GhostSweep,
    conn_event_tx: Option<Sender<ConnEvent>>,
    key_pair: TransportKeypair,
    listening_ip: IpAddr,
    listening_port: u16,
    is_gateway: bool,
    /// Clock backing `NodeInfo::uptime_seconds` in the node-diagnostics reply.
    ///
    /// Always a wall-clock [`InstantTimeSrc`], including under simulation — see
    /// the rationale at its construction in `build`. Held as a
    /// [`DynTimeSource`] rather than a bare `Instant` so the computation goes
    /// through the `TimeSource` abstraction and stays unit-testable.
    uptime_clock: DynTimeSource,
    /// Instant this node's network event loop was constructed, read from
    /// [`Self::uptime_clock`]. `NodeInfo::uptime_seconds` is the elapsed time
    /// since this point.
    started_at: Instant,
    /// If set, will sent the location over network messages.
    ///
    /// It will also determine whether to trust the location of peers sent in network messages or derive them from IP.
    ///
    /// This is used for testing deterministically with given location. In production this should always be none
    /// and locations should be derived from IP addresses.
    this_location: Option<Location>,
    check_version: bool,
    bandwidth_limit: Option<usize>,
    /// Global bandwidth manager for fair sharing across all connections.
    global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
    /// Minimum ssthresh floor for LEDBAT timeout recovery.
    ledbat_min_ssthresh: Option<usize>,
    /// Congestion control configuration.
    congestion_config: CongestionControlConfig,
    /// QUIC endpoint settings when `transport-quic` is on (#5940), `None`
    /// when it is off or the crash-loop breaker keeps it off, and what the
    /// breaker decided (for the upgrade policy, from e5a-3). The settings are
    /// used to open the transport.
    quic: crate::transport::quic::breaker::Gated<crate::transport::quic::QuicSettings>,
    /// What the upgrade policy reads from the configuration and the breaker.
    quic_policy: crate::transport::quic::upgrade::policy::QuicPolicyConfig,
    /// Test-only override for the #5161 version-carrying-ack floor, threaded
    /// into the transport handler. `None` in production.
    /// See `NodeConfig::ack_version_floor_override`.
    ack_version_floor_override: Option<(u8, u8, u16)>,
    /// Simulation-only: the version the transport advertises in place of
    /// the real one. `None` in production. Only used to open the transport.
    /// See `NodeConfig::advertised_version_override`.
    advertised_version_override: Option<(u8, u8, u16)>,
    /// Registers the transport's own long-lived tasks (the QUIC accept
    /// loop) with the node's background-task monitor. Used to open the
    /// transport, which happens after the monitor has started waiting.
    task_registrar: crate::node::background_task_monitor::LateRegistrar,
    /// Whether the open transport has a QUIC endpoint
    /// (`TransportHandle::quic_endpoint`). Only then is a connection's
    /// transport given its peer key at promotion. False until the transport
    /// is open.
    transport_has_quic: bool,
    blocked_addresses: Option<HashSet<SocketAddr>>,
    /// Per-contract retry count and timestamp for broadcasts that found no targets yet.
    /// Bounded to `MAX_BROADCAST_STREAK_ENTRIES` and swept after `BROADCAST_RETRY_TTL`.
    broadcast_retries: HashMap<freenet_stdlib::prelude::ContractKey, (u8, Instant)>,
    /// Tracks how many consecutive broadcast cycles found zero targets per contract.
    /// Used to suppress repetitive WARN logs after the first few failures.
    /// Bounded to MAX_BROADCAST_STREAK_ENTRIES to prevent unbounded growth from
    /// network-influenced contract keys.
    broadcast_no_target_streak:
        crate::util::DecisionHashMap<freenet_stdlib::prelude::ContractKey, u32>,
    /// Global broadcast queue that serializes outbound broadcast streams
    /// with bounded concurrency to prevent uplink saturation (issue #3337).
    #[cfg(not(feature = "simulation_tests"))]
    broadcast_queue: super::broadcast_queue::BroadcastQueue,
}

/// This node's own crate version as a `(major, minor, patch)` tuple, parsed at
/// compile time from `CARGO_PKG_VERSION`.
#[cfg(any(test, feature = "testing"))]
pub(crate) const fn own_crate_version() -> (u8, u8, u16) {
    parse_crate_version(env!("CARGO_PKG_VERSION"))
}

/// `const` parser for `"X.Y.Z"` / `"X.Y.Z-pre"` into `(major, minor, patch)`.
///
/// Mirrors `connection_handler::parse_semver` (kept local so this gate does not
/// reach into the transport module). Pre-release suffixes are ignored.
pub(crate) const fn parse_crate_version(version: &str) -> (u8, u8, u16) {
    let bytes = version.as_bytes();
    let mut major = 0u8;
    let mut minor = 0u8;
    let mut patch = 0u16;
    let mut state = 0u8; // 0: major, 1: minor, 2: patch
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'.' {
            state += 1;
        } else if c.is_ascii_digit() {
            let digit = (c - b'0') as u16;
            match state {
                0 => major = (major as u16 * 10 + digit) as u8,
                1 => minor = (minor as u16 * 10 + digit) as u8,
                2 => patch = patch * 10 + digit,
                _ => {}
            }
        } else {
            break; // Pre-release suffix — ignored.
        }
        i += 1;
    }
    (major, minor, patch)
}

/// Minimum negotiated protocol version a peer must report before this node
/// may emit the summary-first PUT probe/dispatch variants
/// ([`PutMsg::ProbeRequest`](crate::operations::put::PutMsg) /
/// `PutMsg::ProbeResponse` / `PutMsg::ProbeReconcile`).
///
/// # Emission gate (#4642, step 3-bis)
///
/// Consulted by `ConnectionManager::supports_summary_first_put`, which the
/// originator's PUT driver (`operations::put::op_ctx_task`) checks before
/// probing a target: a pre-floor peer cannot bincode-deserialize the
/// appended tags and would drop the connection, so it must never receive
/// them.
///
/// The floor MUST equal the version that first carries the probe/dispatch
/// wire variants AND their handler — both land together in this PR, there is
/// no separate inert-scaffolding release. A peer on any earlier release does
/// not carry the `ProbeRequest`/`ProbeResponse`/`ProbeReconcile` variants at
/// all (`PutMsg` tags 6/7/8): it cannot bincode-deserialize the appended tag,
/// and the decode failure DROPS the connection. Emitting a probe to such a
/// peer during the 0-4h staggered rollout would churn live connections. The
/// floor therefore must equal the first release that carries these variants.
///
/// The `ProbeRequest`/`ProbeResponse`/`ProbeReconcile` variants and their
/// handler first ship together in **0.2.95** (this PR). The earlier
/// scaffolding PR #4718 was NEVER merged, so no released version carries the
/// variants inert: 0.2.93 and 0.2.94 are both already released and have NONE
/// of the probe variants. Per the wire-gated-floor rule in `docs/RELEASING.md`
/// ("set the floor to exactly the release that first EMITS the feature, then
/// freeze"), the floor is `(0, 2, 95)`, the release this behavioral piece
/// ships in. Only peer pairs both on `>= this floor` will exchange probes, so
/// activation ramps with fleet upgrade rather than switching on everywhere at
/// once (the SubscribeHint model).
///
/// RELEASE-TIME CHECK (do NOT skip): this constant MUST equal the actual
/// shipping version. If the release that first emits the probe ends up being
/// something other than 0.2.95 (a slipped or renumbered release), update this
/// constant to match that version before cutting the release, then freeze it.
/// A floor lower than the shipping version reintroduces the decode-failure
/// connection-drop rollout bug above; a floor higher silently disables the
/// feature against fully-capable peers.
pub(crate) const SUMMARY_FIRST_PUT_MIN_VERSION: (u8, u8, u16) = (0, 2, 95);

/// Pure version-gate for the summary-first PUT probe/dispatch variants:
/// returns `true` iff `remote` is known (`Some`) AND at least `floor`.
///
/// An unknown remote version is treated as unsupported (fail-closed): an
/// older peer that cannot deserialize the appended `ProbeRequest` /
/// `ProbeResponse` wire tag would drop the connection, so when in doubt we
/// do NOT emit. Factored out (with an explicit `floor` param) so the gate
/// is unit-testable independent of the production
/// [`SUMMARY_FIRST_PUT_MIN_VERSION`].
pub(crate) fn version_supports_summary_first_put(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Minimum reported peer version before this node may emit the hash-first
/// `InterestSync` variants ([`InterestMessage::SummaryDigests`] /
/// [`InterestMessage::SummaryRequest`], #4965).
///
/// # Emission gate
///
/// Consulted by `ConnectionManager::supports_hash_first_summaries`, which the
/// digest-capable send sites check before choosing the digest form: the
/// `Interests` and `ChangeInterests` replies in
/// `node.rs::handle_interest_sync_message`. `ChangeInterests` reads it via
/// `node::summaries_reply_for_peer`; `Interests` reads it via
/// `node::summary_reply_form` and threads the answer through
/// `node::summaries_reply_in_form`, because #5155 must know the form before it
/// builds entries in order to bound the full-bytes fallback. Both are the same
/// single reading of this gate.
///
/// Two send sites deliberately do NOT consult it:
///
/// - The **`SummaryRequest` reply** is unconditionally full bytes. Routing it
///   through the version gate would be worse than pointless — replying to a
///   request FOR bytes with digests loops the exchange — and
///   `summary_request_reply_is_always_full_bytes` asserts the chooser is
///   absent from that arm. It is safe without a version check by inference:
///   only a peer that already decoded a `SummaryDigests` can have sent us a
///   `SummaryRequest`, so it is necessarily at or above the floor.
/// - The **`Notification` and `Rejection`** legs ship full bytes this release
///   (#4965 review §2), so there is no encoding choice to gate.
///
/// A pre-floor peer does not carry these variant indices at all and cannot
/// bincode-deserialize them; the decode failure DROPS the connection, so it
/// must never receive one. Below the floor — and whenever the remote version
/// is UNKNOWN — every site falls back to the existing full-bytes
/// `Summaries`, which is exactly today's behaviour.
///
/// The variants, both send sites and the receive handlers all land together in
/// this PR; no released version carries them inert. Per the wire-gated-floor
/// rule in `docs/RELEASING.md` ("set the floor to exactly the release that
/// first EMITS the feature, then freeze"), the floor is the next release after
/// the 0.2.115 this branched from: `(0, 2, 116)`.
///
/// RELEASE-TIME CHECK (do NOT skip): this constant MUST equal the actual
/// shipping version. A floor BELOW it sends an undecodable variant to peers on
/// the release just before, churning live connections during the 0-4h
/// staggered rollout; a floor ABOVE it silently disables the feature against
/// fully-capable peers. Once the release ships, FREEZE it.
/// Has the hash-first exchange actually SHIPPED, and in which release?
///
/// `None` — not yet shipped. [`HASH_FIRST_SUMMARIES_MIN_VERSION`] is a
/// PREDICTION about the next release, and must stay strictly ABOVE the current
/// crate version.
///
/// `Some(v)` — shipped in `v`, which must EQUAL the floor, frozen thereafter.
///
/// # Why a marker instead of a manual release-time check
///
/// The floor is only correct if this PR ships in exactly the release it names.
/// Five releases went out in the four days before this was written, so "the
/// next release" is a moving target and `docs/RELEASING.md`'s manual check is
/// not enough at that cadence.
///
/// The failure it guards is not cosmetic. If 0.2.116 ships WITHOUT this
/// feature, the floor goes stale while every test stays green — and then a
/// peer running the real 0.2.116 (which has no `SummaryDigests` variant index)
/// reads as at-floor, receives a digest, fails to bincode-decode it, and the
/// connection is CLOSED. During a 0-4h staggered rollout that is fleet-wide
/// churn presenting as a transport fault.
///
/// `hash_first_floor_tracks_the_shipping_release` makes that unrepresentable:
/// the moment a release bump raises `CARGO_PKG_VERSION` to the floor's value,
/// the test fails until someone consciously either flips this to `Some(floor)`
/// (we are shipping it) or raises the floor (we are not). The release cannot
/// silently outrun the floor in either direction.
///
/// RELEASE-TIME ACTION: when the release carrying this feature is cut, set
/// this to `Some(HASH_FIRST_SUMMARIES_MIN_VERSION)` and freeze both.
///
/// Read only by `hash_first_floor_tracks_the_shipping_release`. It carries no
/// runtime behaviour by design — its whole job is to make a release-time
/// decision explicit and testable — so the non-test build sees it as dead.
/// `allow(dead_code)` rather than deletion or a runtime reader: the constant IS
/// the guard's input, and a runtime reader invented to satisfy the lint would
/// be the fake dependency this codebase already avoids elsewhere.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const HASH_FIRST_SHIPPED_IN: Option<(u8, u8, u16)> =
    Some(HASH_FIRST_SUMMARIES_MIN_VERSION);

pub(crate) const HASH_FIRST_SUMMARIES_MIN_VERSION: (u8, u8, u16) = (0, 2, 116);

/// Pure version-gate for the hash-first summary exchange, mirroring
/// [`version_supports_summary_first_put`]: `true` iff `remote` is known
/// (`Some`) AND at least `floor`.
///
/// Fail-closed on `None` for the reason spelled out on
/// [`HASH_FIRST_SUMMARIES_MIN_VERSION`]: an unknown version might be a peer
/// that drops the connection on the undecodable variant, and the fallback
/// (send the full summary bytes) is merely today's cost, never a correctness
/// loss. Takes an explicit `floor` so the predicate is unit-testable
/// independent of the production constant.
pub(crate) fn version_supports_hash_first_summaries(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has the originator target list (#5147) actually SHIPPED, and in which
/// release?
///
/// Same contract as [`HASH_FIRST_SHIPPED_IN`], guarded by
/// `broadcast_target_list_floor_tracks_the_shipping_release`: `None` means
/// [`BROADCAST_TARGET_LIST_MIN_VERSION`] is a prediction that must stay
/// strictly ABOVE the crate version; `Some(v)` means it shipped in `v`, which
/// must equal the floor.
///
/// RELEASE-TIME ACTION: when the release carrying this feature is cut, set this
/// to a LITERAL `Some((major, minor, patch))` of that release and freeze both.
///
/// Write the literal, NOT `Some(BROADCAST_TARGET_LIST_MIN_VERSION)`. Naming the
/// constant compiles, passes, and reads as tidier, but it makes the guard's
/// `shipped == floor` assertion compare the floor against itself, so that arm
/// can never fail again, which is the entire point of the guard.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const BROADCAST_TARGET_LIST_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 120));

/// Version floor for the originator target list on broadcast (#5147).
///
/// Below this, a peer has no `BroadcastToV2` / `BroadcastToStreamingV2` variant
/// index and would fail to bincode-decode one, which closes the connection —
/// so the gate must fail closed on an unknown version.
pub(crate) const BROADCAST_TARGET_LIST_MIN_VERSION: (u8, u8, u16) = (0, 2, 120);

/// Pure version-gate for the originator target list, mirroring
/// [`version_supports_hash_first_summaries`]: `true` iff `remote` is known
/// (`Some`) AND at least `floor`.
///
/// Fail-closed on `None`. The fallback is the legacy `BroadcastTo`, i.e. exactly
/// what every peer receives today, so a closed gate costs the bandwidth we are
/// already spending and never costs convergence.
///
/// NOTE (#5161 / PR #5167): until that fix deploys, a joiner never learns its
/// GATEWAY's version — `AckConnection` carries none — so `remote` is `None` on
/// gateway links and this gate stays closed there regardless of what the
/// gateway actually runs. Peer-to-peer links are unaffected. That is a
/// suppression shortfall on gateway legs, not a correctness problem, and it
/// resolves itself once #5167 ships.
pub(crate) fn version_supports_broadcast_target_list(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has digest-first anti-entropy (`HostingStateDigestRequest` /
/// `HostingStateUnchanged` and `InterestsDigest` / `InterestsRequest`, #5157)
/// actually shipped, and in which release?
///
/// Same contract as [`HASH_FIRST_SHIPPED_IN`], guarded by
/// `anti_entropy_digest_floor_tracks_the_shipping_release`: `None` means
/// [`ANTI_ENTROPY_DIGEST_MIN_VERSION`] is a prediction that must stay strictly
/// above the current crate version; `Some(v)` means it shipped in `v`, which
/// must equal the floor. Write the literal release tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const ANTI_ENTROPY_DIGEST_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 168));

/// Version floor for digest-first `NeighborHosting` and `Interests` heartbeat
/// variants (#5157).
///
/// Below this floor, a peer has no variant indices for
/// `NeighborHostingMessage::HostingStateDigestRequest` /
/// `HostingStateUnchanged` or `InterestMessage::InterestsDigest` /
/// `InterestsRequest` and would drop the connection on bincode decode failure.
/// The gate must fail closed on unknown or pre-floor versions and fall back to
/// legacy `HostingStateRequest` / `Interests`.
pub(crate) const ANTI_ENTROPY_DIGEST_MIN_VERSION: (u8, u8, u16) = (0, 2, 168);

/// Pure version gate for digest-first anti-entropy (#5157): `true` iff
/// `remote` is known (`Some`) and at least `floor`. Fail-closed on `None`.
pub(crate) fn version_supports_anti_entropy_digests(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has hash-before-stream (`UpdateMsg::OfferState` / `UpdateMsg::OfferResponse`)
/// actually shipped, and in which release?
///
/// Guarded by `hash_before_stream_floor_tracks_the_shipping_release`: `None`
/// means [`HASH_BEFORE_STREAM_MIN_VERSION`] is a prediction that must stay
/// strictly above the current crate version; `Some(v)` means it shipped in `v`,
/// which must equal the floor. Write the literal release tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const HASH_BEFORE_STREAM_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 168));

/// Version floor for hash-before-send (`UpdateMsg::OfferState` /
/// `UpdateMsg::OfferResponse`) on full-state broadcasts (`>= 8 KiB` or
/// `> streaming_threshold`).
///
/// Below this floor, a peer has no variant indices 6 and 7 on `UpdateMsg` and
/// would close the connection on bincode decode failure. Fail-closed on unknown
/// or pre-floor versions; fallback is direct inline `BroadcastTo`/`BroadcastToV2`
/// or `BroadcastToStreaming`/`BroadcastToStreamingV2`.
pub(crate) const HASH_BEFORE_STREAM_MIN_VERSION: (u8, u8, u16) = (0, 2, 168);

/// Pure version gate for hash-before-stream: `true` iff `remote` is known
/// (`Some`) and at least `floor`. Fail-closed on `None`.
pub(crate) fn version_supports_hash_before_stream(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has code-hash-first GET and PUT (#5707) actually shipped, and in which release?
///
/// Guarded by `code_hash_first_floor_tracks_the_shipping_release`: `None`
/// means [`CODE_HASH_FIRST_MIN_VERSION`] is a prediction that must stay
/// strictly above the current crate version; `Some(v)` means it shipped in `v`,
/// which must equal the floor. Write the literal release tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const CODE_HASH_FIRST_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 170));

/// Version floor for code-hash-first GET (`GetMsg::ResponseCodeHash`,
/// `ResponseCodeHashStreaming`, `FetchCode`, `CodeResponse`,
/// `CodeResponseStreaming`) and PUT (`PutMsg::RequestCodeHash`, `NeedCode`)
/// (#5707).
///
/// Below this floor, a peer lacks these appended `GetMsg` (indices 5..=9) and
/// `PutMsg` (indices 9..=10) variants and would close the connection on bincode
/// decode failure. Fail-closed on unknown or pre-floor versions; fallback is
/// legacy full-contract `GetMsg::Response`/`ResponseStreaming` and
/// `PutMsg::Request`/`RequestStreaming`.
pub(crate) const CODE_HASH_FIRST_MIN_VERSION: (u8, u8, u16) = (0, 2, 170);

/// Pure version gate for code-hash-first GET/PUT: `true` iff `remote` is known
/// (`Some`) and at least `floor`. Fail-closed on `None`.
pub(crate) fn version_supports_code_hash_first(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has Plumtree broadcast-tree pruning (`UpdateMsg::BroadcastPrune` /
/// `UpdateMsg::BroadcastGraft`) actually shipped, and in which release?
///
/// Guarded by `plumtree_floor_tracks_the_shipping_release`: `None` means
/// [`PLUMTREE_MIN_VERSION`] is a prediction that must stay strictly above the
/// current crate version; `Some(v)` means it shipped in `v`, which must equal
/// the floor. Write the literal release tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const PLUMTREE_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 170));

/// Version floor for Plumtree broadcast-tree control messages
/// (`UpdateMsg::BroadcastPrune` / `UpdateMsg::BroadcastGraft`, indices 8 and 9).
///
/// Below this floor, a peer has no variant indices 8 and 9 on `UpdateMsg` and
/// would close the connection on bincode decode failure. Fail-closed on unknown
/// or pre-floor versions; fallback is eager mesh broadcast.
pub(crate) const PLUMTREE_MIN_VERSION: (u8, u8, u16) = (0, 2, 170);

/// Pure version gate for Plumtree: `true` iff `remote` is known (`Some`) and
/// at least `floor`. Fail-closed on `None`.
pub(crate) fn version_supports_plumtree(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has streamed large broadcast deltas (`UpdateMsg::BroadcastToDeltaStreaming`)
/// actually shipped, and in which release?
///
/// Guarded by `stream_delta_floor_tracks_the_shipping_release`: `None` means
/// [`STREAM_DELTA_MIN_VERSION`] is a prediction that must stay strictly above
/// the current crate version; `Some(v)` means it shipped in `v`, which must
/// equal the floor. Write the literal release tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const STREAM_DELTA_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 171));

/// Version floor for streamed large broadcast deltas
/// (`UpdateMsg::BroadcastToDeltaStreaming`, index 10).
///
/// Below this floor, a peer has no variant index 10 on `UpdateMsg` and would
/// close the connection on bincode decode failure. Fail-closed on unknown or
/// pre-floor versions; fallback is streaming full state (`FullLargeDeltaStreamed`)
/// or inline `BroadcastTo[V2]`.
pub(crate) const STREAM_DELTA_MIN_VERSION: (u8, u8, u16) = (0, 2, 171);

/// Pure version gate for streamed large broadcast deltas: `true` iff `remote`
/// is known (`Some`) and at least `floor`. Fail-closed on `None`.
pub(crate) fn version_supports_stream_delta(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Has the summary digest on inline delta broadcasts
/// (`UpdateMsg::BroadcastDeltaDigest`) actually shipped, and in which release?
///
/// Guarded by `delta_summary_digest_floor_tracks_the_shipping_release`: `None`
/// means [`DELTA_SUMMARY_DIGEST_MIN_VERSION`] is a prediction that must stay
/// strictly above the current crate version; `Some(v)` means it shipped in `v`,
/// which must equal the floor. Write the literal release tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const DELTA_SUMMARY_DIGEST_SHIPPED_IN: Option<(u8, u8, u16)> = None;

/// Version floor for `UpdateMsg::BroadcastDeltaDigest` (index 11).
///
/// Below this floor, a peer has no variant index 11 on `UpdateMsg` and would
/// close the connection on bincode decode failure. Fail-closed on unknown or
/// pre-floor versions; fallback is inline `BroadcastTo[V2]` with the full
/// summary.
pub(crate) const DELTA_SUMMARY_DIGEST_MIN_VERSION: (u8, u8, u16) = (1, 0, 4);

/// Pure version gate for `UpdateMsg::BroadcastDeltaDigest`: `true` iff
/// `remote` is known (`Some`) and at least `floor`. Fail-closed on `None`.
pub(crate) fn version_supports_delta_summary_digest(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

use crate::operations::connect::native::NativeWire;

/// Version floor for the QUIC-native fields of `ConnectMsg` (#5940): the
/// joiner's offer and the acceptor's decision, carried in the appended
/// `RequestNative` / `ResponseNative` wire variants (indices 5 and 6 of
/// `connect::wire::ConnectMsgWire`).
///
/// A peer below it has no such variant index and closes the connection on
/// one, so `connect::wire::encode_for_peer` emits them only to a peer whose
/// negotiated version is known and at least this; every other encode emits
/// today's variants without the fields. Per the wire-gated-floor rule in
/// `docs/RELEASING.md`, the floor is the first release that emits them (the
/// decoder itself shipped in 0.2.157), then frozen. Bias HIGH: too low closes connections to the release below it, too
/// high only delays the offer.
/// Raised from 0.2.158 to 0.2.159 by the QUIC data ramp PR (#6224): 0.2.158
/// starts the data ramp, and turning on the native connect offer in the same
/// release would change two things at once. Raised to 0.2.160 for 0.2.159,
/// which ships while the data ramp is still under watch. Raised to 0.2.161
/// for 0.2.160: native connect was still off (`QUIC_NATIVE_PERCENT` was 0) and
/// its wire fields may change before it is enabled, so no release is frozen
/// as the floor yet. Raised to 0.2.162 for 0.2.161 for the same reasons, and
/// to 0.2.163 for 0.2.162. Frozen at 0.2.163: that release ships the variants
/// (`QUIC_NATIVE_SHIPPED_IN`), with every offer at percent 0, so a later
/// release can turn the native path on. Do not raise it again.
pub(crate) const QUIC_NATIVE_MIN_VERSION: (u8, u8, u16) = (0, 2, 163);

/// Has the release that first emits the QUIC-native `ConnectMsg` variants
/// shipped, and which one is it?
///
/// Same contract as [`HASH_FIRST_SHIPPED_IN`], checked by
/// `quic_native_floor_tracks_the_shipping_release`: `None` means
/// [`QUIC_NATIVE_MIN_VERSION`] is a prediction that must stay strictly ABOVE
/// the crate version; `Some(v)` means it ships in `v`, which must equal the
/// floor. Write the literal release when it ships, not
/// `Some(QUIC_NATIVE_MIN_VERSION)`, which would compare the floor with itself.
///
/// `Some((0, 2, 163))`: 0.2.163 is the release that first puts the V2 variants
/// on the wire (every offer at percent 0). Unlike the hash-first test, this
/// tracker test accepts the marker one release ahead of the crate version, so
/// it holds both on the 0.2.162 main that precedes the release bump and on
/// 0.2.163 itself. Only the test reads this constant; the emission gate reads
/// the floor.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const QUIC_NATIVE_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 163));

impl P2pConnManager {
    /// Adds a transport to the connection map and the connection manager's
    /// open-transport set (`ConnectionManager::has_open_transport`), which
    /// `ConnectionMap` keeps equal to the map's keys.
    fn insert_connection(
        &mut self,
        addr: SocketAddr,
        entry: ConnectionEntry,
    ) -> Option<ConnectionEntry> {
        self.connections.insert(addr, entry)
    }

    /// Removes a transport from the connection map and the open-transport set.
    fn remove_connection(&mut self, addr: SocketAddr) -> Option<ConnectionEntry> {
        let removed = self.connections.remove(addr);
        if let Some(entry) = &removed {
            let conn_manager = &self.bridge.op_manager.ring.connection_manager;
            // A native link that closes before a frame from the peer is a
            // failed gateway join if the peer is a marked gateway (#5940).
            conn_manager
                .native_connect()
                .gateway_link_closed(addr, entry.native, entry.frame_seen);
            // The removal half of the version mirror written where the entry
            // is inserted (`connection_lifecycle`). Without it the map keeps
            // one entry per address ever connected, transient ones included
            // (#5082). Both writes run on this task, so a later entry at the
            // address records its own version after this.
            conn_manager.record_remote_version(addr, None);
        }
        // A native connection held beside the entry belongs to its session:
        // it must never be promoted onto a later entry at this address.
        self.held_native.remove(&addr);
        // Wake any outbound hash-before-stream offers awaiting this peer so
        // they fall back immediately instead of waiting out the 2s offer timeout.
        self.bridge.op_manager.stream_offers.cancel_peer(addr);
        self.bridge.op_manager.broadcast_tree.cancel_peer_addr(addr);
        #[cfg(any(test, feature = "testing"))]
        if removed.is_some() {
            self.trace_transport(addr, None);
        }
        removed
    }

    /// Resolve the peer info needed to auto-dial a disconnected target for an
    /// outbound message.
    ///
    /// Gossip/control messages (`NeighborHosting`, `InterestSync`, `ReadyState`,
    /// `SubscribeHint`) are best-effort updates for live connections only and
    /// return `None` at debug level without auto-dialing (even a configured
    /// gateway) or calling `op_manager.completed`.
    ///
    /// Any other message carrying `Transaction::NULL` also refuses auto-dial
    /// (since `Transaction::NULL` can be wire-spoofed on operational messages),
    /// logging a warning and marking it completed.
    fn resolve_unconnected_outbound_target(
        &self,
        tx: Transaction,
        target_addr: SocketAddr,
        msg: &NetMessage,
    ) -> Option<PeerKeyLocation> {
        if is_gossip_or_control_message(msg) {
            tracing::debug!(
                msg_type = %msg,
                peer_addr = %target_addr,
                phase = "send",
                "Skipping outbound gossip/control message to disconnected peer"
            );
            return None;
        }

        if tx == *Transaction::NULL {
            tracing::warn!(
                tx = %tx,
                msg_type = %msg,
                peer_addr = %target_addr,
                active_connections = self.connections.len(),
                phase = "connect",
                "Refusing to auto-dial disconnected peer for non-gossip message \
                 carrying Transaction::NULL"
            );
            self.bridge.op_manager.completed(tx);
            return None;
        }

        // Try to get full peer info from operation state (needed for handshake).
        // Filter by target_addr so a secondary hop in the same transaction
        // cannot resolve to the initial peer's key.
        let target_peer = self
            .bridge
            .op_manager
            .peek_target_peer(&tx)
            .filter(|p| p.socket_addr() == Some(target_addr));

        // If peek_target_peer returns None (e.g., for Put/Get operations which
        // only store addresses, not full peer info), try looking up the peer
        // in the connection_manager by address. This enables response routing
        // when the connection still exists but operation state lacks full peer info.
        let target_peer = target_peer.or_else(|| {
            self.bridge
                .op_manager
                .ring
                .connection_manager
                .get_peer_location_by_addr(target_addr)
        });

        // If still not found, check if this is a known gateway.
        // Gateways have their public keys configured at startup.
        let target_peer = target_peer.or_else(|| {
            self.gateways
                .iter()
                .find(|gw| gw.socket_addr() == Some(target_addr))
                .cloned()
        });

        if target_peer.is_none() {
            // Can't establish connection without peer info.
            // This happens when the connection was dropped before we could
            // route the response. Since the peer is no longer in
            // connection_manager, we can't re-establish the connection.
            // Log at warn level since this can legitimately happen with
            // transient connections that time out before response routing.
            tracing::warn!(
                tx = %tx,
                peer_addr = %target_addr,
                active_connections = self.connections.len(),
                phase = "connect",
                "Cannot establish connection - peer not found in connection_manager. \
                 Connection likely dropped before response could be routed."
            );
            // Only mark the transaction completed when this message is an
            // outbound request awaiting a reply from `target_addr`. Fire-and-forget
            // responses or rejections (e.g. `ConnectMsg::Rejected` to a disconnected
            // sibling branch) must NOT tear down a live driver sharing `tx` (#6512).
            if is_outbound_request_awaiting_reply(msg) {
                self.bridge.op_manager.completed(tx);
            }
        }

        target_peer
    }

    /// Test-only outbound rewrite seam wrapper (identity in release builds).
    /// Kept as the single reference in `p2p_protoc.rs` so both
    /// `OutboundMessageWithTarget` and direct on-loop sends pass through it.
    fn apply_outbound_rewrite(&self, target_addr: SocketAddr, msg: NetMessage) -> NetMessage {
        crate::operations::reply_key_fault_injection::outbound(
            &self.bridge.op_manager,
            target_addr,
            msg,
        )
    }

    /// Direct, non-blocking on-loop dispatch to an already-connected peer's
    /// outbound channel, bypassing `ev_listener_tx`.
    ///
    /// Reserves a channel slot first so every outbound side effect (outbound
    /// rewrite seam, `op_manager.sending_transaction`, and
    /// `log_register.register_events`) runs only when the send succeeds,
    /// with `sending_transaction` ordered strictly before the message becomes
    /// visible to the connection task (Initialize-Before-Send). Never routes
    /// disconnected peers into the auto-dial path.
    pub(super) async fn try_send_to_connected_peer(
        &self,
        target_addr: SocketAddr,
        msg: NetMessage,
    ) -> DirectSendOutcome {
        match self.try_send_to_connected_peer_inner(target_addr, msg) {
            Ok(sent_msg) => {
                self.bridge
                    .log_register
                    .register_events(NetEventLog::from_outbound_msg(
                        &sent_msg,
                        &self.bridge.op_manager.ring,
                        Some(target_addr),
                    ))
                    .await;
                DirectSendOutcome::Sent
            }
            Err(outcome) => outcome,
        }
    }

    fn try_send_to_connected_peer_inner(
        &self,
        target_addr: SocketAddr,
        msg: NetMessage,
    ) -> Result<NetMessage, DirectSendOutcome> {
        let Some(peer_connection) = self.connections.get(&target_addr) else {
            tracing::debug!(
                tx = %msg.id(),
                msg_type = %msg,
                peer_addr = %target_addr,
                phase = "send",
                "Peer not connected; skipping direct on-loop send"
            );
            return Err(DirectSendOutcome::NotConnected);
        };

        let permit = match peer_connection.sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => return Err(DirectSendOutcome::ChannelFull),
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(DirectSendOutcome::ChannelClosed);
            }
        };

        let msg = self.apply_outbound_rewrite(target_addr, msg);
        let target = self.bridge.resolve_target(target_addr);
        self.bridge.op_manager.sending_transaction(&target, &msg);
        tracing::debug!(
            tx = %msg.id(),
            msg_type = %msg,
            peer_addr = %target_addr,
            direction = "outbound",
            phase = "send",
            "Sent outbound message directly to connected peer"
        );
        permit.send(Left(msg.clone()));
        Ok(msg)
    }

    pub(in crate::node) fn listening_ip(&self) -> IpAddr {
        self.listening_ip
    }

    pub(in crate::node) fn listening_port(&self) -> u16 {
        self.listening_port
    }

    pub async fn build(
        config: &NodeConfig,
        op_manager: Arc<OpManager>,
        event_listener: impl NetEventRegister + Clone,
        task_monitor: &crate::node::background_task_monitor::BackgroundTaskMonitor,
    ) -> anyhow::Result<Self> {
        let listen_port = config.network_listener_port;
        let listener_ip = config.network_listener_ip;

        let gateways = config.get_gateways()?;
        let gateways_arc = Arc::new(gateways.clone());
        let key_pair = config.key_pair.clone();

        let max_connections = config
            .max_number_conn
            .unwrap_or(config.config.network_api.max_connections);

        // Bridge channel capacity: scaled from max_connections (512 for
        // regular peers, 1600 for 200-connection gateways, capped at 2048) to
        // absorb off-loop fan-out bursts without backpressure drops. On-loop
        // handlers dispatch directly to `self.connections` and bypass this
        // channel.
        let (tx_bridge_cmd, rx_bridge_cmd) =
            mpsc::channel(bridge_channel_capacity(max_connections));
        let bridge = P2pBridge::new(
            tx_bridge_cmd,
            op_manager,
            event_listener.clone(),
            gateways_arc,
        );

        // Initialize our peer identity before any connection attempts so join requests can
        // reference the correct address.
        // Note: For peers behind NAT, this initial address is a fallback - the correct
        // external address is learned via ObservedAddress and updated via ConnectionManager::apply_observed_address().
        // The ring location should be computed from the observed external address,
        // not from this initial fallback.
        let advertised_addr = {
            let advertised_ip = config
                .own_addr
                .map(|addr| addr.ip())
                .or(config.config.network_api.public_address)
                .unwrap_or_else(|| {
                    if listener_ip.is_unspecified() {
                        IpAddr::V4(Ipv4Addr::LOCALHOST)
                    } else {
                        listener_ip
                    }
                });
            let advertised_port = config
                .own_addr
                .map(|addr| addr.port())
                .or(config.config.network_api.public_port)
                .unwrap_or(listen_port);
            SocketAddr::new(advertised_ip, advertised_port)
        };
        bridge
            .op_manager
            .ring
            .connection_manager
            .try_set_own_addr(advertised_addr);
        #[cfg(not(feature = "simulation_tests"))]
        let broadcast_spacing = bridge.op_manager.broadcast_spacing.clone();
        #[cfg(not(feature = "simulation_tests"))]
        let broadcast_budget = bridge.op_manager.broadcast_budget.clone();

        // Uptime is measured from here — the last step of node construction,
        // immediately before the event loop starts serving. Reading `now()` once
        // and storing the instant (rather than re-deriving a start time later)
        // keeps `uptime_seconds` monotonic for the life of the process.
        //
        // Deliberately NOT `config.hosting_time_source_override`, even though
        // that is the node's injectable clock and `OpManager` sources the
        // interest manager from it. Simulations freeze and jump that clock to
        // drive hosting TTL and eviction, so borrowing it here would make a sim
        // node report either a frozen 0 or a 24h uptime seconds after boot.
        // Uptime and hosting TTL are unrelated concerns; injectability lives at
        // the `uptime_seconds` helper boundary, which is where the unit tests
        // drive a mock clock.
        let uptime_clock: DynTimeSource = Arc::new(InstantTimeSrc::new());
        let started_at = uptime_clock.now();
        let quic_breaker_now = uptime_clock.system_time_now();
        // Once per node: the configured QUIC mode and where it came from,
        // `prefer` running as shadow, and a `quic-max-paths` that is ignored
        // or lowered (#5940).
        let quic_memory_limit = config.effective_quic_memory_limit_bytes();
        crate::transport::quic::upgrade::policy::log_startup_with_memory(
            &config.config.network_api,
            quic_memory_limit,
        );

        // The crash-loop breaker may keep QUIC off after a run with QUIC
        // enabled ended abnormally (#5940); inert outside the binary. It
        // gates this node's settings, simulation overrides included.
        let quic = crate::transport::quic::breaker::gate(
            config.quic_settings(),
            &config.config.data_dir(),
            config.config.network_api.quic_ignore_crash_breaker,
            config.config.shutdown_drain_secs,
            quic_breaker_now,
            crate::transport::quic::breaker::BreakerRole::from_is_gateway(config.is_gateway),
        )
        .await;
        // The endpoint state telemetry reports, when QUIC is already off here;
        // otherwise the bind records it.
        if let Some(state) = crate::transport::quic::upgrade::policy::endpoint_state_before_bind(
            &config.config.network_api,
            quic.settings.is_some(),
        ) {
            crate::transport::metrics::TRANSPORT_METRICS.set_quic_endpoint_state(state);
        }
        let quic_policy =
            crate::transport::quic::upgrade::policy::QuicPolicyConfig::new_with_memory(
                &config.config.network_api,
                quic.breaker,
                quic_memory_limit,
            );

        config
            .config
            .network_api
            .log_if_total_bandwidth_limit_is_zero();
        let connections = ConnectionMap::new(bridge.op_manager.ring.connection_manager.clone());
        let live_bw_op_manager = bridge.op_manager.clone();
        Ok(P2pConnManager {
            gateways,
            bridge,
            conn_bridge_rx: rx_bridge_cmd,
            event_listener: Box::new(event_listener),
            connections,
            addr_by_pub_key: identity::KeyIndex::default(),
            held_native: HashMap::new(),
            ghost_sweep: ghost_sweep::GhostSweep::default(),
            conn_event_tx: None,
            key_pair,
            listening_ip: listener_ip,
            listening_port: listen_port,
            is_gateway: config.is_gateway,
            uptime_clock,
            started_at,
            this_location: config.location,
            check_version: !config.config.network_api.ignore_protocol_version,
            ack_version_floor_override: config.ack_version_floor_override,
            advertised_version_override: config.advertised_version_override,
            task_registrar: task_monitor.late_registrar(),
            transport_has_quic: false,
            bandwidth_limit: config
                .config
                .network_api
                .transport_bandwidth_limit(config.is_gateway, config.config.ws_api.hosted_mode),
            global_bandwidth: config
                .config
                .network_api
                .global_bandwidth_manager(config.is_gateway, config.config.ws_api.hosted_mode)
                .inspect(|manager| {
                    // The transport builds a node-wide egress cap from the
                    // same total (`transport::egress_cap`); say so at startup,
                    // and warn when it is low for the allowed connections.
                    crate::transport::egress_cap::log_startup_cap(
                        manager.total_limit(),
                        config
                            .config
                            .network_api
                            .min_bandwidth_per_connection
                            .unwrap_or(
                                crate::transport::global_bandwidth::DEFAULT_MIN_PER_CONNECTION,
                            ),
                        // The limit the ring runs with, lowered for QUIC
                        // memory where it applies (`NodeConfig::new`).
                        config
                            .max_number_conn
                            .unwrap_or(config.config.network_api.max_connections),
                    );
                })
                .or_else(|| {
                    // Always construct a dormant manager (total_limit = 0) so
                    // connections are tracked and the local dashboard can enable
                    // an upload cap live without restarting (#6375).
                    Some(Arc::new(GlobalBandwidthManager::new(
                        0,
                        config.config.network_api.min_bandwidth_per_connection,
                    )))
                })
                .inspect(|manager| {
                    // Phase 1.6 shadow telemetry (#4074): expose the
                    // effective aggregate rate R to the demand aggregator.
                    // Observation only (reports None while total_limit == 0).
                    crate::transport::shadow_demand::register_global_bandwidth(manager);
                    let max_connections = config
                        .max_number_conn
                        .unwrap_or(config.config.network_api.max_connections);
                    let min_per_connection = config
                        .config
                        .network_api
                        .min_bandwidth_per_connection
                        .unwrap_or(crate::transport::global_bandwidth::DEFAULT_MIN_PER_CONNECTION);
                    let control =
                        Arc::new(crate::transport::live_bandwidth::LiveBandwidthControl::new(
                            Arc::clone(manager),
                            Some(config.config.config_file_dir().join("config.toml")),
                            max_connections,
                            min_per_connection,
                        ));
                    let ring_for_bw = Arc::clone(&live_bw_op_manager.ring);
                    control.attach_limit_listener(Arc::new(move |cap| {
                        ring_for_bw.update_live_bandwidth_limit(cap);
                    }));
                    live_bw_op_manager.set_live_bandwidth(control);
                    live_bw_op_manager
                        .broadcast_budget
                        .attach_global_bandwidth(Arc::clone(manager));
                }),
            ledbat_min_ssthresh: config.config.network_api.ledbat_min_ssthresh,
            congestion_config: config.config.network_api.build_congestion_config(),
            quic,
            quic_policy,
            blocked_addresses: config.blocked_addresses.clone(),
            broadcast_retries: HashMap::new(),
            broadcast_no_target_streak: Default::default(),
            #[cfg(not(feature = "simulation_tests"))]
            broadcast_queue: super::broadcast_queue::BroadcastQueue::with_spacing_and_budget(
                broadcast_spacing,
                broadcast_budget,
            )
            .with_max_queue_depth(
                super::broadcast_queue::max_queue_depth_for_connections(max_connections),
            ),
        })
    }

    /// Runs the event listener with `UdpTransportSocket` (production mode).
    ///
    /// This is a convenience wrapper around `run_event_listener_with_socket<UdpTransportSocket>`.
    /// Note: intentionally not instrumented here because `run_event_listener_with_socket`
    /// already attaches the `network_event_listener` span.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_event_listener(
        self,
        op_manager: Arc<OpManager>,
        client_wait_for_transaction: ContractHandlerChannel<WaitingResolution>,
        notification_channel: EventLoopNotificationsReceiver,
        node_controller: Receiver<NodeEvent>,
    ) -> anyhow::Result<Infallible> {
        self.run_event_listener_with_socket::<UdpTransportSocket>(
            op_manager,
            client_wait_for_transaction,
            notification_channel,
            node_controller,
        )
        .await
    }

    /// Runs the event listener with a configurable socket type.
    ///
    /// This is the generic version that allows using different socket implementations:
    /// - `UdpTransportSocket` for production
    /// - `InMemorySocket` for testing
    ///
    /// The socket type only affects connection establishment. Once connections are
    /// established, they are type-erased via `PeerConnectionApi` trait objects.
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(name = "network_event_listener", fields(peer = %self.bridge.op_manager.ring.connection_manager.pub_key), skip_all)]
    pub async fn run_event_listener_with_socket<S: Socket>(
        self,
        op_manager: Arc<OpManager>,
        client_wait_for_transaction: ContractHandlerChannel<WaitingResolution>,
        notification_channel: EventLoopNotificationsReceiver,
        node_controller: Receiver<NodeEvent>,
    ) -> anyhow::Result<Infallible> {
        // A peer in a QUIC crash loop with no UDP to fall back to waits here,
        // before its transport opens (#6151, `breaker::Verdict::Backoff`).
        // The update check is already running by now; a stop ends the wait.
        // Nothing waits unless the binary's breaker decided a backoff.
        if crate::transport::quic::breaker::wait_out_crash_loop_backoff(&op_manager.shutting_down)
            .await
        {
            // Stopped during the wait: do not bind the socket for a node
            // that is going away.
            return Err(EventLoopExitReason::GracefulShutdown.into());
        }
        let transport = open_udp_transport::<S>(
            self.key_pair.clone(),
            self.listening_ip,
            self.listening_port,
            self.is_gateway,
            UdpTransportConfig {
                bandwidth_limit: self.bandwidth_limit,
                global_bandwidth: self.global_bandwidth.clone(),
                ledbat_min_ssthresh: self.ledbat_min_ssthresh,
                congestion_config: Some(self.congestion_config.clone()),
                ack_version_floor_override: self.ack_version_floor_override,
                legacy_responder_override: None,
                quic: self.quic.settings.clone(),
                link_quality: Some(op_manager.ring.link_quality.clone()),
                quic_policy: Some(self.quic_policy),
                advertised_version_override: self.advertised_version_override,
                task_registrar: Some(self.task_registrar.clone()),
            },
        )
        .await?;
        if let (Some(control), Some(egress_cap)) =
            (op_manager.live_bandwidth(), transport.egress_cap.clone())
        {
            control.attach_egress_cap(egress_cap);
        }
        self.run_event_listener_with_transport(
            transport,
            op_manager,
            client_wait_for_transaction,
            notification_channel,
            node_controller,
        )
        .await
    }

    /// Runs the event loop over an open transport. Not generic over the socket
    /// type: the transport is reached only through [`TransportHandle`].
    async fn run_event_listener_with_transport(
        self,
        transport: TransportHandle,
        op_manager: Arc<OpManager>,
        client_wait_for_transaction: ContractHandlerChannel<WaitingResolution>,
        notification_channel: EventLoopNotificationsReceiver,
        node_controller: Receiver<NodeEvent>,
    ) -> anyhow::Result<Infallible> {
        // Destructure self to avoid partial move issues
        let P2pConnManager {
            gateways,
            bridge,
            conn_bridge_rx,
            event_listener,
            connections,
            addr_by_pub_key,
            held_native,
            ghost_sweep,
            conn_event_tx: _,
            key_pair,
            listening_ip,
            listening_port,
            is_gateway,
            uptime_clock,
            started_at,
            this_location,
            check_version,
            bandwidth_limit,
            global_bandwidth: _,
            ledbat_min_ssthresh,
            congestion_config,
            ack_version_floor_override,
            quic,
            quic_policy,
            advertised_version_override,
            task_registrar,
            transport_has_quic: _,
            blocked_addresses,
            broadcast_retries,
            broadcast_no_target_streak,
            #[cfg(not(feature = "simulation_tests"))]
            broadcast_queue,
        } = self;

        let TransportHandle {
            connector,
            acceptor,
            listener: mut listener_liveness,
            quic_endpoint: transport_has_quic,
            quic_availability,
            egress_cap: _,
        } = transport;
        bridge
            .op_manager
            .ring
            .connection_manager
            .native_connect()
            .set_endpoint(quic_availability, quic_policy.allows_native());

        tracing::info!(
            listening_port,
            listening_ip = %listening_ip,
            is_gateway,
            peer_key = %key_pair.public(),
            phase = "startup",
            "Network listener opened - ready to receive connections"
        );

        let mut state = EventListenerState::new();
        state.peer_backoff =
            PeerConnectionBackoff::with_optional_base(op_manager.connect_backoff_base);

        let (conn_event_tx, conn_event_rx) = mpsc::channel(1024);

        // For non-gateway peers, pass the peer_ready flag so it can be set after first handshake
        // For gateways, pass None (they're always ready)
        let peer_ready = if !is_gateway {
            Some(bridge.op_manager.peer_ready.clone())
        } else {
            None
        };

        // Hold a connector for as long as the event loop runs, as the event loop
        // held the outbound handler before the transport handle existed. The
        // UDP listener exits once every connector (every queue sender) is
        // gone, so without this a dead handshake driver would take the
        // listener down with it and restart the node, where before it only
        // closed the handshake stream.
        let _outbound_keepalive: Arc<dyn OutboundConnector> = Arc::clone(&connector);
        let (handshake_handler, handshake_cmd_sender) = HandshakeHandler::new(
            acceptor,
            connector,
            bridge.op_manager.ring.connection_manager.clone(),
            bridge.op_manager.ring.router.clone(),
            this_location,
            is_gateway,
            peer_ready,
            Arc::new(InstantTimeSrc::new()),
        );

        let select_stream = priority_select::ProductionPrioritySelectStream::new(
            notification_channel.notifications_receiver,
            notification_channel.op_execution_receiver,
            conn_bridge_rx,
            handshake_handler,
            node_controller,
            client_wait_for_transaction,
            ExecutorTransactionStream,
            conn_event_rx,
        );

        // Pin the stream on the stack
        tokio::pin!(select_stream);

        // Reconstruct a P2pConnManager-like structure for use in the loop
        // We can't use the original self because we moved conn_bridge_rx
        let mut ctx = P2pConnManager {
            gateways,
            bridge,
            conn_bridge_rx: tokio::sync::mpsc::channel(1).1, // Dummy, won't be used
            event_listener,
            connections,
            addr_by_pub_key,
            held_native,
            ghost_sweep,
            conn_event_tx: Some(conn_event_tx.clone()),
            key_pair,
            listening_ip,
            listening_port,
            is_gateway,
            // Carried across the destructure/rebuild, NOT re-read from the clock:
            // re-reading here would restart the uptime measurement at event-loop
            // entry and silently under-report it for the life of the process.
            uptime_clock,
            started_at,
            this_location,
            check_version,
            bandwidth_limit,
            global_bandwidth: None, // Already used to open the transport, not needed in ctx
            ledbat_min_ssthresh,
            congestion_config, // Already used to open the transport, kept for struct completeness
            // Already used by open_udp_transport in run_event_listener_with_socket;
            // kept for struct completeness, same as the two fields around it.
            ack_version_floor_override,
            // Used by open_udp_transport like the fields above.
            quic,
            quic_policy,
            advertised_version_override,
            task_registrar,
            transport_has_quic,
            blocked_addresses,
            broadcast_retries,
            broadcast_no_target_streak,
            #[cfg(not(feature = "simulation_tests"))]
            broadcast_queue: broadcast_queue.clone(),
        };

        // Start the broadcast queue worker (production only).
        // In simulation tests, broadcasts are sent inline for deterministic ordering.
        #[cfg(not(feature = "simulation_tests"))]
        {
            // The verify-soon check (#6143) does not force a resend to a pair
            // whose leg is still queued or sending here.
            let queue = broadcast_queue.clone();
            op_manager
                .verify_soon
                .set_pending_leg_probe(Box::new(move |key, peer| queue.has_pending_for(key, peer)));
        }
        #[cfg(not(feature = "simulation_tests"))]
        let _broadcast_worker_handles =
            broadcast_queue.start_worker(ctx.bridge.clone(), op_manager.clone());

        // Track whether we exit via graceful shutdown (Disconnect or ClosedChannel)
        // vs unexpected stream end
        let mut graceful_shutdown = false;

        // Event loop instrumentation
        let mut loop_iteration_count = 0u64;
        let mut slow_event_count = 0u64;
        let mut last_stats_log = Instant::now();
        // How often pending identity claims are retried while one may exist
        // (`P2pConnManager::retry_pending_claims`). The retry deadline is part
        // of the loop's timer wake-up, so it runs on a node with no events.
        const PENDING_CLAIM_RETRY_INTERVAL: Duration = Duration::from_secs(5);
        let mut pending_claim_retry = connection_lifecycle::PendingClaimRetry::new(
            Instant::now(),
            PENDING_CLAIM_RETRY_INTERVAL,
        );
        const STATS_LOG_INTERVAL: Duration = Duration::from_secs(30);
        let mut zombie_sweep_state = ZombieSweepState::new(Instant::now());
        let mut broadcast_coalescer = broadcast_coalescer::BroadcastCoalescer::new();
        let mut hosting_coalescer = hosting_coalescer::HostingBroadcastCoalescer::new();
        const SLOW_EVENT_THRESHOLD: Duration = Duration::from_millis(100);

        // Monitor both the event stream AND the UDP listen task.
        // If the listen task exits for any reason, the transport layer is dead
        // and we must propagate the error to trigger node shutdown.
        loop {
            let result = tokio::select! {
                biased;

                exit = &mut listener_liveness => {
                    // The UDP listener task has exited — this is fatal.
                    // Without the listener, no UDP packets are read from the socket,
                    // connections will time out, and the node becomes unresponsive.
                    return Err(listener_exit_error(&exit));
                },

                // Also wakes for a zombie sweep backlog deadline, pending-claim
                // retry, held-native, broadcast coalescer, and hosting coalescer
                // deadlines, so all run on a quiet node (see `zombie_sweep::next_wake`).
                wake = zombie_sweep::next_wake(
                    &mut select_stream,
                    zombie_sweep::earliest(
                        zombie_sweep_state.backlog_deadline(),
                        zombie_sweep::earliest(
                            pending_claim_retry
                                .deadline(ctx.addr_by_pub_key.may_have_pending_claims()),
                            zombie_sweep::earliest(
                                ctx.held_native_deadline(),
                                zombie_sweep::earliest(
                                    broadcast_coalescer.next_deadline(),
                                    hosting_coalescer.next_deadline(),
                                ),
                            ),
                        ),
                    ),
                ) => {
                    match wake {
                        zombie_sweep::LoopWake::Event(Some(result)) => Some(result),
                        zombie_sweep::LoopWake::Event(None) => break,
                        zombie_sweep::LoopWake::TimerDue => None,
                    }
                },
            };

            let event = if let Some(result) = result {
                loop_iteration_count += 1;

                let event_type = match &result {
                    priority_select::SelectResult::Notification(_) => "notification",
                    priority_select::SelectResult::OpExecution(_) => "op_execution",
                    priority_select::SelectResult::PeerConnection(_) => "peer_connection",
                    priority_select::SelectResult::ConnBridge(_) => "conn_bridge",
                    priority_select::SelectResult::Handshake(_) => "handshake",
                    priority_select::SelectResult::NodeController(_) => "node_controller",
                    priority_select::SelectResult::ClientTransaction(_) => "client_transaction",
                    priority_select::SelectResult::ExecutorTransaction(_) => "executor_transaction",
                };

                let process_start = Instant::now();

                // Process the result using the existing handler
                let event = ctx
                    .process_select_result(result, &mut state, &handshake_cmd_sender)
                    .await?;

                let elapsed = process_start.elapsed();
                if elapsed > SLOW_EVENT_THRESHOLD {
                    slow_event_count += 1;
                    tracing::warn!(
                        event_type,
                        elapsed_ms = elapsed.as_millis(),
                        "Slow event loop iteration"
                    );
                }
                event
            } else {
                // Woken only for a timer (a zombie sweep backlog slice or the
                // pending-claim retry); both run below.
                EventResult::Continue
            };

            if pending_claim_retry.take_due(Instant::now())
                && ctx.addr_by_pub_key.may_have_pending_claims()
                && ctx
                    .retry_pending_claims(&handshake_cmd_sender, &mut state)
                    .await
            {
                // Work left: run the next pass as soon as no event waits.
                pending_claim_retry.run_again_now(Instant::now());
            }

            // Flush at most one due coalesced broadcast per loop iteration so
            // inline simulation sends cannot saturate the cap-512 bridge
            // channel; drain hosting updates first (at most one batch per 200ms
            // window) so they cannot starve behind continuous state broadcasts.
            if let Some(hosting_msg) = hosting_coalescer.drain_due(Instant::now()) {
                ctx.handle_hosting_broadcast(hosting_msg).await;
            } else if let Some(pending) = broadcast_coalescer.drain_one_due(Instant::now()) {
                ctx.handle_broadcast_state_change(
                    &op_manager,
                    pending.key,
                    pending.new_state,
                    pending.is_retry,
                    pending.is_reemit,
                    Some(pending.origin),
                )
                .await;
            }

            // Periodic stats logging
            if last_stats_log.elapsed() > STATS_LOG_INTERVAL {
                let notifier = &op_manager.to_event_listener;
                let transport_connections = ctx.connections.len();
                let ring_connections = op_manager.ring.connection_manager.connection_count();
                tracing::info!(
                    iterations = loop_iteration_count,
                    slow_events = slow_event_count,
                    notification_channel_pending = notifier.notification_channel_pending(),
                    notification_channel_capacity = notifier.notifications_sender.capacity(),
                    active_connections = transport_connections,
                    ring_connections,
                    coalesced_broadcasts = broadcast_coalescer.coalesced_updates(),
                    coalescer_superseded_retries = broadcast_coalescer.superseded_retries(),
                    coalescer_cap_bypasses = broadcast_coalescer.cap_bypass_flushes(),
                    coalescer_last_flushed_evictions = broadcast_coalescer.last_flushed_evictions(),
                    coalesced_hosting_broadcasts = hosting_coalescer.coalesced_events(),
                    "Event loop stats"
                );
                if let Some(unexpected) = ring_transport_desync(
                    ctx.connections.keys().copied(),
                    ring_connections,
                    |addr| {
                        op_manager.ring.connection_manager.is_transient(addr)
                            || ctx.gateways.iter().any(|gw| gw.socket_addr() == Some(addr))
                    },
                ) {
                    tracing::error!(
                        transport_connections,
                        unexpected_transport_connections = unexpected,
                        ring_connections,
                        "RING_TRANSPORT_DESYNC: transport has connections but ring topology is empty - \
                         connections are not being promoted or are being immediately pruned"
                    );
                }

                #[cfg(all(unix, feature = "jemalloc-prof"))]
                {
                    use tikv_jemalloc_ctl::{epoch, stats};
                    epoch::advance().ok();
                    let allocated = stats::allocated::read().unwrap_or(0);
                    let resident = stats::resident::read().unwrap_or(0);
                    tracing::info!(
                        allocated_mb = allocated / (1024 * 1024),
                        resident_mb = resident / (1024 * 1024),
                        "jemalloc memory stats"
                    );
                }

                loop_iteration_count = 0;
                slow_event_count = 0;
                last_stats_log = Instant::now();

                // Zombie transport cleanup (see `zombie_sweep`). A slice drops at
                // most MAX_ZOMBIE_CLEANUP_PER_CYCLE transports. Both this tick and
                // the backlog check below use `ZombieSweepState::slice_due`, so no
                // slice starts within the required spacing of the previous one.
                if zombie_sweep_state.slice_due(Instant::now(), true) {
                    ctx.sweep_zombie_transports(
                        &handshake_cmd_sender,
                        &mut zombie_sweep_state,
                        &mut state,
                        true,
                    )
                    .await;
                }
                zombie_sweep_state.report(Instant::now());

                // Ring entries with no transport (see `ghost_sweep`, #6666).
                // Inline on this task, which owns the dial state it reads.
                // Timed at the tick, not after the zombie sweep's awaits, so
                // two sweeps are a full tick apart.
                ctx.sweep_ghost_ring_entries(&mut state, last_stats_log)
                    .await;

                // Periodic cleanup (every 60s): reap closed pending_op_results
                // senders, idle reply_sources, orphaned client waiters, and
                // expired broadcast_retries to prevent unbounded growth.
                const PENDING_OP_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
                if state.last_pending_op_cleanup.elapsed() > PENDING_OP_CLEANUP_INTERVAL {
                    let cleanup_now = Instant::now();
                    let before = state.pending_op_results.len();
                    state
                        .pending_op_results
                        .retain(|_tx, sender| !sender.is_closed());
                    dispatch::sweep_reply_sources(&mut state, cleanup_now);
                    dispatch::sweep_client_waiters(&mut state, cleanup_now);
                    ctx.sweep_expired_broadcast_retries(cleanup_now);
                    let removed = before - state.pending_op_results.len();
                    if removed > 0 {
                        for _ in 0..removed {
                            crate::config::GlobalTestMetrics::record_pending_op_remove();
                        }
                        crate::config::GlobalTestMetrics::record_pending_op_size(
                            state.pending_op_results.len() as u64,
                        );
                        tracing::info!(
                            removed,
                            remaining = state.pending_op_results.len(),
                            "Cleaned up closed pending_op_results senders"
                        );
                    }
                    state.last_pending_op_cleanup = cleanup_now;
                }
            } else if zombie_sweep_state.slice_due(Instant::now(), false) {
                ctx.sweep_zombie_transports(
                    &handshake_cmd_sender,
                    &mut zombie_sweep_state,
                    &mut state,
                    false,
                )
                .await;
            }

            // Native connections kept beside a UDP entry that waited too long
            // for a frame (`HeldNative`); a no-op when none is held.
            ctx.expire_held_native(Instant::now());

            // How long this event holds the loop, for tests: nothing else the
            // node receives is handled until it ends.
            #[cfg(any(test, feature = "testing"))]
            let _event_timer = EventLoopTimer(tokio::time::Instant::now());
            match event {
                EventResult::Continue => continue,
                EventResult::Event(event) => {
                    match *event {
                        ConnEvent::InboundMessage(inbound) => {
                            let remote = inbound.remote_addr;
                            let msg = inbound.msg;
                            tracing::debug!(
                                tx = %msg.id(),
                                msg_type = %msg,
                                peer_addr = ?remote,
                                direction = "inbound",
                                phase = "receive",
                                "Received inbound message from peer"
                            );
                            // NOTE: Do NOT fill in the joiner's address here!
                            // The connect::handle_request() function handles address discovery
                            // and emits ObservedAddress to inform the joiner of their external
                            // address. If we fill it in here, handle_request() won't know that
                            // WE discovered the address and won't send ObservedAddress.
                            // The source_addr is passed to handle_inbound_message and propagates
                            // to the connect operation via source_addr parameter.
                            // Pass the source address through to operations for routing.
                            // This replaces the old rewrite_sender_addr hack - instead of mutating
                            // message contents, we pass the observed transport address separately.
                            ctx.handle_inbound_message(msg, remote, &op_manager, &mut state)
                                .await?;
                        }
                        ConnEvent::OutboundMessage(NetMessage::V1(NetMessageV1::Aborted(tx))) => {
                            // TODO: handle aborted transaction as internal message
                            tracing::warn!(tx = %tx, phase = "abort", "Transaction aborted");
                        }
                        ConnEvent::OutboundMessage(msg) => {
                            // With hop-by-hop routing, messages should go through OutboundMessageWithTarget.
                            // This path should not be reached - if we get here, it means a message was sent
                            // without proper target extraction from operation state.
                            tracing::error!(
                                tx = %msg.id(),
                                msg_type = %msg,
                                phase = "send",
                                "Outbound message missing target - bug in routing logic, processing locally as fallback"
                            );
                            // Process locally as a fallback
                            ctx.handle_inbound_message(msg, None, &op_manager, &mut state)
                                .await?;
                        }
                        ConnEvent::OutboundMessageWithTarget { target_addr, msg } => {
                            // Test seam: every outbound message (bridge sends and
                            // op-driver sends alike) passes here. Identity in
                            // release builds.
                            let msg = ctx.apply_outbound_rewrite(target_addr, msg);
                            // A reply to a waiting transaction is passed on
                            // only from a peer a request for it was sent to.
                            dispatch::record_request_target(
                                &mut state,
                                &msg,
                                target_addr,
                                Instant::now(),
                            );
                            // This variant uses an explicit target address from P2pBridge::send(),
                            // which is critical for NAT scenarios where the address in the message
                            // differs from the actual transport address we should send to.
                            tracing::debug!(
                                tx = %msg.id(),
                                msg_type = %msg,
                                peer_addr = %target_addr,
                                direction = "outbound",
                                phase = "send",
                                "Sending outbound message to peer"
                            );

                            // Trace outbound events (UnsubscribeSent, etc.) for telemetry.
                            // Without this, messages routed via handle_notification_msg are
                            // invisible to the event aggregator.
                            ctx.bridge
                                .log_register
                                .register_events(NetEventLog::from_outbound_msg(
                                    &msg,
                                    &ctx.bridge.op_manager.ring,
                                    Some(target_addr),
                                ))
                                .await;

                            // Look up the connection using the explicit target address
                            let peer_connection = ctx.connections.get(&target_addr);

                            match peer_connection {
                                Some(peer_connection) => {
                                    // Any outbound message sent over a connection claims it
                                    // away from version-probe-only ownership (#6703).
                                    state.claim_probe_only_link(target_addr);
                                    // Short timeout avoids head-of-line blocking: if
                                    // the channel doesn't drain within 500ms the peer
                                    // is congested/dead, so we drop the message and
                                    // let the op timeout + retry. 500ms gives transient
                                    // bursts and slow CI runners time to clear while
                                    // preventing the event loop from stalling on dead
                                    // peers (which would block indefinitely).
                                    const SEND_TIMEOUT: std::time::Duration =
                                        std::time::Duration::from_millis(500);
                                    let msg_type = match &msg {
                                        NetMessage::V1(v1) => match v1 {
                                            NetMessageV1::Connect(_) => "Connect",
                                            NetMessageV1::Put(_) => "Put",
                                            NetMessageV1::Get(_) => "Get",
                                            NetMessageV1::Subscribe(_) => "Subscribe",
                                            NetMessageV1::Update(_) => "Update",
                                            NetMessageV1::Aborted(_) => "Aborted",
                                            NetMessageV1::NeighborHosting { .. } => {
                                                "NeighborHosting"
                                            }
                                            NetMessageV1::InterestSync { .. } => "InterestSync",
                                            NetMessageV1::ReadyState { .. } => "ReadyState",
                                            NetMessageV1::SubscribeHint(_) => "SubscribeHint",
                                        },
                                    };
                                    match tokio::time::timeout(
                                        SEND_TIMEOUT,
                                        peer_connection.sender.send(Left(msg.clone())),
                                    )
                                    .await
                                    {
                                        Ok(Ok(())) => {
                                            tracing::trace!(
                                                tx = %msg.id(),
                                                peer_addr = %target_addr,
                                                phase = "send",
                                                "Message sent to peer connection"
                                            );
                                        }
                                        Ok(Err(_closed)) => {
                                            tracing::error!(
                                                tx = %msg.id(),
                                                peer_addr = %target_addr,
                                                msg_type,
                                                phase = "error",
                                                "Peer connection channel closed"
                                            );
                                        }
                                        Err(_timeout) => {
                                            tracing::warn!(
                                                tx = %msg.id(),
                                                peer_addr = %target_addr,
                                                msg_type,
                                                phase = "backpressure",
                                                "Outbound channel full after {SEND_TIMEOUT:?}, \
                                                 dropping message to avoid event loop stall"
                                            );
                                        }
                                    }
                                }
                                None => {
                                    // No existing connection - need to establish one first.
                                    // This happens for initial Connect requests to a gateway.
                                    let tx = *msg.id();
                                    let Some(target_peer) = ctx
                                        .resolve_unconnected_outbound_target(tx, target_addr, &msg)
                                    else {
                                        if is_outbound_request_awaiting_reply(&msg) {
                                            orphan_transaction(
                                                &mut state,
                                                &ctx.bridge.op_manager.ring.live_tx_tracker,
                                                tx,
                                                target_addr,
                                            );
                                        }
                                        continue;
                                    };

                                    tracing::debug!(
                                        tx = %tx,
                                        peer_addr = %target_addr,
                                        peer = %target_peer,
                                        active_connections = ctx.connections.len(),
                                        phase = "connect",
                                        "No existing connection - establishing connection before sending message"
                                    );

                                    // Queue the message for sending after connection is established
                                    let (callback, mut result) = mpsc::channel(10);
                                    let msg_clone = msg.clone();
                                    let bridge_sender = ctx.bridge.ev_listener_tx.clone();
                                    let gateways = ctx.gateways.clone();

                                    // Mark configured gateway connections and our own outbound
                                    // ConnectMsg::Request dials (including cached-peer fast
                                    // reconnects) as transient to prevent premature ring
                                    // promotion before the peer actually accepts via ConnectResponse.
                                    let is_configured_gw = gateways
                                        .iter()
                                        .any(|gw| gw.socket_addr() == Some(target_addr));
                                    let is_own_connect_request = unsent_message_notice(
                                        &msg,
                                        tx,
                                        target_addr,
                                        &ctx.bridge.op_manager.ring.connection_manager.pub_key,
                                    )
                                    .is_some();
                                    let is_gw = is_configured_gw || is_own_connect_request;

                                    // Non-blocking enqueue to avoid self-deadlocking the
                                    // event loop (#4145). ev_listener_tx is drained by THIS
                                    // task's own select loop, so a `.send().await` here that
                                    // back-pressures would stall the very loop that drains it
                                    // — a true self-deadlock cycle. Under the SubscribeHint
                                    // placement migration's load this is the ConnectPeer arm
                                    // the nudge drives, so a full channel is the load signal
                                    // we must shed cleanly rather than wedge on.
                                    //
                                    // On Full/Closed we drop THIS outbound attempt: the
                                    // message is not sent, the op driver's retry loop / op
                                    // TTL re-routes it (same recovery as the congested-peer
                                    // 500ms-timeout drop above). We must NOT spawn the
                                    // resend-waiter in that case — its `callback` would never
                                    // be registered with any connect op, so dropping the
                                    // callback here closes `result` and the waiter would
                                    // observe `Ok(None)` immediately rather than hang the
                                    // full 20s timeout on a connection that was never
                                    // requested.
                                    if let Err(err) = ctx.bridge.ev_listener_tx.try_send(
                                        P2pBridgeEvent::NodeAction(NodeEvent::ConnectPeer {
                                            peer: target_peer.clone(),
                                            tx,
                                            callback,
                                            is_gw,
                                            origin: unconnected_dial_origin(is_configured_gw),
                                            transport: crate::operations::connect::native::DialTransport::Udp,
                                        }),
                                    ) {
                                        // `err` owns the ConnectPeer event (and thus the
                                        // callback Sender); dropping it here is what
                                        // short-circuits the would-be waiter.
                                        let reason = match err {
                                            mpsc::error::TrySendError::Full(_) => "full",
                                            mpsc::error::TrySendError::Closed(_) => "closed",
                                        };
                                        tracing::warn!(
                                            tx = %tx,
                                            peer_addr = %target_addr,
                                            reason,
                                            phase = "backpressure",
                                            "Event-loop bridge channel {reason} while dispatching \
                                             ConnectPeer; dropping outbound message (op will retry). \
                                             Sustained occurrences indicate fan-out / migration load \
                                             overwhelming the event loop."
                                        );
                                        // A joiner's CONNECT request has no op
                                        // retry: end its driver now, as the
                                        // resend waiter does, rather than leave
                                        // it holding a bootstrap round for its
                                        // TTL (#5858). Handled inline: this IS
                                        // the event loop, and the channel that
                                        // would carry the notice is the full one.
                                        if unsent_message_notice(
                                            &msg,
                                            tx,
                                            target_addr,
                                            &ctx.bridge.op_manager.ring.connection_manager.pub_key,
                                        )
                                        .is_some()
                                        {
                                            orphan_transaction(
                                                &mut state,
                                                &ctx.bridge.op_manager.ring.live_tx_tracker,
                                                tx,
                                                target_addr,
                                            );
                                        }
                                        continue;
                                    }

                                    tracing::debug!(
                                        tx = %tx,
                                        peer_addr = %target_addr,
                                        phase = "connect",
                                        "Dispatched ConnectPeer event - waiting for connection establishment"
                                    );

                                    // Spawn a task to wait for connection and then send the message
                                    let target_peer_for_resend = target_peer.clone();
                                    let unsent_notice = unsent_message_notice(
                                        &msg_clone,
                                        tx,
                                        target_addr,
                                        &ctx.bridge.op_manager.ring.connection_manager.pub_key,
                                    );
                                    GlobalExecutor::spawn(async move {
                                        let resent = match timeout(
                                            Duration::from_secs(20),
                                            result.recv(),
                                        )
                                        .await
                                        {
                                            Ok(Some(Ok((connected_addr, _)))) => {
                                                tracing::debug!(
                                                    tx = %tx,
                                                    peer_addr = %connected_addr,
                                                    phase = "connect",
                                                    "Connection established - rescheduling message send"
                                                );
                                                // Construct PeerKeyLocation with the connected address
                                                // and the original public key
                                                let connected_peer = PeerKeyLocation::new(
                                                    target_peer_for_resend.pub_key().clone(),
                                                    connected_addr,
                                                );
                                                // Re-send via P2pBridge which will route correctly
                                                if let Err(e) = bridge_sender
                                                    .send(P2pBridgeEvent::Message(
                                                        connected_peer,
                                                        Box::new(msg_clone),
                                                    ))
                                                    .await
                                                {
                                                    tracing::error!(
                                                        tx = %tx,
                                                        peer_addr = %connected_addr,
                                                        error = %e,
                                                        phase = "error",
                                                        "Failed to reschedule message after connection established"
                                                    );
                                                }
                                                true
                                            }
                                            Ok(Some(Err(e))) => {
                                                tracing::debug!(
                                                    tx = %tx,
                                                    peer_addr = %target_addr,
                                                    error = ?e,
                                                    phase = "error",
                                                    "Connection attempt failed"
                                                );
                                                false
                                            }
                                            Ok(None) => {
                                                tracing::error!(
                                                    tx = %tx,
                                                    peer_addr = %target_addr,
                                                    phase = "error",
                                                    "Response channel closed before connection result received"
                                                );
                                                false
                                            }
                                            Err(_) => {
                                                tracing::error!(
                                                    tx = %tx,
                                                    peer_addr = %target_addr,
                                                    phase = "timeout",
                                                    "Timeout waiting for connection establishment"
                                                );
                                                false
                                            }
                                        };
                                        // A CONNECT request that never went out
                                        // has nothing in flight: end its driver
                                        // now, as for a peer pruned mid-flight,
                                        // instead of leaving it to wait out its
                                        // TTL (#5858). Other ops keep their own
                                        // retry handling.
                                        // This is the only notice, and a lost one
                                        // holds the join's pending slot and
                                        // bootstrap-round guard until the TTL, so
                                        // wait out a transient backlog rather than
                                        // drop it. Bounded (channel-safety rule
                                        // #6): this is the spawned resend waiter,
                                        // not the event loop.
                                        const UNSENT_NOTICE_SEND_TIMEOUT: Duration =
                                            Duration::from_secs(5);
                                        if let (false, Some(notice)) = (resent, unsent_notice) {
                                            if let Err(e) = bridge_sender
                                                .send_timeout(
                                                    P2pBridgeEvent::NodeAction(notice),
                                                    UNSENT_NOTICE_SEND_TIMEOUT,
                                                )
                                                .await
                                            {
                                                let reason = match e {
                                                    mpsc::error::SendTimeoutError::Timeout(_) => {
                                                        "timeout"
                                                    }
                                                    mpsc::error::SendTimeoutError::Closed(_) => {
                                                        "closed"
                                                    }
                                                };
                                                tracing::warn!(
                                                    tx = %tx,
                                                    peer_addr = %target_addr,
                                                    reason,
                                                    "Unsent CONNECT notice not delivered; \
                                                     the driver waits out its TTL"
                                                );
                                            }
                                        }
                                    });
                                }
                            }
                        }
                        #[cfg(test)]
                        ConnEvent::Barrier(_) => {}
                        ConnEvent::SetPeerIdentity(key) => {
                            // Sent only to a connection's task, never to the
                            // event loop.
                            tracing::warn!(
                                pub_key = %key,
                                "SetPeerIdentity reached the event loop; ignoring it"
                            );
                        }
                        ConnEvent::NativeFirstFrame { .. } => {}
                        ConnEvent::TransportClosed {
                            remote_addr,
                            error,
                            connection_id,
                            reason: _,
                        } => {
                            tracing::debug!(
                                peer_addr = %remote_addr,
                                error = ?error,
                                connection_id,
                                phase = "disconnect",
                                "Transport connection closed"
                            );
                        }
                        ConnEvent::StreamSend {
                            target_addr,
                            stream_id,
                            data,
                            metadata,
                            completion_tx,
                            progress,
                            stream_kind,
                        } => {
                            // Test seam: the header copy in the first fragment
                            // names the same key as the header message.
                            let metadata =
                                crate::operations::reply_key_fault_injection::outbound_embedded(
                                    &ctx.bridge.op_manager,
                                    target_addr,
                                    metadata,
                                );
                            // The event loop must never block indefinitely on a single
                            // congested peer. Reserve a slot with the same 500 ms
                            // ceiling as OutboundMessageWithTarget; if the peer's
                            // channel cannot drain within that window we drop the
                            // stream fragment and fire `completion_tx` so the
                            // broadcast queue releases its semaphore permit
                            // immediately instead of holding it for up to
                            // `STREAM_PERMIT_HOLD` (120 s) of the stream
                            // completion wait. Issue #4145. Using `reserve()` (rather than
                            // `timeout(send())`) lets us keep ownership of
                            // `completion_tx` when the timeout fires, so we can
                            // signal it manually on the drop path.
                            const SEND_TIMEOUT: std::time::Duration =
                                std::time::Duration::from_millis(500);
                            if let Some(peer_connection) = ctx.connections.get(&target_addr) {
                                state.claim_probe_only_link(target_addr);
                                match tokio::time::timeout(
                                    SEND_TIMEOUT,
                                    peer_connection.sender.reserve(),
                                )
                                .await
                                {
                                    Ok(Ok(permit)) => {
                                        permit.send(Right(ConnEvent::StreamSend {
                                            target_addr,
                                            stream_id,
                                            data,
                                            metadata,
                                            completion_tx,
                                            progress,
                                            stream_kind,
                                        }));
                                    }
                                    Ok(Err(_closed)) => {
                                        tracing::error!(
                                            stream_id = %stream_id,
                                            peer_addr = %target_addr,
                                            phase = "error",
                                            "Peer connection channel closed; \
                                             cannot route stream fragment"
                                        );
                                        if let Some(tx) = completion_tx {
                                            let _ignored = tx.send(StreamSendOutcome::Dropped);
                                        }
                                    }
                                    Err(_timeout) => {
                                        tracing::warn!(
                                            stream_id = %stream_id,
                                            peer_addr = %target_addr,
                                            timeout_ms = SEND_TIMEOUT.as_millis() as u64,
                                            phase = "backpressure",
                                            "Peer congested; dropping stream fragment \
                                             to keep event loop responsive"
                                        );
                                        if let Some(tx) = completion_tx {
                                            let _ignored = tx.send(StreamSendOutcome::Dropped);
                                        }
                                    }
                                }
                            } else {
                                tracing::warn!(
                                    stream_id = %stream_id,
                                    peer_addr = %target_addr,
                                    phase = "error",
                                    "No connection found for stream send target"
                                );
                                // Signal completion so the broadcast queue permit
                                // is released immediately. No connection means the
                                // fragment was dropped, not delivered (#4235).
                                if let Some(tx) = completion_tx {
                                    let _ignored = tx.send(StreamSendOutcome::Dropped);
                                }
                            }
                        }
                        ConnEvent::PipeStream {
                            target_addr,
                            outbound_stream_id,
                            inbound_handle,
                            metadata,
                            progress,
                            stream_kind,
                        } => {
                            // Test seam, as for StreamSend.
                            let metadata =
                                crate::operations::reply_key_fault_injection::outbound_embedded(
                                    &ctx.bridge.op_manager,
                                    target_addr,
                                    metadata,
                                );
                            // Same 500 ms reserve ceiling as StreamSend /
                            // OutboundMessageWithTarget. If the peer is congested
                            // we drop the pipe rather than stall the loop; the
                            // associated stream-level error path will eventually
                            // surface a timeout to the originating op. Issue #4145.
                            const SEND_TIMEOUT: std::time::Duration =
                                std::time::Duration::from_millis(500);
                            if let Some(peer_connection) = ctx.connections.get(&target_addr) {
                                state.claim_probe_only_link(target_addr);
                                match tokio::time::timeout(
                                    SEND_TIMEOUT,
                                    peer_connection.sender.reserve(),
                                )
                                .await
                                {
                                    Ok(Ok(permit)) => {
                                        permit.send(Right(ConnEvent::PipeStream {
                                            target_addr,
                                            outbound_stream_id,
                                            inbound_handle,
                                            metadata,
                                            progress,
                                            stream_kind,
                                        }));
                                    }
                                    Ok(Err(_closed)) => {
                                        tracing::error!(
                                            stream_id = %outbound_stream_id,
                                            peer_addr = %target_addr,
                                            phase = "error",
                                            "Peer connection channel closed; cannot pipe stream"
                                        );
                                    }
                                    Err(_timeout) => {
                                        tracing::warn!(
                                            stream_id = %outbound_stream_id,
                                            peer_addr = %target_addr,
                                            timeout_ms = SEND_TIMEOUT.as_millis() as u64,
                                            phase = "backpressure",
                                            "Peer congested; dropping stream pipe \
                                             to keep event loop responsive"
                                        );
                                    }
                                }
                            } else {
                                tracing::warn!(
                                    stream_id = %outbound_stream_id,
                                    peer_addr = %target_addr,
                                    phase = "error",
                                    "No connection found for pipe stream target"
                                );
                            }
                        }
                        ConnEvent::ClosedChannel(reason) => {
                            match reason {
                                ChannelCloseReason::Bridge
                                | ChannelCloseReason::Controller
                                | ChannelCloseReason::Notification
                                | ChannelCloseReason::OpExecution => {
                                    // All ClosedChannel events are critical - the transport is unable to establish
                                    // more connections, rendering this peer useless. Perform cleanup and shutdown.
                                    let is_gateway = ctx.bridge.op_manager.ring.is_gateway();
                                    let active_conns = ctx.connections.len();
                                    // Write to stderr directly to ensure this survives process exit
                                    // (tracing output may be buffered and lost during shutdown)
                                    crate::stderr_line!(
                                        "CRITICAL: Channel closed reason={reason:?} is_gateway={is_gateway} active_connections={active_conns} - shutting down"
                                    );
                                    tracing::error!(
                                        reason = ?reason,
                                        is_gateway,
                                        active_connections = active_conns,
                                        phase = "shutdown",
                                        "Critical channel closed - performing cleanup and shutting down"
                                    );

                                    // Clean up all active connections
                                    let peers_to_cleanup: Vec<_> = ctx
                                        .connections
                                        .iter()
                                        .map(|(addr, entry)| (*addr, entry.pub_key().cloned()))
                                        .collect();
                                    for (peer_addr, pub_key_opt) in peers_to_cleanup {
                                        tracing::debug!(
                                            peer_addr = %peer_addr,
                                            phase = "cleanup",
                                            "Cleaning up connection due to channel closure"
                                        );

                                        // Clean up ring state
                                        let prune_result = ctx
                                            .bridge
                                            .op_manager
                                            .ring
                                            .prune_connection(
                                                ctx.teardown_peer_id(
                                                    peer_addr,
                                                    pub_key_opt.as_ref(),
                                                ),
                                                crate::tracing::DisconnectReason::Explicit(
                                                    "shutdown".into(),
                                                ),
                                            )
                                            .await;

                                        // Note: In the simplified architecture (2026-01), subscriptions are lease-based
                                        // and don't require explicit pruning notifications. Just handle orphaned transactions.

                                        // Handle orphaned transactions immediately (retry via alternate routes).
                                        ctx.bridge
                                            .handle_orphaned_transactions(
                                                prune_result.orphaned_transactions,
                                                peer_addr,
                                            )
                                            .await;

                                        if prune_result.became_unready {
                                            ctx.handle_broadcast_ready_state(false).await;
                                        }

                                        // Per-peer state goes only when no
                                        // connection bound to the key is left in
                                        // the ring, decided as on every other
                                        // disconnect path.
                                        if let Some(ref pub_key) = pub_key_opt {
                                            ctx.unbind_identity(peer_addr, pub_key);
                                            ctx.forget_peer_state_unless_in_ring(
                                                pub_key, peer_addr,
                                            );
                                        }

                                        // Remove from connection map
                                        tracing::trace!(
                                            peer_addr = %peer_addr,
                                            conn_map_size = ctx.connections.len(),
                                            reason = "channel_closed",
                                            "Removing connection from tracking map"
                                        );
                                        ctx.remove_connection(peer_addr);

                                        // Notify handshake handler to clean up.
                                        // Non-blocking (#4145): runs on the event-loop task,
                                        // so a `.send().await` that back-pressures on the
                                        // handshake command channel (cap 128) would stall the
                                        // loop. Drop on full — the DropConnection is redundant
                                        // cleanup: the connection has already been removed from
                                        // ctx.connections / addr_by_pub_key and pruned from the
                                        // ring above. The only residue is the handshake driver's
                                        // InboundMatcher entry (if any) for the address, which
                                        // the driver sweeps once it outlives
                                        // EXPECTED_INBOUND_WINDOW and whose key it does not
                                        // honour after that.
                                        if !handshake_cmd_sender.try_send(
                                            HandshakeCommand::DropConnection { addr: peer_addr },
                                        ) {
                                            tracing::warn!(
                                                peer_addr = %peer_addr,
                                                phase = "cleanup",
                                                "Handshake command channel full/closed during \
                                                 cleanup; skipping redundant drop notification"
                                            );
                                        }
                                    }

                                    // Clean up reservations for in-progress connections
                                    // These are connections that started handshake but haven't completed yet
                                    // Notifying the callbacks will trigger the calling code to clean up reservations
                                    tracing::debug!(
                                        awaiting_count = state.awaiting_connection.len(),
                                        phase = "cleanup",
                                        "Cleaning up in-progress connection reservations"
                                    );

                                    for (addr, callbacks) in state.awaiting_connection.drain() {
                                        tracing::debug!(
                                            peer_addr = %addr,
                                            callbacks = callbacks.len(),
                                            phase = "cleanup",
                                            "Notifying awaiting connection of shutdown"
                                        );
                                        // Best effort notification during shutdown - receiver may already be dropped
                                        for mut callback in callbacks {
                                            #[allow(clippy::let_underscore_must_use)]
                                            let _ = callback.send_result(Err(None)).await;
                                        }
                                    }

                                    // Clean up pending operation result callbacks
                                    // Drop all waiting senders so callers see channel closure
                                    let pending_count = state.pending_op_results.len();
                                    if pending_count > 0 {
                                        tracing::debug!(
                                            pending_count,
                                            phase = "cleanup",
                                            "Draining pending_op_results"
                                        );
                                        for _ in 0..pending_count {
                                            crate::config::GlobalTestMetrics::record_pending_op_remove();
                                        }
                                        state.pending_op_results.clear();
                                        state.reply_sources.clear();
                                    }

                                    tracing::info!(
                                        phase = "shutdown",
                                        "Cleanup complete - exiting event loop"
                                    );
                                    graceful_shutdown = true;
                                    break;
                                }
                            }
                        }
                        ConnEvent::NodeAction(action) => match action {
                            NodeEvent::DropConnection(peer_addr, reason) => {
                                if !ctx
                                    .drop_connection_by_addr(
                                        peer_addr,
                                        &handshake_cmd_sender,
                                        reason,
                                        &mut state,
                                    )
                                    .await
                                {
                                    tracing::debug!(
                                        peer_addr = %peer_addr,
                                        phase = "disconnect",
                                        "Drop connection requested for unknown address - ignoring"
                                    );
                                }
                            }
                            NodeEvent::DropStaleGatewayLink { addr, done } => {
                                // Checked here, not only by the sender: the
                                // gateway may have become a ring connection
                                // while this event was queued (#5858). Check
                                // per-connection promotion so a pre-existing
                                // ghost at `addr` does not spare an unpromoted
                                // stale gateway link (#6686).
                                if ctx.is_in_ring_for_this_conn(addr) {
                                    tracing::debug!(
                                        peer_addr = %addr,
                                        "Stale gateway link is now a ring connection - keeping it"
                                    );
                                } else if !ctx
                                    .drop_connection_by_addr(
                                        addr,
                                        &handshake_cmd_sender,
                                        crate::tracing::DisconnectReason::Explicit(
                                            "stale_gateway_link".into(),
                                        ),
                                        &mut state,
                                    )
                                    .await
                                {
                                    tracing::debug!(
                                        peer_addr = %addr,
                                        "Stale gateway link already gone - ignoring"
                                    );
                                }
                                // The sender waits on this with a timeout.
                                if done.try_send(()).is_err() {
                                    tracing::debug!(
                                        peer_addr = %addr,
                                        "Stale gateway link handled after its sender stopped waiting"
                                    );
                                }
                            }
                            NodeEvent::ProbeGatewayVersion {
                                gateway,
                                tx,
                                callback,
                            } => {
                                ctx.probe_gateway_version(
                                    gateway,
                                    tx,
                                    Box::new(callback),
                                    &handshake_cmd_sender,
                                    &mut state,
                                )
                                .await?;
                            }
                            NodeEvent::DropProbeGatewayLink { addr, done } => {
                                ctx.drop_probe_gateway_link(
                                    addr,
                                    &mut state,
                                    &handshake_cmd_sender,
                                )
                                .await;
                                // The sender waits on this with a timeout.
                                if done.try_send(()).is_err() {
                                    tracing::debug!(
                                        peer_addr = %addr,
                                        "Probe gateway link handled after its sender stopped waiting"
                                    );
                                }
                            }
                            NodeEvent::DropAllConnections => {
                                state.clear_probe_only_links();
                                let all_addrs: Vec<SocketAddr> =
                                    ctx.connections.keys().copied().collect();
                                tracing::warn!(
                                    count = all_addrs.len(),
                                    "DropAllConnections: closing all connections (suspend/resume recovery)"
                                );
                                // Use drop_connection_by_addr (blocking, 1s timeout) here
                                // rather than drop_zombie_connection because these may be
                                // healthy connections that need proper close notification.
                                // The deadlock risk is low: DropAllConnections fires only
                                // during suspend/resume recovery (rare), and during resume
                                // there are few inbound connections to fill the events channel.
                                for peer_addr in all_addrs {
                                    ctx.drop_connection_by_addr(
                                        peer_addr,
                                        &handshake_cmd_sender,
                                        crate::tracing::DisconnectReason::Explicit(
                                            "suspend_resume".into(),
                                        ),
                                        &mut state,
                                    )
                                    .await;
                                }
                            }
                            NodeEvent::ConnectPeer {
                                peer,
                                tx,
                                callback,
                                is_gw: transient,
                                origin,
                                transport,
                            } => {
                                tracing::debug!(
                                    tx = %tx,
                                    peer = %peer,
                                    peer_addr = ?peer.socket_addr(),
                                    transient,
                                    phase = "connect",
                                    "Received connect peer request"
                                );
                                ctx.handle_connect_peer(
                                    peer,
                                    Box::new(callback),
                                    tx,
                                    &handshake_cmd_sender,
                                    &mut state,
                                    transient,
                                    origin,
                                    transport,
                                )
                                .await?;
                            }
                            NodeEvent::ExpectPeerConnection { addr, peer_key } => {
                                P2pConnManager::handle_expect_peer_connection(
                                    addr,
                                    peer_key,
                                    &handshake_cmd_sender,
                                );
                            }
                            NodeEvent::QueryConnections { callback } => {
                                // Reconstruct PeerKeyLocations from stored connections
                                let total_connections = ctx.connections.len();
                                let connections: Vec<PeerKeyLocation> = ctx
                                    .connections
                                    .iter()
                                    .filter_map(|(addr, entry)| {
                                        // Only include connections where we know the public key
                                        entry.pub_key().map(|pub_key| {
                                            PeerKeyLocation::new(pub_key.clone(), *addr)
                                        })
                                    })
                                    .collect();
                                let with_pub_key = connections.len();
                                tracing::debug!(
                                    total_connections,
                                    with_pub_key,
                                    phase = "query",
                                    "Returning query connections result"
                                );
                                match timeout(
                                    Duration::from_secs(1),
                                    callback.send(QueryResult::Connections(connections)),
                                )
                                .await
                                {
                                    Ok(Ok(())) => {}
                                    Ok(Err(send_error)) => {
                                        tracing::error!(
                                            error = %send_error,
                                            phase = "error",
                                            "Failed to send connections query result"
                                        );
                                    }
                                    Err(elapsed) => {
                                        tracing::error!(
                                            error = ?elapsed,
                                            phase = "timeout",
                                            "Timeout sending connections query result"
                                        );
                                    }
                                }
                            }
                            NodeEvent::QuerySubscriptions { callback } => {
                                // Get network subscriptions from OpManager
                                let network_subs = op_manager.get_network_subscriptions();
                                // Convert PeerKeyLocations to SocketAddrs for NetworkDebugInfo
                                let network_subs: Vec<(
                                    freenet_stdlib::prelude::ContractKey,
                                    Vec<SocketAddr>,
                                )> = network_subs
                                    .into_iter()
                                    .map(|(key, peers)| {
                                        let addrs = peers
                                            .into_iter()
                                            .filter_map(|p| p.socket_addr())
                                            .collect();
                                        (key, addrs)
                                    })
                                    .collect();

                                // Get application subscriptions from the contract handler.
                                // #4549: bounded + non-fatal (see
                                // `query_app_subscriptions_bounded`) — a saturated handler
                                // must never stall or kill the network event listener.
                                let app_subscriptions =
                                    query_app_subscriptions_bounded(&op_manager.ch_outbound).await;

                                // Log network subscription details for debugging
                                for (contract_key, peers) in &network_subs {
                                    if !peers.is_empty() {
                                        tracing::trace!(
                                            contract = %contract_key,
                                            subscriber_count = peers.len(),
                                            phase = "query",
                                            "Network subscription found"
                                        );
                                    }
                                }

                                // Reconstruct PeerKeyLocations from stored connections
                                let connections: Vec<PeerKeyLocation> = ctx
                                    .connections
                                    .iter()
                                    .filter_map(|(addr, entry)| {
                                        // Only include connections where we know the public key
                                        entry.pub_key().map(|pub_key| {
                                            PeerKeyLocation::new(pub_key.clone(), *addr)
                                        })
                                    })
                                    .collect();
                                let debug_info = crate::message::NetworkDebugInfo {
                                    application_subscriptions: app_subscriptions,
                                    network_subscriptions: network_subs,
                                    connected_peers: connections,
                                };

                                match timeout(
                                    Duration::from_secs(1),
                                    callback.send(QueryResult::NetworkDebug(debug_info)),
                                )
                                .await
                                {
                                    Ok(Ok(())) => {}
                                    Ok(Err(send_error)) => {
                                        tracing::error!(
                                            error = %send_error,
                                            phase = "error",
                                            "Failed to send subscriptions query result"
                                        );
                                    }
                                    Err(elapsed) => {
                                        tracing::error!(
                                            error = ?elapsed,
                                            phase = "timeout",
                                            "Timeout sending subscriptions query result"
                                        );
                                    }
                                }
                            }
                            NodeEvent::QueryNodeDiagnostics { config, callback } => {
                                use freenet_stdlib::client_api::{
                                    NetworkInfo, NodeDiagnosticsResponse, NodeInfo, SystemMetrics,
                                };
                                use std::collections::HashMap;

                                let mut response = NodeDiagnosticsResponse {
                                    node_info: None,
                                    network_info: None,
                                    subscriptions: Vec::new(),
                                    contract_states: HashMap::new(),
                                    system_metrics: None,
                                    connected_peers_detailed: Vec::new(),
                                };

                                // Collect node information
                                if config.include_node_info {
                                    // Get stored location (set by ObservedAddress handler) and address
                                    // IMPORTANT: Use get_stored_location() rather than computing from
                                    // get_own_addr() because the address may be a fallback value for
                                    // peers behind NAT, while the stored location comes from the
                                    // externally observed address.
                                    let addr = op_manager.ring.connection_manager.get_own_addr();
                                    let location =
                                        op_manager.ring.connection_manager.get_stored_location();

                                    // Always include basic node info, but only include address/location if available
                                    response.node_info = Some(NodeInfo {
                                        peer_id: ctx.key_pair.public().to_string(),
                                        is_gateway: ctx.is_gateway,
                                        location: location.map(|loc| format!("{:.6}", loc.0)),
                                        listening_address: addr
                                            .map(|peer_addr| peer_addr.to_string()),
                                        uptime_seconds: uptime_seconds(
                                            &ctx.uptime_clock,
                                            ctx.started_at,
                                        ),
                                    });
                                }

                                // Collect network information
                                if config.include_network_info {
                                    let cm = &op_manager.ring.connection_manager;
                                    let connections_by_loc = cm.get_connections_by_location();
                                    let mut connected_peers = Vec::new();
                                    for conns in connections_by_loc.values() {
                                        for conn in conns {
                                            connected_peers.push((
                                                conn.location.pub_key().to_string(),
                                                conn.location
                                                    .socket_addr()
                                                    .expect("connection should have address")
                                                    .to_string(),
                                            ));
                                        }
                                    }
                                    connected_peers.sort_by(|a, b| a.0.cmp(&b.0));
                                    connected_peers.dedup_by(|a, b| a.0 == b.0);

                                    response.network_info = Some(NetworkInfo {
                                        active_connections: connected_peers.len(),
                                        connected_peers,
                                    });
                                }

                                // Collect subscription information
                                if config.include_subscriptions {
                                    // Get network subscriptions from OpManager
                                    let _network_subs = op_manager.get_network_subscriptions();

                                    // Get application subscriptions from the contract handler.
                                    // #4549: bounded + non-fatal (see
                                    // `query_app_subscriptions_bounded`). On any failure this
                                    // serves an empty list rather than stalling or killing the
                                    // network event listener.
                                    response.subscriptions =
                                        query_app_subscriptions_bounded(&op_manager.ch_outbound)
                                            .await
                                            .into_iter()
                                            .map(|sub| {
                                                freenet_stdlib::client_api::SubscriptionInfo {
                                                    contract_key: sub.instance_id,
                                                    client_id: sub.client_id.into(),
                                                }
                                            })
                                            .collect();
                                }

                                // Collect contract states.
                                // When contract_keys is empty, return ALL hosting contracts.
                                // When specific keys are provided, return only those the
                                // node has local presence for (see `collect_contract_states`
                                // for the #3945 presence-filter rationale).
                                // Note: subscriber_peer_ids is always empty because we use
                                // lease-based subscriptions rather than explicit subscriber tracking.
                                response.contract_states = collect_contract_states(
                                    op_manager.ring.as_ref(),
                                    &config.contract_keys,
                                );

                                // Collect topology-backed connection info (exclude transient transports).
                                let cm = &op_manager.ring.connection_manager;
                                let connections_by_loc = cm.get_connections_by_location();
                                let mut connected_peer_ids = Vec::new();
                                if config.include_detailed_peer_info {
                                    use freenet_stdlib::client_api::ConnectedPeerInfo;
                                    for conns in connections_by_loc.values() {
                                        for conn in conns {
                                            connected_peer_ids
                                                .push(conn.location.pub_key().to_string());
                                            response.connected_peers_detailed.push(
                                                ConnectedPeerInfo {
                                                    peer_id: conn.location.pub_key().to_string(),
                                                    address: conn
                                                        .location
                                                        .socket_addr()
                                                        .expect("connection should have address")
                                                        .to_string(),
                                                },
                                            );
                                        }
                                    }
                                } else {
                                    for conns in connections_by_loc.values() {
                                        connected_peer_ids.extend(
                                            conns.iter().map(|c| c.location.pub_key().to_string()),
                                        );
                                    }
                                }
                                connected_peer_ids.sort();
                                connected_peer_ids.dedup();

                                // Collect system metrics
                                if config.include_system_metrics {
                                    // Use the actual hosting cache count, not the subscriber count.
                                    // The hosting cache tracks contracts this node is actively hosting,
                                    // while subscribers tracks remote peers subscribed to updates.
                                    let hosting_contracts =
                                        op_manager.ring.hosting_contracts_count() as u32;
                                    // Log memory/operation metrics for debugging (#2928)
                                    let pending_ops = op_manager.pending_op_counts();
                                    let contract_waiters_count =
                                        op_manager.contract_waiters_count();
                                    let memory_rss_bytes =
                                        crate::node::resource_metrics::rss_bytes();
                                    tracing::info!(
                                        pending_connect = pending_ops[0],
                                        pending_put = pending_ops[1],
                                        pending_get = pending_ops[2],
                                        pending_subscribe = pending_ops[3],
                                        pending_update = pending_ops[4],
                                        contract_waiters = contract_waiters_count,
                                        memory_rss_bytes = ?memory_rss_bytes,
                                        "Node diagnostics: operation & memory metrics"
                                    );
                                    response.system_metrics = Some(SystemMetrics {
                                        active_connections: connected_peer_ids.len() as u32,
                                        hosting_contracts,
                                    });
                                }

                                match timeout(
                                    Duration::from_secs(2),
                                    callback.send(QueryResult::NodeDiagnostics(response)),
                                )
                                .await
                                {
                                    Ok(Ok(())) => {}
                                    Ok(Err(send_error)) => {
                                        tracing::error!(
                                            error = %send_error,
                                            phase = "error",
                                            "Failed to send node diagnostics query result"
                                        );
                                    }
                                    Err(elapsed) => {
                                        tracing::error!(
                                            error = ?elapsed,
                                            phase = "timeout",
                                            "Timeout sending node diagnostics query result"
                                        );
                                    }
                                }
                            }
                            NodeEvent::TransactionTimedOut(tx) => {
                                // Clean up client subscription to prevent memory leak
                                // Clients are not notified - transactions simply expire silently
                                if let Some((clients, _)) = state.tx_to_client.pop(&tx) {
                                    tracing::debug!(
                                        tx = %tx,
                                        client_count = clients.len(),
                                        phase = "timeout",
                                        "Cleaned up client subscriptions for timed out transaction"
                                    );
                                }
                                // Clean up executor callback sender to prevent unbounded
                                // HashMap growth (entries were inserted by handle_op_execution
                                // but never removed — see #2941)
                                if state.pending_op_results.remove(&tx).is_some() {
                                    crate::config::GlobalTestMetrics::record_pending_op_remove();
                                }
                            }
                            NodeEvent::TransactionCompleted(tx) => {
                                // Clean up client subscription after successful completion
                                state.tx_to_client.pop(&tx);
                                // Clean up executor callback sender
                                if state.pending_op_results.remove(&tx).is_some() {
                                    crate::config::GlobalTestMetrics::record_pending_op_remove();
                                }
                                // Clean up the `live_tx_tracker` entry registered
                                // by `handle_op_execution` for messages with an
                                // explicit target (#4154); otherwise per-attempt
                                // entries leak past op completion. Idempotent with
                                // the `op_manager.completed(client_tx)` that
                                // drivers call on terminal exit.
                                ctx.bridge
                                    .op_manager
                                    .ring
                                    .live_tx_tracker
                                    .remove_finished_transaction(tx);
                            }
                            NodeEvent::TransactionOrphaned { tx, peer } => {
                                orphan_transaction(
                                    &mut state,
                                    &ctx.bridge.op_manager.ring.live_tx_tracker,
                                    tx,
                                    peer,
                                );
                            }
                            NodeEvent::LocalSubscribeComplete {
                                tx,
                                key,
                                subscribed,
                                is_renewal,
                            } => {
                                // This event is only fired for STANDALONE subscriptions (no remote peers).
                                // Normal subscribe flow now goes through handle_op_result which sends
                                // results via result_router_tx directly.
                                tracing::debug!(
                                    tx = %tx,
                                    contract = %key,
                                    is_renewal,
                                    phase = "complete",
                                    "Standalone subscribe operation completed"
                                );

                                // If this is a child operation (e.g., Subscribe spawned by PUT),
                                // just mark it complete - parent operation handles client response.
                                // Uses the structural Transaction::is_sub_operation() check
                                // (parent field set at creation via new_child_of).
                                if tx.is_sub_operation() {
                                    tracing::debug!(
                                        tx = %tx,
                                        contract = %key,
                                        phase = "complete",
                                        "Completing standalone child subscribe operation"
                                    );
                                    op_manager.completed(tx);
                                    continue;
                                }

                                // Subscription renewals are node-internal operations with no
                                // client waiting for results. Skip client notification. See #2891.
                                if is_renewal {
                                    tracing::debug!(
                                        tx = %tx,
                                        contract = %key,
                                        phase = "complete",
                                        "Skipping client notification for standalone subscription renewal"
                                    );
                                    op_manager.completed(tx);
                                    continue;
                                }

                                // Standalone parent operation - send response to client
                                let response = Ok(HostResponse::ContractResponse(
                                    ContractResponse::SubscribeResponse { key, subscribed },
                                ));

                                // Use try_send to avoid blocking the event loop.
                                // If the result router channel is full, the client
                                // will see a timeout rather than deadlocking the node.
                                match op_manager.result_router_tx.try_send((tx, response)) {
                                    Ok(()) => {
                                        tracing::debug!(
                                            tx = %tx,
                                            phase = "response",
                                            "Sent standalone subscribe response to client"
                                        );
                                        if let Some((clients, _)) = state.tx_to_client.pop(&tx) {
                                            tracing::trace!(
                                                tx = %tx,
                                                client_count = clients.len(),
                                                "Removed waiting clients for completed transaction"
                                            );
                                        } else if let Some(clients) =
                                            state.client_waiting_transaction.pop(key.id())
                                        {
                                            tracing::trace!(
                                                tx = %tx,
                                                contract = %key,
                                                waiter_count = clients.len(),
                                                "Matched subscription waiters by contract"
                                            );
                                        } else {
                                            tracing::warn!(
                                                tx = %tx,
                                                phase = "complete",
                                                "Standalone subscribe complete but no waiting clients found"
                                            );
                                        }
                                    }
                                    Err(e) => {
                                        // Still reclaim waiter entries on channel send failure so
                                        // dropped notifications cannot leak entries until sweep.
                                        if state.tx_to_client.pop(&tx).is_none() {
                                            state.client_waiting_transaction.pop(key.id());
                                        }
                                        tracing::error!(
                                            tx = %tx,
                                            error = %e,
                                            phase = "error",
                                            "Failed to send standalone subscribe response to client \
                                             (result router channel full or closed)"
                                        );
                                    }
                                }
                            }
                            NodeEvent::BroadcastHostingUpdate { message } => {
                                let batch = hosting_coalescer.submit(message, Instant::now());
                                ctx.handle_hosting_broadcast_batch(batch).await;
                            }
                            NodeEvent::BroadcastChangeInterests { added, removed } => {
                                ctx.handle_broadcast_change_interests(added, removed).await;
                            }
                            NodeEvent::SendInterestMessage { target, message } => {
                                ctx.handle_send_interest_message(target, message).await;
                            }
                            NodeEvent::SendNetMessage { target, msg } => {
                                ctx.handle_send_net_message(target, *msg).await;
                            }
                            NodeEvent::Disconnect { cause } => {
                                tracing::info!(
                                    cause = ?cause,
                                    phase = "shutdown",
                                    "Disconnecting from network"
                                );
                                graceful_shutdown = true;
                                break;
                            }
                            NodeEvent::BroadcastStateChange {
                                key,
                                new_state,
                                is_retry,
                                is_reemit,
                            } => {
                                let is_banned =
                                    op_manager.ring.contract_ban_list.is_banned(key.id());
                                // Capture #5147 coverage ONCE at arrival so a buffered
                                // entry carries its own provenance and cannot steal a
                                // later in-flight update's coverage at flush time.
                                let origin = if is_banned {
                                    let _ = op_manager.broadcast_coverage.take(key.id());
                                    crate::ring::broadcast_coverage::BroadcastOrigin::local()
                                } else if is_retry || is_reemit {
                                    crate::ring::broadcast_coverage::BroadcastOrigin::local()
                                } else {
                                    op_manager.broadcast_coverage.take(key.id())
                                };
                                if let Some(pending) = broadcast_coalescer.submit(
                                    key,
                                    new_state,
                                    is_retry,
                                    is_reemit,
                                    is_banned,
                                    origin,
                                    Instant::now(),
                                ) {
                                    ctx.handle_broadcast_state_change(
                                        &op_manager,
                                        pending.key,
                                        pending.new_state,
                                        pending.is_retry,
                                        pending.is_reemit,
                                        Some(pending.origin),
                                    )
                                    .await;
                                }
                            }
                            NodeEvent::SyncStateToPeer {
                                key,
                                new_state,
                                target,
                            } => {
                                ctx.handle_sync_state_to_peer(&op_manager, key, new_state, target)
                                    .await;
                            }
                        },
                    }
                }
            }
        }
        if graceful_shutdown {
            // Return typed error for graceful shutdown - callers can use downcast_ref()
            // to identify this as a clean exit rather than an actual error
            Err(EventLoopExitReason::GracefulShutdown.into())
        } else {
            Err(EventLoopExitReason::UnexpectedStreamEnd.into())
        }
    }
}

trait ConnectResultSender: Send {
    fn send_result(
        &mut self,
        result: crate::message::ConnectResult,
    ) -> Pin<Box<dyn Future<Output = Result<(), ()>> + Send + '_>>;

    fn is_closed(&self) -> bool;
}

impl ConnectResultSender for mpsc::Sender<crate::message::ConnectResult> {
    fn send_result(
        &mut self,
        result: crate::message::ConnectResult,
    ) -> Pin<Box<dyn Future<Output = Result<(), ()>> + Send + '_>> {
        async move { self.send(result).await.map_err(|_| ()) }.boxed()
    }

    fn is_closed(&self) -> bool {
        mpsc::Sender::is_closed(self)
    }
}

/// End `tx`'s driver because the peer it waits on is gone (#4313) or its
/// request never left (#5858): deliver the cause THROUGH the waiter channel
/// before the sender drops, so the parked driver's recv() yields
/// PeerDisconnected before None (race-free, no side registry), then clean up
/// like TransactionCompleted. Shared by every orphaning site so they cannot
/// drift apart.
///
/// The waiter of a relayed GET stays registered: it has room for the replies of
/// two peers (`get::op_ctx_task::GET_RELAY_REPLY_SLOTS`), and the other one may
/// still answer. That driver removes it itself when its wait ends.
fn orphan_transaction(
    state: &mut EventListenerState,
    live_tx_tracker: &crate::ring::LiveTransactionTracker,
    tx: Transaction,
    peer: SocketAddr,
) {
    state.tx_to_client.pop(&tx);
    let two_peers_may_answer = tx.transaction_type() == TransactionType::Get
        && state
            .pending_op_results
            .get(&tx)
            .is_some_and(|waiter| waiter.max_capacity() > 1);
    let waiter = if two_peers_may_answer {
        state.pending_op_results.get(&tx).cloned()
    } else {
        let removed = state.pending_op_results.remove(&tx);
        if removed.is_some() {
            crate::config::GlobalTestMetrics::record_pending_op_remove();
        }
        removed
    };
    if let Some(sender) = waiter {
        // Best-effort: a full channel means a real reply is already queued, a
        // closed one means the driver already exited — both benign.
        #[allow(clippy::let_underscore_must_use)]
        let _ = sender.try_send(WaiterReply::PeerDisconnected { peer });
    }
    live_tx_tracker.remove_finished_transaction(tx);
}

/// Whether an outbound message is a request expecting a reply from its target
/// peer (as opposed to a fire-and-forget response, rejection, ack, or control
/// message). Only unresolvable outbound requests should complete or orphan the
/// transaction; failing to send a secondary-hop `ConnectMsg::Rejected` or
/// `SubscribeMsg::Response` must never kill a live driver sharing `tx` (#6512).
fn is_outbound_request_awaiting_reply(msg: &NetMessage) -> bool {
    use crate::operations::{
        connect::ConnectMsg, get::GetMsg, put::PutMsg, subscribe::SubscribeMsg,
    };
    let NetMessage::V1(v1) = msg;
    match v1 {
        NetMessageV1::Connect(c) => match c {
            ConnectMsg::Request { .. } => true,
            ConnectMsg::Response { .. }
            | ConnectMsg::ObservedAddress { .. }
            | ConnectMsg::Rejected { .. }
            | ConnectMsg::ConnectFailed { .. } => false,
        },
        NetMessageV1::Get(g) => match g {
            GetMsg::Request { .. } | GetMsg::FetchCode { .. } => true,
            GetMsg::Response { .. }
            | GetMsg::ResponseStreaming { .. }
            | GetMsg::ResponseStreamingAck { .. }
            | GetMsg::ForwardingAck { .. }
            | GetMsg::ResponseCodeHash { .. }
            | GetMsg::ResponseCodeHashStreaming { .. }
            | GetMsg::CodeResponse { .. }
            | GetMsg::CodeResponseStreaming { .. } => false,
        },
        NetMessageV1::Put(p) => match p {
            PutMsg::Request { .. }
            | PutMsg::RequestStreaming { .. }
            | PutMsg::ProbeRequest { .. }
            | PutMsg::RequestCodeHash { .. } => true,
            PutMsg::Response { .. }
            | PutMsg::ResponseStreaming { .. }
            | PutMsg::ForwardingAck { .. }
            | PutMsg::Error { .. }
            | PutMsg::ProbeResponse { .. }
            | PutMsg::ProbeReconcile { .. }
            | PutMsg::NeedCode { .. } => false,
        },
        NetMessageV1::Subscribe(s) => match s {
            SubscribeMsg::Request { .. } => true,
            SubscribeMsg::Response { .. }
            | SubscribeMsg::Unsubscribe { .. }
            | SubscribeMsg::ForwardingAck { .. } => false,
        },
        NetMessageV1::Update(_)
        | NetMessageV1::Aborted(_)
        | NetMessageV1::NeighborHosting { .. }
        | NetMessageV1::InterestSync { .. }
        | NetMessageV1::ReadyState { .. }
        | NetMessageV1::SubscribeHint(_) => false,
    }
}

/// The origin of the event loop's dial for a message to a peer it has no
/// transport to. The target is a configured gateway, a peer registered via
/// `register_target_peer` (such as a cached peer fast-reconnect), or a ring
/// peer whose transport was lost. The message may be from any op: a relayed
/// request, a reply, or our own CONNECT request routed through that peer (for
/// example by `acquire_new`).
fn unconnected_dial_origin(is_gw: bool) -> crate::transport::NatAttemptOrigin {
    if is_gw {
        crate::transport::NatAttemptOrigin::Gateway
    } else {
        crate::transport::NatAttemptOrigin::RingPeerNoTransport
    }
}

/// What to tell the event loop when `msg`, waiting for a connection to
/// `target_addr`, was dropped because the connection failed. Only this
/// node's own CONNECT request as a joiner (`own`) is reported (#5858): its
/// transaction has nothing in flight, so ending its driver at once (as for a
/// peer pruned mid-flight) frees the bootstrap round instead of holding it
/// for the transaction TTL. A relayed request and every other message keep
/// their ops' own retry handling.
fn unsent_message_notice(
    msg: &NetMessage,
    tx: Transaction,
    target_addr: SocketAddr,
    own: &TransportPublicKey,
) -> Option<NodeEvent> {
    let NetMessage::V1(NetMessageV1::Connect(crate::operations::connect::ConnectMsg::Request {
        payload,
        ..
    })) = msg
    else {
        return None;
    };
    (payload.joiner.pub_key() == own).then_some(NodeEvent::TransactionOrphaned {
        tx,
        peer: target_addr,
    })
}

/// Fail every callback awaiting a connection to `peer_addr` after a connect
/// attempt was abandoned (e.g. its `HandshakeCommand::Connect` enqueue was
/// dropped on a full/closed handshake command channel, #4145).
///
/// Extracted as a free function so its callback/state invariants are
/// unit-testable without standing up a full `P2pConnManager`:
///
/// 1. Every awaiting callback for `peer_addr` is resolved with `Err(None)` — never
///    left parked — so callers (including the SubscribeHint resend-waiter) fail
///    fast and the op can retry.
/// 2. `awaiting_connection` AND `awaiting_connection_txs` are both drained for
///    `peer_addr` (kept in lock-step; a stranded tx entry would mislead later
///    diagnostics).
/// 3. NO peer backoff is recorded: a full LOCAL channel is resource contention,
///    not a remote connection failure, so backing the peer off would wrongly
///    delay a legitimate retry. (This function simply never touches
///    `state.peer_backoff`; the test asserts it stays clear.)
///
/// The caller is responsible for the connection-manager side effect
/// (`prune_in_transit_connection`), which is the one piece that needs the live
/// ring — see the call site in `connect_peer`.
async fn fail_awaiting_connection(
    state: &mut EventListenerState,
    peer_addr: SocketAddr,
    tx: Transaction,
    transient: bool,
) {
    // (2) drain both maps in lock-step.
    let pending_txs = state.awaiting_connection_txs.remove(&peer_addr);
    state.probe_only_dials.remove(&peer_addr);
    state.awaiting_promote.remove(&peer_addr);

    // (1) fail every awaiting callback — never leave one parked.
    if let Some(callbacks) = state.awaiting_connection.remove(&peer_addr) {
        tracing::debug!(
            tx = %tx,
            remote = %peer_addr,
            callbacks = callbacks.len(),
            transient,
            "Cleaning up callbacks after connect command failure"
        );
        for mut cb in callbacks {
            cb.send_result(Err(None))
                .await
                .inspect_err(|send_err| {
                    tracing::debug!(
                        remote = %peer_addr,
                        ?send_err,
                        "Failed to deliver connect command failure to awaiting callback"
                    );
                })
                .ok();
        }
    }
    if let Some(pending_txs) = pending_txs {
        tracing::debug!(
            remote = %peer_addr,
            pending_txs = ?pending_txs,
            "Removed pending transactions after connect command failure"
        );
    }
    // (3) Deliberately NO state.peer_backoff.record_failure() here.
}

/// One requester of a UDP dial running beside a native dial
/// ([`EventListenerState::udp_beside_native`]): its transaction and callback.
type BesideUdpRequester = (Transaction, Box<dyn ConnectResultSender>);

/// A UDP dial running beside a native dial to the same address.
#[derive(Default)]
struct BesideUdpDial {
    requesters: Vec<BesideUdpRequester>,
    /// Whether one of `requesters` needs a ring connection (a ConnectPeer with
    /// `transient = false`). Kept apart from
    /// [`EventListenerState::awaiting_promote`], which the native dial's
    /// failure clears while this dial is still running.
    promote: bool,
}

/// Maximum distinct transactions or contracts tracked in client waiter maps.
const MAX_CLIENT_WAITER_ENTRIES: usize = 4096;

/// Maximum distinct clients tracked per contract in `client_waiting_transaction`.
const MAX_WAITING_CLIENTS_PER_CONTRACT: usize = 256;

struct EventListenerState {
    /// Maps transactions to the set of clients waiting for their results and
    /// the insertion timestamp. Cleaned up via `TransactionTimedOut`,
    /// `TransactionCompleted`, and periodic `sweep_client_waiters`.
    tx_to_client: lru::LruCache<Transaction, (HashSet<ClientId>, Instant)>,
    /// Per-contract subscription waiters keyed by `ContractInstanceId`, with
    /// per-client timestamps so hot contracts cannot accumulate stale ClientIds.
    client_waiting_transaction:
        lru::LruCache<freenet_stdlib::prelude::ContractInstanceId, HashMap<ClientId, Instant>>,
    awaiting_connection:
        crate::util::DecisionHashMap<SocketAddr, Vec<Box<dyn ConnectResultSender>>>,
    awaiting_connection_txs: HashMap<SocketAddr, Vec<Transaction>>,
    /// Addresses whose in-flight dial in `awaiting_connection` was started
    /// exclusively by `probe_gateway_version` and has not been joined by any
    /// other caller (#6703).
    probe_only_dials: HashSet<SocketAddr>,
    /// Addresses whose in-flight dial in `awaiting_connection` has a requester
    /// that needs a ring connection (`transient = false`), whether it started
    /// the dial or joined it, so the connection that answers the dial must be
    /// promoted into the ring, whichever transport or side it came from
    /// (#6703).
    awaiting_promote: HashSet<SocketAddr>,
    /// Connections (`addr -> connection_id`) opened exclusively by a gateway
    /// version probe and not claimed by any other caller (#6703).
    /// `drop_probe_gateway_link` only drops connections still recorded here.
    ///
    /// Bounded by the number of configured gateways (`O(|gateways|)`). Entries
    /// are cleaned by `drop_probe_gateway_link` (on teardown, ring/reservation
    /// claim, or stale `connection_id` mismatch), `TransportClosed`,
    /// `handle_connect_peer` reuse, outbound traffic (`claim_probe_only_link`),
    /// and `DropAllConnections` (`clear_probe_only_links`).
    probe_only_links: HashMap<SocketAddr, u64>,
    /// Addresses whose pending dial (`awaiting_connection`) is a QUIC-native
    /// one. Removed when that dial ends.
    native_pending: HashSet<SocketAddr>,
    /// The callbacks of a UDP dial running BESIDE a native dial to the same
    /// address. A UDP dial asked for while a native dial is pending is not
    /// merged into it (the native dial's failure is not its failure, and a
    /// UDP fallback must not fail with another CONNECT's native dial), and it
    /// is not held back until the native dial ends (its hole punch must
    /// overlap the peer's). It starts at once and its outcome, which carries
    /// its transport, answers only these callbacks. A later UDP dial to the
    /// address joins it. An entry ends with its dial's outcome, as an
    /// `awaiting_connection` entry does; its requesters may be answered
    /// earlier (the native dial connected first), leaving it empty until the
    /// outcome arrives. Requesters are this node's own CONNECT ops, never a
    /// remote peer's, so the bound is the dial's.
    udp_beside_native: HashMap<SocketAddr, BesideUdpDial>,
    /// Addresses whose UDP dial beside a still-pending native dial connected
    /// first. If the native dial then connects too, it is swapped in for the
    /// UDP connection (the survivor rule keeps native) and counted as
    /// `connect_native_both_dials_connected_udp_first`. Cleared when the
    /// native dial ends.
    beside_udp_connected: HashSet<SocketAddr>,
    pending_op_results: HashMap<Transaction, Sender<WaiterReply>>,
    /// For each transaction a driver is waiting on, the peers this node sent
    /// a request awaiting a reply to. See [`ReplySources`].
    reply_sources: HashMap<Transaction, ReplySources>,
    /// Last time pending_op_results was scanned for closed senders.
    last_pending_op_cleanup: Instant,
    /// Per-peer backoff tracking for failed connection attempts.
    /// Prevents rapid repeated connection attempts to the same peer.
    peer_backoff: PeerConnectionBackoff,
    /// Last time peer_backoff was cleaned up.
    last_backoff_cleanup: Instant,
}

/// The peers this node sent a request for a transaction to while a driver was
/// waiting on the transaction. A reply from a remote peer is passed to the
/// waiting driver only if it is one of them (`dispatch::waiter_for_message`).
///
/// Kept apart from the waiter so a retry that reuses the transaction for
/// another peer still accepts a late reply from an earlier one. An entry is
/// kept while a waiter for its transaction is registered, and for
/// [`REPLY_SOURCES_IDLE`] after the last request otherwise
/// (`dispatch::sweep_reply_sources`).
pub(super) struct ReplySources {
    peers: HashSet<SocketAddr>,
    last_sent: Instant,
}

/// How long a transaction's reply sources are kept once no driver is waiting
/// on it: longer than a driver takes to re-register between retries.
pub(super) const REPLY_SOURCES_IDLE: Duration = Duration::from_secs(120);

impl ReplySources {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            peers: HashSet::new(),
            last_sent: now,
        }
    }

    pub(super) fn record(&mut self, peer: SocketAddr, now: Instant) {
        self.peers.insert(peer);
        self.last_sent = now;
    }

    pub(super) fn contains(&self, peer: &SocketAddr) -> bool {
        self.peers.contains(peer)
    }

    pub(super) fn idle_since(&self) -> Instant {
        self.last_sent
    }
}

impl EventListenerState {
    /// Claim `addr` away from version-probe-only ownership when another caller
    /// sends outbound traffic over the connection (#6703).
    pub(super) fn claim_probe_only_link(&mut self, addr: SocketAddr) {
        self.probe_only_links.remove(&addr);
    }

    /// Clear all version-probe-only ownership entries when dropping every
    /// connection (`NodeEvent::DropAllConnections`, #6703).
    pub(super) fn clear_probe_only_links(&mut self) {
        self.probe_only_links.clear();
    }

    fn new() -> Self {
        Self {
            tx_to_client: lru::LruCache::sparse(
                std::num::NonZeroUsize::new(MAX_CLIENT_WAITER_ENTRIES)
                    .expect("MAX_CLIENT_WAITER_ENTRIES must be > 0"),
            ),
            client_waiting_transaction: lru::LruCache::sparse(
                std::num::NonZeroUsize::new(MAX_CLIENT_WAITER_ENTRIES)
                    .expect("MAX_CLIENT_WAITER_ENTRIES must be > 0"),
            ),
            awaiting_connection: Default::default(),
            pending_op_results: HashMap::new(),
            reply_sources: HashMap::new(),
            last_pending_op_cleanup: Instant::now(),
            awaiting_connection_txs: HashMap::new(),
            probe_only_dials: HashSet::new(),
            awaiting_promote: HashSet::new(),
            probe_only_links: HashMap::new(),
            native_pending: HashSet::new(),
            udp_beside_native: HashMap::new(),
            beside_udp_connected: HashSet::new(),
            peer_backoff: PeerConnectionBackoff::new(),
            last_backoff_cleanup: Instant::now(),
        }
    }
}

impl Drop for EventListenerState {
    fn drop(&mut self) {
        // Balance pending_op_results accounting on every event-loop exit path
        // (graceful Shutdown, simulation `handle.abort()`, Disconnect,
        // unexpected stream end). Memory is freed regardless; only the metric
        // backing #3100's regression guard `test_pending_op_results_bounded`
        // depends on this, so a missed remove looks like a phantom leak (#4057).
        //
        // No double-counting on graceful Shutdown: the explicit drain at the
        // ClosedChannel(ChannelCloseReason::Shutdown) branch above already
        // records `pending_count` removes and then `pending_op_results.drain()`
        // empties the map, so the loop below sees `len() == 0`.
        for _ in 0..self.pending_op_results.len() {
            crate::config::GlobalTestMetrics::record_pending_op_remove();
        }
    }
}

enum EventResult {
    Continue,
    Event(Box<ConnEvent>),
}

pub(super) enum ConnEvent {
    InboundMessage(IncomingMessage),
    OutboundMessage(NetMessage),
    /// Outbound message with explicit target address from P2pBridge::send().
    /// Used when the target address differs from what's in the message (NAT scenarios).
    /// The target_addr is the actual transport address to send to.
    OutboundMessageWithTarget {
        target_addr: SocketAddr,
        msg: NetMessage,
    },
    NodeAction(NodeEvent),
    ClosedChannel(ChannelCloseReason),
    /// A native connection's listener decoded its first message from the
    /// peer. Sent once per native connection, before that message.
    NativeFirstFrame {
        remote_addr: SocketAddr,
        connection_id: u64,
    },
    TransportClosed {
        remote_addr: SocketAddr,
        error: TransportError,
        /// ID of the connection entry that spawned the listener reporting this closure.
        /// Used to ignore stale events from replaced connections.
        connection_id: u64,
        /// Why the connection ended, for the `disconnect` telemetry event.
        reason: crate::tracing::DisconnectReason,
    },
    /// Send raw stream data to a peer via the transport's stream mechanism.
    /// Used by operations-level streaming to send large payloads as stream fragments.
    StreamSend {
        target_addr: SocketAddr,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        /// Optional completion signal for broadcast queue concurrency control,
        /// carrying a [`StreamSendOutcome`] (#4235).
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        /// Optional per-fragment progress handle for the streaming-PUT retry
        /// loop (#4001) and for a PUT relay's verdict on its next hop (#5446).
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        /// Operation subsystem tag for `outbound_message_mix` (#6171).
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    },
    /// Pipe an inbound stream to a peer, forwarding fragments as they arrive.
    /// Used for low-latency forwarding at intermediate nodes.
    PipeStream {
        target_addr: SocketAddr,
        outbound_stream_id: StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        /// Optional per-fragment progress handle, set by a PUT relay (#5446).
        progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        /// Operation subsystem tag for `outbound_message_mix` (#6171).
        stream_kind: super::outbound_message_mix::OutboundStreamKind,
    },
    /// To a connection's task: the connection was promoted into the ring
    /// under this key, the identity bound to it. The task hands it to the
    /// transport (`PeerConnectionApi::set_peer_identity`). Sent only by
    /// `P2pConnManager::tell_transport_peer_identity`.
    SetPeerIdentity(TransportPublicKey),
    /// To a connection's task, in tests: acknowledged once every event sent
    /// before it has been handled.
    #[cfg(test)]
    Barrier(tokio::sync::oneshot::Sender<()>),
}

impl std::fmt::Debug for ConnEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::util::bounded_debug::{BytesPreview, OptBytesPreview};
        match self {
            Self::InboundMessage(msg) => f.debug_tuple("InboundMessage").field(msg).finish(),
            Self::OutboundMessage(msg) => f.debug_tuple("OutboundMessage").field(msg).finish(),
            Self::OutboundMessageWithTarget { target_addr, msg } => f
                .debug_struct("OutboundMessageWithTarget")
                .field("target_addr", target_addr)
                .field("msg", msg)
                .finish(),
            Self::NodeAction(action) => f.debug_tuple("NodeAction").field(action).finish(),
            Self::ClosedChannel(reason) => f.debug_tuple("ClosedChannel").field(reason).finish(),
            Self::NativeFirstFrame {
                remote_addr,
                connection_id,
            } => f
                .debug_struct("NativeFirstFrame")
                .field("remote_addr", remote_addr)
                .field("connection_id", connection_id)
                .finish(),
            Self::TransportClosed {
                remote_addr,
                error,
                connection_id,
                reason,
            } => f
                .debug_struct("TransportClosed")
                .field("remote_addr", remote_addr)
                .field("error", error)
                .field("connection_id", connection_id)
                .field("reason", reason)
                .finish(),
            Self::StreamSend {
                target_addr,
                stream_id,
                data,
                metadata,
                completion_tx,
                progress,
                stream_kind,
            } => f
                .debug_struct("StreamSend")
                .field("target_addr", target_addr)
                .field("stream_id", stream_id)
                .field("data", &BytesPreview(data))
                .field("metadata", &OptBytesPreview(metadata.as_deref()))
                .field("has_completion_tx", &completion_tx.is_some())
                .field("has_progress", &progress.is_some())
                .field("stream_kind", stream_kind)
                .finish(),
            Self::PipeStream {
                target_addr,
                outbound_stream_id,
                inbound_handle,
                metadata,
                progress,
                stream_kind,
            } => f
                .debug_struct("PipeStream")
                .field("target_addr", target_addr)
                .field("outbound_stream_id", outbound_stream_id)
                .field("inbound_handle", inbound_handle)
                .field("metadata", &OptBytesPreview(metadata.as_deref()))
                .field("has_progress", &progress.is_some())
                .field("stream_kind", stream_kind)
                .finish(),
            Self::SetPeerIdentity(pk) => f.debug_tuple("SetPeerIdentity").field(pk).finish(),
            #[cfg(test)]
            Self::Barrier(_) => f.write_str("Barrier(..)"),
        }
    }
}

#[derive(Debug)]
pub(super) struct IncomingMessage {
    pub msg: NetMessage,
    pub remote_addr: Option<SocketAddr>,
}

impl IncomingMessage {
    fn with_remote(msg: NetMessage, remote_addr: SocketAddr) -> Self {
        Self {
            msg,
            remote_addr: Some(remote_addr),
        }
    }
}

impl From<NetMessage> for IncomingMessage {
    fn from(msg: NetMessage) -> Self {
        Self {
            msg,
            remote_addr: None,
        }
    }
}

#[derive(Debug)]
pub(super) enum ChannelCloseReason {
    /// Internal bridge channel closed - critical, must shutdown gracefully
    Bridge,
    /// Node controller channel closed - critical, must shutdown gracefully
    Controller,
    /// Notification channel closed - critical, must shutdown gracefully
    Notification,
    /// Op execution channel closed - critical, must shutdown gracefully
    OpExecution,
}

#[allow(dead_code)]
enum ProtocolStatus {
    Unconfirmed,
    Confirmed,
    Reported,
    Failed,
}

/// The contract an outbound message carries an inline UPDATE broadcast for,
/// if it does. Full-state broadcast streams are sent as `StreamSend` events
/// and observed by the broadcast queue instead.
fn inline_broadcast_contract(
    msg: &NetMessage,
) -> Option<freenet_stdlib::prelude::ContractInstanceId> {
    use crate::operations::update::UpdateMsg;
    match msg {
        NetMessage::V1(NetMessageV1::Update(
            UpdateMsg::BroadcastTo { key, .. }
            | UpdateMsg::BroadcastToV2 { key, .. }
            | UpdateMsg::BroadcastDeltaDigest { key, .. },
        )) => Some(*key.id()),
        NetMessage::V1(_) => None,
    }
}

/// Send one serialized UPDATE broadcast for `contract` and count how the
/// transport carried it (#6143). A stream's fate arrives later, on a task of
/// its own, so this connection's task never waits for it.
async fn send_observed_broadcast(
    conn: &mut Box<dyn PeerConnectionApi>,
    data: Vec<u8>,
    contract: freenet_stdlib::prelude::ContractInstanceId,
    propagation: &crate::operations::update::propagation_stats::PropagationSink,
) -> Result<(), TransportError> {
    use crate::operations::update::propagation_stats::PropagationEvent;
    use crate::transport::ObservedSend;

    let len = data.len() as u64;
    let peer = conn.remote_addr();
    let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
    let observed = match conn.send_bytes_observed(data, completion_tx).await {
        Ok(observed) => observed,
        Err(error) => {
            // The bridge already took this leg and counted its `Sent*`,
            // possibly in an earlier window (a queued message failing in
            // `drain_pending_before_shutdown`), so this is the transport's
            // refusal, not the bridge's `SendFailed`.
            propagation.record(&contract, PropagationEvent::WireSendFailed);
            return Err(error);
        }
    };
    match observed {
        ObservedSend::Short => propagation.record(&contract, PropagationEvent::WireShort),
        ObservedSend::Unobserved => propagation.record(&contract, PropagationEvent::WireUnobserved),
        ObservedSend::Stream => {
            propagation.record(&contract, PropagationEvent::WireStream);
            let propagation = propagation.clone();
            let wait = super::broadcast_queue::stream_completion_timeout(len);
            // Short-lived: ends when the stream reports, its sender is
            // dropped, or the wait runs out.
            let _waiter = crate::config::GlobalExecutor::spawn(async move {
                let outcome = match tokio::time::timeout(wait, completion_rx).await {
                    Ok(Ok(outcome)) => Some(outcome),
                    Ok(Err(_)) | Err(_) => None,
                };
                let ev = propagation.record_stream_fate(&contract, outcome);
                if ev != PropagationEvent::WireStreamDelivered {
                    // Debug, not WARN: under a bandwidth cap or a saturated
                    // uplink this fires per stream, which is the per-event
                    // volume #4252/#4272 removed, and the transport keeps its
                    // own per-stream egress abandons at debug for the same
                    // reason. The release-build signal is the per-contract
                    // `wire_stream_*` count in `update_propagation_summary`.
                    // This line adds the contract and peer for a debug-level
                    // investigation.
                    tracing::debug!(
                        contract = %contract,
                        peer = %peer,
                        outcome = ev.label(),
                        stream_bytes = len,
                        "UPDATE broadcast stream to peer failed before its last fragment \
                         left (#6143)"
                    );
                }
            });
        }
    }
    Ok(())
}

/// Send one message serialized by the caller, returning its length. A
/// serialization failure is reported exactly as a failed send. For an inline
/// UPDATE broadcast (`broadcast_contract`), the transport's carriage is
/// counted, and so is a serialization failure, as `WireSendFailed` (#6143):
/// the bridge already took that leg and counted its `Sent*`, so it ends
/// unsent here, below the bridge.
async fn send_serialized_message(
    conn: &mut Box<dyn PeerConnectionApi>,
    serialized: bincode::Result<Vec<u8>>,
    broadcast_contract: Option<freenet_stdlib::prelude::ContractInstanceId>,
    propagation: &crate::operations::update::propagation_stats::PropagationSink,
) -> Result<usize, TransportError> {
    use crate::operations::update::propagation_stats::PropagationEvent;

    let data = match serialized {
        Ok(data) => data,
        Err(error) => {
            if let Some(contract) = broadcast_contract {
                propagation.record(&contract, PropagationEvent::WireSendFailed);
            }
            return Err(serialization_failure(error));
        }
    };
    let serialized_len = data.len();
    match broadcast_contract {
        Some(contract) => send_observed_broadcast(conn, data, contract, propagation).await,
        None => conn.send_bytes(data).await,
    }
    .map(|()| serialized_len)
}

async fn handle_peer_channel_message(
    conn: &mut Box<dyn PeerConnectionApi>,
    msg: Either<NetMessage, ConnEvent>,
    outbound_mix: &Arc<crate::node::network_bridge::outbound_message_mix::OutboundMix>,
    propagation: &crate::operations::update::propagation_stats::PropagationSink,
    native_wire: NativeWire,
) -> Result<(), TransportError> {
    match msg {
        Left(msg) => {
            tracing::debug!(to=%conn.remote_addr() ,"Sending message to peer. Msg: {msg}");
            // Classify BEFORE the send moves `msg`. Classification only reads
            // enum discriminants (plus, for InterestSync `Summaries`, the
            // already-set emitter tag and entry count — #5052), so it costs
            // nothing on this hot path.
            let class =
                crate::node::network_bridge::outbound_message_mix::OutboundClass::classify(&msg);
            let broadcast_contract = inline_broadcast_contract(&msg);
            // The transport moves bytes; serializing the message is this
            // layer's job. This is the one encode of a message bound for a
            // peer, so it is the one that may emit the QUIC-native connect
            // variants, gated on the version this connection negotiated.
            let serialized = native_wire.encode(&msg, conn.remote_version());
            #[cfg(any(test, feature = "testing"))]
            if let Some(index) = serialized
                .as_ref()
                .ok()
                .and_then(|bytes| crate::operations::connect::connect_wire_index(bytes))
            {
                use crate::operations::connect::native_wire_trace::{NativeWireEvent, record_at};
                record_at(conn.remote_addr(), NativeWireEvent::Sent(index));
                // Only an at-floor sender's drop toward a peer it knows is
                // older: a pre-floor node never sends the variants anyway, and
                // an unknown version is a different case.
                if index <= 1
                    && !native_wire.pre_floor
                    && conn.remote_version().is_some()
                    && crate::operations::connect::carries_native_fields(&msg)
                {
                    record_at(conn.remote_addr(), NativeWireEvent::NativeFieldsDropped);
                }
            }
            let serialized = match serialized {
                Ok(bytes)
                    if crate::transport::wire_compression::version_supports_wire_zstd(
                        conn.remote_version(),
                    ) =>
                {
                    match crate::transport::wire_compression::maybe_compress_net_message_async(
                        bytes,
                    )
                    .await
                    {
                        Ok(wire) => Ok(wire),
                        Err(err) => {
                            if let Some(contract) = broadcast_contract {
                                propagation.record(
                                    &contract,
                                    crate::operations::update::propagation_stats::PropagationEvent::WireSendFailed,
                                );
                            }
                            return Err(TransportError::Other(anyhow::Error::from(err)));
                        }
                    }
                }
                other => other,
            };
            let sent =
                send_serialized_message(conn, serialized, broadcast_contract, propagation).await;
            match sent {
                Ok(serialized_len) => {
                    // #4956: attribute the bytes to the message kind that
                    // produced them. The length is the one just serialized,
                    // so nothing is serialized twice.
                    // Recorded only on a successful hand-off to the transport,
                    // matching the payload mix's real-delivery accounting rule
                    // so a failed send never inflates the census.
                    outbound_mix.record_sent(class, serialized_len);
                }
                Err(error) => {
                    tracing::error!(
                        to = %conn.remote_addr(),
                        error = %error,
                        "[CONN_LIFECYCLE] Failed to send message to peer"
                    );
                    return Err(error);
                }
            }
            tracing::debug!(
                to = %conn.remote_addr(),
                "[CONN_LIFECYCLE] Message enqueued on transport socket"
            );
        }
        Right(action) => {
            tracing::debug!(to=%conn.remote_addr(), "Received action from channel");
            match action {
                ConnEvent::NodeAction(NodeEvent::DropConnection(peer, _)) => {
                    tracing::info!(
                        to = %conn.remote_addr(),
                        peer = %peer,
                        "[CONN_LIFECYCLE] Closing connection per DropConnection action"
                    );
                    return Err(TransportError::ConnectionClosed(conn.remote_addr()));
                }
                ConnEvent::ClosedChannel(reason) => {
                    tracing::info!(
                        to = %conn.remote_addr(),
                        reason = ?reason,
                        "[CONN_LIFECYCLE] Closing connection due to ClosedChannel action"
                    );
                    return Err(TransportError::ConnectionClosed(conn.remote_addr()));
                }
                ConnEvent::StreamSend {
                    stream_id,
                    data,
                    metadata,
                    completion_tx,
                    progress,
                    stream_kind,
                    ..
                } => {
                    tracing::debug!(
                        to = %conn.remote_addr(),
                        stream_id = %stream_id,
                        data_len = data.len(),
                        has_metadata = metadata.is_some(),
                        "[CONN_LIFECYCLE] Sending operations stream data to peer"
                    );
                    let progress = progress
                        .map(|p| Arc::new(p) as Arc<dyn crate::transport::StreamProgressObserver>);
                    let mix = Arc::clone(outbound_mix);
                    let on_delivered: crate::transport::StreamDeliveryCallback =
                        Box::new(move |bytes| mix.record_stream_sent(stream_kind, bytes));
                    if let Err(error) = conn
                        .send_stream_data_with_delivery(
                            stream_id,
                            data,
                            metadata,
                            completion_tx,
                            progress,
                            Some(on_delivered),
                        )
                        .await
                    {
                        tracing::error!(
                            to = %conn.remote_addr(),
                            stream_id = %stream_id,
                            ?error,
                            "[CONN_LIFECYCLE] Failed to send stream data to peer"
                        );
                        return Err(error);
                    }
                }
                ConnEvent::PipeStream {
                    outbound_stream_id,
                    inbound_handle,
                    metadata,
                    progress,
                    stream_kind,
                    ..
                } => {
                    tracing::debug!(
                        to = %conn.remote_addr(),
                        stream_id = %outbound_stream_id,
                        total_bytes = inbound_handle.total_bytes(),
                        has_metadata = metadata.is_some(),
                        "[CONN_LIFECYCLE] Piping stream to peer"
                    );
                    let mix = Arc::clone(outbound_mix);
                    let on_delivered: crate::transport::StreamDeliveryCallback =
                        Box::new(move |bytes| mix.record_stream_sent(stream_kind, bytes));
                    let progress = progress
                        .map(|p| Arc::new(p) as Arc<dyn crate::transport::StreamProgressObserver>);
                    if let Err(error) = conn
                        .pipe_stream_data_with_delivery(
                            outbound_stream_id,
                            inbound_handle,
                            metadata,
                            progress,
                            Some(on_delivered),
                        )
                        .await
                    {
                        tracing::error!(
                            to = %conn.remote_addr(),
                            stream_id = %outbound_stream_id,
                            ?error,
                            "[CONN_LIFECYCLE] Failed to pipe stream to peer"
                        );
                        return Err(error);
                    }
                }
                ConnEvent::SetPeerIdentity(key) => {
                    tracing::debug!(
                        to = %conn.remote_addr(),
                        pub_key = %key,
                        "[CONN_LIFECYCLE] Giving the transport the promoted peer key"
                    );
                    conn.set_peer_identity(key);
                }
                #[cfg(test)]
                ConnEvent::Barrier(ack) => {
                    ack.send(()).ok();
                }
                other @ ConnEvent::InboundMessage(_)
                | other @ ConnEvent::OutboundMessage(_)
                | other @ ConnEvent::OutboundMessageWithTarget { .. }
                | other @ ConnEvent::NodeAction(_)
                | other @ ConnEvent::NativeFirstFrame { .. }
                | other @ ConnEvent::TransportClosed { .. } => {
                    unreachable!(
                        "Unexpected action from peer_connection_listener channel: {:?}",
                        other
                    );
                }
            }
        }
    }
    Ok(())
}

/// Reports the closure to the event loop, then ends the connection's
/// outbound queue. `dropped` is the number of commands the listener already
/// dropped after the close; the total is logged once, here.
async fn notify_transport_closed(
    sender: &Sender<ConnEvent>,
    rx: &mut PeerConnChannelRecv,
    remote_addr: SocketAddr,
    error: TransportError,
    connection_id: u64,
    reason: crate::tracing::DisconnectReason,
    mut dropped: usize,
) {
    let event = ConnEvent::TransportClosed {
        remote_addr,
        error,
        connection_id,
        reason,
    };
    // The connection is closing, so commands taken while this waits are
    // dropped (and counted) rather than sent.
    if !hand_over_conn_event(event, sender, rx, None, &mut dropped).await {
        tracing::debug!(
            remote = %remote_addr,
            "[CONN_LIFECYCLE] conn_events receiver dropped before handling closure event"
        );
    }
    report_dropped_commands(rx, remote_addr, dropped);
}

/// Closes the connection's outbound queue, counts the commands still in it,
/// and logs once how many outbound commands the listener dropped after it
/// stopped: `dropped` taken earlier, plus these. Closing first means nothing
/// new can be reserved after it (a permit reserved before can still send).
fn report_dropped_commands(rx: &mut PeerConnChannelRecv, remote_addr: SocketAddr, dropped: usize) {
    rx.close();
    let mut dropped = dropped;
    while rx.try_recv().is_ok() {
        dropped += 1;
    }
    #[cfg(test)]
    DROPPED_AFTER_CLOSE.with(|count| count.set(count.get() + dropped));
    if dropped > 0 {
        tracing::info!(
            to = %remote_addr,
            dropped,
            "[CONN_LIFECYCLE] Dropped outbound commands after the listener stopped"
        );
    }
}

#[cfg(test)]
thread_local! {
    /// Total that `report_dropped_commands` reported on this thread, for tests.
    static DROPPED_AFTER_CLOSE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The listener's means of sending the commands on its outbound queue, used
/// while it waits for room in `conn_events`.
struct OutboundSend<'a> {
    conn: &'a mut Box<dyn PeerConnectionApi>,
    remote_addr: SocketAddr,
    outbound_mix: &'a Arc<crate::node::network_bridge::outbound_message_mix::OutboundMix>,
    propagation: &'a crate::operations::update::propagation_stats::PropagationSink,
    native_wire: NativeWire,
    transient_send_failures: &'a mut u64,
    /// Set when a command fails with an error that closes the connection (a
    /// failed send, or a `DropConnection` / `ClosedChannel` command). The
    /// listener ends once the event it was holding has been handed over.
    closed_by: Option<TransportError>,
    /// Set when a command taken after `closed_by` also fails. Commands after
    /// the close get the same best-effort pass that
    /// `drain_pending_before_shutdown` gives them: each is attempted until
    /// one fails, and the rest are dropped.
    drain_stopped: bool,
}

/// What `OutboundSend::send` did with a command.
enum CommandFate {
    Attempted,
    Dropped,
}

impl OutboundSend<'_> {
    async fn send(&mut self, msg: Either<NetMessage, ConnEvent>) -> CommandFate {
        if self.drain_stopped {
            return CommandFate::Dropped;
        }
        let result = handle_peer_channel_message(
            self.conn,
            msg,
            self.outbound_mix,
            self.propagation,
            self.native_wire,
        )
        .await;
        let Err(error) = result else {
            return CommandFate::Attempted;
        };
        if self.closed_by.is_some() {
            tracing::debug!(
                to = %self.remote_addr,
                ?error,
                "[CONN_LIFECYCLE] Error sending after the connection closed (expected)"
            );
            self.drain_stopped = true;
        } else if error.closes_connection() {
            tracing::debug!(
                to = %self.remote_addr,
                error = %error,
                "[CONN_LIFECYCLE] Connection closed after channel command"
            );
            self.closed_by = Some(error);
        } else {
            warn_transient_send_failure(self.remote_addr, &error, self.transient_send_failures);
        }
        CommandFate::Attempted
    }
}

/// Hands `event` to the event loop through `conn_events`. Returns false if
/// the event loop's receiver is gone.
///
/// While `conn_events` is full the listener keeps taking commands off its
/// outbound queue `rx`: with `outbound` it sends them on the connection, in
/// queue order, until `OutboundSend::drain_stopped` is set (a send after the
/// close failed), after which it drops them; without `outbound` (the
/// connection is closing) it drops them. Each drop is added to `dropped`,
/// which the caller reports once when the connection's listener ends
/// (`report_dropped_commands`). The event loop waits up to 500 ms for
/// room in `rx` when it sends to this peer, so a listener that waited on
/// `conn_events` alone would leave the two tasks each waiting on the other's
/// queue.
///
/// Inbound order is kept because the listener reads nothing more from the
/// connection until `event` is handed over. Outbound order is kept because
/// commands are taken from `rx` one at a time and each is sent before the
/// next is taken.
///
/// While it waits the listener sends but does not poll `conn.recv()`, so the
/// transport's ACK and resend handling for this connection pauses for the
/// length of one wait.
///
/// Residual: a send of a taken command runs inside the wait, and until it
/// returns neither `reserve` nor `rx` is polled. A transport send that stalls
/// (congestion) therefore stalls the listener and, through the 500 ms
/// timeout, the event loop's sends to this peer for that long, as the
/// listener's main loop already does. That wait no longer depends on
/// `conn_events`.
async fn hand_over_conn_event(
    event: ConnEvent,
    conn_events: &Sender<ConnEvent>,
    rx: &mut PeerConnChannelRecv,
    mut outbound: Option<&mut OutboundSend<'_>>,
    dropped: &mut usize,
) -> bool {
    // Room now: hand the event over at once, as the old `send().await` did,
    // without building a `reserve` future. Neither path draws from an RNG
    // (the wait below uses a biased select), so this split is not what keeps
    // simulation runs reproducible; it keeps the common path as cheap as
    // before.
    let event = match conn_events.try_reserve() {
        Ok(permit) => {
            permit.send(event);
            return true;
        }
        Err(mpsc::error::TrySendError::Closed(())) => return false,
        Err(mpsc::error::TrySendError::Full(())) => event,
    };
    // One `reserve` future for the whole wait, so this listener keeps its
    // place among the tasks waiting for room in `conn_events`.
    let reserve = conn_events.reserve();
    tokio::pin!(reserve);
    let mut queue_open = true;
    loop {
        if !queue_open {
            // Nothing more can arrive on `rx`, so waiting here holds up no
            // sender.
            return match reserve.await {
                Ok(permit) => {
                    permit.send(event);
                    true
                }
                Err(_) => false,
            };
        }
        // Biased toward `reserve` so the event goes as soon as there is room.
        // The `rx` arm cannot starve it: `reserve` is polled first on every
        // pass, and its arm ends the wait. Cancellation: `reserve` is never
        // dropped while waiting (it is pinned outside the loop) and
        // `rx.recv()` is cancel-safe, so no command or permit is lost.
        tokio::select! {
            biased;
            permit = reserve.as_mut() => {
                return match permit {
                    Ok(permit) => {
                        permit.send(event);
                        true
                    }
                    Err(_) => false,
                };
            }
            msg = rx.recv() => match msg {
                // Residual (see the doc comment): this send runs with
                // `reserve` and `rx` unpolled until it returns.
                Some(msg) => match outbound.as_deref_mut() {
                    Some(out) => {
                        if let CommandFate::Dropped = out.send(msg).await {
                            *dropped += 1;
                        }
                    }
                    None => {
                        // Dropping a `StreamSend` drops its `completion_tx`,
                        // which the broadcast queue reads as not delivered
                        // and which releases its permit.
                        drop(msg);
                        *dropped += 1;
                    }
                },
                // The event loop dropped the queue's sender. The listener's
                // main loop sees the same and ends after this hand-over.
                None => queue_open = false,
            },
        }
    }
}

/// Drains and sends all pending outbound messages before shutting down.
///
/// This is critical for preventing message loss: when we detect an error condition
/// (transport error, channel closed, etc.), there may be messages that were queued
/// to the channel AFTER we started waiting in select! but BEFORE we detected the error.
/// Without this drain, those messages would be silently lost.
///
/// It rescues messages of one packet. A message sent as a stream only starts
/// here: the caller drops `conn` next, which aborts its streams.
async fn drain_pending_before_shutdown(
    rx: &mut PeerConnChannelRecv,
    conn: &mut Box<dyn PeerConnectionApi>,
    remote_addr: SocketAddr,
    outbound_mix: &Arc<crate::node::network_bridge::outbound_message_mix::OutboundMix>,
    propagation: &crate::operations::update::propagation_stats::PropagationSink,
    native_wire: NativeWire,
) -> usize {
    let mut drained = 0;
    while let Ok(msg) = rx.try_recv() {
        // Best-effort send - connection may already be degraded
        if let Err(e) =
            handle_peer_channel_message(conn, msg, outbound_mix, propagation, native_wire).await
        {
            tracing::debug!(
                to = %remote_addr,
                ?e,
                drained,
                "[CONN_LIFECYCLE] Error during shutdown drain (expected if connection closed)"
            );
            break;
        }
        drained += 1;
    }
    if drained > 0 {
        tracing::info!(
            to = %remote_addr,
            drained,
            "[CONN_LIFECYCLE] Drained pending messages before shutdown"
        );
    }
    drained
}

/// Listens for messages on a peer connection using drain-then-select pattern.
///
/// On each iteration, drains all pending outbound messages via `try_recv()` before
/// waiting for either new outbound or inbound messages. This approach:
/// 1. Ensures queued outbound messages are sent promptly
/// 2. Avoids starving inbound (which would happen with biased select)
/// 3. No messages are lost due to poll ordering
///
/// IMPORTANT: Before exiting on any error path, we drain pending messages to prevent
/// loss of messages that arrived during the select! wait.
///
/// Every event for the event loop (an inbound message, the native first-frame
/// report, the closure report) goes through `hand_over_conn_event`. When
/// `conn_events` is full, the listener keeps taking commands off `rx` while it
/// waits there, because the event loop in turn waits for room in `rx`.
// One more than clippy's default since #6143 added the propagation sink; the
// arguments are this task's whole state, each passed once by its one spawn site.
#[allow(clippy::too_many_arguments)]
async fn peer_connection_listener(
    mut rx: PeerConnChannelRecv,
    mut conn: Box<dyn PeerConnectionApi>,
    peer_addr: SocketAddr,
    conn_events: Sender<ConnEvent>,
    connection_id: u64,
    outbound_mix: std::sync::Arc<crate::node::network_bridge::outbound_message_mix::OutboundMix>,
    propagation: crate::operations::update::propagation_stats::PropagationSink,
    link_use: zombie_sweep::LinkUseStamp,
    native_wire: NativeWire,
    report_first_frame: bool,
) {
    let remote_addr = conn.remote_addr();
    // A native connection tells the event loop once when it first hears from
    // the peer, for the survivor rule's hold (`HeldNative`).
    let mut first_frame_pending = report_first_frame;
    tracing::debug!(
        to = %remote_addr,
        %peer_addr,
        "[CONN_LIFECYCLE] Starting peer_connection_listener task"
    );

    // Transient send failures on this connection so far, for the warn's
    // throttle (`warn_transient_send_failure`).
    let mut transient_send_failures: u64 = 0;
    loop {
        // Yield to allow the tokio runtime to schedule other tasks.
        // This is critical for cooperative scheduling - without it, tokio's coop
        // budget can be exhausted and channel recv() will return Pending even when
        // messages are available. See https://github.com/tokio-rs/tokio/issues/7108
        //
        // We cannot add this yield inside deterministic_select! because it would
        // break determinism guarantees for simulation testing.
        tokio::task::yield_now().await;

        // Drain pending outbound messages before checking inbound, but with a
        // bounded limit to prevent outbound from starving inbound packet processing.
        // Remaining messages are picked up by the fair select's outbound branch.
        // 8 messages ≈ 0.8ms of sends (8 × ~100µs per encrypt+send).
        const MAX_OUTBOUND_DRAIN: usize = 8;
        let mut drained = 0;
        loop {
            match rx.try_recv() {
                Ok(msg) => {
                    drained += 1;
                    if let Err(error) = handle_peer_channel_message(
                        &mut conn,
                        msg,
                        &outbound_mix,
                        &propagation,
                        native_wire,
                    )
                    .await
                    {
                        if !error.closes_connection() {
                            warn_transient_send_failure(
                                remote_addr,
                                &error,
                                &mut transient_send_failures,
                            );
                        } else {
                            tracing::debug!(
                                to = %remote_addr,
                                error = %error,
                                "[CONN_LIFECYCLE] Connection closed after channel command"
                            );
                            // Drain any messages that arrived after our try_recv() but before
                            // handle_peer_channel_message returned an error
                            drain_pending_before_shutdown(
                                &mut rx,
                                &mut conn,
                                remote_addr,
                                &outbound_mix,
                                &propagation,
                                native_wire,
                            )
                            .await;
                            notify_transport_closed(
                                &conn_events,
                                &mut rx,
                                remote_addr,
                                error,
                                connection_id,
                                crate::tracing::DisconnectReason::NetworkError(
                                    "outbound_command_failed".into(),
                                ),
                                0,
                            )
                            .await;
                            return;
                        }
                    }
                    if drained >= MAX_OUTBOUND_DRAIN {
                        break;
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    tracing::warn!(
                        to = %remote_addr,
                        "[CONN_LIFECYCLE] peer_connection_listener channel closed without explicit DropConnection"
                    );
                    // Channel disconnected means no more messages can arrive
                    notify_transport_closed(
                        &conn_events,
                        &mut rx,
                        remote_addr,
                        TransportError::ConnectionClosed(remote_addr),
                        connection_id,
                        crate::tracing::DisconnectReason::Explicit(
                            "listener_channel_closed".into(),
                        ),
                        0,
                    )
                    .await;
                    return;
                }
            }
        }

        // Now wait for either new outbound or inbound messages fairly
        // Uses deterministic_select! for consistent test behavior under DST
        crate::deterministic_select! {
            msg = rx.recv() => {
                match msg {
                    Some(msg) => {
                        if let Err(error) = handle_peer_channel_message(&mut conn, msg, &outbound_mix, &propagation, native_wire).await {
                            if !error.closes_connection() {
                                warn_transient_send_failure(
                                    remote_addr,
                                    &error,
                                    &mut transient_send_failures,
                                );
                            } else {
                                tracing::debug!(
                                    to = %remote_addr,
                                    error = %error,
                                    "[CONN_LIFECYCLE] Connection closed after channel command"
                                );
                                // Drain any messages that arrived while we were processing this one
                                drain_pending_before_shutdown(&mut rx, &mut conn, remote_addr, &outbound_mix, &propagation, native_wire).await;
                                notify_transport_closed(
                                    &conn_events,
                                    &mut rx,
                                    remote_addr,
                                    error,
                                    connection_id,
                                    crate::tracing::DisconnectReason::NetworkError("outbound_command_failed".into()),
                                    0,
                                )
                                .await;
                                return;
                            }
                        }
                    }
                    None => {
                        tracing::warn!(
                            to = %remote_addr,
                            "[CONN_LIFECYCLE] peer_connection_listener channel closed without explicit DropConnection"
                        );
                        // Channel closed means no more messages can arrive
                        notify_transport_closed(
                            &conn_events,
                            &mut rx,
                            remote_addr,
                            TransportError::ConnectionClosed(remote_addr),
                            connection_id,
                            crate::tracing::DisconnectReason::Explicit(
                                "listener_channel_closed".into(),
                            ),
                            0,
                        )
                        .await;
                        return;
                    }
                }
            },
            msg = conn.recv() => {
                match msg {
                    Ok(msg) => {
                        let decoded = match crate::transport::wire_compression::maybe_decompress_net_message_async(
                            msg,
                            crate::transport::peer_connection::streaming::MAX_STREAM_TOTAL_BYTES as usize,
                        )
                        .await
                        {
                            Ok(plain) => native_wire.decode(|| decode_msg(&plain)),
                            Err(err) => {
                                tracing::warn!(
                                    from = %remote_addr,
                                    error = %err,
                                    "[CONN_LIFECYCLE] Wire zstd NetMessage decompression failed"
                                );
                                Err(ConnectionError::Serialization(None))
                            }
                        };
                        match decoded {
                        Ok(net_message) => {
                            let tx = *net_message.id();
                            tracing::debug!(
                                from = %remote_addr,
                                %tx,
                                tx_type = ?tx.transaction_type(),
                                msg_type = %net_message,
                                "[CONN_LIFECYCLE] Received inbound NetMessage from peer"
                            );
                            // Stamp a request BEFORE queueing it: the event loop
                            // may not dequeue it for a while, and the zombie sweep
                            // must already see this transport as in use (#5654).
                            zombie_sweep::record_link_use_request(&link_use, &net_message, Instant::now());
                            // Hand the message over while still sending
                            // outbound (see `hand_over_conn_event`).
                            let mut outbound = OutboundSend {
                                conn: &mut conn,
                                remote_addr,
                                outbound_mix: &outbound_mix,
                                propagation: &propagation,
                                native_wire,
                                transient_send_failures: &mut transient_send_failures,
                                closed_by: None,
                                drain_stopped: false,
                            };
                            // Commands dropped after a close, reported once
                            // when the listener ends.
                            let mut dropped = 0;
                            let mut delivered = true;
                            if first_frame_pending {
                                first_frame_pending = false;
                                let first_frame = ConnEvent::NativeFirstFrame {
                                    remote_addr,
                                    connection_id,
                                };
                                delivered = hand_over_conn_event(first_frame, &conn_events, &mut rx, Some(&mut outbound), &mut dropped).await;
                            }
                            if delivered {
                                let inbound = ConnEvent::InboundMessage(IncomingMessage::with_remote(
                                    net_message,
                                    remote_addr,
                                ));
                                delivered = hand_over_conn_event(inbound, &conn_events, &mut rx, Some(&mut outbound), &mut dropped).await;
                            }
                            let OutboundSend { closed_by, drain_stopped, .. } = outbound;
                            if !delivered {
                                tracing::debug!(
                                    from = %remote_addr,
                                    "[CONN_LIFECYCLE] conn_events receiver dropped; stopping listener"
                                );
                                // Drain pending messages - they may still be sendable even if
                                // the conn_events channel is closed
                                if !drain_stopped {
                                    drain_pending_before_shutdown(&mut rx, &mut conn, remote_addr, &outbound_mix, &propagation, native_wire).await;
                                }
                                report_dropped_commands(&mut rx, remote_addr, dropped);
                                return;
                            }
                            // A command taken while waiting closed the
                            // connection: end as the main loop does, after the
                            // message. The commands still queued continue the
                            // best-effort pass that began during the wait,
                            // unless a send in it already failed. (A closed
                            // outbound queue is found by the next `try_recv`.)
                            if let Some(error) = closed_by {
                                if !drain_stopped {
                                    drain_pending_before_shutdown(&mut rx, &mut conn, remote_addr, &outbound_mix, &propagation, native_wire).await;
                                }
                                notify_transport_closed(
                                    &conn_events,
                                    &mut rx,
                                    remote_addr,
                                    error,
                                    connection_id,
                                    crate::tracing::DisconnectReason::NetworkError("outbound_command_failed".into()),
                                    dropped,
                                )
                                .await;
                                return;
                            }
                        }
                        Err(error) => {
                            tracing::error!(
                                from = %remote_addr,
                                ?error,
                                "[CONN_LIFECYCLE] Failed to deserialize inbound message; closing connection"
                            );
                            #[cfg(any(test, feature = "testing"))]
                            crate::operations::connect::native_wire_trace::record_at(
                                remote_addr,
                                crate::operations::connect::native_wire_trace::NativeWireEvent::UndecodableClose,
                            );
                            // Drain pending outbound messages before closing - they may still succeed
                            drain_pending_before_shutdown(&mut rx, &mut conn, remote_addr, &outbound_mix, &propagation, native_wire).await;
                            let transport_error = TransportError::Other(anyhow!(
                                "Failed to deserialize inbound message from {remote_addr}: {error:?}"
                            ));
                            notify_transport_closed(
                                &conn_events,
                                &mut rx,
                                remote_addr,
                                transport_error,
                                connection_id,
                                crate::tracing::DisconnectReason::NetworkError("undecodable_message".into()),
                                0,
                            )
                            .await;
                            return;
                        }
                    }
                    },
                    Err(error) if !error.closes_connection() => {
                        // Transient send failure from internal sends (ACKs, etc.) that
                        // bubbled up through recv(). Don't kill the connection — the idle
                        // timeout is the sole authority on liveness.
                        tracing::warn!(
                            from = %remote_addr,
                            ?error,
                            "[CONN_LIFECYCLE] Transient send failure during recv, continuing"
                        );
                    }
                    Err(error) => {
                        tracing::debug!(
                            from = %remote_addr,
                            ?error,
                            "[CONN_LIFECYCLE] peer_connection_listener terminating after recv error"
                        );
                        // CRITICAL: Drain pending outbound messages before exiting.
                        // Messages may have been queued to the channel while we were
                        // waiting in select!, and they would be lost without this drain.
                        // Label the disconnect (see disconnect_reason_for_close).
                        let reason = disconnect_reason_for_close(conn.close_reason());
                        drain_pending_before_shutdown(&mut rx, &mut conn, remote_addr, &outbound_mix, &propagation, native_wire).await;
                        notify_transport_closed(&conn_events, &mut rx, remote_addr, error, connection_id, reason, 0).await;
                        return;
                    }
                }
            },
        }
    }
}

/// Log a send that failed without ending the connection, throttled per
/// connection: at the 1st, 2nd, 4th, 8th ... failure, with the count so far.
/// A connection whose sends keep failing (a QUIC-native connection with its
/// short queue backed up refuses every send with `SendQueueFull`) then logs a
/// few lines over its life, not one per message.
fn warn_transient_send_failure(
    remote_addr: std::net::SocketAddr,
    error: &crate::transport::TransportError,
    failures: &mut u64,
) {
    *failures = failures.saturating_add(1);
    if transient_failure_warns(*failures) {
        tracing::warn!(
            to = %remote_addr,
            ?error,
            failures_so_far = *failures,
            "[CONN_LIFECYCLE] Transient send failure, continuing"
        );
    }
}

/// The number of transport connections that should have reached the ring but
/// did not, when the ring is empty; `None` when there is no such connection.
///
/// A node that is joining holds a connection to its gateway outside the ring
/// for as long as the join takes: a transient one, or one whose transient
/// entry expired while the node keeps routing CONNECTs through it. Neither is
/// a divergence between transport and ring, so `expected_outside_ring` (a
/// transient connection, or one to a configured gateway) excludes them.
/// Counting them made every node still joining at a stats tick log
/// RING_TRANSPORT_DESYNC, including a peer that every acceptor refused for
/// lack of capacity.
fn ring_transport_desync(
    transport_addrs: impl IntoIterator<Item = SocketAddr>,
    ring_connections: usize,
    expected_outside_ring: impl Fn(SocketAddr) -> bool,
) -> Option<usize> {
    if ring_connections > 0 {
        return None;
    }
    let unexpected = transport_addrs
        .into_iter()
        .filter(|addr| !expected_outside_ring(*addr))
        .count();
    (unexpected > 0).then_some(unexpected)
}

/// Whether the `count`th transient send failure on a connection is logged.
fn transient_failure_warns(count: u64) -> bool {
    count.is_power_of_two()
}

/// The telemetry label for a connection that `recv` ended: the idle timeout
/// is the only liveness check, so it is the "timeout" case; every other recv
/// error is a transport closure.
fn disconnect_reason_for_close(
    reason: Option<crate::transport::CloseReason>,
) -> crate::tracing::DisconnectReason {
    use crate::transport::CloseReason;
    match reason {
        Some(CloseReason::IdleTimeout) => crate::tracing::DisconnectReason::Timeout,
        Some(CloseReason::InboundStreamRefusals) => {
            crate::tracing::DisconnectReason::Explicit("inbound_stream_refusals".into())
        }
        Some(CloseReason::QuicPath(end)) => {
            crate::tracing::DisconnectReason::Explicit(end.label().into())
        }
        None => crate::tracing::DisconnectReason::NetworkError("transport_closed".into()),
    }
}

/// Log a stopped transport listener and return the error that ends the event
/// loop. The log lines are the ones the node wrote when it read the listener
/// task's `JoinHandle` itself: a returned error is logged with `error`, a
/// panic or cancellation with `cause` and the join error's text. A gateway
/// restart for QUIC is not logged here: it returns
/// [`crate::transport::GatewayQuicRestart`], which the node's fatal-listener
/// path logs as the planned restart it is.
fn listener_exit_error(exit: &ListenerExit) -> anyhow::Error {
    match exit {
        ListenerExit::Error(e) => {
            tracing::error!(
                error = %e,
                "CRITICAL: UDP listen task exited with transport error"
            );
        }
        ListenerExit::Panicked(join_err) => {
            tracing::error!(
                cause = "panicked",
                "CRITICAL: UDP listen task failed: {join_err}"
            );
        }
        ListenerExit::Cancelled(join_err) => {
            tracing::error!(
                cause = "cancelled",
                "CRITICAL: UDP listen task failed: {join_err}"
            );
        }
        ListenerExit::QuicEndpointDown => {
            return anyhow::Error::new(crate::transport::GatewayQuicRestart {
                reason: "its QUIC endpoint died",
            });
        }
        ListenerExit::QuicCooldownEnded => {
            return anyhow::Error::new(crate::transport::GatewayQuicRestart {
                reason: "the crash-breaker cooldown that kept QUIC off has ended",
            });
        }
    }
    anyhow!(
        "UDP listen task exited unexpectedly — \
         transport layer is dead, node must restart"
    )
}

/// The send error for a message this node could not serialize. It is the
/// node's failure, not the transport's, so it is reported as
/// `TransportError::Other`, with the same text and the same classification
/// (it closes the connection) as the transport's own serialization error.
/// The send path logs errors with Display (`%error`), so the `anyhow`
/// wrapper's Debug form, and any backtrace it captured under
/// `RUST_BACKTRACE`, never reaches the log.
fn serialization_failure(error: bincode::Error) -> TransportError {
    TransportError::Other(anyhow::Error::from(error))
}

#[inline(always)]
fn decode_msg(data: &[u8]) -> Result<NetMessage, ConnectionError> {
    bincode::deserialize(data).map_err(|err| ConnectionError::Serialization(Some(err)))
}

/// Extract sender information from various message types.
/// Most message types use connection-based routing (sender determined from socket),
/// but ConnectMsg::Request contains the joiner's identity (pub_key) which we need
/// to associate with the transport-layer connection entry.
fn extract_sender_from_message(msg: &NetMessage) -> Option<PeerKeyLocation> {
    match msg {
        NetMessage::V1(msg_v1) => match msg_v1 {
            // ConnectMsg::Request contains the joiner's identity in payload.joiner.
            // The address may be Unknown (peer behind NAT), but the pub_key is always present.
            // We return the joiner so that the transport layer can update its connection entry
            // with the peer's identity, enabling QueryConnections to return the peer.
            NetMessageV1::Connect(ConnectMsg::Request { payload, .. }) => {
                Some(payload.joiner.clone())
            }
            // Other Connect messages (Response, ObservedAddress) and all other operations
            // use hop-by-hop routing via upstream_addr in operation state.
            // No sender/target is embedded - routing is determined by transport layer.
            NetMessageV1::Connect(_)
            | NetMessageV1::Get(_)
            | NetMessageV1::Put(_)
            | NetMessageV1::Update(_)
            | NetMessageV1::Subscribe(_) => None,
            // Other message types don't have sender info
            NetMessageV1::Aborted(_)
            | NetMessageV1::NeighborHosting { .. }
            | NetMessageV1::InterestSync { .. }
            | NetMessageV1::ReadyState { .. }
            | NetMessageV1::SubscribeHint(_) => None,
        },
    }
}

// TODO: add testing for the network loop, now it should be possible to do since we don't depend upon having real connections

/// Records, when dropped, how long the event loop spent on one event
/// (`GlobalTestMetrics::longest_event_loop_event`).
/// Reads `tokio::time::Instant` on purpose, not `TimeSource`: the simulation
/// runs on tokio's virtual clock, and that is the time a held loop is measured in.
#[cfg(any(test, feature = "testing"))]
struct EventLoopTimer(tokio::time::Instant);

#[cfg(any(test, feature = "testing"))]
impl Drop for EventLoopTimer {
    fn drop(&mut self) {
        crate::config::GlobalTestMetrics::record_event_loop_event(self.0.elapsed());
    }
}

// Declared here, after the production code:
// `event_loop_checks_records_and_sweeps_reply_sources` takes this file's
// production code to end at the first `#[cfg(test)]` line followed by a `mod`
// line, so a declaration near the top of the file would cut it short.
#[cfg(test)]
mod listener_backpressure_tests;

#[cfg(test)]
mod ring_transport_desync_tests {
    use super::ring_transport_desync;
    use std::net::SocketAddr;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    /// A joining node holds only its gateway connection, which is transient
    /// (or, once its transient entry expires, still a connection to a
    /// configured gateway). The stranded-holder simulation logged ten false
    /// RING_TRANSPORT_DESYNC errors from exactly this state.
    #[test]
    fn a_joiner_holding_only_its_gateway_connection_is_not_a_desync() {
        let gateway = addr(31337);
        assert_eq!(
            ring_transport_desync([gateway], 0, |a| a == gateway),
            None,
            "the gateway connection a joiner holds is expected outside the ring"
        );
    }

    #[test]
    fn a_connection_that_should_be_in_the_ring_is_a_desync() {
        let gateway = addr(31337);
        let peer = addr(40000);
        assert_eq!(
            ring_transport_desync([gateway, peer], 0, |a| a == gateway),
            Some(1),
            "only the connection outside the expected set is counted"
        );
    }

    #[test]
    fn a_non_empty_ring_is_never_a_desync() {
        assert_eq!(ring_transport_desync([addr(40000)], 1, |_| false), None);
    }

    #[test]
    fn no_transport_connections_is_not_a_desync() {
        assert_eq!(ring_transport_desync([], 0, |_| false), None);
    }

    /// The stats block must decide through `ring_transport_desync`, passing
    /// the transient and gateway exclusions. Reverting to a raw
    /// `connections.len() > 0` test brings the false errors back, and the
    /// helper tests above would stay green.
    #[test]
    fn the_stats_block_decides_through_the_helper_with_both_exclusions() {
        let source = include_str!("p2p_protoc.rs");
        let production = &source[..source
            .find("#[cfg(test)]\nmod ring_transport_desync_tests")
            .expect("this test module's own header")];
        let start = production
            .find("// Periodic stats logging")
            .expect("the stats block");
        let end = start
            + production[start..]
                .find("\"RING_TRANSPORT_DESYNC:")
                .expect("the desync error inside the stats block");
        // Code lines only, so a commented-out exclusion does not satisfy it.
        let block: String = production[start..end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let call = block.lines().any(|line| {
            line.trim_start()
                .starts_with("if let Some(unexpected) = ring_transport_desync(")
        });
        assert!(call, "the desync error is gated by ring_transport_desync");
        assert!(
            block.contains(".is_transient(addr)"),
            "transients are excluded"
        );
        assert!(
            block.contains(".gateways"),
            "gateway connections are excluded"
        );
        assert!(
            !block.contains("transport_connections > 0"),
            "the raw transport count no longer decides the error"
        );
    }
}

#[cfg(test)]
mod quic_native_floor_tests {
    use super::{QUIC_NATIVE_MIN_VERSION, QUIC_NATIVE_SHIPPED_IN, own_crate_version};

    /// Mirrors `upgrade_floor_tracks_the_shipping_release`: the moment a
    /// release bump lifts the crate to the floor, this fails until someone
    /// records that the release carries the decoder (or raises the floor).
    #[test]
    fn quic_native_floor_tracks_the_shipping_release() {
        let crate_version = own_crate_version();
        match QUIC_NATIVE_SHIPPED_IN {
            Some(shipped) => {
                assert_eq!(
                    shipped, QUIC_NATIVE_MIN_VERSION,
                    "the release that ships the QUIC-native decoder must EQUAL the floor"
                );
                let next = (crate_version.0, crate_version.1, crate_version.2 + 1);
                assert!(
                    shipped <= next,
                    "QUIC_NATIVE_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
            None => assert!(
                crate_version < QUIC_NATIVE_MIN_VERSION,
                "floor {QUIC_NATIVE_MIN_VERSION:?} is a PREDICTION about the next release, \
                 but the crate is already at {crate_version:?}: either set \
                 QUIC_NATIVE_SHIPPED_IN = Some(floor) (this release carries the decoder) or \
                 raise the floor"
            ),
        }
    }

    /// Companion: the floor must never drop to a release without the decoder.
    #[test]
    fn quic_native_floor_stays_above_every_release_without_the_decoder() {
        const LAST_RELEASE_WITHOUT_DECODER: (u8, u8, u16) = (0, 2, 156);
        assert!(QUIC_NATIVE_MIN_VERSION > LAST_RELEASE_WITHOUT_DECODER);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::config::GlobalExecutor;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc;
    use tokio::time::{Duration, Instant, sleep, timeout};

    /// Each way the transport listener can stop is logged as the event loop
    /// logged it when it read the listener task's `JoinHandle` itself, and ends
    /// the loop with the same error.
    #[test]
    fn listener_exit_is_logged_as_before_and_ends_the_loop() {
        use crate::transport::{ListenerExit, TransportError};
        let (logs, _guard) = crate::util::test_log_capture::install();
        let returned = TransportError::ChannelClosed.to_string();
        let cases = [
            (
                ListenerExit::Error(TransportError::ChannelClosed),
                vec![
                    "CRITICAL: UDP listen task exited with transport error".to_string(),
                    format!("error={returned}"),
                ],
            ),
            (
                ListenerExit::Panicked("task 7 panicked".into()),
                vec![
                    "CRITICAL: UDP listen task failed: task 7 panicked".to_string(),
                    "cause=\"panicked\"".to_string(),
                ],
            ),
            (
                ListenerExit::Cancelled("task 8 was cancelled".into()),
                vec![
                    "CRITICAL: UDP listen task failed: task 8 was cancelled".to_string(),
                    "cause=\"cancelled\"".to_string(),
                ],
            ),
        ];
        for (exit, expected) in cases {
            logs.lock().unwrap().clear();
            let err = super::listener_exit_error(&exit);
            assert_eq!(
                err.to_string(),
                "UDP listen task exited unexpectedly — transport layer is dead, node must restart"
            );
            let captured = logs.lock().unwrap().clone();
            let line = captured
                .iter()
                .find(|l| l.starts_with("ERROR") && l.contains("CRITICAL: UDP listen task"))
                .unwrap_or_else(|| panic!("{exit:?} was not logged: {captured:?}"));
            for part in expected {
                assert!(
                    line.contains(&part),
                    "{exit:?}: {part:?} missing from {line:?}"
                );
            }
        }
    }

    /// A gateway restart for QUIC (#5940) ends the loop with the typed
    /// error the fatal-listener path recognises, not the "transport layer is
    /// dead" error, and is not logged as CRITICAL here.
    #[test]
    fn a_gateway_quic_restart_ends_the_loop_with_its_own_error() {
        use crate::transport::{GatewayQuicRestart, ListenerExit};
        let (logs, _guard) = crate::util::test_log_capture::install();
        for exit in [
            ListenerExit::QuicEndpointDown,
            ListenerExit::QuicCooldownEnded,
        ] {
            logs.lock().unwrap().clear();
            let err = super::listener_exit_error(&exit);
            let restart = err
                .downcast_ref::<GatewayQuicRestart>()
                .unwrap_or_else(|| panic!("{exit:?}: {err}"));
            assert!(!restart.reason.is_empty());
            assert!(
                !crate::listener_exit_is_graceful(&err),
                "{exit:?} takes the fatal-listener exit"
            );
            let captured = logs.lock().unwrap().clone();
            assert!(
                !captured.iter().any(|l| l.contains("CRITICAL")),
                "{exit:?}: {captured:?}"
            );
        }
    }

    /// A message the node cannot serialize fails its send as an `Other`
    /// error with exactly the text and classification the transport's own
    /// serialization error had.
    #[test]
    fn a_node_serialization_failure_reads_as_before() {
        let error = || bincode::deserialize::<u64>(&[]).unwrap_err();
        let node = super::serialization_failure(error());
        let transport = super::TransportError::from(error());
        assert!(matches!(node, super::TransportError::Other(_)), "{node:?}");
        assert_eq!(node.to_string(), transport.to_string());
        assert_eq!(node.scope(), transport.scope());
        assert!(node.closes_connection());
    }

    /// A PUT relay's progress handle reaches the transport, which ticks it once
    /// per fragment of the piped stream (#5446). Lost on the way, the relay would
    /// count the whole transfer as the next hop's silence and mark it as failing.
    #[tokio::test]
    async fn pipe_progress_handle_reaches_the_connection() {
        use crate::node::OutboundStreamKind;
        use crate::node::network_bridge::NetworkBridge;
        use crate::operations::stream_progress::StreamProgressHandle;
        use crate::simulation::VirtualTime;

        let (op_manager, _rx, _peers, _guards, _store) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store(
                "pipe-progress",
                1,
            )
            .await;
        let (tx, mut bridge_rx) = tokio::sync::mpsc::channel(4);
        let bridge = super::P2pBridge::new_for_test(tx, op_manager);
        let clock = VirtualTime::new();
        let sent = StreamProgressHandle::new(clock.clone());
        let inbound = || {
            crate::transport::IncomingStream::from(crate::transport::StreamHandle::new(
                crate::transport::StreamId::next(),
                2048,
            ))
        };
        let addr = "192.0.2.1:4000".parse().unwrap();
        // channel-safety: ok: a test; the channel has room and no event loop runs.
        bridge
            .pipe_stream_with_progress(
                addr,
                crate::transport::StreamId::next(),
                inbound(),
                None,
                Some(sent.clone()),
                OutboundStreamKind::PutRelay,
            )
            .await
            .expect("enqueued");
        // channel-safety: ok: a test; the channel has room and no event loop runs.
        bridge
            .pipe_stream(
                addr,
                crate::transport::StreamId::next(),
                inbound(),
                None,
                OutboundStreamKind::GetRelay,
            )
            .await
            .expect("enqueued");

        let Some(super::P2pBridgeEvent::PipeStream {
            target_addr,
            outbound_stream_id,
            inbound_handle,
            metadata,
            progress,
            stream_kind,
        }) = bridge_rx.recv().await
        else {
            panic!("expected a PipeStream event");
        };
        assert!(matches!(
            bridge_rx.recv().await,
            Some(super::P2pBridgeEvent::PipeStream { progress: None, .. })
        ));

        clock.advance(std::time::Duration::from_secs(7));
        assert_eq!(sent.since_last(), std::time::Duration::from_secs(7));
        let mix = Arc::new(crate::node::network_bridge::outbound_message_mix::OutboundMix::new());
        let (sink, _, _) =
            crate::operations::update::propagation_stats::PropagationSink::for_test();
        let mut conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: Arc::default(),
            fail: false,
            observe: None,
        });
        super::handle_peer_channel_message(
            &mut conn,
            either::Right(super::ConnEvent::PipeStream {
                target_addr,
                outbound_stream_id,
                inbound_handle,
                metadata,
                progress,
                stream_kind,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("piped");
        assert_eq!(sent.since_last(), std::time::Duration::ZERO);
    }

    /// A connection that records the bytes it is asked to send, and fails
    /// every send when `fail` is set.
    struct RecordingConnection {
        sent: Arc<parking_lot::Mutex<Vec<Vec<u8>>>>,
        fail: bool,
        /// For `send_bytes_observed`: how the send is reported as carried,
        /// and, for a stream, the outcome to signal (`None` drops the sender
        /// unsignalled). `None` keeps the trait's default behaviour.
        observe: Option<(
            crate::transport::ObservedSend,
            Option<crate::transport::StreamSendOutcome>,
        )>,
    }

    impl super::PeerConnectionApi for RecordingConnection {
        fn set_peer_identity(&mut self, _key: crate::transport::TransportPublicKey) {}

        fn remote_addr(&self) -> std::net::SocketAddr {
            "192.0.2.1:4000".parse().unwrap()
        }

        fn remote_version(&self) -> Option<(u8, u8, u16)> {
            None
        }

        fn send_bytes(
            &mut self,
            data: Vec<u8>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), super::TransportError>> + Send + '_>,
        > {
            self.sent.lock().push(data);
            let result = if self.fail {
                Err(super::TransportError::ConnectionClosed(self.remote_addr()))
            } else {
                Ok(())
            };
            Box::pin(async move { result })
        }

        fn send_bytes_observed(
            &mut self,
            data: Vec<u8>,
            completion_tx: tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<crate::transport::ObservedSend, super::TransportError>,
                    > + Send
                    + '_,
            >,
        > {
            self.sent.lock().push(data);
            if self.fail {
                let err = super::TransportError::ConnectionClosed(self.remote_addr());
                return Box::pin(async move { Err(err) });
            }
            let (observed, outcome) = self
                .observe
                .unwrap_or((crate::transport::ObservedSend::Unobserved, None));
            if let Some(outcome) = outcome {
                let _ignored = completion_tx.send(outcome);
            }
            Box::pin(async move { Ok(observed) })
        }

        fn recv(
            &mut self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<u8>, super::TransportError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(std::future::pending())
        }

        fn set_inbound_stream_registry(
            &mut self,
            _registry: Arc<dyn crate::transport::InboundStreamRegistry>,
        ) {
        }

        fn send_stream_data(
            &mut self,
            stream_id: crate::transport::StreamId,
            data: bytes::Bytes,
            metadata: Option<bytes::Bytes>,
            completion_tx: Option<
                tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>,
            >,
            progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), super::TransportError>> + Send + '_>,
        > {
            self.send_stream_data_with_delivery(
                stream_id,
                data,
                metadata,
                completion_tx,
                progress,
                None,
            )
        }

        fn send_stream_data_with_delivery(
            &mut self,
            _stream_id: crate::transport::StreamId,
            data: bytes::Bytes,
            _metadata: Option<bytes::Bytes>,
            _completion_tx: Option<
                tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>,
            >,
            _progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
            on_delivered: Option<crate::transport::StreamDeliveryCallback>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), super::TransportError>> + Send + '_>,
        > {
            // Model real transport behavior: `send_stream_data` spawns a task
            // and invokes `on_delivered` with actual transferred wire bytes
            // (distinct from `data.len()`, e.g. post-zstd) only when the
            // transfer succeeds; on transfer failure it drops the callback
            // without invoking it.
            let fail = self.fail;
            let delivered_bytes = (data.len() as u64) / 2;
            Box::pin(async move {
                if !fail {
                    if let Some(cb) = on_delivered {
                        cb(delivered_bytes);
                    }
                }
                Ok(())
            })
        }

        fn pipe_stream_data(
            &mut self,
            outbound_stream_id: crate::transport::StreamId,
            inbound_handle: crate::transport::IncomingStream,
            metadata: Option<bytes::Bytes>,
            progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), super::TransportError>> + Send + '_>,
        > {
            self.pipe_stream_data_with_delivery(
                outbound_stream_id,
                inbound_handle,
                metadata,
                progress,
                None,
            )
        }

        fn pipe_stream_data_with_delivery(
            &mut self,
            _outbound_stream_id: crate::transport::StreamId,
            inbound_handle: crate::transport::IncomingStream,
            _metadata: Option<bytes::Bytes>,
            progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
            on_delivered: Option<crate::transport::StreamDeliveryCallback>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), super::TransportError>> + Send + '_>,
        > {
            if let Some(progress) = progress {
                progress.on_fragment_sent();
            }
            // Use a value distinct from `total_bytes()` so the bridge test
            // catches any regression that ignores the callback's byte count.
            let fail = self.fail;
            let delivered_bytes = inbound_handle.total_bytes().saturating_sub(17);
            Box::pin(async move {
                if !fail {
                    if let Some(cb) = on_delivered {
                        cb(delivered_bytes);
                    }
                }
                Ok(())
            })
        }
    }

    /// Every combination of the UDP connection's two close flags reaches the
    /// same `DisconnectReason` through `close_reason()` as the node computed
    /// when it read the flags itself. The expected column is that old
    /// if-chain, written out inline.
    #[test]
    fn close_reason_preserves_the_disconnect_reason_for_every_flag_combination() {
        use crate::tracing::DisconnectReason;
        use crate::transport::peer_connection::close_reason_from_flags;
        for idle in [false, true] {
            for refusals in [false, true] {
                let old = if idle {
                    DisconnectReason::Timeout
                } else if refusals {
                    DisconnectReason::Explicit("inbound_stream_refusals".into())
                } else {
                    DisconnectReason::NetworkError("transport_closed".into())
                };
                let new =
                    super::disconnect_reason_for_close(close_reason_from_flags(idle, refusals));
                assert_eq!(new, old, "idle={idle} refusals={refusals}");
            }
        }
    }

    /// The transient-send warn fires at the 1st, 2nd, 4th ... failure only, so
    /// 10,000 failures on one connection log 14 lines.
    #[test]
    fn transient_send_failures_log_at_powers_of_two() {
        let logged: Vec<u64> = (1..=10_000)
            .filter(|n| super::transient_failure_warns(*n))
            .collect();
        assert_eq!(logged.len(), 14);
        assert_eq!(&logged[..5], &[1, 2, 4, 8, 16]);
    }

    /// Every `QuicPathEnd` label reaches telemetry as `Explicit(label)`, both
    /// from `disconnect_reason_for_close` and through `DisconnectReason`'s
    /// substring parser, which reads "timeout", "limit", "pruned" and
    /// "unresponsive" in a label as another reason. The match gives each
    /// variant an index, so a new variant does not compile until it has one,
    /// and the count check fails until it is in the list.
    #[test]
    fn every_quic_path_end_label_survives_the_disconnect_reason_parser() {
        use crate::tracing::DisconnectReason;
        use crate::transport::{CloseReason, QuicPathEnd as E};
        fn index(end: E) -> usize {
            match end {
                E::Stalled => 0,
                E::NotAcknowledging => 1,
                E::SendAborts => 2,
                E::PeerOverBudget => 3,
                E::RefusedData => 4,
                E::PeerRefusedData => 5,
                E::ReceiveTaskPanicked => 6,
                E::ClosedByPeer => 7,
                E::ClosedLocally => 8,
                E::Lost => 9,
            }
        }
        let all = [
            E::Stalled,
            E::NotAcknowledging,
            E::SendAborts,
            E::PeerOverBudget,
            E::RefusedData,
            E::PeerRefusedData,
            E::ReceiveTaskPanicked,
            E::ClosedByPeer,
            E::ClosedLocally,
            E::Lost,
        ];
        let mut indices: Vec<usize> = all.iter().map(|end| index(*end)).collect();
        indices.sort_unstable();
        indices.dedup();
        assert_eq!(
            indices,
            (0..all.len()).collect::<Vec<_>>(),
            "list every variant once"
        );
        let mut labels = std::collections::HashSet::new();
        for end in all {
            let label = end.label();
            assert!(labels.insert(label), "{label} is used twice");
            let explicit = DisconnectReason::Explicit(label.to_string());
            assert_eq!(
                super::disconnect_reason_for_close(Some(CloseReason::QuicPath(end))),
                explicit,
                "{end:?}"
            );
            assert_eq!(
                DisconnectReason::from(Some(label.to_string())),
                explicit,
                "{label} parses as another reason"
            );
        }
    }

    fn hosting_announce() -> crate::message::NetMessage {
        use crate::message::{NeighborHostingMessage, NetMessage, NetMessageV1};
        NetMessage::V1(NetMessageV1::NeighborHosting {
            message: NeighborHostingMessage::HostingAnnounce {
                added: vec![freenet_stdlib::prelude::ContractInstanceId::new([1u8; 32])],
                removed: vec![],
                is_response: false,
            },
        })
    }

    /// The bridge serializes a message itself and hands the transport exactly
    /// `bincode::serialize(&msg)`, once (the transport no longer serializes),
    /// and attributes that many bytes to the outbound message mix.
    #[tokio::test]
    async fn bridge_sends_the_serialized_message_and_records_its_length() {
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: sent.clone(),
            fail: false,
            observe: None,
        });
        let mix = Arc::new(crate::node::network_bridge::outbound_message_mix::OutboundMix::new());
        let (sink, _, _) =
            crate::operations::update::propagation_stats::PropagationSink::for_test();
        let msg = hosting_announce();
        let expected = bincode::serialize(&msg).unwrap();

        super::handle_peer_channel_message(
            &mut conn,
            either::Left(msg),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("send succeeds");

        assert_eq!(*sent.lock(), vec![expected.clone()]);
        let rollup = mix.rollup_body_for_test();
        assert_eq!(rollup["total_msgs"], 1);
        assert_eq!(rollup["total_bytes"], expected.len() as u64);
    }

    /// A send the transport refuses is returned as an error and records
    /// nothing in the outbound message mix.
    #[tokio::test]
    async fn bridge_records_nothing_for_a_failed_send() {
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: sent.clone(),
            fail: true,
            observe: None,
        });
        let mix = Arc::new(crate::node::network_bridge::outbound_message_mix::OutboundMix::new());
        let (sink, _, _) =
            crate::operations::update::propagation_stats::PropagationSink::for_test();

        let result = super::handle_peer_channel_message(
            &mut conn,
            either::Left(hosting_announce()),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await;

        assert!(result.is_err(), "the transport's error is returned");
        assert_eq!(sent.lock().len(), 1, "premise: the send was attempted");
        let rollup = mix.rollup_body_for_test();
        assert_eq!(rollup["total_msgs"], 0);
        assert_eq!(rollup["total_bytes"], 0);
    }

    /// Operations-level `StreamSend` and `PipeStream` wire the delivery
    /// callback into `outbound_message_mix` so bytes are recorded only when
    /// the transport completes delivery (excluding failed/aborted streams),
    /// across both `metadata: Some` and `metadata: None` and 0-byte payloads
    /// (#6171).
    #[tokio::test]
    async fn bridge_records_stream_send_and_pipe_stream_bytes_only_on_success() {
        use crate::node::network_bridge::outbound_message_mix::{OutboundMix, OutboundStreamKind};
        use crate::transport::StreamId;

        let mix = Arc::new(OutboundMix::new());
        let (sink, _, _) =
            crate::operations::update::propagation_stats::PropagationSink::for_test();
        let mut ok_conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: Arc::new(parking_lot::Mutex::new(Vec::new())),
            fail: false,
            observe: None,
        });
        let mut fail_conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: Arc::new(parking_lot::Mutex::new(Vec::new())),
            fail: true,
            observe: None,
        });
        let addr: std::net::SocketAddr = "192.0.2.1:4000".parse().unwrap();

        // Successful StreamSend sequence with true non-monotonic sizes
        // (1024 -> 4096 -> 512) and both metadata: Some and metadata: None so
        // stream_update_max_bytes cannot pass by keeping first or last size.
        super::handle_peer_channel_message(
            &mut ok_conn,
            either::Right(super::ConnEvent::StreamSend {
                target_addr: addr,
                stream_id: StreamId::next(),
                data: bytes::Bytes::from(vec![0u8; 1024]),
                metadata: None,
                completion_tx: None,
                progress: None,
                stream_kind: OutboundStreamKind::Update,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("first ok stream send succeeds");

        super::handle_peer_channel_message(
            &mut ok_conn,
            either::Right(super::ConnEvent::StreamSend {
                target_addr: addr,
                stream_id: StreamId::next(),
                data: bytes::Bytes::from(vec![0u8; 4096]),
                metadata: Some(bytes::Bytes::from(vec![1u8; 128])),
                completion_tx: None,
                progress: None,
                stream_kind: OutboundStreamKind::Update,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("second ok stream send with metadata succeeds");

        super::handle_peer_channel_message(
            &mut ok_conn,
            either::Right(super::ConnEvent::StreamSend {
                target_addr: addr,
                stream_id: StreamId::next(),
                data: bytes::Bytes::from(vec![0u8; 512]),
                metadata: None,
                completion_tx: None,
                progress: None,
                stream_kind: OutboundStreamKind::Update,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("third ok stream send without metadata succeeds");

        // Successful 0-byte StreamSend with metadata: None.
        super::handle_peer_channel_message(
            &mut ok_conn,
            either::Right(super::ConnEvent::StreamSend {
                target_addr: addr,
                stream_id: StreamId::next(),
                data: bytes::Bytes::new(),
                metadata: None,
                completion_tx: None,
                progress: None,
                stream_kind: OutboundStreamKind::GetServe,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("zero-byte stream send succeeds");

        // Stream transfer that fails in background transport task (callback dropped):
        // must record 0 streams and 0 bytes even though spawn returned Ok(()).
        super::handle_peer_channel_message(
            &mut fail_conn,
            either::Right(super::ConnEvent::StreamSend {
                target_addr: addr,
                stream_id: StreamId::next(),
                data: bytes::Bytes::from(vec![0u8; 8192]),
                metadata: None,
                completion_tx: None,
                progress: None,
                stream_kind: OutboundStreamKind::Put,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("spawn returns Ok even when async transfer fails");

        // Successful PipeStream with metadata: Some.
        let inbound_ok = crate::transport::IncomingStream::from(
            crate::transport::StreamHandle::new(StreamId::next(), 2048),
        );
        super::handle_peer_channel_message(
            &mut ok_conn,
            either::Right(super::ConnEvent::PipeStream {
                target_addr: addr,
                outbound_stream_id: StreamId::next(),
                inbound_handle: inbound_ok,
                metadata: Some(bytes::Bytes::from(vec![2u8; 64])),
                progress: None,
                stream_kind: OutboundStreamKind::GetRelay,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("ok pipe stream succeeds");

        // Successful PipeStream with metadata: None.
        let inbound_ok_no_meta = crate::transport::IncomingStream::from(
            crate::transport::StreamHandle::new(StreamId::next(), 512),
        );
        super::handle_peer_channel_message(
            &mut ok_conn,
            either::Right(super::ConnEvent::PipeStream {
                target_addr: addr,
                outbound_stream_id: StreamId::next(),
                inbound_handle: inbound_ok_no_meta,
                metadata: None,
                progress: None,
                stream_kind: OutboundStreamKind::GetRelay,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("ok pipe stream without metadata succeeds");

        // Failed/stalled PipeStream (callback dropped): must record nothing.
        let inbound_fail = crate::transport::IncomingStream::from(
            crate::transport::StreamHandle::new(StreamId::next(), 4096),
        );
        super::handle_peer_channel_message(
            &mut fail_conn,
            either::Right(super::ConnEvent::PipeStream {
                target_addr: addr,
                outbound_stream_id: StreamId::next(),
                inbound_handle: inbound_fail,
                metadata: None,
                progress: None,
                stream_kind: OutboundStreamKind::PutRelay,
            }),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("spawn returns Ok even when async pipe fails");

        // RecordingConnection reports `data.len() / 2` for StreamSend (512, 2048, 256, 0)
        // and `total_bytes - 17` for PipeStream (2031, 495), proving the bridge
        // records the transport callback's wire byte count rather than raw input lengths.
        let rollup = mix.rollup_body_for_test();
        assert_eq!(rollup["total_msgs"], 0);
        assert_eq!(rollup["total_bytes"], 0);
        assert_eq!(rollup["stream_total_streams"], 6);
        assert_eq!(
            rollup["stream_total_bytes"],
            512 + 2048 + 256 + (2048 - 17) + (512 - 17)
        );
        assert_eq!(rollup["stream_update_streams"], 3);
        assert_eq!(rollup["stream_update_bytes"], 512 + 2048 + 256);
        assert_eq!(rollup["stream_update_max_bytes"], 2048);
        assert_eq!(rollup["stream_get_serve_streams"], 1);
        assert_eq!(rollup["stream_get_serve_bytes"], 0);
        assert_eq!(rollup["stream_get_serve_max_bytes"], 0);
        assert_eq!(rollup["stream_get_relay_streams"], 2);
        assert_eq!(rollup["stream_get_relay_bytes"], (2048 - 17) + (512 - 17));
        assert_eq!(rollup["stream_get_relay_max_bytes"], 2048 - 17);
        assert_eq!(rollup["stream_put_streams"], 0);
        assert_eq!(rollup["stream_put_bytes"], 0);
        assert_eq!(rollup["stream_put_max_bytes"], 0);
        assert_eq!(rollup["stream_put_relay_streams"], 0);
        assert_eq!(rollup["stream_put_relay_bytes"], 0);
        assert_eq!(rollup["stream_put_relay_max_bytes"], 0);
    }

    /// #6143 review round 6: an inline UPDATE broadcast the connection task
    /// cannot serialize ends there, below the bridge, which already counted
    /// its `Sent*`. It is counted as `wire_send_failed` (not the bridge's
    /// `send_failed`) in the summary and in telemetry, and nothing reaches the
    /// transport. A message that is not a broadcast counts nothing.
    #[tokio::test]
    async fn a_broadcast_that_fails_to_serialize_is_counted_as_wire_send_failed() {
        use crate::operations::update::propagation_stats::{
            PropagationEvent as Ev, PropagationSink,
        };

        let (sink, stats, telemetry) = PropagationSink::for_test();
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: sent.clone(),
            fail: false,
            observe: None,
        });
        let contract = freenet_stdlib::prelude::ContractInstanceId::new([63u8; 32]);
        let unserializable =
            || -> bincode::Result<Vec<u8>> { Err(Box::new(bincode::ErrorKind::SizeLimit)) };

        let result =
            super::send_serialized_message(&mut conn, unserializable(), Some(contract), &sink)
                .await;
        assert!(result.is_err(), "reported as a failed send");
        assert!(sent.lock().is_empty(), "nothing reached the transport");
        let events = stats.events_for_test(&contract);
        assert_eq!(events.get(Ev::WireSendFailed), 1, "{events:?}");
        assert_eq!(events.get(Ev::SendFailed), 0, "{events:?}");
        assert_eq!(telemetry.propagation_event_for_test(Ev::WireSendFailed), 1);

        let result = super::send_serialized_message(&mut conn, unserializable(), None, &sink).await;
        assert!(result.is_err());
        assert_eq!(
            telemetry.propagation_event_for_test(Ev::WireSendFailed),
            1,
            "a message that is not a broadcast is not counted"
        );
    }

    /// #6143: an inline UPDATE broadcast, either wire variant, is counted
    /// against its contract by how the transport carried it, and a stream by
    /// its fate, in both the per-contract summary and the telemetry window.
    /// Other messages are not counted.
    #[tokio::test]
    async fn an_inline_broadcast_is_counted_by_how_the_transport_carried_it() {
        use crate::operations::update::propagation_stats::{
            PropagationEvent as Ev, PropagationSink,
        };
        use crate::transport::{ObservedSend, StreamSendOutcome};

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([61u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([62u8; 32]),
        );
        let broadcast = |v2: bool| {
            let id = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
            let payload = crate::message::DeltaOrFullState::Delta(vec![1, 2, 3]);
            crate::message::NetMessage::from(if v2 {
                crate::operations::update::UpdateMsg::BroadcastToV2 {
                    id,
                    key,
                    payload,
                    sender_summary_bytes: vec![4, 5],
                    covered: Default::default(),
                }
            } else {
                crate::operations::update::UpdateMsg::BroadcastTo {
                    id,
                    key,
                    payload,
                    sender_summary_bytes: vec![4, 5],
                }
            })
        };
        let mix = Arc::new(crate::node::network_bridge::outbound_message_mix::OutboundMix::new());

        let run_variant =
            |v2: bool, fail: bool, observe: Option<(ObservedSend, Option<StreamSendOutcome>)>| {
                let mix = &mix;
                async move {
                    let (sink, stats, telemetry): (PropagationSink, _, _) =
                        PropagationSink::for_test();
                    let mut conn: Box<dyn super::PeerConnectionApi> =
                        Box::new(RecordingConnection {
                            sent: Arc::new(parking_lot::Mutex::new(Vec::new())),
                            fail,
                            observe,
                        });
                    let result = super::handle_peer_channel_message(
                        &mut conn,
                        either::Left(broadcast(v2)),
                        mix,
                        &sink,
                        super::NativeWire::new(None, false),
                    )
                    .await;
                    // A stream's fate lands on a task of its own.
                    for _ in 0..100 {
                        tokio::task::yield_now().await;
                    }
                    let events = stats.events_for_test(key.id());
                    // The telemetry window gets exactly what the summary got.
                    for ev in Ev::ALL {
                        assert_eq!(
                            telemetry.propagation_event_for_test(ev),
                            events.get(ev),
                            "telemetry disagrees with the summary on {ev:?}"
                        );
                    }
                    (result, events)
                }
            };
        let run = |fail: bool, observe: Option<(ObservedSend, Option<StreamSendOutcome>)>| {
            run_variant(false, fail, observe)
        };

        let (r, e) = run(false, Some((ObservedSend::Short, None))).await;
        assert!(r.is_ok());
        assert_eq!(e.get(Ev::WireShort), 1, "{e:?}");

        let (_, e) = run(false, Some((ObservedSend::Unobserved, None))).await;
        assert_eq!(e.get(Ev::WireUnobserved), 1, "{e:?}");

        let (_, e) = run(
            false,
            Some((ObservedSend::Stream, Some(StreamSendOutcome::Delivered))),
        )
        .await;
        assert_eq!(e.get(Ev::WireStream), 1, "{e:?}");
        assert_eq!(e.get(Ev::WireStreamDelivered), 1, "{e:?}");

        let (_, e) = run(
            false,
            Some((
                ObservedSend::Stream,
                Some(StreamSendOutcome::EgressAbandoned),
            )),
        )
        .await;
        assert_eq!(e.get(Ev::WireStreamEgressAbandoned), 1, "{e:?}");

        let (_, e) = run(false, Some((ObservedSend::Stream, None))).await;
        assert_eq!(e.get(Ev::WireStreamFailed), 1, "unsignalled sender: {e:?}");

        let (r, e) = run(true, None).await;
        assert!(r.is_err());
        assert_eq!(e.get(Ev::WireSendFailed), 1, "{e:?}");
        assert_eq!(
            e.get(Ev::SendFailed),
            0,
            "a transport refusal is not the bridge's: {e:?}"
        );

        // The V2 wire variant (with a coverage list) is followed the same way.
        let (_, e) = run_variant(true, false, Some((ObservedSend::Short, None))).await;
        assert_eq!(e.get(Ev::WireShort), 1, "BroadcastToV2: {e:?}");

        // Not a broadcast: nothing is attributed.
        let (sink, stats, _) = PropagationSink::for_test();
        let mut conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: Arc::new(parking_lot::Mutex::new(Vec::new())),
            fail: false,
            observe: Some((ObservedSend::Short, None)),
        });
        super::handle_peer_channel_message(
            &mut conn,
            either::Left(hosting_announce()),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("send succeeds");
        let announced = freenet_stdlib::prelude::ContractInstanceId::new([1u8; 32]);
        assert_eq!(stats.events_for_test(&announced).get(Ev::WireShort), 0);
    }

    /// A failed broadcast stream is counted and logged at debug with its
    /// contract, never at WARN (#6143). It can fire once per stream under a
    /// bandwidth cap, which at WARN would bring back the per-event log volume
    /// #4252/#4272 removed; the release-build signal is the counter.
    #[tokio::test]
    async fn a_failed_broadcast_stream_is_counted_and_not_warned() {
        use crate::operations::update::propagation_stats::{
            PropagationEvent as Ev, PropagationSink,
        };
        use crate::test_utils::TestLogger;
        use crate::transport::{ObservedSend, StreamSendOutcome};

        let logger = TestLogger::new().capture_logs().with_level("debug").init();
        let id = freenet_stdlib::prelude::ContractInstanceId::new([63u8; 32]);
        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            id,
            freenet_stdlib::prelude::CodeHash::new([64u8; 32]),
        );
        let msg =
            crate::message::NetMessage::from(crate::operations::update::UpdateMsg::BroadcastTo {
                id: crate::message::Transaction::new::<crate::operations::update::UpdateMsg>(),
                key,
                payload: crate::message::DeltaOrFullState::Delta(vec![1]),
                sender_summary_bytes: vec![],
            });
        let (sink, stats, _) = PropagationSink::for_test();
        let mix = Arc::new(crate::node::network_bridge::outbound_message_mix::OutboundMix::new());
        let mut conn: Box<dyn super::PeerConnectionApi> = Box::new(RecordingConnection {
            sent: Arc::new(parking_lot::Mutex::new(Vec::new())),
            fail: false,
            observe: Some((ObservedSend::Stream, Some(StreamSendOutcome::Dropped))),
        });
        super::handle_peer_channel_message(
            &mut conn,
            either::Left(msg),
            &mix,
            &sink,
            super::NativeWire::new(None, false),
        )
        .await
        .expect("send succeeds");
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(stats.events_for_test(&id).get(Ev::WireStreamFailed), 1);
        let line = logger
            .logs()
            .into_iter()
            .find(|l| l.contains("UPDATE broadcast stream to peer failed"))
            .expect("the failure is logged at debug");
        assert!(line.contains(&id.to_string()), "names the contract: {line}");
        assert!(line.contains("wire_stream_failed"), "{line}");
        assert!(!line.contains("WARN"), "must not be a WARN: {line}");
    }

    /// Only this node's own CONNECT request as a joiner is ended at once
    /// when its target could not be connected (#5858); a relayed request and
    /// every other message keep their ops' own retry handling.
    #[test]
    fn only_an_unsent_connect_request_is_ended_at_once() {
        use crate::message::{NetMessage, NetMessageV1, NodeEvent, Transaction};
        use crate::operations::connect::{ConnectMsg, prepare_join_request};
        use crate::ring::{Location, PeerKeyLocation};
        use crate::transport::TransportKeypair;

        let peer = |port: u16| {
            PeerKeyLocation::new(
                TransportKeypair::new().public().clone(),
                std::net::SocketAddr::from(([127, 0, 0, 1], port)),
            )
        };
        let (me, other) = (peer(1), peer(4));
        let gateway = std::net::SocketAddr::from(([127, 0, 0, 1], 2));
        let tx = Transaction::new::<ConnectMsg>();
        let own_request = prepare_join_request(
            tx,
            &me,
            &peer(2),
            Location::new(0.5),
            10,
            &[],
            crate::operations::connect::native::NativeReadiness::current(),
        );
        let notice = |msg: ConnectMsg| {
            super::unsent_message_notice(
                &NetMessage::V1(NetMessageV1::Connect(msg)),
                tx,
                gateway,
                me.pub_key(),
            )
        };
        match notice(own_request) {
            Some(NodeEvent::TransactionOrphaned { tx: t, peer }) => {
                assert_eq!((t, peer), (tx, gateway));
            }
            other => panic!("an unsent CONNECT request must end its driver, got {other:?}"),
        }
        let relayed = prepare_join_request(
            tx,
            &other,
            &peer(2),
            Location::new(0.5),
            10,
            &[],
            crate::operations::connect::native::NativeReadiness::current(),
        );
        assert!(
            notice(relayed).is_none(),
            "a relayed request is not ours to end"
        );
        let observed = ConnectMsg::ObservedAddress {
            id: tx,
            address: std::net::SocketAddr::from(([127, 0, 0, 1], 3)),
        };
        assert!(notice(observed).is_none());
    }

    /// Both places that drop a message waiting for a connection report an
    /// unsent CONNECT (#5858): the resend waiter, only when it did not resend
    /// it, and the full/closed ConnectPeer dispatch (re-review N3), inline
    /// since that channel is the full one. Source pin: both run inside the
    /// event loop, which has no harness here.
    #[test]
    fn the_resend_waiter_reports_only_a_message_it_did_not_send() {
        let code = event_loop_code();
        let own = "&ctx.bridge.op_manager.ring.connection_manager.pub_key,";
        let notice = code
            .find(&format!(
                "letunsent_notice=unsent_message_notice(&msg_clone,tx,target_addr,{own});"
            ))
            .expect("the waiter must work out the notice before msg_clone is moved");
        let sent = code[notice..]
            .find("iflet(false,Some(notice))=(resent,unsent_notice){ifletErr(e)=bridge_sender.send_timeout(P2pBridgeEvent::NodeAction(notice),UNSENT_NOTICE_SEND_TIMEOUT,).await")
            .expect("the notice must go out only when the message was not resent");
        let resent_ok = code[notice..]
            .find("\"Failedtoreschedulemessageafterconnectionestablished\");}true}")
            .expect("a resent message must count as sent");
        assert!(resent_ok < sent);
        let dropped = code
            .find("overwhelmingtheeventloop.\");")
            .expect("the ConnectPeer full/closed branch");
        let inline = code[dropped..]
            .find(&format!(
                "ifunsent_message_notice(&msg,tx,target_addr,{own}).is_some(){{orphan_transaction(&mutstate,&ctx.bridge.op_manager.ring.live_tx_tracker,tx,target_addr,);}}"
            ))
            .expect("the full/closed branch must end an unsent CONNECT's driver");
        let cont = code[dropped..].find("continue;").expect("the branch ends");
        assert!(inline < cont, "before the branch moves on");
    }

    /// The event-loop function `run_event_listener_with_transport`, with all
    /// whitespace removed. Scoped to that function: a whole-file scrape could
    /// match a literal anywhere, including in these tests.
    fn event_loop_code() -> String {
        const SOURCE: &str = include_str!("p2p_protoc.rs");
        let signature = "async fn run_event_listener_with_transport(";
        let start = SOURCE.find(signature).expect("event-loop function renamed");
        let tests_at = SOURCE
            .find("\n#[cfg(test)]\npub(crate) mod tests")
            .expect("tests");
        assert!(start < tests_at, "the anchor must be production code");
        let open = start + SOURCE[start..].find('{').expect("function body");
        let bytes = SOURCE.as_bytes();
        let (mut depth, mut end) = (0i32, open);
        for (i, b) in bytes.iter().enumerate().skip(open) {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = i;
                        break;
                    }
                }
                _ => {}
            }
        }
        assert!(end > open && end < tests_at, "unbalanced body slice");
        SOURCE[open..end].split_whitespace().collect()
    }

    /// The event loop's dial for a message with no transport is `Gateway`
    /// for a gateway and `RingPeerNoTransport` otherwise.
    #[test]
    fn an_unconnected_dial_is_tagged_by_its_target() {
        use crate::transport::NatAttemptOrigin;
        assert_eq!(
            super::unconnected_dial_origin(true),
            NatAttemptOrigin::Gateway
        );
        assert_eq!(
            super::unconnected_dial_origin(false),
            NatAttemptOrigin::RingPeerNoTransport
        );
    }

    /// Source pin: the event loop's dial for a message with no connection
    /// is tagged by `unconnected_dial_origin` (the event loop has no harness
    /// here). The call must be the `origin:` field of that `ConnectPeer`,
    /// and the dial is UDP: only the connect op asks for a native one.
    #[test]
    fn the_unconnected_dial_uses_unconnected_dial_origin() {
        let code = event_loop_code();
        let dispatch = code
            .find("P2pBridgeEvent::NodeAction(NodeEvent::ConnectPeer{peer:target_peer.clone(),tx,callback,is_gw,")
            .expect("the unconnected-dial ConnectPeer");
        assert!(
            code[dispatch..].starts_with(
                "P2pBridgeEvent::NodeAction(NodeEvent::ConnectPeer{peer:target_peer.clone(),tx,callback,is_gw,origin:unconnected_dial_origin(is_configured_gw),transport:crate::operations::connect::native::DialTransport::Udp,}),"
            ),
            "the dial's origin must come from unconnected_dial_origin(is_configured_gw)"
        );
    }

    #[test]
    fn unresolvable_outbound_target_orphans_non_gossip_transaction() {
        let code = event_loop_code();
        let needle = "letSome(target_peer)=ctx.resolve_unconnected_outbound_target(tx,target_addr,&msg)else{ifis_outbound_request_awaiting_reply(&msg){orphan_transaction(&mutstate,&ctx.bridge.op_manager.ring.live_tx_tracker,tx,target_addr,);}continue;};";
        assert!(
            code.contains(needle),
            "OutboundMessageWithTarget None fallback must orphan unresolvable outbound requests so waiters wake immediately without killing live drivers on fire-and-forget replies"
        );
    }

    #[test]
    fn is_outbound_request_awaiting_reply_matches_only_reply_waiting_requests() {
        use std::net::SocketAddr;

        use crate::message::{NetMessage, NetMessageV1, Transaction};
        use crate::operations::{
            connect::ConnectMsg, get::GetMsg, put::PutMsg, subscribe::SubscribeMsg,
            update::UpdateMsg,
        };
        use crate::ring::{Location, PeerKeyLocation};
        use freenet_stdlib::prelude::{
            CodeHash, ContractCode, ContractContainer, ContractInstanceId, ContractKey,
            ContractWasmAPIVersion, Parameters, RelatedContracts, StateDelta, StateSummary,
            WrappedContract, WrappedState,
        };
        use std::sync::Arc;

        let tx = Transaction::new::<ConnectMsg>();
        let key = crate::transport::TransportKeypair::new().public().clone();
        let addr: SocketAddr = "198.51.100.240:9430".parse().unwrap();
        let req = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
            id: tx,
            payload: crate::operations::connect::ConnectRequest {
                desired_location: Location::from_address(&addr),
                joiner: PeerKeyLocation::new(key, addr),
                ttl: 4,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            },
        }));
        let rejected = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
            id: tx,
            desired_location: Location::from_address(&addr),
        }));
        let sub_tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([7u8; 32]);
        let code_hash = CodeHash::new([8u8; 32]);
        let contract_key = ContractKey::from_id_and_code(instance_id, code_hash);
        let get_tx = Transaction::new::<GetMsg>();
        let get_req = NetMessage::V1(NetMessageV1::Get(GetMsg::Request {
            id: get_tx,
            instance_id,
            fetch_contract: true,
            htl: 3,
            visited: crate::operations::VisitedPeers::new(&get_tx),
            subscribe: false,
        }));
        let get_fetch_code = NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode {
            id: get_tx,
            code_hash,
        }));
        let sub_req = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
            id: sub_tx,
            instance_id,
            htl: 3,
            visited: crate::operations::VisitedPeers::new(&sub_tx),
            is_renewal: false,
        }));
        let sub_resp = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            id: sub_tx,
            instance_id,
            result: crate::operations::subscribe::SubscribeMsgResult::NotFound,
            hop_count: 1,
        }));
        let put_tx = Transaction::new::<PutMsg>();
        let dummy_contract =
            ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                Arc::new(ContractCode::from(vec![1u8])),
                Parameters::from(vec![]),
            )));
        let put_req = NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
            id: put_tx,
            contract: dummy_contract,
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1u8; 4]),
            htl: 2,
            skip_list: std::collections::HashSet::new(),
        }));
        let put_req_streaming = NetMessage::V1(NetMessageV1::Put(PutMsg::RequestStreaming {
            id: put_tx,
            stream_id: crate::transport::StreamId::next(),
            contract_key,
            total_size: 1024,
            htl: 2,
            skip_list: std::collections::HashSet::new(),
            subscribe: false,
        }));
        let put_probe_req = NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest {
            id: put_tx,
            contract_key,
            summary: StateSummary::from(vec![1, 2, 3]),
            htl: 2,
            skip_list: std::collections::HashSet::new(),
        }));
        let put_req_code_hash = NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash {
            id: put_tx,
            key: contract_key,
            params: Parameters::from(vec![]),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1u8; 4]),
            htl: 2,
            skip_list: std::collections::HashSet::new(),
        }));
        let probe_reconcile = NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeReconcile {
            id: put_tx,
            key: contract_key,
            delta: StateDelta::from(vec![4, 5, 6]),
            htl: 2,
            skip_list: std::collections::HashSet::new(),
        }));
        let upd_tx = Transaction::new::<UpdateMsg>();
        let offer_state = NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
            id: upd_tx,
            key: contract_key,
            state_hash: [9u8; 32],
            total_size: 1024,
        }));
        let req_update = NetMessage::V1(NetMessageV1::Update(UpdateMsg::RequestUpdate {
            id: upd_tx,
            key: contract_key,
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1u8; 8]),
        }));
        let req_update_streaming =
            NetMessage::V1(NetMessageV1::Update(UpdateMsg::RequestUpdateStreaming {
                id: upd_tx,
                stream_id: crate::transport::StreamId::next(),
                key: contract_key,
                total_size: 1024,
            }));

        assert!(super::is_outbound_request_awaiting_reply(&req));
        assert!(super::is_outbound_request_awaiting_reply(&get_req));
        assert!(super::is_outbound_request_awaiting_reply(&get_fetch_code));
        assert!(super::is_outbound_request_awaiting_reply(&put_req));
        assert!(super::is_outbound_request_awaiting_reply(
            &put_req_streaming
        ));
        assert!(super::is_outbound_request_awaiting_reply(&put_probe_req));
        assert!(super::is_outbound_request_awaiting_reply(
            &put_req_code_hash
        ));
        assert!(super::is_outbound_request_awaiting_reply(&sub_req));
        assert!(!super::is_outbound_request_awaiting_reply(&rejected));
        assert!(!super::is_outbound_request_awaiting_reply(&sub_resp));
        assert!(!super::is_outbound_request_awaiting_reply(&probe_reconcile));
        assert!(!super::is_outbound_request_awaiting_reply(&offer_state));
        assert!(!super::is_outbound_request_awaiting_reply(&req_update));
        assert!(!super::is_outbound_request_awaiting_reply(
            &req_update_streaming
        ));
        assert!(!super::is_outbound_request_awaiting_reply(&NetMessage::V1(
            NetMessageV1::Aborted(tx)
        )));
    }

    /// A fake [`super::ContractPresenceOracle`] for testing
    /// [`super::collect_contract_states`] without standing up a real `Ring`.
    /// `hosting` and `subscribed` are the sets the node "knows"; everything
    /// else is locally unknown.
    struct FakePresence {
        hosting: std::collections::HashSet<freenet_stdlib::prelude::ContractKey>,
        subscribed: std::collections::HashSet<freenet_stdlib::prelude::ContractKey>,
    }

    impl super::ContractPresenceOracle for FakePresence {
        fn is_hosting_contract(&self, key: &freenet_stdlib::prelude::ContractKey) -> bool {
            self.hosting.contains(key)
        }
        fn is_subscribed(&self, key: &freenet_stdlib::prelude::ContractKey) -> bool {
            self.subscribed.contains(key)
        }
        fn hosting_contract_keys(&self) -> Vec<freenet_stdlib::prelude::ContractKey> {
            self.hosting.iter().copied().collect()
        }
        fn hosting_contract_size(&self, _key: &freenet_stdlib::prelude::ContractKey) -> u64 {
            42
        }
    }

    fn contract_key_from_seed(seed: u8) -> freenet_stdlib::prelude::ContractKey {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        let mut bytes = [0u8; 32];
        bytes[0] = seed;
        ContractKey::from_id_and_code(ContractInstanceId::new(bytes), CodeHash::new([0u8; 32]))
    }

    /// Regression for the `QueryNodeDiagnostics` explicit-`contract_keys`
    /// presence filter (companion to the #3945 web-subresource DoS gate).
    ///
    /// When the handler is asked about specific keys, `contract_states` must
    /// contain ONLY the keys the node actually has local presence for (hosts
    /// or subscribes) and must OMIT a requested key it neither hosts nor
    /// subscribes to. This is the `if !is_hosting && !is_subscribed { continue }`
    /// guard inside [`super::collect_contract_states`], which
    /// `path_handlers::is_locally_known` depends on: without it the handler
    /// would echo EVERY requested key back as "present", so the gate would
    /// treat every queried key as locally known and the DoS protection would
    /// be defeated. Load-bearing: reverting the guard to an unconditional
    /// insert makes the `unknown` assertion below fail.
    #[test]
    fn collect_contract_states_filters_unknown_explicit_keys() {
        let hosted = contract_key_from_seed(0x01);
        let subscribed = contract_key_from_seed(0x02);
        let unknown = contract_key_from_seed(0x03);

        let oracle = FakePresence {
            hosting: std::iter::once(hosted).collect(),
            subscribed: std::iter::once(subscribed).collect(),
        };

        // Ask explicitly about all three: one hosted, one subscribed, one
        // neither. The neither-key must be filtered out of the response.
        let states = super::collect_contract_states(&oracle, &[hosted, subscribed, unknown]);

        assert!(
            states.contains_key(&hosted.to_string()),
            "a hosted key must be reported as present (positive control)"
        );
        assert!(
            states.contains_key(&subscribed.to_string()),
            "a subscribed key must be reported as present (positive control)"
        );
        assert!(
            !states.contains_key(&unknown.to_string()),
            "a key the node neither hosts nor subscribes to MUST be omitted — \
             reporting it would defeat the #3945 local-presence gate"
        );
        assert_eq!(
            states.len(),
            2,
            "only the two locally-present keys may appear in contract_states"
        );
    }

    /// The empty-`contract_keys` branch of [`super::collect_contract_states`]
    /// still enumerates ALL hosting contracts (the pre-existing "dump
    /// everything" behavior the presence filter must NOT regress). Guards
    /// against a fix that over-filters and drops the empty-query enumeration.
    #[test]
    fn collect_contract_states_empty_query_returns_all_hosting() {
        let a = contract_key_from_seed(0x11);
        let b = contract_key_from_seed(0x12);
        let oracle = FakePresence {
            hosting: [a, b].into_iter().collect(),
            subscribed: std::collections::HashSet::new(),
        };

        let states = super::collect_contract_states(&oracle, &[]);
        assert_eq!(
            states.len(),
            2,
            "empty query must dump all hosting contracts"
        );
        assert!(states.contains_key(&a.to_string()));
        assert!(states.contains_key(&b.to_string()));
    }

    mod version_gate {
        use super::super::{
            HASH_FIRST_SUMMARIES_MIN_VERSION, SUMMARY_FIRST_PUT_MIN_VERSION,
            version_supports_hash_first_summaries, version_supports_summary_first_put,
        };

        // ---- Summary-first PUT probe/dispatch gate (#4642) ----
        // Same fail-closed semantics as the SubscribeHint gate. This is the
        // emission gate the originator's PUT driver consults before sending
        // the `PutMsg::ProbeRequest` / `ProbeResponse` / `ProbeReconcile`
        // variants (this PR wires that emission); the tests assert the gate
        // is correct in isolation.

        // Mirrors the production `SUMMARY_FIRST_PUT_MIN_VERSION`: the probe
        // variants + handler first ship together in 0.2.95 (this PR), so the
        // floor is (0, 2, 95). No released version carries the variants inert.
        const SF_FLOOR: (u8, u8, u16) = (0, 2, 95);

        /// The mixed-version interop guarantee, expressed at the gate: an
        /// UNKNOWN remote version fails closed, so a summary-first-capable
        /// node NEVER emits the probe to a peer whose version it hasn't
        /// captured (it would fail to deserialize the appended tag and drop
        /// the connection). This is the "old peer never receives the probe"
        /// property that keeps the appended wire variants additive-safe.
        #[test]
        fn summary_first_unknown_remote_version_fails_closed() {
            assert!(!version_supports_summary_first_put(None, SF_FLOOR));
        }

        /// A pre-floor peer (older than the release that first carries the
        /// probe variants) is never sent the probe — it could not decode it.
        /// `(0, 2, 94)` is explicitly included: it is the HIGHEST already-
        /// released version, and it does NOT carry the probe variants (they
        /// first ship in 0.2.95, this PR — the earlier scaffolding PR #4718
        /// never merged). So a 0.2.94 peer must be rejected just like any
        /// other pre-floor peer; a probe would fail to decode and drop the
        /// connection.
        #[test]
        fn summary_first_older_remote_version_is_rejected() {
            assert!(!version_supports_summary_first_put(
                Some((0, 2, 94)),
                SF_FLOOR
            ));
            assert!(!version_supports_summary_first_put(
                Some((0, 2, 93)),
                SF_FLOOR
            ));
            assert!(!version_supports_summary_first_put(
                Some((0, 2, 92)),
                SF_FLOOR
            ));
            assert!(!version_supports_summary_first_put(
                Some((0, 1, 40)),
                SF_FLOOR
            ));
        }

        /// A peer at or above the floor understands the appended variants
        /// and may receive the probe. Both-sides-capable is the activation
        /// condition (ramps with fleet upgrade, SubscribeHint model).
        #[test]
        fn summary_first_equal_or_newer_remote_version_is_accepted() {
            assert!(version_supports_summary_first_put(
                Some((0, 2, 95)),
                SF_FLOOR
            ));
            assert!(version_supports_summary_first_put(
                Some((0, 3, 0)),
                SF_FLOOR
            ));
            assert!(version_supports_summary_first_put(
                Some((1, 0, 0)),
                SF_FLOOR
            ));
        }

        /// The hash-first summary gate (#4965), same three properties as the
        /// summary-first PUT gate above and for the same reason: a peer that
        /// predates `InterestMessage::SummaryDigests` cannot deserialize the
        /// appended variant index and drops the connection.
        ///
        /// Covers the mixed-version rollout window explicitly: 0.2.115 is the
        /// last release with neither variant, and during the 0-4h staggered
        /// rollout most of the fleet is exactly there.
        #[test]
        fn hash_first_summaries_gate_fails_closed_and_discriminates() {
            const HF_FLOOR: (u8, u8, u16) = (0, 2, 116);

            assert!(
                !version_supports_hash_first_summaries(None, HF_FLOOR),
                "unknown remote version must fail CLOSED"
            );
            assert!(
                !version_supports_hash_first_summaries(Some((0, 2, 115)), HF_FLOOR),
                "0.2.115 is the last release WITHOUT the variants; a \
                 SummaryDigests sent to it fails to decode and drops the \
                 connection"
            );
            assert!(!version_supports_hash_first_summaries(
                Some((0, 1, 40)),
                HF_FLOOR
            ));
            assert!(
                version_supports_hash_first_summaries(Some((0, 2, 116)), HF_FLOOR),
                "the floor release carries both variants and their handlers"
            );
            assert!(version_supports_hash_first_summaries(
                Some((0, 3, 0)),
                HF_FLOOR
            ));
            assert!(version_supports_hash_first_summaries(
                Some((1, 0, 0)),
                HF_FLOOR
            ));

            // Wired to the production constant, not just the test floor.
            assert!(!version_supports_hash_first_summaries(
                None,
                HASH_FIRST_SUMMARIES_MIN_VERSION
            ));
            assert!(version_supports_hash_first_summaries(
                Some(HASH_FIRST_SUMMARIES_MIN_VERSION),
                HASH_FIRST_SUMMARIES_MIN_VERSION
            ));
        }

        /// The production floor const is wired to the same fail-closed
        /// predicate (guards against a future refactor that swaps the
        /// predicate for one that admits `None`).
        #[test]
        fn summary_first_production_floor_fails_closed_on_unknown() {
            assert!(!version_supports_summary_first_put(
                None,
                SUMMARY_FIRST_PUT_MIN_VERSION
            ));
            // A peer exactly at the production floor qualifies.
            assert!(version_supports_summary_first_put(
                Some(SUMMARY_FIRST_PUT_MIN_VERSION),
                SUMMARY_FIRST_PUT_MIN_VERSION
            ));
        }
    }

    /// Regression test for message loss during shutdown.
    ///
    /// This test validates the drain-before-shutdown pattern that prevents message loss
    /// when an error occurs during select! wait. The bug scenario:
    ///
    /// 1. Listener enters select! waiting for inbound/outbound
    /// 2. Message is queued to the channel while select! is waiting
    /// 3. Error occurs (e.g., connection timeout, deserialize failure)
    /// 4. select! returns with the error
    /// 5. BUG: Without drain, we return immediately and the queued message is lost
    /// 6. FIX: Drain pending messages before returning
    ///
    /// This test simulates the pattern by:
    /// - Having a "listener" that waits on select! then encounters an error
    /// - Sending messages during the wait period
    /// - Verifying all messages are processed (drained) before exit
    #[tokio::test]
    async fn test_drain_before_shutdown_prevents_message_loss() {
        let (tx, mut rx) = mpsc::channel::<String>(10);
        let processed = Arc::new(AtomicUsize::new(0));
        let processed_clone = processed.clone();

        // Simulate peer_connection_listener pattern
        let listener = GlobalExecutor::spawn(async move {
            // Drain-then-select loop (simplified)
            loop {
                // Phase 1: Drain pending messages (like the loop at start of peer_connection_listener)
                loop {
                    match rx.try_recv() {
                        Ok(msg) => {
                            tracing::debug!("Drained message: {}", msg);
                            processed_clone.fetch_add(1, Ordering::SeqCst);
                        }
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => return,
                    }
                }

                // Phase 2: Wait for new messages or "error" (simulated by timeout)
                tokio::select! {
                    msg = rx.recv() => {
                        match msg {
                            Some(m) => {
                                tracing::debug!("Received via select: {}", m);
                                processed_clone.fetch_add(1, Ordering::SeqCst);
                            }
                            None => return, // Channel closed
                        }
                    }
                    // Simulate error condition (e.g., connection timeout)
                    _ = sleep(Duration::from_millis(50)) => {
                        tracing::debug!("Simulated error occurred");

                        // CRITICAL: This is the fix - drain before shutdown
                        // Without this, messages queued during the 50ms wait would be lost
                        let mut drained = 0;
                        while let Ok(msg) = rx.try_recv() {
                            tracing::debug!("Drain before shutdown: {}", msg);
                            processed_clone.fetch_add(1, Ordering::SeqCst);
                            drained += 1;
                        }
                        tracing::debug!("Drained {} messages before shutdown", drained);
                        return;
                    }
                }
            }
        });

        // Send messages with timing that causes them to arrive DURING the select! wait
        // This is the race condition that causes message loss without the drain
        GlobalExecutor::spawn(async move {
            // Wait for listener to enter select!
            sleep(Duration::from_millis(10)).await;

            // Send messages while listener is in select! waiting
            for i in 0..5 {
                tx.send(format!("msg{}", i)).await.unwrap();
                sleep(Duration::from_millis(5)).await;
            }
            // Don't close the channel - let the timeout trigger the "error"
        });

        // Wait for listener to complete
        let result = timeout(Duration::from_millis(200), listener).await;
        assert!(result.is_ok(), "Listener should complete");

        // All 5 messages should have been processed
        let count = processed.load(Ordering::SeqCst);
        assert_eq!(
            count, 5,
            "All messages should be processed (drained before shutdown). Got {} instead of 5. \
             If this fails, messages are being lost during the error-exit drain.",
            count
        );
    }

    /// Test that demonstrates what happens WITHOUT the drain (the bug we're preventing).
    /// This test intentionally shows the failure mode when drain is missing.
    ///
    /// The key is to ensure messages are queued AFTER select! starts but the error
    /// fires immediately, so select! returns with error before processing the messages.
    #[tokio::test]
    async fn test_message_loss_without_drain() {
        let (tx, mut rx) = mpsc::channel::<String>(10);
        let processed = Arc::new(AtomicUsize::new(0));
        let processed_clone = processed.clone();

        // Signal when listener is ready for messages
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();

        // Buggy listener - NO drain before shutdown (demonstrates the bug)
        let listener = GlobalExecutor::spawn(async move {
            // Drain at loop start (the original PR #2255 fix)
            loop {
                match rx.try_recv() {
                    Ok(msg) => {
                        tracing::debug!("Drained message: {}", msg);
                        processed_clone.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => return,
                }
            }

            // Signal that we're about to enter select! and then immediately timeout
            assert!(ready_tx.send(()).is_ok(), "ready_tx receiver dropped");

            // Immediate timeout to simulate error - messages sent after this starts are lost
            tokio::select! {
                biased; // Ensure timeout wins if both are ready
                _ = sleep(Duration::from_millis(1)) => {
                    tracing::debug!("Error occurred - BUG: returning without drain!");
                    // BUG: No drain here! Messages queued during this 1ms window are lost.
                }
                msg = rx.recv() => {
                    if let Some(m) = msg {
                        tracing::debug!("Received via select: {}", m);
                        processed_clone.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        });

        // Wait for listener to be ready, then immediately send messages
        let _ready = ready_rx.await;

        // Send messages - these arrive while select! is running with a very short timeout
        // Some or all will be lost because we return without draining
        for i in 0..5 {
            let _sent = tx.send(format!("msg{}", i)).await;
        }

        let _listener_result = timeout(Duration::from_millis(100), listener).await;

        // Without the drain fix, messages are lost
        let count = processed.load(Ordering::SeqCst);
        // The listener exits immediately due to timeout, so no messages should be processed
        assert!(
            count < 5,
            "Without drain, messages should be lost. Got {} (expected < 5). \
             This test validates the bug exists when drain is missing.",
            count
        );
    }

    /// Regression guard for #4057: `EventListenerState::Drop` must record one
    /// `pending_op_remove` per resident entry, otherwise non-Shutdown exit paths
    /// (simulation `handle.abort()`, etc.) leave `inserts - removes` inflated
    /// and trip `test_pending_op_results_bounded` (#3100).
    #[test]
    fn event_listener_state_drop_records_remaining_pending_op_removes() {
        use crate::config::GlobalTestMetrics;
        use crate::message::Transaction;

        let removes_before = GlobalTestMetrics::pending_op_removes();

        let mut state = super::EventListenerState::new();
        for _ in 0..3 {
            let (callback, _rx) = mpsc::channel(1);
            state
                .pending_op_results
                .insert(Transaction::ttl_transaction(), callback);
        }
        drop(state);

        assert_eq!(
            GlobalTestMetrics::pending_op_removes() - removes_before,
            3,
            "Drop must record one pending_op_remove per resident entry"
        );
    }

    /// Regression guard for #4154: `handle_orphaned_transactions` must not
    /// revert to a logging-only stub. If a future refactor renames the
    /// helper, update both the call site and this guard together.
    #[test]
    fn handle_orphaned_transactions_wakes_parked_drivers() {
        let src = include_str!("p2p_protoc.rs");
        let handler_start = src
            .find("pub(crate) async fn handle_orphaned_transactions(")
            .expect("handle_orphaned_transactions must exist");
        // Bound the body at the next `\n    }\n` — `async fn` impl methods
        // close at indent level 4.
        let body_after = &src[handler_start..];
        let end = body_after
            .find("\n    }\n")
            .expect("handle_orphaned_transactions must close cleanly");
        let body = &body_after[..end];
        assert!(
            body.contains("notify_orphaned_transaction"),
            "handle_orphaned_transactions must call \
             notify_orphaned_transaction to wake parked drivers (#4154/#4313). \
             Found body:\n{body}"
        );
    }

    /// Boundary case: dropping an empty state must not record spurious removes.
    #[test]
    fn event_listener_state_drop_empty_records_nothing() {
        use crate::config::GlobalTestMetrics;

        let removes_before = GlobalTestMetrics::pending_op_removes();
        drop(super::EventListenerState::new());
        assert_eq!(GlobalTestMetrics::pending_op_removes(), removes_before);
    }

    /// Test that connection_id generation produces unique, monotonically increasing IDs.
    #[test]
    fn test_connection_id_uniqueness() {
        let id1 = super::next_connection_id();
        let id2 = super::next_connection_id();
        let id3 = super::next_connection_id();
        assert!(id2 > id1, "IDs must be monotonically increasing");
        assert!(id3 > id2, "IDs must be monotonically increasing");
    }

    /// Validates the stale TransportClosed detection pattern: when a connection is
    /// replaced (peer reconnected with new identity), a TransportClosed from the old
    /// listener (mismatched connection_id) must not remove the replacement entry.
    #[test]
    fn test_stale_transport_closed_detection() {
        use std::collections::BTreeMap;
        use std::net::SocketAddr;

        let addr: SocketAddr = "1.2.3.4:5678".parse().unwrap();
        let mut connections: BTreeMap<SocketAddr, super::ConnectionEntry> = BTreeMap::new();

        // Insert initial connection (id=10), then replace with new one (id=20)
        let (tx1, _rx1) = mpsc::channel(1);
        connections.insert(
            addr,
            super::ConnectionEntry {
                sender: tx1,
                identity: Default::default(),
                receipt: None,
                connection_id: 10,
                created_at: Instant::now(),
                link_use: super::zombie_sweep::LinkUseStamp::new(Instant::now()),
                remote_version: None,
                native: false,
                frame_seen: true,
                promoted: false,
                _peer_stats: None,
            },
        );
        let (tx2, _rx2) = mpsc::channel(1);
        connections.insert(
            addr,
            super::ConnectionEntry {
                sender: tx2,
                identity: Default::default(),
                receipt: None,
                connection_id: 20,
                created_at: Instant::now(),
                link_use: super::zombie_sweep::LinkUseStamp::new(Instant::now()),
                remote_version: None,
                native: false,
                frame_seen: true,
                promoted: false,
                _peer_stats: None,
            },
        );

        // Stale TransportClosed (id=10) should not match the current entry (id=20)
        let current = connections.get(&addr).unwrap();
        assert_ne!(current.connection_id, 10, "stale event must not match");
        assert_eq!(current.connection_id, 20);

        // Current TransportClosed (id=20) should match and allow removal
        assert_eq!(current.connection_id, 20, "current event must match");
        connections.remove(&addr);
        assert!(!connections.contains_key(&addr));
    }

    // ============ Zombie detection tests ============

    const TEST_TRANSIENT_TTL: Duration = Duration::from_secs(30);
    // With TTL=30s: zombie_threshold=90s, absolute_zombie_threshold=180s

    /// A transport whose remote has sent no request since it was established.
    /// Every test below uses this, so each keeps its pre-#5654 meaning: for such
    /// a transport the idle-time thresholds are exactly the old age thresholds.
    /// The #5654 behaviour is tested in `zombie_sweep::tests`.
    fn never_used(age: Duration) -> super::TransportActivity {
        super::TransportActivity::never_used(age)
    }

    #[test]
    fn test_zombie_detection_ignores_young_connections() {
        // Connection younger than zombie threshold (90s) should never be a zombie
        let elapsed = Duration::from_secs(60);
        assert!(
            !super::is_zombie(never_used(elapsed), false, false, false, TEST_TRANSIENT_TTL),
            "Young connection should not be zombie"
        );
    }

    #[test]
    fn test_zombie_detection_ignores_ring_connections() {
        // In-ring connection should never be a zombie regardless of age
        let elapsed = Duration::from_secs(400);
        assert!(
            !super::is_zombie(never_used(elapsed), true, false, false, TEST_TRANSIENT_TTL),
            "Ring connection should not be zombie"
        );
    }

    #[test]
    fn test_zombie_detection_catches_old_unpromoted() {
        // Old connection that isn't in ring, no pending → zombie
        let elapsed = Duration::from_secs(91); // > 90s
        assert!(
            super::is_zombie(never_used(elapsed), false, false, false, TEST_TRANSIENT_TTL),
            "Old unpromoted connection should be zombie"
        );
    }

    #[test]
    fn test_zombie_detection_ignores_pending_reservation() {
        // Old connection not in ring, but has pending reservation → not zombie (under absolute)
        let elapsed = Duration::from_secs(120); // > 90s but < 180s
        assert!(
            !super::is_zombie(never_used(elapsed), false, true, false, TEST_TRANSIENT_TTL),
            "Connection with pending reservation below absolute threshold should not be zombie"
        );
    }

    #[test]
    fn test_zombie_absolute_threshold_overrides_pending() {
        // Connection 181s old, has_pending=true, not in ring → IS zombie
        // The absolute threshold (180s) overrides has_pending
        let elapsed = Duration::from_secs(181);
        assert!(
            super::is_zombie(never_used(elapsed), false, true, false, TEST_TRANSIENT_TTL),
            "Absolute threshold should override has_pending"
        );
    }

    #[test]
    fn test_zombie_absolute_threshold_spares_ring() {
        // Connection 181s old, in_ring=true → NOT zombie
        let elapsed = Duration::from_secs(181);
        assert!(
            !super::is_zombie(never_used(elapsed), true, true, false, TEST_TRANSIENT_TTL),
            "Ring connection should never be zombie even past absolute threshold"
        );
    }

    #[test]
    fn test_zombie_boundary_exactly_at_threshold() {
        // Exactly 90s, no pending, not in ring → NOT zombie (uses > not >=)
        assert!(!super::is_zombie(
            never_used(Duration::from_secs(90)),
            false,
            false,
            false,
            TEST_TRANSIENT_TTL
        ));
    }

    #[test]
    fn test_zombie_boundary_exactly_at_absolute() {
        // Exactly 180s, has_pending, not in ring → NOT zombie (uses > not >=)
        assert!(!super::is_zombie(
            never_used(Duration::from_secs(180)),
            false,
            true,
            false,
            TEST_TRANSIENT_TTL
        ));
    }

    #[test]
    fn test_zombie_detection_ignores_gateway_connections() {
        // Gateway connections are intentionally transient and should not be
        // classified as zombies within the 1-hour gateway exemption (#3595).
        let elapsed = Duration::from_secs(400); // Well past normal absolute threshold (180s)
        assert!(
            !super::is_zombie(never_used(elapsed), false, false, true, TEST_TRANSIENT_TTL),
            "Gateway connection should not be zombie within exemption window"
        );

        // But truly stale gateway connections (>1 hour) ARE cleaned up.
        let stale = Duration::from_secs(3601);
        assert!(
            super::is_zombie(never_used(stale), false, false, true, TEST_TRANSIENT_TTL),
            "Gateway connection past 1-hour cap should be zombie"
        );
    }

    #[test]
    fn test_zombie_thresholds_scale_with_ttl() {
        // With larger TTL (120s, as used in tests), thresholds scale:
        // zombie_threshold=360s, absolute=720s
        let large_ttl = Duration::from_secs(120);
        // 200s: not zombie even without pending (< 360s)
        assert!(!super::is_zombie(
            never_used(Duration::from_secs(200)),
            false,
            false,
            false,
            large_ttl
        ));
        // 400s: zombie without pending (> 360s)
        assert!(super::is_zombie(
            never_used(Duration::from_secs(400)),
            false,
            false,
            false,
            large_ttl
        ));
        // 400s with pending: not zombie (< 720s)
        assert!(!super::is_zombie(
            never_used(Duration::from_secs(400)),
            false,
            true,
            false,
            large_ttl
        ));
        // 721s: zombie even with pending (> 720s)
        assert!(super::is_zombie(
            never_used(Duration::from_secs(721)),
            false,
            true,
            false,
            large_ttl
        ));
    }

    // ──────────────────────────────────────────────────────────
    // Regression tests for #4145: the event loop must not stall
    // indefinitely on a single congested peer when dispatching
    // StreamSend / PipeStream. Pre-fix these branches called
    // `peer_connection.sender.send(...).await` with no timeout, so
    // a wedged peer's full per-connection mpsc could freeze the
    // whole p2p_protoc event loop — exactly the symptom seen on
    // the nova / vega gateways on 2026-05-24.
    // ──────────────────────────────────────────────────────────

    /// Behavioral pin: the `reserve()` + `timeout(500 ms)` pattern
    /// used in the StreamSend / PipeStream dispatch branches must
    /// return `Err(_timeout)` when the per-peer channel is saturated,
    /// and must do so within a bounded window (timeout + slack).
    ///
    /// If this fails, either:
    ///   - someone reverted the timeout in p2p_protoc.rs::StreamSend / PipeStream
    ///   - or tokio's mpsc reserve semantics changed
    /// Either way, the event loop is once again exposed to the wedge.
    #[tokio::test]
    async fn peer_send_timeout_drops_when_channel_saturated() {
        // Use the same 500 ms ceiling encoded in the SEND_TIMEOUT
        // constant of StreamSend / PipeStream (kept in sync by
        // `stream_send_branch_uses_timed_reserve_pattern` below).
        const SEND_TIMEOUT: Duration = Duration::from_millis(500);
        // 1-deep channel so we can saturate it with a single message.
        let (tx, _rx) = mpsc::channel::<u32>(1);
        tx.try_send(0).expect("first send must succeed");

        let start = Instant::now();
        let result = timeout(SEND_TIMEOUT, tx.reserve()).await;
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "reserve must time out when channel is saturated"
        );
        assert!(
            elapsed >= SEND_TIMEOUT,
            "must wait the full {SEND_TIMEOUT:?} before giving up, waited {elapsed:?}"
        );
        // Generous slack for slow CI runners (release_pending_op_slot test
        // allows a similar margin). The key invariant is "bounded", not
        // "exactly N ms".
        assert!(
            elapsed < SEND_TIMEOUT + Duration::from_millis(500),
            "must not block significantly past {SEND_TIMEOUT:?}, took {elapsed:?}"
        );
    }

    /// Behavioral pin: when `reserve()` succeeds before the timeout
    /// fires (transient congestion that clears in <500 ms), the
    /// dispatch proceeds normally — we don't accidentally drop the
    /// stream fragment in the fast path.
    #[tokio::test]
    async fn peer_send_succeeds_when_consumer_drains_in_time() {
        const SEND_TIMEOUT: Duration = Duration::from_millis(500);
        let (tx, mut rx) = mpsc::channel::<u32>(1);
        tx.try_send(0).expect("first send must succeed");

        // Drain the slot after a short delay so reserve completes
        // before the timeout fires.
        let consumer = GlobalExecutor::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            rx.recv().await.expect("must drain pre-filled entry");
            rx.recv().await.expect("must receive reserved value")
        });

        let result = timeout(SEND_TIMEOUT, tx.reserve()).await;
        let permit = result
            .expect("reserve must complete within timeout")
            .expect("channel must be open");
        permit.send(42u32);

        let received = consumer.await.expect("consumer task must succeed");
        assert_eq!(received, 42, "reserved permit must deliver our value");
    }

    /// Load-bearing invariant for #4145: when the per-peer channel is
    /// saturated and the dispatch times out, the StreamSend branch MUST
    /// signal `completion_tx` so the broadcast queue's semaphore permit
    /// releases immediately instead of being held for up to
    /// `STREAM_PERMIT_HOLD` (120 s) of the stream completion wait. This is the
    /// entire reason the dispatch uses `reserve()`
    /// (so we retain ownership of `completion_tx`) instead of
    /// `timeout(send())` (which moves it into the dropped future).
    ///
    /// This test pins the *pattern* — production code is exercised by
    /// the source-scrape pin `stream_send_branch_uses_timed_reserve_pattern`.
    /// A behavioural mismatch between the two is a CI failure here, not
    /// a production stall of up to 120 s per send.
    #[tokio::test]
    async fn stream_send_pattern_fires_completion_tx_on_timeout() {
        use crate::transport::StreamSendOutcome;
        const SEND_TIMEOUT: Duration = Duration::from_millis(100);
        let (tx, _rx) = mpsc::channel::<u32>(1);
        tx.try_send(0).expect("first send must succeed");

        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel::<StreamSendOutcome>();

        // Mirror the StreamSend dispatch pattern:
        //   reserve() → permit OR closed OR timeout
        // The timeout branch MUST signal completion_tx (we retain
        // ownership because reserve() never consumed it). Post-#4235 the
        // signal carries `Dropped` because the fragment was NOT delivered.
        match tokio::time::timeout(SEND_TIMEOUT, tx.reserve()).await {
            Ok(Ok(_permit)) => {
                // Wouldn't happen in this test (channel saturated), but
                // the production happy path passes completion_tx into
                // the message and the receiver task fires it.
                panic!("reserve unexpectedly succeeded on saturated channel");
            }
            Ok(Err(_closed)) => {
                let _ignored = completion_tx.send(StreamSendOutcome::Dropped);
            }
            Err(_timeout) => {
                let _ignored = completion_tx.send(StreamSendOutcome::Dropped);
            }
        }

        let signal = timeout(Duration::from_millis(50), completion_rx).await;
        assert!(
            matches!(signal, Ok(Ok(StreamSendOutcome::Dropped))),
            "completion_tx must be fired on the dispatch timeout path so the \
             broadcast queue releases its permit immediately (not after \
             stream completion timeout). Got {signal:?}"
        );
    }

    /// Source-scrape regression guard for #4145. If a future refactor
    /// removes the `tokio::time::timeout(SEND_TIMEOUT, … .reserve())`
    /// pattern from the StreamSend dispatch branch, fail loudly.
    /// Pin the *dispatch pattern*, not the surrounding logic, so that
    /// reasonable refactors (renaming locals, moving the match arm)
    /// still pass.
    ///
    /// Also pins that the branch contains a `completion_tx` fire path
    /// outside the success arm — the load-bearing invariant tested
    /// behaviourally by `stream_send_pattern_fires_completion_tx_on_timeout`.
    #[test]
    fn stream_send_branch_uses_timed_reserve_pattern() {
        let src = include_str!("p2p_protoc.rs");
        // Locate the StreamSend dispatch branch in the event loop.
        let needle = "ConnEvent::StreamSend {";
        let mut occurrences = src.match_indices(needle);
        // The first occurrence is the event-loop dispatch branch we
        // care about (the second is inside the re-wrap when we
        // forward the message to the peer connection). Take the first.
        let (idx, _) = occurrences
            .next()
            .expect("StreamSend branch must exist in p2p_protoc.rs");
        // Tight window: bound at the next `ConnEvent::PipeStream {`
        // declaration (the immediately-following match arm). Falling
        // back to a generous fixed window prevents the test from
        // breaking on unrelated refactors that move PipeStream around,
        // but the tight bound is the primary scoping mechanism.
        let pipe_stream_needle = "ConnEvent::PipeStream {";
        let pipe_stream_rel = src[idx..]
            .find(pipe_stream_needle)
            .expect("PipeStream branch must follow StreamSend in p2p_protoc.rs");
        let window_end = idx + pipe_stream_rel;
        let body = &src[idx..window_end];
        assert!(
            body.contains("tokio::time::timeout("),
            "StreamSend dispatch must wrap the peer send in a timeout — \
             see #4145 (gateway wedge). Body:\n{body}"
        );
        assert!(
            body.contains(".reserve()"),
            "StreamSend dispatch must use `reserve()` (not `send().await`) \
             so we keep ownership of completion_tx on the timeout path. \
             See #4145. Body:\n{body}"
        );
        assert!(
            body.contains("SEND_TIMEOUT"),
            "StreamSend dispatch must define a named SEND_TIMEOUT constant \
             so the bound is greppable. See #4145. Body:\n{body}"
        );
        // Split so this file's text holds no extra mention of the seam module,
        // which `seam_module_and_every_outside_reference_are_cfg_gated` counts.
        assert!(
            body.contains(concat!("reply_key_fault_", "injection::outbound_embedded(")),
            "StreamSend dispatch must pass the header copy in the first fragment \
             through the reply-key test seam. Body:\n{body}"
        );
        // Load-bearing invariant: ALL THREE non-success arms (closed /
        // timeout / no-connection) MUST signal `completion_tx` so the
        // broadcast queue's semaphore permit releases immediately.
        // Per-arm count instead of a single match: a refactor that
        // drops just the timeout arm's fire (the one #4145 added)
        // would otherwise silently reintroduce a stall of up to
        // `STREAM_PERMIT_HOLD` (120 s) per send.
        //
        // Post-#4235 the signal carries a `StreamSendOutcome` instead
        // of `()`, and every drop arm reports `Dropped` so the broadcast queue
        // releases the permit WITHOUT treating the drop as a delivery. Counting
        // `Dropped` fires here pins both invariants at once: a regression that
        // dropped an arm OR that mislabeled a drop arm as `Delivered` (the
        // exact conflation #4235 fixed) trips this assertion. Tested
        // behaviourally by `stream_send_pattern_fires_completion_tx_on_timeout`.
        let fire_count = body.matches("tx.send(StreamSendOutcome::Dropped)").count();
        assert_eq!(
            fire_count, 3,
            "StreamSend dispatch must signal completion_tx with \
             StreamSendOutcome::Dropped in all three non-success arms \
             (closed / timeout / no-connection) — found {fire_count} such \
             occurrences, expected exactly 3. If you REMOVED one, a refactor \
             reintroduced the stream completion timeout stall (#4145). \
             If you relabeled a drop arm as Delivered, you reintroduced the \
             delivery/permit conflation (#4235). If you ADDED a new arm with \
             its own fire, bump this count to match. Body:\n{body}"
        );
    }

    /// Source-scrape regression guard for #4145 — PipeStream variant.
    /// Same rationale as `stream_send_branch_uses_timed_reserve_pattern`.
    /// Tight scoping bounded at the next match arm (`ConnEvent::ClosedChannel`)
    /// so the assertion can't bleed into unrelated code if PipeStream is
    /// later reordered or expanded.
    #[test]
    fn pipe_stream_branch_uses_timed_reserve_pattern() {
        let src = include_str!("p2p_protoc.rs");
        let needle = "ConnEvent::PipeStream {";
        let mut occurrences = src.match_indices(needle);
        let (idx, _) = occurrences
            .next()
            .expect("PipeStream branch must exist in p2p_protoc.rs");
        // Bound at the next match arm — `ConnEvent::ClosedChannel(...)`
        // immediately follows PipeStream in the event-loop dispatch.
        let closed_channel_rel = src[idx..]
            .find("ConnEvent::ClosedChannel(")
            .expect("ClosedChannel branch must follow PipeStream in p2p_protoc.rs");
        let window_end = idx + closed_channel_rel;
        let body = &src[idx..window_end];
        assert!(
            body.contains("tokio::time::timeout("),
            "PipeStream dispatch must wrap the peer send in a timeout — see #4145. Body:\n{body}"
        );
        assert!(
            body.contains(".reserve()"),
            "PipeStream dispatch must use `reserve()` instead of `send().await` — \
             see #4145. Body:\n{body}"
        );
        // Split so this file's text holds no extra mention of the seam module,
        // which `seam_module_and_every_outside_reference_are_cfg_gated` counts.
        assert!(
            body.contains(concat!("reply_key_fault_", "injection::outbound_embedded(")),
            "PipeStream dispatch must pass the header copy in the first fragment \
             through the reply-key test seam. Body:\n{body}"
        );
    }

    /// Source-scrape regression guard for #4549. The inline diagnostics
    /// `QuerySubscriptions` queries on the network event loop must be BOUNDED by
    /// `QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT` and must NOT propagate the contract
    /// handler's result with `?`. The original bug was a bare
    /// `notify_contract_handler(QuerySubscriptions ...).await?`: under
    /// contract-executor saturation it returned `NoEvHandlerResponse` after the
    /// 300s handler timeout, which killed the entire network event listener
    /// ("Network event listener exited: no response received from handler") and
    /// took the gateway network-dead with no self-recovery.
    #[test]
    fn query_subscriptions_diagnostics_bounded_and_non_fatal() {
        let src = include_str!("p2p_protoc.rs");
        // Built at runtime so this test's own source can't self-match the needle.
        let needle = concat!("ContractHandlerEvent::", "QuerySubscriptions {");
        let sites: Vec<usize> = src.match_indices(needle).map(|(i, _)| i).collect();
        // The handler query now lives in exactly ONE place — the bounded helper
        // `query_app_subscriptions_bounded`. Re-inlining it into an event-loop arm
        // (the #4549 regression shape) would add a site and fail this assert.
        assert_eq!(
            sites.len(),
            1,
            "the QuerySubscriptions handler query must live only in \
             query_app_subscriptions_bounded, found {} sites",
            sites.len()
        );
        let idx = sites[0];
        // Non-fatal: no `?`-propagation on the handler result (char-based window so
        // a multi-byte char in nearby comments can't panic the slice).
        let forward: String = src[idx..].chars().take(220).collect();
        assert!(
            !forward.contains(".await?"),
            "the QuerySubscriptions handler query must not use the fatal `.await?` — a per-op \
             handler timeout must never kill the network event listener (#4549). Near:\n{forward}"
        );
        // Bounded: wrapped in `timeout(QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT, ..)`.
        let before = &src[..idx];
        let bounded = before
            .rfind("timeout(")
            .is_some_and(|tp| src[tp..idx].contains("QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT"));
        assert!(
            bounded,
            "the QuerySubscriptions handler query must be wrapped in \
             timeout(QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT, ..) so a saturated contract handler \
             can neither stall nor kill the network event loop (#4549)."
        );
        // Both diagnostics arms (and the helper definition) must reference the helper.
        assert!(
            src.matches("query_app_subscriptions_bounded(").count() >= 3,
            "both diagnostics arms must delegate to query_app_subscriptions_bounded (#4549)"
        );
        // Keep the bound small so a future bump can't reopen the event-loop stall window.
        assert!(
            super::QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT <= Duration::from_secs(30),
            "QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT must stay small to bound the loop stall (#4549)"
        );
    }

    /// Behavioral pin for #4549: a stalled contract handler must make the bounded
    /// diagnostics query return an EMPTY list within the timeout — never error (the
    /// old fatal `.await?`) and never stall for the handler's 300s response timeout.
    /// This exercises the production `query_app_subscriptions_bounded` directly, so
    /// it fails if the stall-survival behavior regresses by ANY route, not just the
    /// one syntactic revert the source-scrape pin catches.
    #[tokio::test(start_paused = true)]
    async fn query_app_subscriptions_bounded_yields_empty_when_handler_stalls() {
        // Keep the handler (receiver) half alive but NEVER respond — the saturation
        // condition that killed the listener pre-#4549. The unbounded send succeeds;
        // the response oneshot never resolves, so the outer bound must fire.
        let (sender, _handler_half, _waiting) = crate::contract::contract_handler_channel();
        let bound = super::QUERY_SUBSCRIPTIONS_HANDLER_TIMEOUT;
        let start = Instant::now();
        let subs = super::query_app_subscriptions_bounded(&sender).await;
        let elapsed = start.elapsed();
        assert!(
            subs.is_empty(),
            "a stalled handler must yield empty app subscriptions, got {} entries",
            subs.len()
        );
        // start_paused advances the clock deterministically: we wait the bound but
        // NOT the handler's full 300s CH_EV_RESPONSE_TIME_OUT.
        assert!(
            elapsed >= bound,
            "must wait the bounded timeout ({elapsed:?} < {bound:?})"
        );
        assert!(
            elapsed < Duration::from_secs(60),
            "must not stall for the 300s handler timeout ({elapsed:?})"
        );
    }

    /// Pin: the `TransactionOrphaned` handler must deliver the cause
    /// THROUGH the waiter channel (`try_send(WaiterReply::PeerDisconnected ...)`)
    /// before dropping the sender via `pending_op_results.remove`. A future
    /// refactor that drops the sender without sending the signal re-opens the
    /// #4313 race (driver wakes on close with no cause → FORBIDDEN_MARKER).
    #[test]
    fn transaction_orphaned_handler_sends_cause_before_dropping_sender() {
        const SOURCE: &str = include_str!("p2p_protoc.rs");

        let arm_anchor = "NodeEvent::TransactionOrphaned { tx, peer } => {";
        let arm_start = SOURCE
            .find(arm_anchor)
            .expect("TransactionOrphaned handler renamed or removed");
        let arm_end = SOURCE[arm_start..]
            .find("\n                            }\n")
            .map(|p| arm_start + p)
            .expect("TransactionOrphaned arm closer not found");
        assert!(
            SOURCE[arm_start..arm_end].contains("orphan_transaction("),
            "the TransactionOrphaned arm must go through orphan_transaction"
        );
        let fn_start = SOURCE
            .find("\nfn orphan_transaction(")
            .expect("orphan_transaction renamed or removed");
        let fn_end = fn_start
            + SOURCE[fn_start..]
                .find("\n}\n")
                .expect("end of orphan_transaction");
        let body = &SOURCE[fn_start..fn_end];

        let send_pos = body
            .find("WaiterReply::PeerDisconnected")
            .expect("missing PeerDisconnected delivery — #4313 cause is dropped");
        let remove_pos = body
            .find("pending_op_results.remove(&tx)")
            .expect("missing pending_op_results.remove — sender never dropped");
        assert!(
            send_pos > remove_pos,
            "the PeerDisconnected send must happen on the sender taken out by \
             pending_op_results.remove (send-before-drop). Arm body:\n{body}"
        );
    }

    /// #4473 path-B summarize-storm pin (sim-inline counterpart of
    /// `broadcast_queue::broadcast_single_peer_gates_summarize_on_hosted_or_in_use_pin`).
    ///
    /// The simulation-only `broadcast_state_to_peers` has its own inline
    /// `get_contract_summary` (computed once for all targets). It must skip the
    /// whole fan-out via `should_broadcast_contract` BEFORE that call, so the
    /// sim path mirrors the production `broadcast_to_single_peer` gate and the
    /// behavioral broadcast simulation tests can't silently regress the storm.
    #[test]
    fn broadcast_state_to_peers_gates_summarize_on_hosted_or_in_use() {
        // Lives in the `broadcast` submodule after the p2p_protoc.rs split.
        const SOURCE: &str = include_str!("p2p_protoc/broadcast.rs");

        let fn_anchor = "async fn broadcast_state_to_peers(";
        let fn_start = SOURCE
            .find(fn_anchor)
            .expect("broadcast_state_to_peers renamed or removed");
        // Bound the slice at the next method (tolerating a `pub(super)` prefix)
        // so the assertion can't match a later function's body.
        let after_header = &SOURCE[fn_start + fn_anchor.len()..];
        let body_end = [
            after_header.find("\n    async fn "),
            after_header.find("\n    pub(super) async fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|p| fn_start + fn_anchor.len() + p)
        .unwrap_or(SOURCE.len());
        let body = &SOURCE[fn_start..body_end];

        let gate_pos = body.find("should_broadcast_contract(op_manager").expect(
            "broadcast_state_to_peers must gate on should_broadcast_contract — a \
             bare get_contract_summary here reintroduces the #4473 summarize storm \
             on the sim-inline broadcast path",
        );
        let summarize_pos = body
            .find("try_get_contract_summary(")
            .expect("broadcast_state_to_peers get_contract_summary call not found");
        assert!(
            gate_pos < summarize_pos,
            "broadcast_state_to_peers must call should_broadcast_contract (offset \
             {gate_pos}) BEFORE get_contract_summary (offset {summarize_pos}) so the \
             fan-out is skipped for a contract we hold no state for. Body:\n{body}"
        );
    }

    /// Semantic fan-out skip pin — sim-inline counterpart of
    /// `broadcast_queue::fanout_path_uses_semantic_delta_skip_pin` (#4894's
    /// fan-out counterpart / the nondeterministic-summary heal storm).
    ///
    /// The sim-only `broadcast_state_to_peers` duplicates the production
    /// per-peer send body, so it must mirror BOTH halves of the fix: the
    /// per-peer skip decision routes through
    /// `broadcast_queue::fanout_send_needed` (semantic staleness, not a bare
    /// summary byte compare), and the `compute_delta` `Ok(None)` (empty delta
    /// = converged) arm SKIPS instead of falling back to full state. Without
    /// this pin the behavioral broadcast simulation tests would diverge from
    /// production and silently regress the storm.
    ///
    /// Also pins the #3046/#3093 interest-TTL refresh on both of those skip
    /// exits. The drift here is worse than usual: `tests/simulation_integration.rs`
    /// is `#![cfg(feature = "simulation_tests")]`, so THIS body — not
    /// `broadcast_queue::broadcast_to_single_peer` — is what
    /// `test_interest_ttl_refresh_on_broadcast` actually exercises. A fix
    /// applied only to production is therefore untested, and a sim-side revert
    /// is invisible to production.
    #[test]
    fn broadcast_state_to_peers_uses_semantic_delta_skip() {
        // Lives in the `broadcast` submodule after the p2p_protoc.rs split.
        const SOURCE: &str = include_str!("p2p_protoc/broadcast.rs");

        let fn_anchor = "async fn broadcast_state_to_peers(";
        let fn_start = SOURCE
            .find(fn_anchor)
            .expect("broadcast_state_to_peers renamed or removed");
        let after_header = &SOURCE[fn_start + fn_anchor.len()..];
        let body_end = [
            after_header.find("\n    async fn "),
            after_header.find("\n    pub(super) async fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|p| fn_start + fn_anchor.len() + p)
        .unwrap_or(SOURCE.len());
        let body = &SOURCE[fn_start..body_end];

        assert!(
            body.contains("fanout_send_needed("),
            "broadcast_state_to_peers must route the per-peer skip decision \
             through broadcast_queue::fanout_send_needed — a bare summary byte \
             comparison re-opens the nondeterministic-summary heal storm on \
             the sim-inline fan-out path"
        );

        let ok_none_off = body
            .find("Ok(None) =>")
            .expect("compute_delta Ok(None) arm not found in broadcast_state_to_peers");
        let err_off = body[ok_none_off..]
            .find("Err(err) =>")
            .expect("compute_delta Err arm not found after Ok(None) arm");
        let ok_none_arm = &body[ok_none_off..ok_none_off + err_off];
        assert!(
            !ok_none_arm.contains("FullState"),
            "the sim fan-out's Ok(None) (empty delta = converged) arm must NOT \
             fall back to sending full state — mirror the production skip. Arm \
             body:\n{ok_none_arm}"
        );
        assert!(
            ok_none_arm.contains("continue;"),
            "the sim fan-out's Ok(None) (empty delta = converged) arm must skip \
             this peer (continue). Arm body:\n{ok_none_arm}"
        );

        // #3046/#3093: both skip exits must refresh the peer's interest TTL.
        // The send-success arm's refresh is a third occurrence, so pin each
        // skip to its own arm rather than counting.
        let equal_skip = body
            .find("Skipping broadcast - peer already has our state")
            .expect("sim summaries-equal skip arm not found");
        assert!(
            equal_skip < ok_none_off,
            "unexpected arm order; the slice below assumes the summaries-equal \
             skip precedes the compute_delta match"
        );
        assert!(
            body[equal_skip..ok_none_off].contains("refresh_peer_interest("),
            "the sim fan-out's summaries-equal skip must refresh the interest \
             TTL — without it the sim path ages the entry toward INTEREST_TTL on \
             every skip and the peer eventually receives nothing. This is the \
             body simulation_integration.rs actually runs."
        );
        assert!(
            ok_none_arm.contains("refresh_peer_interest("),
            "the sim fan-out's Ok(None) (empty delta = converged) arm must \
             refresh the interest TTL — same converged outcome as the skip \
             above, same obligation. Arm body:\n{ok_none_arm}"
        );

        // Anti-drift: the production body must carry the same two refreshes.
        // These two implementations are selected by cfg and have drifted before
        // (which is why this pin exists at all), so assert the property on both
        // from one place — a fix landed on only one side fails here.
        const PROD: &str = include_str!("broadcast_queue.rs");
        let prod_start = PROD
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let prod_after = &PROD[prod_start..];
        let prod_end = prod_after
            .find("\nmod tests {")
            .or_else(|| prod_after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer not found");
        let prod_body = &prod_after[..prod_end];
        let prod_equal = prod_body
            .find("Skipping broadcast - peer already has our state")
            .expect("production summaries-equal skip arm not found");
        let prod_empty = prod_body
            .find("Skipping broadcast - contract reported empty delta")
            .expect("production empty-delta skip arm not found");
        assert!(prod_equal < prod_empty, "unexpected production arm order");
        assert!(
            prod_body[prod_equal..prod_empty].contains("refresh_peer_interest("),
            "the production summaries-equal skip must refresh the interest TTL \
             too — the sim and production bodies must not drift on this"
        );
        assert!(
            prod_body[prod_empty..].contains("refresh_peer_interest("),
            "the production empty-delta skip must refresh the interest TTL too \
             — the sim and production bodies must not drift on this"
        );
    }

    /// #5147: a fully-suppressed fan-out must be treated as COMPLETE, never as
    /// the no-subscriber failure case.
    ///
    /// This pins the fix for a self-defeating bug the simulation caught (see
    /// `test_5147_originator_target_list_cuts_duplicate_deliveries`). In the
    /// clique regime the target list targets, a relayer's co-hosts are
    /// frequently ALL named by the originator, so the correct fan-out is the
    /// empty one. The pre-existing empty-target branch reads empty as "nobody
    /// is subscribed yet": it retries three times with backoff and then stashes
    /// the state for a later interest flush. Each retry re-resolves targets
    /// AFTER the coverage claim has been consumed — it is taken once, by design
    /// — so the retry suppresses nothing and re-broadcasts to the whole co-host
    /// set one backoff later. The suppressed traffic comes back, delayed and
    /// with staler summaries, and the measured effect of the feature inverts
    /// from a 44% send reduction to a 15% increase.
    ///
    /// The ordering is the whole fix, so the ordering is what is pinned: the
    /// fully-covered early return must precede the retry branch. Mutation-check
    /// when editing this — move the return after the retry branch and confirm
    /// this test FAILS.
    #[test]
    fn fully_covered_fanout_returns_before_the_no_target_retry() {
        const SOURCE: &str = include_str!("p2p_protoc/broadcast.rs");

        let fn_anchor = "async fn handle_broadcast_state_change(";
        let fn_start = SOURCE
            .find(fn_anchor)
            .expect("handle_broadcast_state_change renamed or removed");
        let after_header = &SOURCE[fn_start + fn_anchor.len()..];
        let body_end = [
            after_header.find("\n    async fn "),
            after_header.find("\n    pub(super) async fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|p| fn_start + fn_anchor.len() + p)
        .unwrap_or(SOURCE.len());
        let body = &SOURCE[fn_start..body_end];

        let covered_pos = body.find("let fully_covered =").expect(
            "handle_broadcast_state_change lost the #5147 fully-covered branch. \
             Without it a fully-suppressed fan-out enters the no-target retry \
             cycle, which re-resolves targets after the coverage claim has been \
             consumed and re-broadcasts everything one backoff later — the \
             feature silently defeats itself.",
        );
        let retry_pos = body
            .find("self.broadcast_retries.entry(key)")
            .expect("the no-target retry branch is missing");
        assert!(
            covered_pos < retry_pos,
            "the #5147 fully-covered return (offset {covered_pos}) must run \
             BEFORE the no-target retry branch (offset {retry_pos}); otherwise \
             every fully-suppressed fan-out is retried and re-broadcast"
        );

        // The branch must REFRESH the #4359 stash, not discard it.
        //
        // This originally asserted a bare `take` on the reasoning that a
        // fully-covered fan-out is a completed one, "exactly as the
        // targets-found path does". That reasoning does not transfer: the
        // targets-found path drops the stash because it is reaching targets
        // right now, and this branch reaches NOBODY. Discarding here destroyed
        // an earlier give-up's stash with no replacement, so a peer subscribing
        // later lost its only non-heartbeat path to the contract.
        //
        // Leaving the old stash would queue STALE state for re-emission, so the
        // branch takes it and puts the CURRENT state back — and only when
        // something was already stashed, so the common clique-regime outcome
        // does not start writing a stash on every fan-out.
        let branch = &body[covered_pos..retry_pos];
        assert!(
            branch
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .contains("if op_manager.pending_broadcasts.take(key.id()) {"),
            "the fully-covered branch must act on a deferred re-broadcast stash \
             only when one EXISTS. An unconditional take discards an earlier \
             give-up's stash with no replacement; an unconditional stash adds a \
             write to every fully-covered fan-out."
        );
        assert!(
            branch.contains("pending_broadcasts") && branch.contains(".stash("),
            "the fully-covered branch must put CURRENT state back into the \
             stash it took, or the #4359 deferred-broadcast recovery is lost \
             for this contract"
        );
        assert!(
            branch.contains("self.broadcast_retries.remove(&key)"),
            "the fully-covered branch must clear retry bookkeeping, or a \
             contract that was mid-retry-cycle keeps a stale entry"
        );
        // It must not DISCARD the #4359 stash the way the targets-found path
        // does — see `broadcast_path_feeds_propagation_stats_pin_test`, which
        // owns that assertion and the reasoning. Noted here so a reader of this
        // pin does not "restore symmetry" with the targets-found path: the two
        // are deliberately asymmetric because only one of them sends anything.
        // The condition must also exclude the case where the target set is
        // empty merely because co-hosts failed to RESOLVE. Those peers were not
        // served — they are unreachable — and calling that fan-out complete
        // swallows a genuine failure the retry exists to heal.
        assert!(
            branch.contains("proximity_resolve_failed == 0")
                || body[..covered_pos].contains("proximity_resolve_failed == 0"),
            "the fully-covered condition must require \
             `proximity_resolve_failed == 0`; otherwise a fan-out that is empty \
             only because every co-host lookup failed is reported as a \
             completed broadcast"
        );
    }

    /// The PRODUCTION fan-out must pass its real target list to the queue.
    ///
    /// The #5147 simulation drives `broadcast_state_to_peers`, which is
    /// `#[cfg(feature = "simulation_tests")]` and never compiled into a
    /// production binary. Both take the list built before filtering, but
    /// production then passes it through a queue, so a test that only exercises
    /// the simulation function proves nothing about the queued legs.
    ///
    /// So the entire measured effect (44% fewer legs) came from a path that
    /// does not ship, and the shipping path had no coverage. Two one-token
    /// mutations made the feature INERT on the fleet while every test,
    /// including that simulation, stayed green:
    ///
    ///   * pass `no_fanout()` instead of the built `fanout` at the enqueue
    ///     loop — no leg ever carries a list;
    ///   * drop `existing.fanout = fanout` on dedup replacement — a superseded
    ///     list is sent for a different fan-out, which is over-suppression.
    ///
    /// Every other caller in the tree passes `no_fanout()`, so nothing
    /// distinguished the two. This pins both anchors on the production side.
    #[test]
    fn production_fanout_passes_its_target_list_to_the_queue() {
        const SOURCE: &str = include_str!("p2p_protoc/broadcast.rs");

        // Bound the region to the production fan-out. `broadcast_state_change`
        // is the non-simulation path; the sim twin lives in a separate
        // cfg-gated fn and must not satisfy this pin.
        let fn_anchor = "async fn handle_broadcast_state_change(";
        let fn_start = SOURCE
            .find(fn_anchor)
            .expect("handle_broadcast_state_change renamed or removed");
        let after_header = &SOURCE[fn_start + fn_anchor.len()..];
        let body_end = [
            after_header.find("\n    async fn "),
            after_header.find("\n    pub(super) async fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|p| fn_start + fn_anchor.len() + p)
        .unwrap_or(SOURCE.len());
        let body = &SOURCE[fn_start..body_end];

        assert!(
            body.contains("fanout.clone()"),
            "the production enqueue loop in handle_broadcast_state_change must \
             pass the target list it just built. If this is `no_fanout()` the \
             #5147 feature is inert on the fleet while the simulation — which \
             drives the cfg(simulation_tests) twin — still reports suppression."
        );
        assert!(
            !body.contains("no_fanout()"),
            "the production fan-out must never hand the queue an empty target \
             list; that is the shape of the inert-feature regression."
        );

        // The dedup-replacement refresh, whose own comment calls it the guard
        // against the one direction this design refuses.
        const QUEUE_SOURCE: &str = include_str!("broadcast_queue.rs");
        assert!(
            QUEUE_SOURCE.contains("existing.fanout = fanout;"),
            "broadcast_queue must refresh the stored target list when a queued \
             payload is replaced. Without it a superseded list rides a later \
             fan-out and names peers that fan-out never touched — \
             over-suppression. Every queue test passes an empty fanout, so no \
             behavioural test distinguishes the two."
        );
    }

    /// Phase 7 egress self-block pin (#4300). `handle_broadcast_state_change`
    /// MUST skip the fan-out for a banned contract — the egress
    /// `contract_ban_list.is_banned(key.id())` check must appear BEFORE
    /// the target resolution (`get_broadcast_targets_update`) so a
    /// delegate-driven UPDATE for a banned contract is not fanned out to
    /// subscribers who don't know about our ban, and so the no-target
    /// retry re-emission is skipped too. Mirrors the receive-side
    /// `update_dispatch_gates_banned_contracts` and the other egress
    /// pins in the `start_client_*` entry points.
    #[test]
    fn handle_broadcast_state_change_gates_banned_egress() {
        // Lives in the `broadcast` submodule after the p2p_protoc.rs split.
        const SOURCE: &str = include_str!("p2p_protoc/broadcast.rs");

        let fn_anchor = "async fn handle_broadcast_state_change(";
        let fn_start = SOURCE
            .find(fn_anchor)
            .expect("handle_broadcast_state_change renamed or removed");
        // Bound the slice at the next method (tolerating the `pub(super)` prefix
        // the sibling methods carry in the submodule) so the assertion can't
        // accidentally match a later function's body.
        let after_header = &SOURCE[fn_start + fn_anchor.len()..];
        let body_end = [
            after_header.find("\n    async fn "),
            after_header.find("\n    pub(super) async fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|p| fn_start + fn_anchor.len() + p)
        .unwrap_or(SOURCE.len());
        let body = &SOURCE[fn_start..body_end];

        let gate_pos = body.find("contract_ban_list.is_banned").expect(
            "handle_broadcast_state_change is missing the ban-list egress gate — \
             banned contracts would continue to be fanned out to subscribers \
             (defeats the Phase 7 egress self-block, #4300)",
        );
        let target_pos = body
            .find("get_broadcast_targets_update")
            .expect("handle_broadcast_state_change is missing get_broadcast_targets_update");
        assert!(
            gate_pos < target_pos,
            "BroadcastStateChange ban-list gate (offset {gate_pos}) must run \
             BEFORE target resolution (offset {target_pos}) so a banned \
             contract's broadcast is skipped — including the no-target retry \
             re-emission. Body:\n{body}"
        );

        // Regression guard for the `fix(governance): clear broadcast retry
        // state on banned-egress skip` commit: the banned-skip branch must
        // also clear the per-contract retry/streak bookkeeping, otherwise a
        // contract banned mid-retry-cycle leaves a stale entry that nothing
        // clears until it is unbanned and broadcast again. We scope the
        // assertion to the banned-skip branch (between the gate and its
        // early `return;`) so deleting either `remove()` call fails this
        // test — the gate-ordering assertion above passes even without
        // them.
        let banned_branch = &body[gate_pos..];
        let return_pos = banned_branch
            .find("return;")
            .expect("banned-egress branch must early-return");
        let banned_branch = &banned_branch[..return_pos];
        assert!(
            banned_branch.contains("self.broadcast_retries.remove(&key)"),
            "banned-egress skip must clear broadcast_retries for the contract \
             so a ban mid-retry-cycle doesn't leave a stale entry. Branch:\n{banned_branch}"
        );
        assert!(
            banned_branch.contains("self.broadcast_no_target_streak.remove(&key)"),
            "banned-egress skip must clear broadcast_no_target_streak for the \
             contract so a ban mid-retry-cycle doesn't leave a stale entry. \
             Branch:\n{banned_branch}"
        );
    }

    /// Wiring pin for `BroadcastCoalescer` in
    /// `P2pConnManager::run_event_listener_with_transport`: verifies that the
    /// event loop arms `broadcast_coalescer.next_deadline()` inside
    /// `zombie_sweep::next_wake`, drains at most one due entry via
    /// `broadcast_coalescer.drain_one_due` passing `Some(pending.origin)`, and
    /// on `NodeEvent::BroadcastStateChange` captures `#5147` coverage
    /// (`broadcast_coverage.take(key.id())`) on both the banned and normal
    /// branches BEFORE `broadcast_coalescer.submit(...)` and passes
    /// `Some(pending.origin)` into `handle_broadcast_state_change`.
    #[test]
    fn broadcast_coalescer_event_loop_wiring_pin() {
        const SOURCE: &str = include_str!("p2p_protoc.rs");
        // Slice strictly before the test modules at the end of p2p_protoc.rs
        // using `split_once` (so a renamed delimiter fails instead of silently
        // returning the whole file).
        let (prod, _) = SOURCE
            .split_once("\n#[cfg(test)]\nmod ring_transport_desync_tests")
            .expect("p2p_protoc.rs must contain test modules");

        let wake_pos = prod
            .find("broadcast_coalescer.next_deadline()")
            .expect("event loop must pass broadcast_coalescer.next_deadline() to next_wake");
        let drain_pos = prod
            .find("broadcast_coalescer.drain_one_due(")
            .expect("event loop must drain coalesced broadcasts via drain_one_due");
        assert!(
            wake_pos < drain_pos,
            "next_deadline() wake arm must precede drain_one_due() in the event loop"
        );
        let drain_end = prod[drain_pos..]
            .find(".await;")
            .map(|rel| drain_pos + rel)
            .expect("drain_one_due block must await handle_broadcast_state_change");
        let drain_block = &prod[drain_pos..drain_end];
        assert!(
            drain_block.contains("Some(pending.origin)"),
            "drain_one_due flush must pass Some(pending.origin) to handle_broadcast_state_change"
        );

        let arm_anchor = "NodeEvent::BroadcastStateChange {";
        let arm_start = prod
            .find(arm_anchor)
            .expect("NodeEvent::BroadcastStateChange arm missing in p2p_protoc.rs");
        let arm_end = prod[arm_start..]
            .find("NodeEvent::SyncStateToPeer {")
            .map(|rel| arm_start + rel)
            .expect("NodeEvent::SyncStateToPeer arm missing after BroadcastStateChange");
        let arm = &prod[arm_start..arm_end];

        let submit_pos = arm
            .find("broadcast_coalescer.submit(")
            .expect("BroadcastStateChange arm must route through broadcast_coalescer.submit");
        let take_positions: Vec<usize> = arm
            .match_indices("op_manager.broadcast_coverage.take(key.id())")
            .map(|(idx, _)| idx)
            .collect();
        assert_eq!(
            take_positions.len(),
            2,
            "BroadcastStateChange arm must capture #5147 coverage on both banned and normal branches"
        );
        assert!(
            take_positions.iter().all(|&pos| pos < submit_pos),
            "every broadcast_coverage.take(key.id()) must run BEFORE broadcast_coalescer.submit"
        );
        assert!(
            arm.contains("Some(pending.origin)"),
            "BroadcastStateChange arm must pass captured Some(pending.origin) to handle_broadcast_state_change"
        );
    }

    /// Wiring pin for `HostingBroadcastCoalescer` and single `network_event_listener` span.
    #[test]
    fn hosting_coalescer_event_loop_wiring_and_single_span_pin() {
        const SOURCE: &str = include_str!("p2p_protoc.rs");
        let (raw_prod, _) = SOURCE
            .split_once("\n#[cfg(test)]\nmod ring_transport_desync_tests")
            .expect("p2p_protoc.rs must contain test modules");
        // Strip line comments so commented-out code cannot satisfy or spoof the pin.
        let prod: String = raw_prod
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");

        let next_wake_start = prod
            .find("zombie_sweep::next_wake(")
            .expect("event loop must call zombie_sweep::next_wake");
        let next_wake_end = prod[next_wake_start..]
            .find(") => {")
            .map(|rel| next_wake_start + rel)
            .expect("zombie_sweep::next_wake arm end missing");
        let next_wake_block = &prod[next_wake_start..next_wake_end];
        assert!(
            next_wake_block.contains("hosting_coalescer.next_deadline()"),
            "zombie_sweep::next_wake must arm hosting_coalescer.next_deadline()"
        );

        let drain_pos = prod
            .find("hosting_coalescer.drain_due(")
            .expect("event loop must drain coalesced hosting updates via drain_due");
        assert!(
            next_wake_start < drain_pos,
            "hosting_coalescer.next_deadline() must precede hosting_coalescer.drain_due()"
        );
        let drain_end = prod[drain_pos..]
            .find(".await;")
            .map(|rel| drain_pos + rel)
            .expect("drain_due block must await handle_hosting_broadcast");
        assert!(
            prod[drain_pos..drain_end].contains("ctx.handle_hosting_broadcast("),
            "drain_due must dispatch to ctx.handle_hosting_broadcast"
        );

        let arm_start = prod
            .find("NodeEvent::BroadcastHostingUpdate { message } =>")
            .expect("NodeEvent::BroadcastHostingUpdate arm missing");
        let arm_end = prod[arm_start..]
            .find("NodeEvent::BroadcastChangeInterests")
            .map(|rel| arm_start + rel)
            .expect("NodeEvent::BroadcastChangeInterests arm missing");
        let arm = &prod[arm_start..arm_end];
        assert!(
            arm.contains("hosting_coalescer.submit(")
                && arm.contains("ctx.handle_hosting_broadcast_batch("),
            "BroadcastHostingUpdate arm must route through hosting_coalescer.submit and handle_hosting_broadcast_batch"
        );

        // Verify the `network_event_listener` span appears once in production
        // code and is attached to `run_event_listener_with_socket`, not
        // `run_event_listener`.
        let span_matches: Vec<usize> = prod
            .match_indices("name = \"network_event_listener\"")
            .map(|(idx, _)| idx)
            .collect();
        assert_eq!(
            span_matches.len(),
            1,
            "network_event_listener span must be attached exactly once in p2p_protoc.rs"
        );
        let fn_wrapper = prod
            .find("pub async fn run_event_listener(")
            .expect("run_event_listener missing");
        let fn_socket = prod
            .find("pub async fn run_event_listener_with_socket<")
            .expect("run_event_listener_with_socket missing");
        assert!(
            span_matches[0] > fn_wrapper && span_matches[0] < fn_socket,
            "network_event_listener span must be attached to run_event_listener_with_socket, not run_event_listener"
        );
    }

    /// #4359 wiring pin (MUST-FIX 2). The only behavioral unit tests for the
    /// deferred-broadcast feature exercise the emit-core in isolation; they do
    /// NOT drive `handle_broadcast_state_change`, so deleting the production
    /// stash/take calls would re-open the bug with zero failing behavioral
    /// tests. This source-grep pin (mirroring
    /// `handle_broadcast_state_change_gates_banned_egress`) locks the wiring:
    /// the give-up (retries-exhausted) branch MUST stash, and the targets-found
    /// branch MUST take. Driving the full async handler needs a complete
    /// OpManager + contract handler, hence the grep floor.
    #[test]
    fn handle_broadcast_state_change_stashes_on_giveup_and_takes_on_targets() {
        // Lives in the `broadcast` submodule after the p2p_protoc.rs split.
        const SOURCE: &str = include_str!("p2p_protoc/broadcast.rs");

        let fn_anchor = "async fn handle_broadcast_state_change(";
        let fn_start = SOURCE
            .find(fn_anchor)
            .expect("handle_broadcast_state_change renamed or removed (#4359 wiring pin)");
        // Bound at the next method, tolerating the `pub(super)` prefix the
        // sibling methods carry in the submodule.
        let after_header = &SOURCE[fn_start + fn_anchor.len()..];
        let body_end = [
            after_header.find("\n    async fn "),
            after_header.find("\n    pub(super) async fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|p| fn_start + fn_anchor.len() + p)
        .unwrap_or(SOURCE.len());
        let body = &SOURCE[fn_start..body_end];

        // The targets-empty branch (`if target_result.targets.is_empty() {`)
        // ends at the `return;` that precedes the targets-found code. Everything
        // after that return is the targets-found path.
        let empty_branch_anchor = "if target_result.targets.is_empty() {";
        let empty_start = body.find(empty_branch_anchor).expect(
            "#4359: targets-empty branch anchor missing — give-up stash wiring cannot be located",
        );
        let empty_branch = &body[empty_start..];
        let empty_return = empty_branch
            .find("\n            return;")
            .expect("#4359: targets-empty branch must early-return before the targets-found path");
        let giveup_branch = &empty_branch[..empty_return];
        let targets_found_branch = &empty_branch[empty_return..];

        assert!(
            giveup_branch.contains("pending_broadcasts\n                    .stash(")
                || giveup_branch.contains("pending_broadcasts.stash("),
            "#4359: the broadcast give-up (retries-exhausted) branch MUST stash the state in \
             op_manager.pending_broadcasts — otherwise a fresh-contract PUT that loses the \
             broadcast/interest-resolve race is permanently abandoned (locally-hosted only). \
             Give-up branch:\n{giveup_branch}"
        );
        assert!(
            giveup_branch.contains("pending_broadcast_stash_recheck"),
            "#4359: the give-up branch MUST re-resolve targets after stashing (the \
             pending_broadcast_stash_recheck guard) to close the stash-after-flush \
             lost-wakeup race. Give-up branch:\n{giveup_branch}"
        );
        assert!(
            targets_found_branch.contains("pending_broadcasts.take("),
            "#4359: the targets-found branch MUST take()/clear any stashed deferred broadcast \
             so a recovered contract is not later re-emitted with superseded state. \
             Targets-found branch:\n{targets_found_branch}"
        );
    }

    /// Strip every `#[cfg(test)]` region (single item *or* brace-delimited
    /// module/block) from a Rust source string, leaving only production code.
    ///
    /// This is deliberately a small ad-hoc scanner rather than a real parser:
    /// it only needs to be precise enough that test-only
    /// `register_peer_interest(` calls (which all live under `#[cfg(test)]`)
    /// don't count toward the production tally walked by
    /// `pending_broadcast_flush_wired_at_all_interest_sites`. It handles the
    /// two cfg(test) shapes that occur in this crate:
    ///
    /// * single item — `#[cfg(test)]\npub(crate) use ...;` / `mod foo;`
    ///   (removed up to and including the terminating `;`), and
    /// * block — `#[cfg(test)]\nmod tests { ... }` (removed with brace
    ///   balancing, so nested `{}` inside the block don't end it early).
    ///
    /// Braces inside string/char literals or comments are ignored well enough
    /// for this purpose because the only thing we measure afterward is the
    /// count of two specific identifiers, and those never appear inside a
    /// literal in production source.
    pub(crate) fn strip_cfg_test_regions(src: &str) -> String {
        const MARKER: &str = "#[cfg(test)]";
        let bytes = src.as_bytes();

        // Advance past a `//` line comment, `/* */` (nesting) block comment, or
        // `"..."` string literal starting at `pos`, so braces/brackets inside
        // them are NOT counted during region-boundary detection. Returns the
        // index just past the construct, or None if `pos` does not start one.
        //
        // Why this matters: the gated-item boundary is found by raw brace
        // balance, and a stray `}` in a comment or string (e.g. a doc comment
        // that writes "its closing `}`" or a `.find("\n}\n")` call) used to tip
        // the balance to zero early, truncating the strip mid-module. Everything
        // after the truncation then leaked into the "production" text and was
        // mis-counted by the register/flush pairing assertion. `char` literals
        // are intentionally NOT handled — `'a` lifetimes make `'` ambiguous, and
        // no `char` literal containing a brace or quote exists in the scanned
        // sources (asserted implicitly by this pin staying green). Raw strings
        // likewise don't appear; add handling here if one is ever introduced.
        // Byte-only (never slices `src`): the scanning loops advance one byte at
        // a time and can land in the middle of a multi-byte UTF-8 char (e.g. a
        // box-drawing glyph inside a doc comment), where `&src[pos..]` would
        // panic. All the sentinels here (`/`, `*`, `"`, `\`, `\n`) are ASCII and
        // never occur as a UTF-8 continuation byte, so byte scanning is correct.
        fn skip_lexical(bytes: &[u8], pos: usize) -> Option<usize> {
            let at = |o: usize| bytes.get(o).copied();
            // `//` line comment → to just past the newline (or EOF).
            if at(pos) == Some(b'/') && at(pos + 1) == Some(b'/') {
                let mut j = pos + 2;
                while j < bytes.len() && bytes[j] != b'\n' {
                    j += 1;
                }
                return Some((j + 1).min(bytes.len()));
            }
            // `/* */` block comment (Rust block comments nest).
            if at(pos) == Some(b'/') && at(pos + 1) == Some(b'*') {
                let mut depth = 0usize;
                let mut j = pos;
                while j < bytes.len() {
                    if bytes[j] == b'/' && at(j + 1) == Some(b'*') {
                        depth += 1;
                        j += 2;
                    } else if bytes[j] == b'*' && at(j + 1) == Some(b'/') {
                        depth -= 1;
                        j += 2;
                        if depth == 0 {
                            return Some(j);
                        }
                    } else {
                        j += 1;
                    }
                }
                return Some(bytes.len());
            }
            // `"..."` string literal (with `\` escapes).
            if at(pos) == Some(b'"') {
                let mut j = pos + 1;
                while j < bytes.len() {
                    match bytes[j] {
                        b'\\' => j += 2, // skip the escaped byte
                        b'"' => return Some(j + 1),
                        _ => j += 1,
                    }
                }
                return Some(bytes.len());
            }
            None
        }

        let mut out = String::with_capacity(src.len());
        let mut i = 0usize;
        while i < src.len() {
            if src[i..].starts_with(MARKER) {
                // Advance past the marker and any following attributes/whitespace
                // until the first significant token of the gated item.
                let mut j = i + MARKER.len();
                // Skip whitespace and additional `#[...]` attribute lines.
                loop {
                    while j < src.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if bytes.get(j) == Some(&b'#') && bytes.get(j + 1) == Some(&b'[') {
                        // Skip a balanced `#[ ... ]` attribute (lexical-aware, so
                        // a bracket inside a string attribute value can't skew it).
                        let mut depth = 0i32;
                        while j < src.len() {
                            if let Some(nj) = skip_lexical(bytes, j) {
                                j = nj;
                                continue;
                            }
                            match bytes[j] {
                                b'[' => depth += 1,
                                b']' => {
                                    depth -= 1;
                                    if depth == 0 {
                                        j += 1;
                                        break;
                                    }
                                }
                                _ => {}
                            }
                            j += 1;
                        }
                        continue;
                    }
                    break;
                }
                // From `j`, find the end of this gated item: either the matching
                // `}` of the first `{ ... }` block, or the terminating `;`.
                let mut k = j;
                let mut found_brace = false;
                while k < src.len() {
                    if let Some(nk) = skip_lexical(bytes, k) {
                        k = nk;
                        continue;
                    }
                    match bytes[k] {
                        b'{' => {
                            found_brace = true;
                            break;
                        }
                        b';' => break,
                        _ => {}
                    }
                    k += 1;
                }
                if found_brace {
                    // Brace-balance to the matching close, skipping lexicals so a
                    // brace inside a comment/string is never counted.
                    let mut depth = 0i32;
                    while k < src.len() {
                        if let Some(nk) = skip_lexical(bytes, k) {
                            k = nk;
                            continue;
                        }
                        match bytes[k] {
                            b'{' => depth += 1,
                            b'}' => {
                                depth -= 1;
                                if depth == 0 {
                                    k += 1;
                                    break;
                                }
                            }
                            _ => {}
                        }
                        k += 1;
                    }
                } else if k < src.len() {
                    // Consume the terminating `;`.
                    k += 1;
                }
                i = k;
                continue;
            }
            // Copy one char of production source verbatim (comments and strings
            // are preserved in the output — downstream assertions match on
            // production comment text, e.g. the "Source 1 / proximity" check).
            let ch = src[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
        out
    }

    /// Recursively collect every `*.rs` file under `dir`.
    ///
    /// `pub(crate)` alongside [`strip_cfg_test_regions`] so sibling source
    /// pins can walk the tree without a second copy of the scanner — the
    /// #5052 emitter-completeness pin in `outbound_message_mix` is the other
    /// user. Both are `#[cfg(test)]`-only.
    pub(crate) fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let entries = match std::fs::read_dir(dir) {
            Ok(e) => e,
            Err(_) => return,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }

    /// #4359 trigger-completeness pin (MUST-FIX 1). The deferred broadcast only
    /// drains when a viable target appears, signalled by
    /// `flush_pending_broadcast_on_interest`. Since #4642 step 9 an interest-only
    /// peer is no longer itself a broadcast target (the Source-2 live fan-out arm
    /// was removed), but interest registration typically coincides with the
    /// peer's advertisement, so every `register_peer_interest` call site keeps
    /// flushing as the eager wakeup for the Source-1 target that lands alongside
    /// it. EVERY such call site that can be the first viable target for a
    /// never-seen id must flush.
    ///
    /// Rather than trusting a static allow-list of files (the brittle shape the
    /// re-review flagged — a NEW production `register_peer_interest` added in
    /// some other module would silently escape the pin and re-open the
    /// unflushed-target bug), this pin WALKS the entire crate source tree
    /// (`$CARGO_MANIFEST_DIR/src/**/*.rs`), strips `#[cfg(test)]` regions, and
    /// asserts that:
    ///
    ///   1. the SET of production files that contain a `register_peer_interest(`
    ///      call equals the known-wired set (so a brand-new file with such a
    ///      call trips the pin even before we reach the per-file count), and
    ///   2. within each such file, production
    ///      `flush_pending_broadcast_on_interest(` calls >= production
    ///      `register_peer_interest(` calls (the pairing convention the fix
    ///      established).
    ///
    /// Source 1 (proximity) is guarded by the node.rs assertion at the end.
    #[test]
    fn pending_broadcast_flush_wired_at_all_interest_sites() {
        // The set of production files (relative to `src/`) that are known to
        // make a peer a first-viable-target via `register_peer_interest` and
        // are correctly flush-paired. A NEW production call site in any other
        // file must FAIL this pin — see the set-equality assertion below.
        let known_wired: std::collections::BTreeSet<&str> = [
            "node.rs",
            "operations/subscribe.rs",
            "operations/get/op_ctx_task.rs",
        ]
        .into_iter()
        .collect();

        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect_rs_files(&src_root, &mut files);
        assert!(
            !files.is_empty(),
            "#4359 MUST-FIX 1: source walk found no .rs files under {} — the pin cannot \
             guarantee completeness if it can't read the crate source.",
            src_root.display()
        );

        let mut found_with_register: std::collections::BTreeSet<String> = Default::default();
        // Per-file pairing failures: (relative path, reg_count, flush_count).
        let mut pairing_failures: Vec<(String, usize, usize)> = Vec::new();

        for path in &files {
            let rel = path
                .strip_prefix(&src_root)
                .unwrap_or(path)
                .to_string_lossy()
                .replace('\\', "/");
            // Test-only files are not production call sites: a
            // `register_peer_interest` reference in a test assertion (e.g. a
            // source-scrape pin in `operations/subscribe/tests.rs` asserting
            // that `finalize_host_subscribe` registers upstream interest) is
            // not a broadcast target. `strip_cfg_test_regions` only removes
            // inline `#[cfg(test)]` blocks, not a whole test file gated by its
            // parent's `#[cfg(test)] mod tests;`, so skip test files here.
            if rel.ends_with("/tests.rs") || rel == "tests.rs" || rel.contains("/tests/") {
                continue;
            }
            let src = match std::fs::read_to_string(path) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let prod = strip_cfg_test_regions(&src);
            let unsourced_reg_count = prod.matches(".register_peer_interest(").count();
            assert_eq!(
                unsourced_reg_count, 0,
                "production file {rel} calls the compatibility registration wrapper, which \
                 records telemetry source as Unknown and evades this source-aware inventory; \
                 use register_peer_interest_from with an explicit source"
            );
            let reg_count = prod.matches("register_peer_interest_from(").count();
            if reg_count == 0 {
                continue;
            }
            // The interest-manager method *definition* itself lives in
            // ring/interest.rs and is not a call site; ignore it. Detect by the
            // presence of the `pub fn register_peer_interest` definition.
            if prod.contains("fn register_peer_interest_from(") {
                continue;
            }
            found_with_register.insert(rel.clone());
            let flush_count = prod.matches("flush_pending_broadcast_on_interest(").count();
            if flush_count < reg_count {
                pairing_failures.push((rel, reg_count, flush_count));
            }
        }

        // (1) Set equality: no NEW production file may carry a
        // register_peer_interest call without being deliberately wired here.
        let found_refs: std::collections::BTreeSet<&str> =
            found_with_register.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            found_refs, known_wired,
            "#4359 MUST-FIX 1: the set of production files that call \
             register_peer_interest changed. Found {found_refs:?}, expected {known_wired:?}. \
             A NEW register_peer_interest call site can be the first viable broadcast target \
             for a cold id; it MUST flush the deferred broadcast (call \
             flush_pending_broadcast_on_interest) or the #4359 fix silently fails for that \
             path. Wire the flush, then add the file to `known_wired` in this pin. If the new \
             site genuinely cannot be a first viable target, document why and adjust this pin."
        );

        // (2) Per-file pairing: every wired file's flush count covers its
        // register count.
        assert!(
            pairing_failures.is_empty(),
            "#4359 MUST-FIX 1: interest registration without a paired broadcast flush: \
             {pairing_failures:?} (file, register_peer_interest count, \
             flush_pending_broadcast_on_interest count). Every interest registration that can \
             be the first viable broadcast target for a cold id must flush the deferred \
             broadcast, or the fix silently fails for that path."
        );

        // Source 1 (proximity): the NeighborHosting overlap path must flush too,
        // since a neighbor newly announcing it hosts our contract is a viable
        // target with no interest_manager entry.
        let node_path = src_root.join("node.rs");
        let node_src = std::fs::read_to_string(&node_path).expect("node.rs must be readable");
        let node_prod = strip_cfg_test_regions(&node_src);
        assert!(
            node_prod.contains("Source 1 / proximity")
                && node_prod.contains("flush_pending_broadcast_on_interest(&key)"),
            "#4359 MUST-FIX 1: the NeighborHosting proximity overlap path in node.rs must flush \
             the deferred broadcast (Source 1 first-viable-target signal), or a cold-id PUT whose \
             first target arrives via proximity announcement never drains."
        );
    }

    // ----------------------------------------------------------------------
    // #4145: blocking .send().await on event-loop-reachable channels.
    //
    // The behavioral tests below pin the two properties the SITE 1 fix
    // depends on. The source-scrape pins guard against a future revert of
    // any of the eight converted sites.
    // ----------------------------------------------------------------------

    /// SITE 1 liveness: when the event-loop bridge channel is full, the
    /// ConnectPeer enqueue must NOT block the event loop. `try_send` on a
    /// full bounded channel returns `Full` immediately rather than parking,
    /// which is what lets the loop `continue` and drop the outbound attempt.
    #[tokio::test]
    async fn full_bridge_channel_try_send_does_not_block() {
        // Cap 1, then fill it so the next send would block a `.send().await`.
        let (tx, _rx) = mpsc::channel::<u32>(1);
        tx.try_send(1).expect("first send fills the single slot");

        // A blocking send would hang here forever (receiver is parked, never
        // draining). try_send must return immediately with Full.
        let res = timeout(Duration::from_millis(500), async { tx.try_send(2) })
            .await
            .expect("try_send must return immediately, never block the event loop");

        match res {
            Err(mpsc::error::TrySendError::Full(v)) => assert_eq!(v, 2),
            other => panic!("expected TrySendError::Full, got {other:?}"),
        }
    }

    /// SITE 1 resend-waiter safety: the waiter does `timeout(20s,
    /// result.recv())`. If the ConnectPeer enqueue is dropped on a full
    /// channel, the `callback` Sender (carried inside the dropped event) is
    /// dropped too, so the waiter's `result.recv()` must observe `None`
    /// IMMEDIATELY — never hang the full 20s on a connection that was never
    /// requested. This reproduces the drop path: build the callback/result
    /// pair exactly as the production code does, then drop the callback (as
    /// dropping the TrySendError::Full(event) does) without registering it.
    #[tokio::test]
    async fn dropped_connect_peer_does_not_hang_resend_waiter() {
        // Mirror the production pair: `let (callback, mut result) = mpsc::channel(10);`
        let (callback, mut result) = mpsc::channel::<u32>(10);

        // Simulate the Full path: the event (and thus `callback`) is dropped
        // without ever being delivered to a connect op.
        drop(callback);

        // The real waiter awaits up to 20s. Bound the test well under that:
        // if the callback drop did NOT close `result`, this recv would hang
        // and the timeout would fire. A correct drop closes the channel so
        // recv() resolves to None immediately.
        let recv = timeout(Duration::from_secs(1), result.recv())
            .await
            .expect("result.recv() must resolve immediately when callback dropped, not hang");
        assert!(
            recv.is_none(),
            "dropping the callback must close the result channel (recv -> None), \
             so the resend-waiter short-circuits instead of waiting 20s"
        );
    }

    /// `uptime_seconds` reports whole seconds of elapsed time, and in
    /// particular reports a NON-zero value once the node has been up for at
    /// least a second.
    ///
    /// This is the unit-level half of the #5223 regression: the diagnostics
    /// reply hardcoded `uptime_seconds: 0`, so `freenet service report` claimed
    /// zero uptime for nodes that had been running for hours (reports R7JSRK,
    /// WEWYWY, R7W5NC).
    #[test]
    fn uptime_seconds_reports_elapsed_time() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let started_at = crate::util::time_source::TimeSource::now(&clock);
        let dyn_clock: super::DynTimeSource = Arc::new(clock.clone());

        // A node that has just started reports 0 — the ONE case where zero is
        // the honest answer.
        assert_eq!(super::uptime_seconds(&dyn_clock, started_at), 0);

        // Sub-second uptime still truncates to 0 (boundary just below 1s).
        clock.advance_time(Duration::from_millis(999));
        assert_eq!(super::uptime_seconds(&dyn_clock, started_at), 0);

        // Crossing one second must report 1, not 0.
        clock.advance_time(Duration::from_millis(1));
        assert_eq!(super::uptime_seconds(&dyn_clock, started_at), 1);

        // The seven-hour case from report R7JSRK: the node had been up ~7h and
        // reported 0. It must report the real elapsed seconds.
        clock.advance_time(Duration::from_secs(7 * 3600) - Duration::from_secs(1));
        assert_eq!(super::uptime_seconds(&dyn_clock, started_at), 7 * 3600);
    }

    /// A clock that reports an instant BEFORE `started_at` must yield 0 rather
    /// than panicking on `Instant` subtraction underflow. Unreachable with the
    /// production monotonic clock, but a diagnostics query must never be able
    /// to take the node down.
    #[test]
    fn uptime_seconds_saturates_when_clock_precedes_start() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let epoch = crate::util::time_source::TimeSource::now(&clock);
        let started_at = epoch + Duration::from_secs(60);
        let dyn_clock: super::DynTimeSource = Arc::new(clock);

        assert_eq!(
            super::uptime_seconds(&dyn_clock, started_at),
            0,
            "a clock behind `started_at` must saturate to 0, not panic"
        );
    }

    /// Source pin: the node-diagnostics reply must COMPUTE `uptime_seconds`,
    /// never hardcode it.
    ///
    /// #5223: the field was `uptime_seconds: 0, // TODO: implement actual
    /// uptime tracking` for the field's whole lifetime, so every uploaded
    /// diagnostic report claimed zero uptime. The unit tests above cover the
    /// helper, but only this pin fails if a future edit re-inlines a literal at
    /// the call site — which is exactly how the bug existed.
    ///
    /// The scan is bounded to the `NodeInfo { .. }` literal in the
    /// `QueryNodeDiagnostics` handler so it cannot pass vacuously by matching
    /// some later occurrence (see AGENTS.md on source-scrape pins).
    #[test]
    fn node_diagnostics_computes_uptime_rather_than_hardcoding_it() {
        let src = production_src();
        const ANCHOR: &str = "response.node_info = Some(NodeInfo {";
        let start = src.find(ANCHOR).expect(
            "QueryNodeDiagnostics handler must build `response.node_info = Some(NodeInfo {`",
        );
        let rest = &src[start + ANCHOR.len()..];
        let end = rest
            .find("});")
            .expect("the NodeInfo literal must be closed by `});`");
        let node_info_literal = &rest[..end];

        assert!(
            node_info_literal.contains("uptime_seconds: uptime_seconds("),
            "NodeInfo.uptime_seconds must be computed via the `uptime_seconds` \
             helper. Found instead:\n{node_info_literal}"
        );
        assert!(
            !node_info_literal.contains("uptime_seconds: 0"),
            "NodeInfo.uptime_seconds must not be hardcoded to 0 — that is the \
             #5223 bug (reports R7JSRK / WEWYWY / R7W5NC all read 0 uptime on \
             nodes that had been up for hours). Found:\n{node_info_literal}"
        );
    }

    /// Source pin: the `ctx` rebuild at event-loop entry must CARRY the start
    /// instant across, never re-read it from the clock.
    ///
    /// `run_event_listener_with_transport` destructures `self` and rebuilds a
    /// `P2pConnManager` for the loop. Writing `started_at: uptime_clock.now()`
    /// there instead of the `started_at` shorthand would restart the
    /// measurement at event-loop entry, silently under-reporting uptime by the
    /// whole node-construction window for the life of the process.
    ///
    /// Nothing else catches this: uptime measured from event-loop entry is
    /// still non-zero and still increasing, so both the end-to-end test and the
    /// pin above stay green. The hazard is documented at that call site; this
    /// is the check that makes the documentation load-bearing.
    #[test]
    fn event_loop_ctx_carries_start_instant_rather_than_re_reading_it() {
        let body = event_loop_body();
        const ANCHOR: &str = "let mut ctx = P2pConnManager {";
        let start = body.find(ANCHOR).expect(
            "run_event_listener_with_transport must rebuild `let mut ctx = P2pConnManager {`",
        );
        assert_eq!(
            body.matches(ANCHOR).count(),
            1,
            "exactly one ctx rebuild in the event-loop body"
        );
        let rest = &body[start + ANCHOR.len()..];
        let end = rest
            .find("\n        };")
            .expect("the ctx rebuild literal must be closed by `};` inside the event loop");
        let ctx_literal = &rest[..end];

        assert!(
            ctx_literal.contains("started_at,"),
            "the ctx rebuild must carry `started_at` through by shorthand. \
             Found:\n{ctx_literal}"
        );
        assert!(
            !ctx_literal.contains("started_at:"),
            "the ctx rebuild must NOT re-initialise `started_at` — re-reading \
             the clock here restarts the uptime measurement at event-loop \
             entry. Found:\n{ctx_literal}"
        );
    }

    /// Source pin: the event loop holds a connector for its whole lifetime,
    /// declared before the handshake driver takes its own. The UDP listener
    /// exits when every connector is gone (see the transport test
    /// `listener_outlives_a_dropped_connector_while_a_clone_remains`), so
    /// without this a dead handshake driver would restart the node.
    #[test]
    fn event_loop_keeps_a_connector_alive() {
        let body = event_loop_body();
        const KEEPALIVE: &str =
            "let _outbound_keepalive: Arc<dyn OutboundConnector> = Arc::clone(&connector);";
        let at = body
            .match_indices(KEEPALIVE)
            .find(|(i, _)| {
                let line_start = body[..*i].rfind('\n').map_or(0, |n| n + 1);
                body[line_start..*i].trim().is_empty()
            })
            .map(|(i, _)| i)
            .expect("the event loop must bind a connector clone at statement position");
        let driver = body
            .find("HandshakeHandler::new(")
            .expect("the event loop starts the handshake driver");
        assert!(
            at < driver,
            "the clone must be taken before the driver gets the connector"
        );
    }

    /// The body of `run_event_listener_with_transport`, from its opening brace
    /// to the matching closing one. Panics if the signature is missing, sits
    /// in the test module, or the braces do not balance before it.
    fn event_loop_body() -> String {
        let full = include_str!("p2p_protoc.rs");
        let tests_at = full
            .find("\npub(crate) mod tests {")
            .expect("p2p_protoc.rs must have a `pub(crate) mod tests {` block");
        let signature = "\n    async fn run_event_listener_with_transport(";
        let start = full.find(signature).expect("event-loop function renamed");
        assert!(start < tests_at, "the anchor must be production code");
        let open = start + full[start..].find('{').expect("function body");
        let mut depth = 0i32;
        for (i, b) in full.bytes().enumerate().skip(open) {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        assert!(i < tests_at, "unbalanced body slice");
                        return full[open..=i].to_string();
                    }
                }
                _ => {}
            }
        }
        panic!("unbalanced body slice");
    }

    /// Production source ONLY (everything before the `mod tests` block).
    /// We deliberately do not use `strip_cfg_test_regions` here: these pins
    /// reference the very `.send(...)` substrings they forbid, inside their
    /// own assertion strings, so scanning the test module (whose brace-based
    /// strip can be thrown off by `{`/`}` in earlier test string literals)
    /// would self-trip. Slicing at the single top-level `mod tests {` is
    /// robust and unambiguous.
    ///
    /// The anchor includes the `pub(crate)` modifier because this module is
    /// `pub(crate)` — #5052 shares [`strip_cfg_test_regions`] and
    /// [`collect_rs_files`] with the sibling `outbound_message_mix` pin rather
    /// than duplicating the scanner. Keep the two in sync: a mismatch here
    /// panics on the `expect` below (loudly, not silently), which is how this
    /// coupling was found in the first place.
    fn production_src() -> String {
        // The `P2pConnManager` impl is split across this module root and its
        // `p2p_protoc/` submodules, so the source-scrape pins below must see
        // ALL of them concatenated — otherwise a `try_send` / `send` site that
        // moved into a submodule would silently drop out of the scan.
        let full = include_str!("p2p_protoc.rs");
        let cut = full
            .find("\npub(crate) mod tests {")
            .expect("p2p_protoc.rs must have a `pub(crate) mod tests {` block");
        [
            &full[..cut],
            include_str!("p2p_protoc/broadcast.rs"),
            include_str!("p2p_protoc/dispatch.rs"),
            include_str!("p2p_protoc/connection_lifecycle.rs"),
            include_str!("p2p_protoc/ghost_sweep.rs"),
        ]
        .join("\n")
    }

    /// Source-scrape pin: SITE 1. The ConnectPeer enqueue in the
    /// OutboundMessageWithTarget no-connection branch must use the
    /// non-blocking `ev_listener_tx.try_send(` — never a blocking
    /// `.send(...).await` — or the event loop can self-deadlock (#4145).
    #[test]
    fn connect_peer_enqueue_is_non_blocking() {
        let src = production_src();
        // Anchor on the SITE-1 ConnectPeer enqueue specifically. The broader
        // "no blocking send on a watched channel" guarantee is enforced by the
        // CI linter (.github/scripts/check_blocking_sends.py); here we pin the
        // SITE-1 shape and the resend-waiter ordering it depends on.
        let try_send_at = src.find("ev_listener_tx.try_send(").expect(
            "#4145 SITE 1: the ConnectPeer enqueue must use ev_listener_tx.try_send(), \
             not a blocking .send().await (self-deadlock on the channel the loop drains).",
        );

        // Spawn-ordering invariant (review item 10): the resend-waiter must be
        // spawned STRICTLY AFTER the try_send. The waiter does
        // `timeout(20s, result.recv())`; it is sound only because on a Full
        // enqueue we `continue` BEFORE spawning, so a dropped callback closes
        // `result` and the waiter would short-circuit. If a future refactor
        // spawned the waiter before (or unconditionally regardless of) the
        // try_send, a dropped ConnectPeer would leave the waiter parked the full
        // 20s on a connection that was never requested. We anchor on the waiter's
        // 20s timeout, which is unique to this site.
        let waiter_at = src[try_send_at..]
            .find("Duration::from_secs(20)")
            .map(|rel| try_send_at + rel)
            .expect(
                "#4145 SITE 1: the resend-waiter (timeout 20s) must appear AFTER the \
                 ev_listener_tx.try_send — found it before, which risks a 20s hang on a \
                 dropped ConnectPeer.",
            );
        // And the `continue` that short-circuits the Full path must sit between
        // the try_send and the waiter spawn.
        let between = &src[try_send_at..waiter_at];
        assert!(
            between.contains("continue"),
            "#4145 SITE 1: the Full-path `continue` must short-circuit BEFORE the \
             resend-waiter spawn, so a dropped ConnectPeer never spawns a waiter."
        );
    }

    /// Source-scrape pin: inline-on-event-loop send paths (the three
    /// connection-establishment interest/cache fan-out loops, one of them for
    /// leaves (#7074), and both unicast
    /// NodeEvent handlers) must dispatch directly via
    /// `self.try_send_to_connected_peer` rather than looping back through
    /// `self.bridge.send(...).await` (deadlock, #4145) or
    /// `self.bridge.try_send(...)` (self-loop into the P5-starved
    /// `ev_listener_tx`). The off-loop callers (`broadcast_to_peers`' spawned
    /// task, the sim-only `broadcast_state_to_peers`) and op-driver/contract
    /// tasks stay on the bare `bridge.send(` receiver and are NOT matched here.
    #[test]
    fn inline_bridge_sends_are_non_blocking() {
        let src = production_src();
        let direct_async = src.matches("self.try_send_to_connected_peer(").count();
        assert_eq!(
            direct_async, 5,
            "expected five inline-on-loop self.try_send_to_connected_peer(...) \
             call sites (3 fan-out loops + 2 unicast handlers), found {direct_async}."
        );
        assert!(
            !src.contains("self.bridge.send("),
            "#4145 item 2: a blocking self.bridge.send(...).await remains on an \
             inline-on-event-loop path: must use self.try_send_to_connected_peer."
        );
        assert!(
            !src.contains("self.bridge.try_send("),
            "on-loop self.bridge.try_send(...) self-loops into ev_listener_tx: \
             must dispatch directly via self.try_send_to_connected_peer."
        );
        // Pin SITE 1 as the sole `ev_listener_tx.try_send(` call site so
        // on-loop senders cannot revert to raw
        // `self.bridge.ev_listener_tx.try_send(...)`.
        let raw_ev_try_send = src.matches("ev_listener_tx.try_send(").count();
        assert_eq!(
            raw_ev_try_send, 1,
            "expected exactly one ev_listener_tx.try_send( site (SITE 1 ConnectPeer \
             auto-dial), found {raw_ev_try_send}."
        );
    }

    /// Source-scrape pin: SITES 2-7. Every HandshakeCommand send from the
    /// event-loop task must go through `try_send` (the bare blocking
    /// `.send(HandshakeCommand::` shape stalls the loop, #4145). The blocking
    /// `CommandSender::send` method was removed so it cannot be reintroduced.
    #[test]
    fn handshake_commands_are_non_blocking() {
        let src = production_src();
        assert!(
            !src.contains(".send(HandshakeCommand::"),
            "#4145 SITES 2-7: a blocking .send(HandshakeCommand::...).await remains — \
             every handshake command from the event loop must use try_send()."
        );
        // Sanity: every place that constructs a HandshakeCommand for sending
        // goes through try_send. The conversions plus the original zombie
        // precedent give seven handshake try_send sites; some use the
        // same-line `try_send(HandshakeCommand::` form and one uses the
        // multi-line `try_send(\n    HandshakeCommand::` form, so we count
        // both rather than pin a brittle single-form number.
        let same_line = src.matches("try_send(HandshakeCommand::").count();
        let multi_line = src.matches("try_send(").count().saturating_sub(same_line);
        assert!(
            same_line >= 6,
            "#4145 SITES 2-7: expected at least six same-line \
             try_send(HandshakeCommand::...) call sites, found {same_line}."
        );
        // The multi-line try_send( count includes the ev_listener_tx site too,
        // so we only assert it is non-zero as a smoke check that the
        // multi-line conversion (SITE 2 cleanup) survives.
        assert!(
            multi_line >= 1,
            "#4145: expected at least one multi-line try_send( call site."
        );
    }

    /// Behavioral test (review item 8) for the SITE 6 connect-command-drop
    /// cleanup. When the handshake command channel is full/closed and the
    /// `HandshakeCommand::Connect` enqueue is dropped, `connect_peer` must:
    ///   (a) prune the in-transit connection slot — covered by the source pin
    ///       `connect_peer_full_handshake_channel_prunes_in_transit` below,
    ///       since the prune touches the live ring;
    ///   (b) resolve EVERY awaiting callback with Err(None) — never park it;
    ///   (c) drain BOTH awaiting_connection and awaiting_connection_txs;
    ///   (d) NOT record peer backoff (local channel contention, not a remote
    ///       failure).
    /// This drives the extracted `fail_awaiting_connection` helper directly,
    /// which owns (b)-(d).
    #[tokio::test]
    async fn connect_command_drop_fails_callbacks_without_backoff() {
        use crate::dev_tool::Transaction;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let mut state = super::EventListenerState::new();
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 45678);
        let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();

        // Two callers queued on this peer (mirrors the Occupied-entry append).
        let (cb1, mut rx1) = mpsc::channel::<crate::message::ConnectResult>(1);
        let (cb2, mut rx2) = mpsc::channel::<crate::message::ConnectResult>(1);
        state.awaiting_connection.insert(
            peer_addr,
            vec![
                Box::new(cb1) as Box<dyn super::ConnectResultSender>,
                Box::new(cb2) as Box<dyn super::ConnectResultSender>,
            ],
        );
        state.awaiting_connection_txs.insert(peer_addr, vec![tx]);

        // Precondition: peer is NOT in backoff.
        assert!(
            !state.peer_backoff.is_in_backoff(peer_addr),
            "precondition: peer must not be in backoff before the drop"
        );

        super::fail_awaiting_connection(&mut state, peer_addr, tx, false).await;

        // (b) every callback resolved with Err(None), immediately (not parked).
        let r1 = timeout(Duration::from_secs(1), rx1.recv())
            .await
            .expect("callback 1 must resolve immediately, not park");
        let r2 = timeout(Duration::from_secs(1), rx2.recv())
            .await
            .expect("callback 2 must resolve immediately, not park");
        assert_eq!(r1, Some(Err(None)), "callback 1 must receive Err(None)");
        assert_eq!(r2, Some(Err(None)), "callback 2 must receive Err(None)");

        // (c) both maps drained for this peer.
        assert!(
            !state.awaiting_connection.contains_key(&peer_addr),
            "awaiting_connection must be drained for the peer"
        );
        assert!(
            !state.awaiting_connection_txs.contains_key(&peer_addr),
            "awaiting_connection_txs must be drained for the peer (lock-step with callbacks)"
        );

        // (d) no peer backoff recorded.
        assert!(
            !state.peer_backoff.is_in_backoff(peer_addr),
            "#4145 SITE 6: a LOCAL handshake-channel-full drop must NOT record peer \
             backoff — that would wrongly delay a legitimate retry."
        );
    }

    /// Source pin (review item 8, invariant a): the connect-command-drop branch
    /// in `connect_peer` must prune the in-transit connection slot, and must NOT
    /// record peer backoff on this path. (The prune touches the live ring, so it
    /// is verified by source-scrape rather than the behavioral test above.)
    #[test]
    fn connect_peer_full_handshake_channel_prunes_in_transit() {
        let src = production_src();
        // Two sites enqueue a Connect: the ordinary dial and the UDP dial
        // beside a pending native one. Bound a window over each failure branch.
        let sites: Vec<&str> = src
            .match_indices("try_send(HandshakeCommand::Connect {")
            .map(|(from, _)| &src[from..(from + 1200).min(src.len())])
            .collect();
        assert_eq!(
            sites.len(),
            2,
            "connect_peer enqueues HandshakeCommand::Connect via try_send at two sites"
        );
        let (ordinary, beside): (Vec<&str>, Vec<&str>) = sites
            .into_iter()
            .partition(|branch| branch.contains("fail_awaiting_connection("));
        let [branch] = ordinary[..] else {
            panic!("exactly one site fails awaiting callbacks via fail_awaiting_connection()");
        };
        // The slot is released through `release_failed_dial`, which prunes the
        // in-transit connection when the address has no ring entry and, for a
        // ring entry with no transport (#6666), releases only the reservation
        // and leaves the entry to the ghost sweep.
        assert!(
            branch.contains("self.release_failed_dial(peer_addr,"),
            "#4145 SITE 6: the connect-command-drop branch must release the in-transit \
             connection slot so the dropped attempt does not leak a reservation."
        );
        const GHOST: &str = include_str!("p2p_protoc/ghost_sweep.rs");
        let release = GHOST
            .split_once("pub(super) fn release_failed_dial(")
            .expect("release_failed_dial")
            .1;
        let release = &release[..release
            .find("\n    }\n")
            .expect("end of release_failed_dial")];
        let prune = release
            .find("cm.prune_in_transit_connection(addr);")
            .expect("release_failed_dial prunes an address with no ring entry");
        let reserve = release
            .find("cm.release_pending_reservation(addr);")
            .expect("release_failed_dial releases a ghost's reservation");
        assert!(
            release[..prune].contains("if !cm.is_in_ring(addr)") && prune < reserve,
            "the bare in-transit prune is reached only for an address with no ring entry"
        );
        // Must NOT record backoff on this local-contention path.
        assert!(
            !branch.contains("record_failure"),
            "#4145 SITE 6: the connect-command-drop branch must NOT record peer backoff \
             (local channel contention is not a remote connection failure)."
        );
        // The UDP dial beside a native one fails only its own callbacks: the
        // native dial still holds the in-transit slot, so nothing is pruned.
        let [branch] = beside[..] else {
            panic!("exactly one site is the UDP dial beside a native one");
        };
        let failure = &branch[..branch
            .find("return Ok(());")
            .expect("the beside site returns after its send")];
        assert!(failure.contains("fail_udp_beside_native("));
        assert!(!failure.contains("prune_in_transit_connection"));
        assert!(!failure.contains("record_failure"));
    }

    /// Source-scrape regression guard for #5154: the periodic 30s
    /// `STATS_LOG_INTERVAL` tick must NEVER re-broadcast `ReadyState`.
    ///
    /// `ConnectionManager::is_peer_ready` returns `true` for any connection
    /// older than `OPTIMISTIC_READY_TIMEOUT` (60s) BEFORE consulting
    /// `ready_peers` (the only reader of what this broadcast wrote), so a
    /// `ready: true` re-broadcast to already-ready-by-timeout peers changes
    /// no receiver's decision. Measured fleet-wide, this tick alone was 3.0%
    /// of every packet the network transmits (9-byte payload, 90 bytes on
    /// the wire per message after framing/AEAD/UDP overhead) for zero
    /// behavioral effect. The on-connect immediate send
    /// (`op_state_manager.rs`) and the transition-driven sends in
    /// `connection_lifecycle.rs` fully cover the semantics that remain.
    ///
    /// Bound the window to the periodic-stats-logging block specifically
    /// (not the whole event loop) so an unrelated future addition of
    /// `handle_broadcast_ready_state` elsewhere in the loop does not
    /// falsely trip this pin.
    #[test]
    fn periodic_stats_tick_does_not_rebroadcast_ready_state() {
        let src = include_str!("p2p_protoc.rs");

        let anchor = "// Periodic stats logging";
        let start = src
            .find(anchor)
            .expect("periodic stats logging block must exist in the event loop");
        // Tight window: bound at the point the tick resets its own counters,
        // the unambiguous tail of this block.
        let end_needle = "loop_iteration_count = 0;";
        let end_rel = src[start..]
            .find(end_needle)
            .expect("periodic stats logging block must reset loop_iteration_count");
        let body = &src[start..start + end_rel];

        assert!(
            !body.contains("handle_broadcast_ready_state"),
            "#5154: the periodic STATS_LOG_INTERVAL tick must not re-broadcast \
             ReadyState — it is provably inert past the 60s optimistic-ready \
             timeout and costs 3% of all network packets. Block:\n{body}"
        );
        assert!(
            !body.contains("min_ready_connections"),
            "#5154: the periodic tick must not reference readiness gating at \
             all — the re-broadcast conditional should be fully removed, not \
             just its call site. Block:\n{body}"
        );
    }
    /// A CONNECT request for `tx` and an upstream `Rejected` for it: one
    /// awaits a reply, the other does not.
    fn connect_request_and_rejection(
        tx: crate::message::Transaction,
    ) -> (crate::message::NetMessage, crate::message::NetMessage) {
        use crate::message::{NetMessage, NetMessageV1};
        use crate::operations::connect::{ConnectMsg, ConnectRequest};
        use crate::ring::{Location, PeerKeyLocation};
        let joiner: std::net::SocketAddr = "198.51.100.241:9431".parse().unwrap();
        let request = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
            id: tx,
            payload: ConnectRequest {
                desired_location: Location::from_address(&joiner),
                joiner: PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    joiner,
                ),
                ttl: 4,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            },
        }));
        let rejected = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
            id: tx,
            desired_location: Location::from_address(&joiner),
        }));
        (request, rejected)
    }

    /// A waiting driver is given a message for its transaction from a remote
    /// peer only if this node sent a request awaiting a reply for the
    /// transaction to that peer. A reply sent upstream does not make its
    /// recipient a reply source. A message with no source is local and passes.
    #[tokio::test]
    async fn a_waiter_takes_replies_only_from_peers_a_request_went_to() {
        use super::dispatch::{
            install_pending_op_callback, record_request_target, waiter_for_message,
        };
        use std::net::SocketAddr;

        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::connect::ConnectMsg>();
        let (request, rejected) = connect_request_and_rejection(tx);
        let downstream: SocketAddr = "203.0.113.50:5001".parse().unwrap();
        let upstream: SocketAddr = "203.0.113.50:5002".parse().unwrap();
        let other: SocketAddr = "203.0.113.50:5003".parse().unwrap();
        let now = Instant::now();

        let (sender, mut rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        install_pending_op_callback(&mut state, tx, sender);
        record_request_target(&mut state, &request, downstream, now);
        record_request_target(&mut state, &rejected, upstream, now);

        for source in [upstream, other] {
            let cb = waiter_for_message(&state, &rejected, Some(source), None);
            assert!(cb.is_none(), "{source}: no request went there");
            assert!(!crate::node::try_forward_driver_reply(
                cb.as_ref(),
                rejected.clone(),
                "connect"
            ));
        }
        assert!(rx.try_recv().is_err(), "nothing reached the waiter");
        assert!(
            waiter_for_message(&state, &rejected, None, None).is_some(),
            "local"
        );

        let cb = waiter_for_message(&state, &rejected, Some(downstream), None);
        assert!(crate::node::try_forward_driver_reply(
            cb.as_ref(),
            rejected.clone(),
            "connect"
        ));
        assert!(
            matches!(rx.try_recv(), Ok(crate::node::WaiterReply::Reply(_))),
            "the reply from the peer the request went to reached the waiter"
        );

        // A joiner reports a failed acceptor along the path the request came,
        // so it is passed on from the peer that sent this node the request, and
        // from a peer this node asked, but from no other.
        let failed = crate::message::NetMessage::V1(crate::message::NetMessageV1::Connect(
            crate::operations::connect::ConnectMsg::ConnectFailed {
                id: tx,
                failed_acceptor_addr: other,
            },
        ));
        let passed = |source, connect_upstream| {
            waiter_for_message(&state, &failed, Some(source), connect_upstream).is_some()
        };
        assert!(passed(upstream, Some(upstream)));
        assert!(passed(downstream, Some(upstream)));
        assert!(!passed(other, Some(upstream)), "not on the request's path");
        assert!(!passed(other, None), "this node relays no such CONNECT");
        assert!(
            waiter_for_message(&state, &rejected, Some(upstream), Some(upstream)).is_none(),
            "only a ConnectFailed comes from upstream"
        );
    }

    /// A waiting driver is passed the messages of its transaction's operation.
    #[tokio::test]
    async fn a_waiter_takes_only_messages_of_its_own_operation() {
        use super::dispatch::{
            install_pending_op_callback, record_request_target, waiter_for_message,
        };
        use crate::dev_tool::Transaction;
        use crate::message::{NetMessage, NetMessageV1, TransactionType};
        use crate::operations::connect::ConnectMsg;
        use crate::operations::get::{GetMsg, GetMsgResult};
        use crate::operations::put::PutMsg;
        use crate::operations::subscribe::{SubscribeMsg, SubscribeMsgResult};

        let peer: std::net::SocketAddr = "203.0.113.53:5001".parse().unwrap();
        let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([7u8; 32]);
        let replies = |id: Transaction| {
            [
                (
                    TransactionType::Get,
                    NetMessage::from(GetMsg::Response {
                        id,
                        instance_id,
                        result: GetMsgResult::NotFound,
                        hop_count: 1,
                    }),
                ),
                (
                    TransactionType::Put,
                    NetMessage::from(PutMsg::Error {
                        id,
                        cause: "no".to_string(),
                    }),
                ),
                (
                    TransactionType::Subscribe,
                    NetMessage::from(SubscribeMsg::Response {
                        id,
                        instance_id,
                        result: SubscribeMsgResult::NotFound,
                        hop_count: 1,
                    }),
                ),
                (
                    TransactionType::Connect,
                    connect_request_and_rejection(id).1,
                ),
                (
                    TransactionType::Connect,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                        id,
                        failed_acceptor_addr: peer,
                    })),
                ),
            ]
        };
        for tx in [
            Transaction::new::<GetMsg>(),
            Transaction::new::<PutMsg>(),
            Transaction::new::<SubscribeMsg>(),
            Transaction::new::<ConnectMsg>(),
        ] {
            let mut state = super::EventListenerState::new();
            let (sender, _rx) = mpsc::channel::<crate::node::WaiterReply>(1);
            install_pending_op_callback(&mut state, tx, sender);
            let request = connect_request_and_rejection(tx).0;
            record_request_target(&mut state, &request, peer, Instant::now());
            for (operation, reply) in replies(tx) {
                for source in [Some(peer), None] {
                    assert_eq!(
                        waiter_for_message(&state, &reply, source, Some(peer)).is_some(),
                        operation == tx.transaction_type(),
                        "{reply} for a {:?} transaction from {source:?}",
                        tx.transaction_type()
                    );
                }
            }
        }
    }

    /// A retry that reuses the transaction for another peer, after the first
    /// attempt's waiter was released, still accepts a late reply from the
    /// first peer. A request sent while no driver waits records nothing.
    #[tokio::test]
    async fn reply_sources_outlive_a_released_waiter() {
        use super::dispatch::{
            install_pending_op_callback, record_request_target, waiter_for_message,
        };
        use std::net::SocketAddr;

        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::connect::ConnectMsg>();
        let (request, rejected) = connect_request_and_rejection(tx);
        let first: SocketAddr = "203.0.113.51:5001".parse().unwrap();
        let second: SocketAddr = "203.0.113.51:5002".parse().unwrap();
        let other: SocketAddr = "203.0.113.51:5003".parse().unwrap();
        let now = Instant::now();

        record_request_target(&mut state, &request, other, now);
        assert!(state.reply_sources.is_empty(), "no driver was waiting");

        let (sender, _rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        install_pending_op_callback(&mut state, tx, sender);
        record_request_target(&mut state, &request, first, now);
        state.pending_op_results.remove(&tx);

        let (sender, _rx2) = mpsc::channel::<crate::node::WaiterReply>(1);
        install_pending_op_callback(&mut state, tx, sender);
        record_request_target(&mut state, &request, second, now);
        assert!(waiter_for_message(&state, &rejected, Some(first), None).is_some());
        assert!(waiter_for_message(&state, &rejected, Some(second), None).is_some());
        assert!(waiter_for_message(&state, &rejected, Some(other), None).is_none());
    }

    /// Reply sources are kept while a driver waits on the transaction, and
    /// dropped once none does and no request went out for REPLY_SOURCES_IDLE.
    #[tokio::test]
    async fn reply_sources_are_swept_once_idle_without_a_waiter() {
        use super::dispatch::{
            install_pending_op_callback, record_request_target, sweep_reply_sources,
        };
        use std::net::SocketAddr;

        let mut state = super::EventListenerState::new();
        let peer: SocketAddr = "203.0.113.52:5001".parse().unwrap();
        let now = Instant::now();
        let waiting = crate::dev_tool::Transaction::new::<crate::operations::connect::ConnectMsg>();
        let idle = crate::dev_tool::Transaction::new::<crate::operations::connect::ConnectMsg>();
        let mut receivers = Vec::new();
        for tx in [waiting, idle] {
            let (sender, rx) = mpsc::channel::<crate::node::WaiterReply>(1);
            receivers.push(rx);
            install_pending_op_callback(&mut state, tx, sender);
            record_request_target(&mut state, &connect_request_and_rejection(tx).0, peer, now);
        }
        state.pending_op_results.remove(&idle);

        let just_inside = now + super::REPLY_SOURCES_IDLE - Duration::from_secs(1);
        sweep_reply_sources(&mut state, just_inside);
        assert!(state.reply_sources.contains_key(&idle));

        let later = now + super::REPLY_SOURCES_IDLE + Duration::from_secs(3600);
        sweep_reply_sources(&mut state, later);
        assert!(!state.reply_sources.contains_key(&idle), "idle, no waiter");
        assert!(state.reply_sources.contains_key(&waiting), "a driver waits");
    }

    /// The event loop uses the functions the tests above exercise: inbound
    /// dispatch picks the waiter with `waiter_for_message`, every outbound
    /// message is offered to `record_request_target` before it is sent, and
    /// the periodic cleanup sweeps reply sources. Comment lines are ignored.
    #[test]
    fn event_loop_checks_records_and_sweeps_reply_sources() {
        // Production code only: everything before the first test module
        // (so an anchor can never land on this test's own literals), with
        // `//` comments removed.
        fn code(src: &str) -> String {
            let first_test_mod = ["\n#[cfg(test)]\nmod ", "\n#[cfg(test)]\npub(crate) mod "]
                .iter()
                .filter_map(|m| src.find(m))
                .min()
                .expect("a test module");
            let production = &src[..first_test_mod];
            production
                .lines()
                .map(|l| l.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("\n")
        }
        let event_loop = code(include_str!("p2p_protoc.rs"));
        let dispatch = code(include_str!("p2p_protoc/dispatch.rs"));

        let start = dispatch
            .find("async fn process_message(")
            .expect("process_message renamed");
        let end = start + dispatch[start..].find("\n    }\n").expect("end");
        let body = &dispatch[start..end];
        assert!(body.contains("waiter_for_message(state, &msg, source_addr, connect_upstream)"));
        assert!(
            body.contains("let connect_upstream = op_manager.relay_connect_upstream(msg.id());")
        );
        assert!(!body.contains("pending_op_results.get("));

        let start = event_loop
            .find("ConnEvent::OutboundMessageWithTarget { target_addr, msg } => {")
            .expect("outbound arm moved");
        let end = start
            + event_loop[start..]
                .find("\n                        }\n")
                .expect("end");
        let body = &event_loop[start..end];
        let record = body
            .find("dispatch::record_request_target(")
            .expect("the outbound arm records request targets");
        let send = body.find(".send(").expect("the outbound arm sends");
        assert!(record < send, "recorded before the message is sent");

        let start = event_loop
            .find("if state.last_pending_op_cleanup.elapsed() > PENDING_OP_CLEANUP_INTERVAL {")
            .expect("cleanup moved");
        let end = start
            + event_loop[start..]
                .find("\n                }\n")
                .expect("end");
        let cleanup_block = &event_loop[start..end];
        assert!(
            cleanup_block.contains("dispatch::sweep_reply_sources(&mut state"),
            "the periodic cleanup sweeps reply sources"
        );
        assert!(
            cleanup_block.contains("dispatch::sweep_client_waiters(&mut state"),
            "the periodic cleanup sweeps client waiters"
        );
        assert!(
            cleanup_block.contains("ctx.sweep_expired_broadcast_retries("),
            "the periodic cleanup sweeps expired broadcast retries"
        );
    }

    /// Deterministic reproduction of the "failed notifying, channel closed"
    /// leak on originator-loopback PUT (the #4111 forbidden marker,
    /// v0.2.118 field reports).
    ///
    /// Sequence modelled (no timing, no threads):
    ///   1. The originator's `send_and_await` registers a LIVE waiter under
    ///      `tx` (`install_pending_op_callback` observes a live callback and
    ///      inserts it).
    ///   2. The relay driver — running on the SAME node (originator
    ///      loopback) — emits a payload for the SAME `tx` through the
    ///      op-execution channel (`send_fire_and_forget` forward, or
    ///      `send_local_loopback` Response). Its dummy callback is designed
    ///      to be observed closed, but the receiver half only drops when the
    ///      producer's poll finishes; the event loop runs on a different OS
    ///      thread and can dequeue the payload inside the enqueue→drop
    ///      window (observed in the field on a starved 1-CPU gateway:
    ///      `is_closed()` returned false). That state is modelled here by
    ///      holding the dummy receiver alive across the install call.
    ///   3. The producer's poll finishes: the dummy receiver drops.
    ///   4. The terminal Response arrives; the bypass looks up
    ///      `pending_op_results[tx]` and forwards via
    ///      `try_forward_driver_reply`.
    ///
    /// Pre-fix behaviour: step 2's insert CLOBBERS the live waiter, dropping
    /// the originator's sender — the driver's `recv()` yields `None`
    /// (surfaced as `OpError::NotificationError`, i.e. "failed notifying,
    /// channel closed"), and step 4's `try_send` hits the closed dummy
    /// (`err=channel closed` with a callback still registered). The PUT
    /// itself succeeded — an infrastructure leak misreported as a failure.
    ///
    /// Contract pinned: an op-execution payload must NEVER displace a LIVE
    /// `pending_op_results` waiter.
    #[tokio::test]
    async fn op_execution_payload_must_not_clobber_live_waiter() {
        use crate::message::MessageStats; // for `msg.id()`
        use tokio::sync::mpsc::error::TryRecvError;

        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::put::PutMsg>();

        // Step 1: the originator's live waiter (send_and_await's callback).
        let (originator_sender, mut originator_rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        super::dispatch::install_pending_op_callback(&mut state, tx, originator_sender);
        assert!(
            state.pending_op_results.contains_key(&tx),
            "precondition: the originator's live waiter must be installed"
        );

        // Step 2: the relay's dummy callback for the SAME tx, observed while
        // its receiver is still alive.
        let (dummy_sender, dummy_receiver) = mpsc::channel::<crate::node::WaiterReply>(1);
        super::dispatch::install_pending_op_callback(&mut state, tx, dummy_sender);

        // Step 3: the producer's poll finishes — the dummy receiver drops.
        drop(dummy_receiver);

        // The originator's driver must still be wired: its `recv()` must NOT
        // resolve to `None` (that is `OpError::NotificationError` — the
        // forbidden "failed notifying, channel closed" leak).
        match originator_rx.try_recv() {
            Err(TryRecvError::Empty) => {} // still connected, still waiting — correct
            Err(TryRecvError::Disconnected) => panic!(
                "originator's waiter channel was closed by the dummy-callback \
                 install: the driver's recv() yields None -> NotificationError \
                 -> the client sees 'failed notifying, channel closed' for a \
                 PUT that succeeded (the #4111 forbidden marker)"
            ),
            Ok(other) => panic!("no reply was sent yet, got {other:?}"),
        }

        // Step 4: the Response arrives and the bypass forwards it to the
        // registered callback (mirrors `process_message`'s clone-then-forward).
        let reply = crate::message::NetMessage::V1(crate::message::NetMessageV1::Aborted(tx));
        let cb = state.pending_op_results.get(&tx).cloned();
        let handled = crate::node::try_forward_driver_reply(cb.as_ref(), reply, "put");
        assert!(handled, "a callback must be registered for the tx");

        // The originator must actually RECEIVE the terminal reply.
        match originator_rx.try_recv() {
            Ok(crate::node::WaiterReply::Reply(msg)) => {
                assert_eq!(msg.id(), &tx, "forwarded reply must carry the tx");
            }
            other => panic!(
                "originator never received the terminal reply (got {other:?}): \
                 the reply was forwarded into the clobbering dummy callback \
                 whose receiver is gone (try_send err=channel closed)"
            ),
        }
    }

    /// A relayed GET may have asked two peers, so losing one of them leaves its
    /// waiter in place for the other's reply. Any other waiter is removed.
    #[tokio::test]
    async fn orphaning_keeps_only_the_waiter_of_a_get_that_asked_two_peers() {
        use crate::node::WaiterReply;
        use crate::operations::{connect::ConnectMsg, get::GetMsg};

        let peer: std::net::SocketAddr = "203.0.113.51:5001".parse().unwrap();
        for (tx, slots, kept) in [
            (crate::dev_tool::Transaction::new::<GetMsg>(), 3, true),
            (crate::dev_tool::Transaction::new::<GetMsg>(), 1, false),
            (crate::dev_tool::Transaction::new::<ConnectMsg>(), 3, false),
        ] {
            let mut state = super::EventListenerState::new();
            let tracker = crate::ring::LiveTransactionTracker::new();
            let (sender, mut driver) = mpsc::channel(slots);
            super::dispatch::install_pending_op_callback(&mut state, tx, sender);
            super::orphan_transaction(&mut state, &tracker, tx, peer);
            assert!(matches!(
                driver.try_recv(),
                Ok(WaiterReply::PeerDisconnected { peer: gone }) if gone == peer
            ));
            assert_eq!(state.pending_op_results.contains_key(&tx), kept, "{tx}");
        }
    }

    /// A REFUSED newcomer's sender must be DROPPED, not parked.
    ///
    /// The guard's contract is not only "the incumbent survives" — it is also
    /// that the refused caller learns it was refused. Dropping the sender makes
    /// the newcomer's `recv()` yield `None`, which is what drives the ~360ms
    /// infra-retry in `op_ctx.rs`. A refactor that stashed skipped senders
    /// anywhere — a retry queue, a side map, even a stray clone held in a local
    /// — would silently convert every skip into a full-`OPERATION_TTL` hang,
    /// and every other test in this module would still pass: they all assert
    /// about the INCUMBENT, and none observes what became of the newcomer.
    #[tokio::test]
    async fn install_pending_op_callback_drops_a_refused_newcomer() {
        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::put::PutMsg>();

        // A live incumbent holds the slot.
        let (incumbent_tx_, _incumbent_rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        state.pending_op_results.insert(tx, incumbent_tx_);

        // The newcomer is refused. Keep its RECEIVER so we can observe the
        // sender's fate; the function must not retain the sender anywhere.
        use tokio::sync::mpsc::error::TryRecvError;

        let (newcomer_tx, mut newcomer_rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        super::dispatch::install_pending_op_callback(&mut state, tx, newcomer_tx);

        assert!(
            !state
                .pending_op_results
                .get(&tx)
                .expect("incumbent must still hold the slot")
                .is_closed(),
            "the live incumbent must survive the refusal"
        );

        // `None`, not `Empty`: every clone of the sender is gone, so the
        // newcomer's driver fails fast and retries instead of hanging to TTL.
        assert!(
            matches!(newcomer_rx.try_recv(), Err(TryRecvError::Disconnected)),
            "a refused newcomer's sender must be dropped, not parked — otherwise \
             its recv() blocks until OPERATION_TTL instead of failing fast"
        );
    }

    /// Branch 1 of `install_pending_op_callback`: an incoming callback that is
    /// ALREADY closed is never inserted.
    ///
    /// This is the pre-existing #3100 bound — the driver task can be cancelled
    /// between `op_execution_sender.send()` and the event loop reaching the
    /// payload (simulation teardown drops driver futures), and inserting a dead
    /// sender would hold the slot until the 60s sweep. Guarded end-to-end by
    /// `test_pending_op_results_bounded`, but only through a full simulation;
    /// this pins the decision itself.
    #[tokio::test]
    async fn install_pending_op_callback_skips_a_closed_incoming_callback() {
        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::put::PutMsg>();

        let (sender, receiver) = mpsc::channel::<crate::node::WaiterReply>(1);
        drop(receiver); // the driver was cancelled before we got here
        assert!(
            sender.is_closed(),
            "precondition: the callback must be closed"
        );

        super::dispatch::install_pending_op_callback(&mut state, tx, sender);

        assert!(
            !state.pending_op_results.contains_key(&tx),
            "a closed callback must not occupy a pending_op_results slot: it \
             would be held until the 60s sweep, which is the #3100 unbounded \
             growth this skip exists to prevent"
        );
    }

    /// Branch 3 of `install_pending_op_callback`, the sub-case the live-waiter
    /// guard puts at risk: a CLOSED incumbent must still be replaced.
    ///
    /// The guard refuses to displace a live waiter only. If it were ever
    /// loosened to `pending_op_results.get(&tx).is_some()` — dropping the
    /// `!existing.is_closed()` predicate — dead entries would accumulate in the
    /// map, reintroducing #3100 by the other door. That mutation passes
    /// `op_execution_payload_must_not_clobber_live_waiter`, whose incumbent is
    /// live; this test is what fails it.
    #[tokio::test]
    async fn install_pending_op_callback_replaces_a_closed_incumbent() {
        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::put::PutMsg>();

        // A stale incumbent whose receiver is already gone.
        let (stale_sender, stale_receiver) = mpsc::channel::<crate::node::WaiterReply>(1);
        super::dispatch::install_pending_op_callback(&mut state, tx, stale_sender);
        drop(stale_receiver);
        assert!(
            state.pending_op_results[&tx].is_closed(),
            "precondition: the incumbent must be closed"
        );

        // A live callback for the same tx must take the slot.
        let (fresh_sender, mut fresh_rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        super::dispatch::install_pending_op_callback(&mut state, tx, fresh_sender);

        assert!(
            !state.pending_op_results[&tx].is_closed(),
            "a closed incumbent must be replaced, not preserved: keeping it \
             strands the slot and strands this waiter"
        );

        // And the slot must be wired to the NEW waiter, not merely non-closed.
        let reply = crate::message::NetMessage::V1(crate::message::NetMessageV1::Aborted(tx));
        use crate::message::MessageStats; // for `msg.id()`

        let cb = state.pending_op_results.get(&tx).cloned();
        crate::node::try_forward_driver_reply(cb.as_ref(), reply, "put");
        // Assert the reply ARRIVED, not merely that the map had an entry.
        // `try_forward_driver_reply` returns true for any Some(callback) — a
        // try_send that fails Closed or Full is swallowed into a debug! — and
        // `!matches!(.., Err(Empty))` also passes on Err(Disconnected) and on
        // Ok(PeerDisconnected). A refactor that dropped `fresh_sender` instead
        // of installing it would satisfy both and still be wrong.
        match fresh_rx.try_recv() {
            Ok(crate::node::WaiterReply::Reply(msg)) => {
                assert_eq!(msg.id(), &tx, "the replacing waiter got the wrong tx");
            }
            other => {
                panic!("the replacing waiter never received the terminal reply (got {other:?})")
            }
        }
    }

    /// Branch 3 of `install_pending_op_callback`, plain case: no existing
    /// entry and a live callback inserts.
    ///
    /// Asserted as a precondition inside
    /// `op_execution_payload_must_not_clobber_live_waiter`; stated separately
    /// so the extracted function's branch coverage is legible on its own.
    #[tokio::test]
    async fn install_pending_op_callback_inserts_when_the_slot_is_empty() {
        let mut state = super::EventListenerState::new();
        let tx = crate::dev_tool::Transaction::new::<crate::operations::put::PutMsg>();

        let (sender, _rx) = mpsc::channel::<crate::node::WaiterReply>(1);
        super::dispatch::install_pending_op_callback(&mut state, tx, sender);

        assert!(
            state.pending_op_results.contains_key(&tx),
            "a live callback must take an empty slot"
        );
        assert!(!state.pending_op_results[&tx].is_closed());
    }
}
