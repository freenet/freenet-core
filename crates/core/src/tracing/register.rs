use std::{path::PathBuf, sync::Arc, time::SystemTime};

use chrono::{DateTime, Utc};
use either::Either;
use futures::{FutureExt, future::BoxFuture};
use serde::{Deserialize, Serialize};
use tokio::{net::TcpStream, sync::mpsc};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::{
    config::GlobalExecutor,
    message::{MessageStats, Transaction},
    node::PeerId,
    ring::{PeerKeyLocation, Ring},
    router::RouteEvent,
};

// Items from sibling submodules (via root re-exports) are accessible via `use super::*`.
use super::*;

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub(crate) struct ListenerLogId(pub(crate) usize);

/// A type that reacts to incoming messages from the network and records information about them.
pub(crate) trait NetEventRegister: std::any::Any + Send + Sync + 'static {
    fn register_events<'a>(
        &'a self,
        events: Either<NetEventLog<'a>, Vec<NetEventLog<'a>>>,
    ) -> BoxFuture<'a, ()>;
    // No production caller remains: the only one was the garbage-collection
    // sweep's `ops.completed` branch, removed with that set (ANT-2026-OZWLXLHH),
    // which could never run. Kept as part of the registers' interface; tests
    // still exercise every implementation.
    #[allow(dead_code)]
    fn notify_of_time_out(
        &mut self,
        tx: Transaction,
        op_type: &str,
        target_peer: Option<String>,
    ) -> BoxFuture<'_, ()>;
    fn trait_clone(&self) -> Box<dyn NetEventRegister>;
}

#[cfg(feature = "trace-ot")]
pub(crate) struct CombinedRegister<const N: usize>([Box<dyn NetEventRegister>; N]);

#[cfg(feature = "trace-ot")]
impl<const N: usize> CombinedRegister<N> {
    pub fn new(registries: [Box<dyn NetEventRegister>; N]) -> Self {
        Self(registries)
    }
}

#[cfg(feature = "trace-ot")]
impl<const N: usize> NetEventRegister for CombinedRegister<N> {
    fn register_events<'a>(
        &'a self,
        events: Either<NetEventLog<'a>, Vec<NetEventLog<'a>>>,
    ) -> BoxFuture<'a, ()> {
        async move {
            for registry in &self.0 {
                registry.register_events(events.clone()).await;
            }
        }
        .boxed()
    }

    fn trait_clone(&self) -> Box<dyn NetEventRegister> {
        Box::new(self.clone())
    }

    fn notify_of_time_out(
        &mut self,
        tx: Transaction,
        op_type: &str,
        target_peer: Option<String>,
    ) -> BoxFuture<'_, ()> {
        let op_type = op_type.to_string();
        async move {
            for reg in &mut self.0 {
                reg.notify_of_time_out(tx, &op_type, target_peer.clone())
                    .await;
            }
        }
        .boxed()
    }
}

#[cfg(feature = "trace-ot")]
impl<const N: usize> Clone for CombinedRegister<N> {
    fn clone(&self) -> Self {
        let mut i = 0;
        let cloned: [Box<dyn NetEventRegister>; N] = [None::<()>; N].map(|_| {
            let cloned = self.0[i].trait_clone();
            i += 1;
            cloned
        });
        Self(cloned)
    }
}

/// A dynamic register that can hold multiple event registers.
/// Unlike CombinedRegister, this uses a Vec so the number of registers
/// can be determined at runtime.
pub(crate) struct DynamicRegister(Vec<Box<dyn NetEventRegister>>);

impl DynamicRegister {
    pub(crate) fn new(registries: Vec<Box<dyn NetEventRegister>>) -> Self {
        Self(registries)
    }
}

impl NetEventRegister for DynamicRegister {
    fn register_events<'a>(
        &'a self,
        events: Either<NetEventLog<'a>, Vec<NetEventLog<'a>>>,
    ) -> BoxFuture<'a, ()> {
        async move {
            for registry in &self.0 {
                registry.register_events(events.clone()).await;
            }
        }
        .boxed()
    }

    fn trait_clone(&self) -> Box<dyn NetEventRegister> {
        Box::new(self.clone())
    }

    fn notify_of_time_out(
        &mut self,
        tx: Transaction,
        op_type: &str,
        target_peer: Option<String>,
    ) -> BoxFuture<'_, ()> {
        let op_type = op_type.to_string();
        async move {
            for reg in &mut self.0 {
                reg.notify_of_time_out(tx, &op_type, target_peer.clone())
                    .await;
            }
        }
        .boxed()
    }
}

impl Clone for DynamicRegister {
    fn clone(&self) -> Self {
        Self(self.0.iter().map(|r| r.trait_clone()).collect())
    }
}

#[derive(Clone)]
pub(crate) struct NetEventLog<'a> {
    pub(crate) tx: &'a Transaction,
    pub(crate) peer_id: PeerId,
    pub(crate) kind: EventKind,
}

// GET telemetry migrated to `record_get_access` /
// `mark_local_client_access` and operator-facing tracing spans;
// these `NetEventLog` constructors are no longer emitted but kept
// for symmetry with the surviving counterparts.
#[allow(dead_code)]
impl<'a> NetEventLog<'a> {
    /// Safely get the peer_id from the ring's connection manager.
    /// Returns None if the peer doesn't have a known address (e.g., during startup).
    /// Telemetry should never panic - we just skip events if we can't identify ourselves.
    fn get_own_peer_id(ring: &Ring) -> Option<PeerId> {
        let own_loc = ring.connection_manager.own_location();
        own_loc
            .socket_addr()
            .map(|addr| PeerId::new(own_loc.pub_key().clone(), addr))
    }

    /// Returns true if `msg` is an operation request/initiation message whose
    /// transaction ID should anchor a local monotonic start timestamp (#6514).
    /// Responses, rejections, and unsolicited control packets return false so
    /// they cannot pollute `tx_start_times`.
    ///
    /// Exhaustively matches `NetMessageV1` so any newly added top-level message
    /// family forces an explicit decision here.
    #[allow(clippy::wildcard_enum_match_arm)]
    fn is_request_message(msg: &NetMessageV1) -> bool {
        match msg {
            NetMessageV1::Connect(connect::ConnectMsg::Request { .. }) => true,
            NetMessageV1::Connect(_) => false,
            NetMessageV1::Put(
                PutMsg::Request { .. }
                | PutMsg::RequestCodeHash { .. }
                | PutMsg::RequestStreaming { .. },
            ) => true,
            NetMessageV1::Put(_) => false,
            NetMessageV1::Get(GetMsg::Request { .. }) => true,
            NetMessageV1::Get(_) => false,
            NetMessageV1::Subscribe(SubscribeMsg::Request { .. }) => true,
            NetMessageV1::Subscribe(_) => false,
            NetMessageV1::Update(
                UpdateMsg::RequestUpdate { .. } | UpdateMsg::RequestUpdateStreaming { .. },
            ) => true,
            NetMessageV1::Update(_) => false,
            NetMessageV1::Aborted(_)
            | NetMessageV1::NeighborHosting { .. }
            | NetMessageV1::InterestSync { .. }
            | NetMessageV1::ReadyState { .. }
            | NetMessageV1::SubscribeHint(_) => false,
        }
    }

    pub fn route_event(
        tx: &'a Transaction,
        ring: &'a Ring,
        route_event: &RouteEvent,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Route(route_event.clone()),
        })
    }

    /// Create a disconnected event with full context.
    ///
    /// # Arguments
    /// * `ring` - The ring containing connection state
    /// * `from` - The peer that was disconnected
    /// * `reason` - Structured reason for disconnection
    /// * `connection_duration_ms` - How long the connection was open
    /// * `bytes_sent` - Bytes sent to the peer during connection
    /// * `bytes_received` - Bytes received from the peer during connection
    pub fn disconnected_with_context(
        ring: &'a Ring,
        from: &'a PeerId,
        reason: DisconnectReason,
        connection_duration_ms: Option<u64>,
        bytes_sent: Option<u64>,
        bytes_received: Option<u64>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::Disconnected {
                from: from.clone(),
                reason,
                connection_duration_ms,
                bytes_sent,
                bytes_received,
            },
        })
    }

    /// Create a disconnected event with minimal context (backwards compatible).
    /// Note: Prefer `disconnected_with_context` with explicit `DisconnectReason` variants.
    #[allow(dead_code)] // Kept as simpler API for external callers
    pub fn disconnected(ring: &'a Ring, from: &'a PeerId, reason: Option<String>) -> Option<Self> {
        Self::disconnected_with_context(ring, from, reason.into(), None, None, None)
    }

    /// Create a Put failure event.
    pub fn put_failure(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        reason: OperationFailure,
        hop_count: Option<usize>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Put(PutEvent::PutFailure {
                id: *tx,
                requester: own_loc.clone(),
                target: own_loc,
                key,
                hop_count,
                reason,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a Get failure event.
    pub fn get_failure(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        reason: OperationFailure,
        hop_count: Option<usize>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::GetFailure {
                id: *tx,
                requester: own_loc.clone(),
                instance_id,
                target: own_loc,
                hop_count,
                reason,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a ConnectRequest sent event.
    pub fn connect_request_sent(
        tx: &'a Transaction,
        ring: &'a Ring,
        desired_location: Location,
        joiner: PeerKeyLocation,
        target: PeerKeyLocation,
        ttl: u8,
        is_initial: bool,
    ) -> Option<Self> {
        ring.record_tx_start(*tx);
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Connect(ConnectEvent::RequestSent {
                desired_location,
                joiner,
                target,
                ttl,
                is_initial,
            }),
        })
    }

    /// Create a ConnectRequest received event.
    ///
    /// `from_addr` is the socket address of the upstream peer that sent the request.
    /// We look up the full PeerKeyLocation from the connection manager if available.
    #[allow(clippy::too_many_arguments)]
    pub fn connect_request_received(
        tx: &'a Transaction,
        ring: &'a Ring,
        desired_location: Location,
        joiner: PeerKeyLocation,
        from_addr: std::net::SocketAddr,
        forwarded_to: Option<PeerKeyLocation>,
        accepted: bool,
        ttl: u8,
    ) -> Option<Self> {
        ring.record_tx_start(*tx);
        let peer_id = Self::get_own_peer_id(ring)?;
        // Look up the full peer info from connection manager if the peer is already connected
        let from_peer = ring.connection_manager.get_peer_by_addr(from_addr);
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Connect(ConnectEvent::RequestReceived {
                desired_location,
                joiner,
                from_addr,
                from_peer,
                forwarded_to,
                accepted,
                ttl,
            }),
        })
    }

    /// Create a ConnectResponse sent event.
    pub fn connect_response_sent(
        tx: &'a Transaction,
        ring: &'a Ring,
        acceptor: PeerKeyLocation,
        joiner: PeerKeyLocation,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Connect(ConnectEvent::ResponseSent { acceptor, joiner }),
        })
    }

    /// Create a ConnectResponse received event.
    pub fn connect_response_received(
        tx: &'a Transaction,
        ring: &'a Ring,
        acceptor: PeerKeyLocation,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Connect(ConnectEvent::ResponseReceived {
                acceptor,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
            }),
        })
    }

    /// Create a `ConnectEvent::Connected` event when a transport connection is
    /// actually established and added to this peer's ring (#6707).
    ///
    /// Emitted once per newly added ring peer (never on `ConnectMsg::Response`
    /// before dialing, and never duplicated on same-peer relocation/re-add).
    pub fn connected(tx: Option<&'a Transaction>, ring: &Ring, peer: &PeerId) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let this_peer = peer_id.as_peer_key_location();
        let connected = PeerKeyLocation::new(peer.pub_key().clone(), peer.socket_addr());
        let connection_type = if ring.connection_manager.is_gateway()
            || ring.is_configured_gateway_addr(peer.socket_addr())
        {
            ConnectionType::Gateway
        } else {
            ConnectionType::Direct
        };
        let (event_tx, elapsed_ms) = match tx {
            Some(tx) => (tx, ring.tx_elapsed_ms_opt(*tx)),
            None => (Transaction::NULL, None),
        };
        let this_peer_connection_count = ring.connection_manager.connection_count();
        Some(NetEventLog {
            tx: event_tx,
            peer_id,
            kind: EventKind::Connect(ConnectEvent::Connected {
                this: this_peer,
                connected,
                elapsed_ms,
                connection_type,
                latency_ms: None,
                this_peer_connection_count,
                initiated_by: None,
            }),
        })
    }

    // ==================== PUT Operation Helpers ====================

    /// Create a Put request event.
    pub fn put_request(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        target: PeerKeyLocation,
        htl: usize,
    ) -> Option<Self> {
        ring.record_tx_start(*tx);
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Put(PutEvent::Request {
                id: *tx,
                requester: own_loc,
                key,
                target,
                htl,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a Put success event.
    pub fn put_success(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        target: PeerKeyLocation,
        hop_count: Option<usize>,
        state_hash: Option<String>,
        state_size: Option<usize>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Put(PutEvent::PutSuccess {
                id: *tx,
                requester: own_loc,
                target,
                key,
                hop_count,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
                state_hash,
                state_size,
            }),
        })
    }

    // ==================== GET Operation Helpers ====================

    /// Create a Get request event.
    pub fn get_request(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        target: PeerKeyLocation,
        htl: usize,
        upstream: Option<PeerKeyLocation>,
    ) -> Option<Self> {
        ring.record_tx_start(*tx);
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::Request {
                id: *tx,
                requester: own_loc,
                instance_id,
                target,
                htl,
                timestamp: chrono::Utc::now().timestamp() as u64,
                upstream,
                key_location: Some(Location::from(&instance_id)),
            }),
        })
    }

    /// Create a Get success event.
    pub fn get_success(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        target: PeerKeyLocation,
        hop_count: Option<usize>,
        state_hash: Option<String>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::GetSuccess {
                id: *tx,
                requester: own_loc,
                target,
                key,
                hop_count,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
                state_hash,
            }),
        })
    }

    /// Create a Get not found event.
    pub fn get_not_found(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        hop_count: Option<usize>,
        downstream_wait: Option<(u64, u32)>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::GetNotFound {
                id: *tx,
                requester: own_loc.clone(),
                instance_id,
                target: own_loc,
                hop_count,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
                key_location: Some(Location::from(&instance_id)),
                downstream_wait_ms: downstream_wait.map(|(ms, _)| ms),
                downstream_timeout_attempts: downstream_wait.map(|(_, n)| n),
            }),
        })
    }

    /// Create the authoritative client-visible GET terminal event (see
    /// [`GetEvent::ClientTerminal`]). Emitted once per client GET op (and
    /// once per sub-op GET, tagged) from the driver so streaming (> 64 KB)
    /// successes — invisible to the inline `GetSuccess` path — are
    /// measurable.
    #[allow(clippy::too_many_arguments)]
    pub fn get_terminal(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        key: Option<ContractKey>,
        outcome: GetTerminalOutcome,
        streamed: bool,
        is_sub_op: bool,
        attempts: usize,
        hop_count: Option<usize>,
        fragments_received: Option<u32>,
        total_fragments: Option<u32>,
        stream_abort_cause: Option<super::StreamAbortCause>,
        exhaustion_reason: Option<super::GetExhaustionReason>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::ClientTerminal {
                id: *tx,
                requester: own_loc,
                instance_id,
                key,
                outcome,
                streamed,
                is_sub_op,
                attempts,
                hop_count,
                fragments_received,
                total_fragments,
                stream_abort_cause,
                exhaustion_reason,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a ForwardingAck sent event.
    pub fn get_forwarding_ack_sent(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        to: PeerKeyLocation,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::ForwardingAckSent {
                id: *tx,
                from: own_loc,
                to,
                instance_id,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a ForwardingAck received event.
    pub fn get_forwarding_ack_received(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Get(GetEvent::ForwardingAckReceived {
                id: *tx,
                receiver: own_loc,
                instance_id,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    // ==================== SUBSCRIBE Operation Helpers ====================

    /// Create a Subscribe request event.
    pub fn subscribe_request(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        target: PeerKeyLocation,
        htl: usize,
    ) -> Option<Self> {
        ring.record_tx_start(*tx);
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Subscribe(SubscribeEvent::Request {
                id: *tx,
                requester: own_loc,
                instance_id,
                target,
                htl,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a Subscribe success event.
    pub fn subscribe_success(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        at: PeerKeyLocation,
        hop_count: Option<usize>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Subscribe(SubscribeEvent::SubscribeSuccess {
                id: *tx,
                key,
                at,
                hop_count,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
                requester: own_loc,
            }),
        })
    }

    /// Create a Subscribe not found event.
    pub fn subscribe_not_found(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        hop_count: Option<usize>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Subscribe(SubscribeEvent::SubscribeNotFound {
                id: *tx,
                requester: own_loc.clone(),
                instance_id,
                target: own_loc,
                hop_count,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a Subscribe timeout event (#3445).
    ///
    /// Emitted from the client-initiated subscribe driver when it exhausts
    /// all candidate peers without ever receiving a terminal reply (every
    /// attempt timed out or errored). Mirrors [`Self::subscribe_not_found`]
    /// but records the timeout outcome so the dashboard pairs every
    /// `subscribe_request` with an outcome instead of leaving it dangling.
    pub fn subscribe_timeout(
        tx: &'a Transaction,
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        retries: usize,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Subscribe(SubscribeEvent::SubscribeTimeout {
                id: *tx,
                requester: own_loc,
                instance_id,
                retries,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    // ==================== UPDATE Operation Helpers ====================

    /// Create an Update request event.
    pub fn update_request(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        target: PeerKeyLocation,
    ) -> Option<Self> {
        ring.record_tx_start(*tx);
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::Request {
                id: *tx,
                requester: own_loc,
                key,
                target,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create an Update success event.
    pub fn update_success(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        target: PeerKeyLocation,
        state_hash_before: Option<String>,
        state_hash_after: Option<String>,
        state_size: Option<usize>,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::UpdateSuccess {
                id: *tx,
                requester: own_loc,
                target,
                key,
                timestamp: chrono::Utc::now().timestamp() as u64,
                state_hash_before,
                state_hash_after,
                state_size,
            }),
        })
    }

    /// Create an Update broadcast received event.
    pub fn update_broadcast_received(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        requester: PeerKeyLocation,
        value: WrappedState,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        let state_hash = Some(state_hash_short(&value));
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::BroadcastReceived {
                id: *tx,
                key,
                requester,
                value,
                target: own_loc,
                timestamp: chrono::Utc::now().timestamp() as u64,
                state_hash,
            }),
        })
    }

    /// Create an Update broadcast applied event.
    ///
    /// This captures the state after applying a broadcast update locally,
    /// enabling state convergence monitoring across the network.
    pub fn update_broadcast_applied(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        state_before: &WrappedState,
        state_after: &WrappedState,
        changed: bool,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::BroadcastApplied {
                id: *tx,
                key,
                target: own_loc,
                timestamp: chrono::Utc::now().timestamp() as u64,
                state_hash_before: Some(state_hash_full(state_before)),
                state_hash_after: Some(state_hash_full(state_after)),
                changed,
                state_size: state_after.len(),
            }),
        })
    }

    /// Create an Update broadcast emitted event.
    ///
    /// Emitted when this node broadcasts a state update to subscribed peers,
    /// capturing which peers were targeted and how many sends succeeded.
    pub fn update_broadcast_emitted(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        broadcast_to: Vec<PeerKeyLocation>,
        broadcasted_to: usize,
        value: WrappedState,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        let state_hash = Some(state_hash_short(&value));
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::BroadcastEmitted {
                id: *tx,
                upstream: own_loc.clone(),
                broadcast_to,
                broadcasted_to,
                key,
                value,
                sender: own_loc,
                timestamp: chrono::Utc::now().timestamp() as u64,
                state_hash,
            }),
        })
    }

    /// Create a broadcast delivery summary event with the full breakdown of
    /// why each potential target was or was not sent the broadcast (issue #3046).
    pub fn broadcast_delivery_summary(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        target_result: &crate::operations::update::BroadcastTargetResult,
        skipped_summary_match: usize,
        targets_sent: usize,
        send_failed: usize,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::BroadcastDeliverySummary {
                key,
                proximity_found: target_result.proximity_found,
                proximity_resolve_failed: target_result.proximity_resolve_failed,
                interest_found: target_result.interest_found,
                interest_resolve_failed: target_result.interest_resolve_failed,
                skipped_self: target_result.skipped_self,
                skipped_sender: target_result.skipped_sender,
                skipped_summary_match,
                targets_sent,
                send_failed,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create an Update failure event.
    pub fn update_failure(
        tx: &'a Transaction,
        ring: &'a Ring,
        key: ContractKey,
        reason: OperationFailure,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let own_loc = ring.connection_manager.own_location();
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Update(UpdateEvent::UpdateFailure {
                id: *tx,
                requester: own_loc.clone(),
                target: own_loc,
                key,
                reason,
                elapsed_ms: ring.tx_elapsed_ms(*tx),
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a Connect rejected event.
    ///
    /// Emitted when a peer sends a Rejected message upstream for a connect request.
    pub fn connect_rejected(
        tx: &'a Transaction,
        ring: &'a Ring,
        desired_location: Location,
        reason: &str,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx,
            peer_id,
            kind: EventKind::Connect(ConnectEvent::Rejected {
                desired_location,
                reason: reason.to_string(),
            }),
        })
    }

    /// Create a peer startup event.
    ///
    /// This should be called once when the node starts and is ready to participate in the network.
    /// The event captures version info, platform details, and gateway status.
    ///
    /// The commit and dirty flag come from this crate's build
    /// (`GIT_COMMIT_HASH` and `GIT_DIRTY`, set by `build.rs` for the library
    /// as well as the binary), never from the caller.
    pub fn peer_startup(ring: &'a Ring, version: String) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let is_gateway = ring.connection_manager.is_gateway();
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::Lifecycle(Self::startup_event(
                version,
                is_gateway,
                env!("GIT_COMMIT_HASH"),
                env!("GIT_DIRTY"),
            )),
        })
    }

    /// The `Startup` record for this build. Separate from [`Self::peer_startup`]
    /// so it can be tested without a `Ring`.
    fn startup_event(
        version: String,
        is_gateway: bool,
        commit: &str,
        dirty_suffix: &str,
    ) -> PeerLifecycleEvent {
        let (git_commit, git_dirty) = build_git_fields(commit, dirty_suffix);
        PeerLifecycleEvent::Startup {
            version,
            git_commit,
            git_dirty,
            arch: std::env::consts::ARCH.to_string(),
            os: std::env::consts::OS.to_string(),
            os_version: Self::get_os_version(),
            is_gateway,
            timestamp: chrono::Utc::now().timestamp() as u64,
        }
    }

    /// Create a peer shutdown event.
    ///
    /// This should be called when the node is shutting down, either gracefully or due to an error.
    pub fn peer_shutdown(
        ring: &'a Ring,
        graceful: bool,
        reason: Option<String>,
        start_time: tokio::time::Instant,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        let uptime_secs = start_time.elapsed().as_secs();
        // Get current connection count at shutdown time
        let total_connections = ring.connection_manager.connection_count() as u64;

        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::Lifecycle(PeerLifecycleEvent::Shutdown {
                graceful,
                reason,
                uptime_secs,
                total_connections,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Get OS version information.
    /// Returns None if version detection fails.
    fn get_os_version() -> Option<String> {
        #[cfg(target_os = "linux")]
        {
            // Try to read /etc/os-release
            if let Ok(contents) = std::fs::read_to_string("/etc/os-release") {
                for line in contents.lines() {
                    if line.starts_with("PRETTY_NAME=") {
                        return Some(
                            line.trim_start_matches("PRETTY_NAME=")
                                .trim_matches('"')
                                .to_string(),
                        );
                    }
                }
            }
            None
        }

        #[cfg(target_os = "macos")]
        {
            // Use sw_vers to get macOS version
            std::process::Command::new("sw_vers")
                .arg("-productVersion")
                .output()
                .ok()
                .and_then(|output| {
                    if output.status.success() {
                        String::from_utf8(output.stdout)
                            .ok()
                            .map(|v| format!("macOS {}", v.trim()))
                    } else {
                        None
                    }
                })
        }

        #[cfg(target_os = "windows")]
        {
            // Use ver command or registry
            std::process::Command::new("cmd")
                .args(["/C", "ver"])
                .output()
                .ok()
                .and_then(|output| {
                    if output.status.success() {
                        String::from_utf8(output.stdout)
                            .ok()
                            .map(|v| v.trim().to_string())
                    } else {
                        None
                    }
                })
        }

        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            None
        }
    }

    // ==================== Hosting/Subscription Events ====================

    /// Create a hosting_started event when a local client subscribes to a contract.
    pub fn hosting_started(ring: &'a Ring, instance_id: ContractInstanceId) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::Subscribe(SubscribeEvent::HostingStarted {
                instance_id,
                timestamp: chrono::Utc::now().timestamp_millis() as u64,
            }),
        })
    }

    /// Create a hosting_stopped event when the last local client unsubscribes from a contract.
    #[allow(dead_code)] // Helper available for future use
    pub fn hosting_stopped(
        ring: &'a Ring,
        instance_id: ContractInstanceId,
        reason: HostingStoppedReason,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::Subscribe(SubscribeEvent::HostingStopped {
                instance_id,
                reason,
                timestamp: chrono::Utc::now().timestamp_millis() as u64,
            }),
        })
    }

    /// Create a router snapshot event for periodic telemetry.
    pub fn router_snapshot(
        ring: &'a Ring,
        snapshot: crate::router::RouterSnapshotInfo,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::RouterSnapshot(Box::new(snapshot)),
        })
    }

    pub fn from_outbound_msg(
        msg: &'a NetMessage,
        ring: &'a Ring,
        target_addr: Option<std::net::SocketAddr>,
    ) -> Either<Self, Vec<Self>> {
        // Record request start timestamps even before `own_addr` is learned
        // during bootstrap so the initial Connect response measures the real
        // local duration (#6514).
        if matches!(msg, NetMessage::V1(v1) if Self::is_request_message(v1)) {
            ring.record_tx_start(*msg.id());
        }
        let own_loc = ring.connection_manager.own_location();
        let Some(own_addr) = own_loc.socket_addr() else {
            return Either::Right(vec![]);
        };
        let peer_id = PeerId::new(own_loc.pub_key().clone(), own_addr);
        // ConnectMsg::Response does NOT emit ConnectEvent::Connected here:
        // a Response only means an acceptor agreed to be dialled, not that a
        // transport connection exists (#6707). ConnectEvent::Connected is
        // emitted by Ring::add_connection_reporting_with_tx once the transport
        // connection is established and added to the ring.
        let kind = match msg {
            NetMessage::V1(NetMessageV1::Put(PutMsg::Response { id, key, .. })) => {
                // Track outbound Put response for message routing visibility
                let to = target_addr
                    .and_then(|addr| ring.connection_manager.get_peer_by_addr(addr))
                    .unwrap_or_else(|| own_loc.clone()); // Fallback to own location if target unknown
                EventKind::Put(PutEvent::ResponseSent {
                    id: *id,
                    from: own_loc,
                    to,
                    key: *key,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                id,
                instance_id,
                result,
                ..
            })) => {
                // Track outbound Get response for message routing visibility
                // Key may not be available for NotFound responses, but include if present
                let key = match msg {
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                        result: GetMsgResult::Found { key, .. },
                        ..
                    })) => Some(*key),
                    _ => None,
                };
                let to = target_addr
                    .and_then(|addr| ring.connection_manager.get_peer_by_addr(addr))
                    .unwrap_or_else(|| own_loc.clone()); // Fallback to own location if target unknown
                EventKind::Get(GetEvent::ResponseSent {
                    id: *id,
                    from: own_loc,
                    to,
                    key,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    found: Some(matches!(result, GetMsgResult::Found { .. })),
                    key_location: Some(Location::from(instance_id)),
                })
            }
            NetMessage::V1(NetMessageV1::Get(
                GetMsg::ResponseStreaming {
                    id,
                    instance_id,
                    key,
                    ..
                }
                | GetMsg::ResponseCodeHash {
                    id,
                    instance_id,
                    key,
                    ..
                }
                | GetMsg::ResponseCodeHashStreaming {
                    id,
                    instance_id,
                    key,
                    ..
                },
            )) => {
                // Streaming or code-hash-first Found response: same event as
                // inline Found so large-state and code-hash GETs remain visible.
                let to = target_addr
                    .and_then(|addr| ring.connection_manager.get_peer_by_addr(addr))
                    .unwrap_or_else(|| own_loc.clone());
                EventKind::Get(GetEvent::ResponseSent {
                    id: *id,
                    from: own_loc,
                    to,
                    key: Some(*key),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    found: Some(true),
                    key_location: Some(Location::from(instance_id)),
                })
            }
            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response { id, .. })) => {
                // Track outbound Subscribe response for message routing visibility
                let key = match msg {
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result: SubscribeMsgResult::Subscribed { key },
                        ..
                    })) => Some(*key),
                    _ => None,
                };
                let to = target_addr
                    .and_then(|addr| ring.connection_manager.get_peer_by_addr(addr))
                    .unwrap_or_else(|| own_loc.clone()); // Fallback to own location if target unknown
                EventKind::Subscribe(SubscribeEvent::ResponseSent {
                    id: *id,
                    from: own_loc,
                    to,
                    key,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Unsubscribe {
                id,
                instance_id,
            })) => {
                let to = target_addr
                    .and_then(|addr| ring.connection_manager.get_peer_by_addr(addr))
                    .unwrap_or_else(|| own_loc.clone());
                EventKind::Subscribe(SubscribeEvent::UnsubscribeSent {
                    id: *id,
                    instance_id: *instance_id,
                    from: own_loc,
                    to,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            _ => EventKind::Ignored,
        };
        Either::Left(NetEventLog {
            tx: msg.id(),
            peer_id,
            kind,
        })
    }

    pub fn from_inbound_msg_v1(
        msg: &'a NetMessageV1,
        op_manager: &'a OpManager,
        source_addr: Option<std::net::SocketAddr>,
    ) -> Either<Self, Vec<Self>> {
        if Self::is_request_message(msg) {
            op_manager.ring.record_tx_start(*msg.id());
        }
        // ConnectMsg::Response does NOT emit ConnectEvent::Connected here:
        // the joiner has not dialled the acceptor yet (#6707).
        // ConnectEvent::Connected is emitted when the established transport
        // connection is added to the ring (Ring::add_connection_reporting_with_tx).
        let kind = match msg {
            NetMessageV1::Put(PutMsg::Request {
                contract, id, htl, ..
            }) => {
                let this_peer = &op_manager.ring.connection_manager.own_location();
                let key = contract.key();
                EventKind::Put(PutEvent::Request {
                    requester: this_peer.clone(),
                    target: this_peer.clone(), // No embedded target - use own location
                    key,
                    id: *id,
                    htl: *htl,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            NetMessageV1::Put(PutMsg::RequestCodeHash { id, key, htl, .. }) => {
                let this_peer = &op_manager.ring.connection_manager.own_location();
                EventKind::Put(PutEvent::Request {
                    requester: this_peer.clone(),
                    target: this_peer.clone(),
                    key: *key,
                    id: *id,
                    htl: *htl,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            NetMessageV1::Put(PutMsg::Response { id, key, hop_count }) => {
                let this_peer = &op_manager.ring.connection_manager.own_location();
                // hop_count is carried on the wire Response: set by the storer
                // (max_htl - htl_at_storer) and preserved by relays bubbling up.
                // Clamp to ring.max_hops_to_live so a malicious or buggy peer
                // sending hop_count = usize::MAX can't pollute telemetry.
                // Mirrors the GET extraction logic (PR #4245).
                let max_htl = op_manager.ring.max_hops_to_live;
                EventKind::Put(PutEvent::PutSuccess {
                    id: *id,
                    requester: this_peer.clone(),
                    target: this_peer.clone(),
                    key: *key,
                    hop_count: Some((*hop_count).min(max_htl)),
                    elapsed_ms: op_manager.ring.tx_elapsed_ms(*id),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    state_hash: None, // Hash not available from message
                    state_size: None, // Size not available from message
                })
            }
            NetMessageV1::Get(GetMsg::Request {
                id,
                instance_id,
                htl,
                ..
            }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                let upstream = source_addr
                    .and_then(|addr| op_manager.ring.connection_manager.get_peer_by_addr(addr));
                EventKind::Get(GetEvent::Request {
                    id: *id,
                    requester: this_peer.clone(),
                    instance_id: *instance_id,
                    target: this_peer,
                    htl: *htl,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    upstream,
                    key_location: Some(Location::from(instance_id)),
                })
            }
            NetMessageV1::Get(GetMsg::Response {
                id,
                result: GetMsgResult::Found { key, value },
                hop_count,
                ..
            }) if value.state.is_some() => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                // hop_count is carried on the wire Response: set by the storer
                // (max_htl - htl_at_storer) and preserved by relays bubbling up.
                // Clamp to ring.max_hops_to_live so a malicious or buggy peer
                // sending hop_count = usize::MAX can't pollute telemetry.
                let max_htl = op_manager.ring.max_hops_to_live;
                EventKind::Get(GetEvent::GetSuccess {
                    id: *id,
                    requester: this_peer.clone(),
                    target: this_peer,
                    key: *key,
                    hop_count: Some((*hop_count).min(max_htl)),
                    elapsed_ms: op_manager.ring.tx_elapsed_ms(*id),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    state_hash: None, // Hash not available from message
                })
            }
            NetMessageV1::Get(GetMsg::ResponseCodeHash {
                id, key, hop_count, ..
            }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                let max_htl = op_manager.ring.max_hops_to_live;
                EventKind::Get(GetEvent::GetSuccess {
                    id: *id,
                    requester: this_peer.clone(),
                    target: this_peer,
                    key: *key,
                    hop_count: Some((*hop_count).min(max_htl)),
                    elapsed_ms: op_manager.ring.tx_elapsed_ms(*id),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    state_hash: None,
                })
            }
            NetMessageV1::Get(GetMsg::Response {
                id,
                instance_id,
                result: GetMsgResult::NotFound,
                hop_count,
            }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                // hop_count is carried on the wire Response (same semantics
                // as GetSuccess: forward-path depth from originator to the
                // node that produced the NotFound).
                //
                // Caveat for NotFound interpretation: the value is the
                // forward depth of *the relay that produced the NotFound*,
                // which is the deepest peer the request reached before
                // exhaustion / store-miss.  For analytics, treat NotFound
                // hop_count as "exhaustion depth", not "path depth to the
                // contract location" — there is no storer.
                //
                // Same clamp as GetSuccess: bound by max_hops_to_live to
                // guard against malicious or buggy peer values.
                let max_htl = op_manager.ring.max_hops_to_live;
                EventKind::Get(GetEvent::GetNotFound {
                    id: *id,
                    requester: this_peer.clone(),
                    instance_id: *instance_id,
                    target: this_peer,
                    hop_count: Some((*hop_count).min(max_htl)),
                    elapsed_ms: op_manager.ring.tx_elapsed_ms(*id),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    key_location: Some(Location::from(instance_id)),
                    downstream_wait_ms: None,
                    downstream_timeout_attempts: None,
                })
            }
            NetMessageV1::Subscribe(SubscribeMsg::Request {
                id,
                instance_id,
                htl,
                ..
            }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                EventKind::Subscribe(SubscribeEvent::Request {
                    id: *id,
                    requester: this_peer.clone(),
                    instance_id: *instance_id,
                    target: this_peer,
                    htl: *htl,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            NetMessageV1::Subscribe(SubscribeMsg::Response {
                id,
                result: SubscribeMsgResult::Subscribed { key },
                hop_count,
                ..
            }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                // hop_count is carried on the wire Response: set by the
                // hosting peer (max_htl - htl_at_storer) and preserved by
                // relays bubbling up.  Clamp to ring.max_hops_to_live so
                // a malicious or buggy peer sending hop_count = usize::MAX
                // can't pollute telemetry.  Mirrors GET (PR #4245).
                let max_htl = op_manager.ring.max_hops_to_live;
                EventKind::Subscribe(SubscribeEvent::SubscribeSuccess {
                    id: *id,
                    key: *key,
                    at: this_peer.clone(),
                    hop_count: Some((*hop_count).min(max_htl)),
                    elapsed_ms: op_manager.ring.tx_elapsed_ms(*id),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                    requester: this_peer,
                })
            }
            NetMessageV1::Subscribe(SubscribeMsg::Response {
                id,
                instance_id,
                result: SubscribeMsgResult::NotFound,
                hop_count,
            }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                // hop_count is carried on the wire Response (same semantics
                // as SubscribeSuccess: forward-path depth from originator
                // to the node that produced the response).
                //
                // Caveat for NotFound interpretation: the value is the
                // forward depth of *the relay that produced the NotFound*
                // (HTL exhaustion, no candidates, or downstream forward
                // failure).  For analytics, treat NotFound hop_count as
                // "exhaustion depth", not "depth to the hosting peer".
                //
                // Same clamp as SubscribeSuccess: bound by max_hops_to_live
                // to guard against malicious or buggy peer values.
                let max_htl = op_manager.ring.max_hops_to_live;
                EventKind::Subscribe(SubscribeEvent::SubscribeNotFound {
                    id: *id,
                    requester: this_peer.clone(),
                    instance_id: *instance_id,
                    target: this_peer,
                    hop_count: Some((*hop_count).min(max_htl)),
                    elapsed_ms: op_manager.ring.tx_elapsed_ms(*id),
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            NetMessageV1::Update(UpdateMsg::RequestUpdate { key, id, .. }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                EventKind::Update(UpdateEvent::Request {
                    requester: this_peer.clone(),
                    target: this_peer, // With hop-by-hop routing, we are the target
                    key: *key,
                    id: *id,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            // NOTE: UpdateMsg::BroadcastTo intentionally has NO arm here.
            //
            // This generic inbound-message logger fires before per-op dispatch
            // and, for BroadcastTo, could only hard-code `requester == target ==
            // self` (the real sender's PeerKeyLocation isn't resolvable from
            // this context) and clone the full payload into a WrappedState
            // purely to populate an event whose `state_hash` was always None —
            // self-attributed and payload-identity-blind, so unusable for
            // per-sender or per-payload analysis, on the UPDATE hot receive
            // path. The driver-side emitters
            // (`operations/update/op_ctx_task.rs::drive_relay_broadcast_to` and
            // `::apply_streaming_broadcast`, both calling
            // `NetEventLog::update_broadcast_received`) already produce a
            // correct, sender-attributed `update_broadcast_received` record for
            // every inbound BroadcastTo/BroadcastToStreaming, resolving the
            // sender via `get_peer_by_addr(sender_addr)` — the same pattern the
            // `Unsubscribe` arm below uses. Adding an arm here would just
            // reintroduce the duplicate. See #5149.
            NetMessageV1::Subscribe(SubscribeMsg::Unsubscribe { id, instance_id }) => {
                let this_peer = op_manager.ring.connection_manager.own_location();
                let from = source_addr
                    .and_then(|addr| op_manager.ring.connection_manager.get_peer_by_addr(addr))
                    .unwrap_or_else(|| this_peer.clone());
                EventKind::Subscribe(SubscribeEvent::UnsubscribeReceived {
                    id: *id,
                    instance_id: *instance_id,
                    from,
                    at: this_peer,
                    timestamp: chrono::Utc::now().timestamp() as u64,
                })
            }
            // ForwardingAck is advisory — no telemetry event needed
            NetMessageV1::Get(GetMsg::ForwardingAck { .. })
            | NetMessageV1::Subscribe(SubscribeMsg::ForwardingAck { .. }) => EventKind::Ignored,
            NetMessageV1::Connect(_)
            | NetMessageV1::Put(_)
            | NetMessageV1::Get(_)
            | NetMessageV1::Update(_)
            | NetMessageV1::Aborted(_)
            | NetMessageV1::NeighborHosting { .. }
            | NetMessageV1::InterestSync { .. }
            | NetMessageV1::ReadyState { .. }
            | NetMessageV1::SubscribeHint(_) => EventKind::Ignored,
        };
        let own_loc = op_manager.ring.connection_manager.own_location();
        let Some(own_addr) = own_loc.socket_addr() else {
            return Either::Right(vec![]);
        };
        let peer_id = PeerId::new(own_loc.pub_key().clone(), own_addr);
        Either::Left(NetEventLog {
            tx: msg.id(),
            peer_id,
            kind,
        })
    }

    /// Create a ResyncRequestReceived event.
    ///
    /// This is emitted when we receive a ResyncRequest from a peer, indicating
    /// they failed to apply a delta we sent them. High counts may indicate
    /// incorrect summary caching (see PR #2763).
    pub fn resync_request_received(
        ring: &'a Ring,
        key: ContractKey,
        from_peer: PeerKeyLocation,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::InterestSync(InterestSyncEvent::ResyncRequestReceived {
                key,
                from_peer,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a ResyncResponseSent event.
    ///
    /// This is emitted when we send a ResyncResponse (full state) to a peer
    /// after they requested a resync due to delta application failure.
    pub fn resync_response_sent(
        ring: &'a Ring,
        key: ContractKey,
        to_peer: PeerKeyLocation,
        state_size: usize,
    ) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::InterestSync(InterestSyncEvent::ResyncResponseSent {
                key,
                to_peer,
                state_size,
                timestamp: chrono::Utc::now().timestamp() as u64,
            }),
        })
    }

    /// Create a StateConfirmed event.
    ///
    /// Emitted during Summaries handler processing to record the actual
    /// current state hash for a contract. This ensures the convergence
    /// checker has accurate data even when other telemetry events are stale.
    pub fn state_confirmed(ring: &'a Ring, key: ContractKey, state_hash: String) -> Option<Self> {
        let peer_id = Self::get_own_peer_id(ring)?;
        Some(NetEventLog {
            tx: Transaction::NULL,
            peer_id,
            kind: EventKind::InterestSync(InterestSyncEvent::StateConfirmed { key, state_hash }),
        })
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub struct NetLogMessage {
    pub tx: Transaction,
    pub datetime: DateTime<Utc>,
    pub peer_id: PeerId,
    pub kind: EventKind,
}

impl NetLogMessage {
    pub(crate) fn to_log_message<'a>(
        log: Either<NetEventLog<'a>, Vec<NetEventLog<'a>>>,
    ) -> impl Iterator<Item = NetLogMessage> + Send + 'a {
        let erased_iter = match log {
            Either::Left(one) => Box::new([one].into_iter())
                as Box<dyn std::iter::Iterator<Item = NetEventLog<'_>> + Send + 'a>,
            Either::Right(multiple) => Box::new(multiple.into_iter())
                as Box<dyn std::iter::Iterator<Item = NetEventLog<'_>> + Send + 'a>,
        };
        erased_iter.into_iter().map(NetLogMessage::from)
    }

    /// Signals whether this message closes a transaction span.
    ///
    /// In case of isolated events where the span is not being tracked it should return true.
    // Terminal variants above complete a span; the wildcard is deliberate so
    // non-span events (and any future variant) are treated as not-completing.
    // `pub(crate)`: called from the sibling `metrics_client` module's
    // OpenTelemetry span processing. Was private, which broke the `trace-ot`
    // build after the tracing module split (see #4225).
    #[cfg(feature = "trace-ot")]
    #[allow(clippy::wildcard_enum_match_arm)]
    pub(crate) fn span_completed(&self) -> bool {
        match &self.kind {
            EventKind::Connect(ConnectEvent::Finished { .. }) => true,
            EventKind::Connect(_) => false,
            EventKind::Put(PutEvent::PutSuccess { .. }) => true,
            EventKind::Put(_) => false,
            EventKind::Get(
                GetEvent::GetSuccess { .. }
                | GetEvent::GetNotFound { .. }
                | GetEvent::ClientTerminal { .. },
            ) => true,
            EventKind::Get(_) => false,
            EventKind::Subscribe(
                SubscribeEvent::SubscribeSuccess { .. }
                | SubscribeEvent::SubscribeNotFound { .. }
                | SubscribeEvent::SubscribeTimeout { .. },
            ) => true,
            EventKind::Subscribe(_) => false,
            EventKind::Update(
                UpdateEvent::UpdateSuccess { .. } | UpdateEvent::UpdateFailure { .. },
            ) => true,
            EventKind::Update(_) => false,
            _ => false,
        }
    }
}

impl<'a> From<NetEventLog<'a>> for NetLogMessage {
    fn from(log: NetEventLog<'a>) -> NetLogMessage {
        NetLogMessage {
            datetime: Utc::now(),
            tx: *log.tx,
            kind: log.kind,
            peer_id: log.peer_id,
        }
    }
}

#[cfg(feature = "trace-ot")]
impl<'a> From<&'a NetLogMessage> for Option<Vec<opentelemetry::KeyValue>> {
    // Wildcard is deliberate: only the event kinds mapped above carry
    // span attributes; every other event (and any new variant) maps to None.
    #[allow(clippy::wildcard_enum_match_arm)]
    fn from(msg: &'a NetLogMessage) -> Self {
        use opentelemetry::KeyValue;
        let map: Option<Vec<KeyValue>> = match &msg.kind {
            EventKind::Connect(ConnectEvent::StartConnection { from, .. }) => Some(vec![
                KeyValue::new("phase", "start"),
                KeyValue::new("initiator", format!("{from}")),
            ]),
            EventKind::Connect(ConnectEvent::Connected {
                this,
                connected,
                elapsed_ms,
                connection_type,
                latency_ms,
                this_peer_connection_count,
                initiated_by,
            }) => {
                let mut attrs = vec![
                    KeyValue::new("phase", "connected"),
                    KeyValue::new("from", format!("{this}")),
                    KeyValue::new("to", format!("{connected}")),
                    KeyValue::new("connection_type", format!("{connection_type:?}")),
                    KeyValue::new("connection_count", *this_peer_connection_count as i64),
                ];
                if let Some(ms) = elapsed_ms {
                    attrs.push(KeyValue::new("elapsed_ms", *ms as i64));
                }
                if let Some(ms) = latency_ms {
                    attrs.push(KeyValue::new("latency_ms", *ms as i64));
                }
                if let Some(initiator) = initiated_by {
                    attrs.push(KeyValue::new("initiated_by", format!("{initiator}")));
                }
                Some(attrs)
            }
            EventKind::Connect(ConnectEvent::Finished {
                initiator,
                location,
                elapsed_ms,
            }) => {
                let mut attrs = vec![
                    KeyValue::new("phase", "finished"),
                    KeyValue::new("initiator", format!("{initiator}")),
                    KeyValue::new("location", location.as_f64()),
                ];
                if let Some(ms) = elapsed_ms {
                    attrs.push(KeyValue::new("elapsed_ms", *ms as i64));
                }
                Some(attrs)
            }
            _ => None,
        };
        map.map(|mut map| {
            map.push(KeyValue::new("peer_id", format!("{}", msg.peer_id)));
            map
        })
    }
}

// Internal message type for the event logger
#[allow(clippy::large_enum_variant)]
enum EventLogCommand {
    Log(NetLogMessage),
    Flush(tokio::sync::oneshot::Sender<()>),
}

/// Handle for flushing an EventRegister (can be stored separately for testing)
#[derive(Clone)]
pub struct EventFlushHandle {
    sender: mpsc::Sender<EventLogCommand>,
}

impl EventFlushHandle {
    /// A handle whose [`Self::flush`] is a no-op, for nodes running with the
    /// event log disabled (#4968) — there is no `EventRegister` to drain.
    ///
    /// The receiver is dropped immediately and deliberately. `send` on a
    /// *closed* channel returns `Err` at once, so `flush` short-circuits
    /// through its `is_ok()` guard without waiting. This is NOT the
    /// "bounded channel whose receiver is never read" anti-pattern from
    /// `bug-prevention-patterns.md` — that one blocks forever once the buffer
    /// fills, whereas a closed channel can never block.
    pub fn noop() -> Self {
        let (sender, _receiver) = mpsc::channel(1);
        Self { sender }
    }

    /// Request a flush and wait for completion
    pub async fn flush(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        // DELIBERATE blocking send (channel-safety.md "same-runtime internal
        // consumer" exception): `flush` is a shutdown/test synchronization
        // barrier — it MUST wait for `record_logs` to drain, not drop. It is
        // never called from the network event loop (only shutdown/test paths),
        // and the reply wait below is timeout-bounded. This is intentionally
        // NOT converted to `try_send` like the hot-path event-log sends.
        if self.sender.send(EventLogCommand::Flush(tx)).await.is_ok() {
            // Best-effort flush: timeout or channel error is acceptable
            let _flush_result = tokio::time::timeout(std::time::Duration::from_secs(2), rx).await;
        }
    }
}

pub(crate) struct EventRegister {
    log_file: Arc<PathBuf>,
    log_sender: mpsc::Sender<EventLogCommand>,
    // Track the number of clones to know when to flush
    clone_count: Arc<std::sync::atomic::AtomicUsize>,
    // Handle for external flushing
    flush_handle: EventFlushHandle,
}

/// Records from a new session must have higher than this ts.
pub(crate) static NEW_RECORDS_TS: std::sync::OnceLock<SystemTime> = std::sync::OnceLock::new();

impl EventRegister {
    pub fn new(event_log_path: PathBuf) -> Self {
        let (log_sender, log_recv) = mpsc::channel(1000);
        NEW_RECORDS_TS.get_or_init(SystemTime::now);
        let log_file = Arc::new(event_log_path.clone());
        GlobalExecutor::spawn(Self::record_logs(log_recv, log_file));

        let flush_handle = EventFlushHandle {
            sender: log_sender.clone(),
        };

        Self {
            log_sender,
            log_file: Arc::new(event_log_path),
            clone_count: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
            flush_handle,
        }
    }

    /// Get a handle for flushing this EventRegister (for testing)
    pub fn flush_handle(&self) -> EventFlushHandle {
        self.flush_handle.clone()
    }

    /// Build a register around an existing sender WITHOUT spawning the
    /// `record_logs` drain task. Tests use this to saturate the bounded log
    /// channel and assert `register_events` never blocks the caller (the
    /// event-log backpressure deadlock regression).
    #[cfg(test)]
    fn from_sender_for_test(log_sender: mpsc::Sender<EventLogCommand>) -> Self {
        let flush_handle = EventFlushHandle {
            sender: log_sender.clone(),
        };
        Self {
            log_sender,
            log_file: Arc::new(PathBuf::from("event-log-no-drain-test")),
            clone_count: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
            flush_handle,
        }
    }

    async fn record_logs(
        mut log_recv: mpsc::Receiver<EventLogCommand>,
        event_log_path: Arc<PathBuf>,
    ) {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await; // wait for the node to start
        let event_log = match aof::LogFile::open(event_log_path.as_path()).await {
            Ok(file) => file,
            Err(err) => {
                tracing::error!("Failed opening event log file {:?}: {err}", event_log_path);
                crate::stderr_line!(
                    "CRITICAL: Failed opening event log file {:?}: {err} - event logging disabled",
                    event_log_path
                );
                // Drain the channel without logging rather than crashing the node
                while log_recv.recv().await.is_some() {}
                return;
            }
        };

        let ws = connect_to_metrics_server().await;
        Self::record_until_closed(log_recv, event_log, ws).await;
    }

    /// Write every logged event to `event_log`, and to the metrics server while
    /// `ws` is connected, until the log channel closes.
    async fn record_until_closed(
        mut log_recv: mpsc::Receiver<EventLogCommand>,
        mut event_log: aof::LogFile,
        mut ws: Option<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    ) {
        use futures::StreamExt;

        loop {
            let ws_recv = if let Some(ws) = &mut ws {
                ws.next().boxed()
            } else {
                futures::future::pending().boxed()
            };
            crate::deterministic_select! {
                cmd = log_recv.recv() => {
                    let Some(cmd) = cmd else { break; };
                    match cmd {
                        EventLogCommand::Log(log) => {
                            if let Some(ws) = ws.as_mut() {
                                send_to_metrics_server(ws, &log).await;
                            }
                            event_log.persist_log(log).await;
                        }
                        EventLogCommand::Flush(reply) => {
                            // Flush any remaining events in the batch
                            Self::flush_batch(&mut event_log).await;
                            // Signal completion; receiver may have timed out
                            #[allow(clippy::let_underscore_must_use)]
                            let _ = reply.send(());
                        }
                    }
                },
                ws_msg = ws_recv => match ws_msg {
                    Some(msg @ Ok(_)) => {
                        if let Some(ws) = ws.as_mut() {
                            received_from_metrics_server(ws, msg).await;
                        }
                    }
                    // The connection has ended. Drop the socket: an ended
                    // stream is always ready, so polling it again would make
                    // this loop spin.
                    None | Some(Err(_)) => {
                        tracing::info!("Disconnected from network metrics server");
                        ws = None;
                    }
                },
            }
        }

        // store remaining logs on channel close
        Self::flush_batch(&mut event_log).await;
    }

    async fn flush_batch(event_log: &mut aof::LogFile) {
        let moved_batch = std::mem::replace(&mut event_log.batch, aof::Batch::new(aof::BATCH_SIZE));
        let batch_writes = moved_batch.num_writes;
        if batch_writes == 0 {
            return;
        }
        match aof::LogFile::encode_batch(&moved_batch) {
            Ok(batch_serialized_data) => {
                if !batch_serialized_data.is_empty()
                    && event_log.write_all(&batch_serialized_data).await.is_err()
                {
                    tracing::error!("Failed writing remaining event log batch");
                }
                event_log.update_recs(batch_writes);
            }
            Err(err) => {
                tracing::error!("Failed encode batch: {err}");
            }
        }
    }
}

impl Clone for EventRegister {
    fn clone(&self) -> Self {
        // Increment the reference count when cloning
        self.clone_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self {
            log_file: self.log_file.clone(),
            log_sender: self.log_sender.clone(),
            clone_count: self.clone_count.clone(),
            flush_handle: self.flush_handle.clone(),
        }
    }
}

impl Drop for EventRegister {
    fn drop(&mut self) {
        // Decrement the reference count
        let prev_count = self
            .clone_count
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);

        // If this was the last instance (count was 1, now 0), the sender will be dropped
        // and the channel will close, triggering the flush in record_logs
        if prev_count == 1 {
            tracing::debug!(
                "Last EventRegister instance dropped, channel will close and trigger flush"
            );
        }
    }
}

/// Count of telemetry event-log messages dropped because the bounded
/// `record_logs` channel was full. Telemetry is best-effort: dropping under
/// load keeps the node alive, whereas blocking the event loop on a stalled log
/// consumer deadlocked the entire node (every thread parked on a futex at 0%
/// CPU). Logged at power-of-two milestones so a persistent stall stays visible
/// without spamming the log.
static DROPPED_EVENT_LOGS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn note_dropped_event_log() {
    use std::sync::atomic::Ordering;
    let dropped = DROPPED_EVENT_LOGS.fetch_add(1, Ordering::Relaxed) + 1;
    if dropped.is_power_of_two() {
        tracing::warn!(
            dropped_total = dropped,
            "event log channel full; dropping telemetry event(s). The node is \
             healthy — telemetry is intentionally lossy under load rather than \
             blocking the event loop (see .claude/rules/channel-safety.md)."
        );
    }
}

/// The `Startup` event's commit and dirty flag from `build.rs`'s
/// `GIT_COMMIT_HASH` and `GIT_DIRTY`. `"unknown"` means the build found no
/// commit (no repository, no override, no published `.cargo_vcs_info.json`),
/// and the dirty flag is then unknown too: `build.rs` reads a missing
/// repository as clean. A build with a commit but no repository (a nix build
/// without `FREENET_GIT_IS_DIRTY`) reports `Some(false)` as a default, not as
/// an observation.
fn build_git_fields(commit: &str, dirty_suffix: &str) -> (Option<String>, Option<bool>) {
    if commit.is_empty() || commit == "unknown" {
        return (None, None);
    }
    (Some(commit.to_string()), Some(!dirty_suffix.is_empty()))
}

#[cfg(test)]
mod startup_git_fields_tests {
    use super::*;

    /// Every `peer_startup` event carried `None` for both fields, because the
    /// one caller passed `None` with a comment saying they were not available
    /// in the library. The record now carries what it is given from the build.
    #[test]
    fn the_startup_event_carries_the_commit_and_dirty_flag_it_is_given() {
        let fields = |commit, suffix| {
            let PeerLifecycleEvent::Startup {
                git_commit,
                git_dirty,
                ..
            } = NetEventLog::startup_event("0.0.0".to_string(), false, commit, suffix)
            else {
                panic!("not a Startup event");
            };
            (git_commit, git_dirty)
        };
        assert_eq!(
            fields("0123456789ab", "-dirty"),
            (Some("0123456789ab".to_string()), Some(true))
        );
        assert_eq!(
            fields("0123456789ab", ""),
            (Some("0123456789ab".to_string()), Some(false))
        );
        assert_eq!(fields("unknown", ""), (None, None));
    }

    /// `peer_startup` passes the real build variables to the record. The
    /// fixture test above cannot see which values the caller hands it, and
    /// `""` or `"unknown"` there would silently return the old `None, None`.
    #[test]
    fn peer_startup_passes_the_build_variables() {
        let all = include_str!("register.rs");
        let code: String = all
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let start = code
            .find("pub fn peer_startup(")
            .expect("peer_startup not found");
        let (body, _) = code[start..]
            .split_once("\n    }\n")
            .expect("could not locate the end of peer_startup");
        let body: String = body.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            body.contains("Self::startup_event(version,is_gateway,env!(\"GIT_COMMIT_HASH\"),env!(\"GIT_DIRTY\"),)"),
            "peer_startup must hand the record the build's GIT_COMMIT_HASH and GIT_DIRTY"
        );
    }

    #[test]
    fn git_fields_from_the_build_variables() {
        assert_eq!(
            build_git_fields("0123456789ab", ""),
            (Some("0123456789ab".to_string()), Some(false))
        );
        assert_eq!(
            build_git_fields("0123456789ab", "-dirty"),
            (Some("0123456789ab".to_string()), Some(true))
        );
        assert_eq!(build_git_fields("unknown", ""), (None, None));
        assert_eq!(build_git_fields("unknown", "-dirty"), (None, None));
        assert_eq!(build_git_fields("", ""), (None, None));
    }
}

#[cfg(test)]
fn dropped_event_log_count() -> u64 {
    DROPPED_EVENT_LOGS.load(std::sync::atomic::Ordering::Relaxed)
}

impl NetEventRegister for EventRegister {
    fn register_events<'a>(
        &'a self,
        logs: Either<NetEventLog<'a>, Vec<NetEventLog<'a>>>,
    ) -> BoxFuture<'a, ()> {
        async {
            for log_msg in NetLogMessage::to_log_message(logs) {
                // Best-effort telemetry MUST NOT block the caller. This future is
                // awaited from the network event loop's hot outbound path (see the
                // `OutboundMessageWithTarget` and disconnect handlers in
                // p2p_protoc.rs). A blocking `.send().await` on the bounded log
                // channel wedged the whole node when `record_logs` stalled on its
                // metrics WebSocket or AOF write: the channel filled, the event
                // loop blocked here forever, and every thread parked on a futex at
                // 0% CPU. Drop on full instead (see channel-safety.md).
                match self.log_sender.try_send(EventLogCommand::Log(log_msg)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => note_dropped_event_log(),
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        tracing::debug!("event log channel closed");
                        break;
                    }
                }
            }
        }
        .boxed()
    }

    fn trait_clone(&self) -> Box<dyn NetEventRegister> {
        Box::new(self.clone())
    }

    fn notify_of_time_out(
        &mut self,
        tx: Transaction,
        op_type: &str,
        target_peer: Option<String>,
    ) -> BoxFuture<'_, ()> {
        let log_msg = NetLogMessage {
            tx,
            datetime: Utc::now(),
            peer_id: PeerId::random(), // Timeout events don't have a specific peer context
            kind: EventKind::Timeout {
                id: tx,
                timestamp: chrono::Utc::now().timestamp() as u64,
                op_type: op_type.to_string(),
                target_peer,
            },
        };
        let sender = self.log_sender.clone();
        async move {
            // Non-blocking for the same reason as `register_events`: a stalled
            // log consumer must never wedge a caller on the bounded log channel
            // (see channel-safety.md). Best-effort telemetry — drop on full.
            match sender.try_send(EventLogCommand::Log(log_msg)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => note_dropped_event_log(),
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    tracing::debug!("event log channel closed during timeout notification");
                }
            }
        }
        .boxed()
    }
}

#[cfg(test)]
mod metrics_server_socket_tests {
    use std::io::Read;
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::time::Duration;

    use tokio_tungstenite::tungstenite::{self, Message, WebSocket};

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(20);

    /// The real recording loop, connected to a metrics server that the test
    /// plays. The loop has its own thread and runtime, and the test side is
    /// blocking std I/O: a spinning loop never yields, so on a shared runtime
    /// it could stall the timeouts that are meant to catch it.
    struct Recorder {
        commands: mpsc::Sender<EventLogCommand>,
        thread: std::thread::JoinHandle<()>,
        server: WebSocket<TcpStream>,
        log_path: PathBuf,
        _dir: tempfile::TempDir,
    }

    impl Recorder {
        fn start() -> Self {
            NEW_RECORDS_TS.get_or_init(SystemTime::now);
            let dir = tempfile::tempdir().unwrap();
            let log_path = dir.path().join("event_log");
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("ws://{}/", listener.local_addr().unwrap());
            let (commands, log_recv) = mpsc::channel(10);
            let thread = std::thread::spawn({
                let log_path = log_path.clone();
                move || {
                    runtime().block_on(async move {
                        let event_log = aof::LogFile::open(&log_path).await.unwrap();
                        let (ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
                        EventRegister::record_until_closed(log_recv, event_log, Some(ws)).await;
                    })
                }
            });
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            Self {
                commands,
                thread,
                server: tungstenite::accept(stream).unwrap(),
                log_path,
                _dir: dir,
            }
        }

        fn log_event(&self) {
            let event = Either::Left(eventlog_backpressure_tests::dummy_event());
            for msg in NetLogMessage::to_log_message(event) {
                self.commands
                    .blocking_send(EventLogCommand::Log(msg))
                    .unwrap();
            }
        }

        /// End the server's side of the connection, then check that the loop
        /// lets go of its own side and keeps recording to the event log.
        ///
        /// The loop polls the socket for as long as it holds it, and an ended
        /// socket is always ready, so holding on to it is the busy loop. The
        /// server sees the release as end of file.
        fn assert_socket_released_and_recording_continues(mut self) {
            let stream = self.server.get_mut();
            stream.shutdown(Shutdown::Write).unwrap();
            let mut rest = Vec::new();
            stream
                .read_to_end(&mut rest)
                .expect("the recording loop still holds the ended metrics socket");

            self.log_event();
            let (reply, flushed) = tokio::sync::oneshot::channel();
            self.commands
                .blocking_send(EventLogCommand::Flush(reply))
                .unwrap();
            flushed.blocking_recv().unwrap();
            let events = runtime()
                .block_on(aof::LogFile::read_all_events(&self.log_path))
                .unwrap();
            assert_eq!(events.len(), 1);

            drop(self.commands);
            self.thread.join().unwrap();
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Regression: the loop kept polling the socket after the metrics server
    /// closed it, which used 100% of a CPU core until the node exited.
    #[test]
    fn metrics_socket_is_released_after_the_server_closes_it() {
        let mut recorder = Recorder::start();
        recorder.server.close(None).unwrap();
        let end = loop {
            if let Err(err) = recorder.server.read() {
                break err;
            }
        };
        assert!(
            matches!(end, tungstenite::Error::ConnectionClosed),
            "the close handshake must complete, got {end:?}"
        );
        recorder.assert_socket_released_and_recording_continues();
    }

    /// The same when the server is killed and sends no close frame, so the
    /// loop reads an error first.
    #[test]
    fn metrics_socket_is_released_after_the_server_dies() {
        Recorder::start().assert_socket_released_and_recording_continues();
    }

    /// Messages from a live server must not make the loop drop the socket.
    #[test]
    fn metrics_socket_is_kept_while_the_server_is_connected() {
        let mut recorder = Recorder::start();
        recorder.server.send(Message::text("hello")).unwrap();
        recorder.server.send(Message::Ping(vec![1].into())).unwrap();
        assert_eq!(
            recorder.server.read().unwrap(),
            Message::Pong(vec![1].into())
        );
        recorder.log_event();
        // tungstenite and the loop both answer a ping, so skip further pongs.
        let mut event = recorder.server.read().unwrap();
        while matches!(event, Message::Pong(_)) {
            event = recorder.server.read().unwrap();
        }
        assert!(matches!(event, Message::Binary(_)), "got {event:?}");
        drop(recorder.commands);
        recorder.thread.join().unwrap();
    }
}

#[cfg(test)]
mod eventlog_backpressure_tests {
    use super::*;

    /// A self-contained `Disconnected` event for backpressure tests. It borrows
    /// nothing: `Transaction::NULL` is a `&'static Transaction` and the other
    /// fields are owned, so the log is `NetEventLog<'static>`.
    pub(super) fn dummy_event() -> NetEventLog<'static> {
        NetEventLog {
            tx: Transaction::NULL,
            peer_id: PeerId::random(),
            kind: EventKind::Disconnected {
                from: PeerId::random(),
                reason: DisconnectReason::RemoteDropped,
                connection_duration_ms: None,
                bytes_sent: None,
                bytes_received: None,
            },
        }
    }

    /// A capacity-1 log channel that is full but still OPEN: the single slot is
    /// pre-filled and the receiver is returned so the caller can keep it alive
    /// (dropping it would close the channel and mask the deadlock as an early
    /// `Closed` return). Returns `(register, rx_guard, filler_guard)`.
    fn saturated_register() -> (
        EventRegister,
        mpsc::Receiver<EventLogCommand>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let (tx, rx) = mpsc::channel::<EventLogCommand>(1);
        let (filler_tx, filler_rx) = tokio::sync::oneshot::channel::<()>();
        tx.try_send(EventLogCommand::Flush(filler_tx))
            .expect("first slot accepts the filler");
        (EventRegister::from_sender_for_test(tx), rx, filler_rx)
    }

    /// Regression: the network event loop awaits `register_events` on the hot
    /// outbound path (`p2p_protoc.rs` `OutboundMessageWithTarget`). When
    /// `record_logs` stalled on its metrics WebSocket or AOF write, a blocking
    /// `.send().await` on the bounded log channel filled the buffer and wedged
    /// the entire node — every thread parked on a futex at 0% CPU. The send
    /// must drop on full instead of blocking. Without the fix the loop parks on
    /// the full channel; under `start_paused` the runtime then auto-advances
    /// virtual time to the 5s timeout, so the test fails deterministically
    /// (`Elapsed`) in ~0ms rather than hanging in wall-clock time.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn register_events_does_not_block_when_log_channel_full() {
        let (register, _rx, _filler) = saturated_register();

        let fire_many = async {
            for _ in 0..2_000 {
                register.register_events(Either::Left(dummy_event())).await;
            }
        };

        tokio::time::timeout(std::time::Duration::from_secs(5), fire_many)
            .await
            .expect("register_events must never block when the log channel is full");
    }

    /// `notify_of_time_out` writes to the same bounded log channel and is also
    /// reachable from hot paths, so it must drop on full rather than block.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn notify_of_time_out_does_not_block_when_log_channel_full() {
        let (mut register, _rx, _filler) = saturated_register();

        let fire_many = async {
            for _ in 0..2_000 {
                register
                    .notify_of_time_out(*Transaction::NULL, "get", None)
                    .await;
            }
        };

        tokio::time::timeout(std::time::Duration::from_secs(5), fire_many)
            .await
            .expect("notify_of_time_out must never block when the log channel is full");
    }

    /// The `Full` arm must count the drop so a persistent stall is observable.
    /// `DROPPED_EVENT_LOGS` is a process-global counter, so other tests in the
    /// same binary may also increment it concurrently; assert a lower bound
    /// (our K drops are always counted; concurrent drops only add to it) so the
    /// test stays order-independent under parallel execution.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn register_events_counts_dropped_messages_when_full() {
        let (register, _rx, _filler) = saturated_register();

        const K: u64 = 16;
        let before = dropped_event_log_count();
        for _ in 0..K {
            register.register_events(Either::Left(dummy_event())).await;
        }
        let after = dropped_event_log_count();
        assert!(
            after >= before + K,
            "expected >= {K} new drops counted, saw {}",
            after.saturating_sub(before)
        );
    }

    /// A closed channel must not block or panic: `register_events` returns
    /// promptly (its loop `break`s on `Closed`), exercising the non-`Full`
    /// error arm over a multi-event batch.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn register_events_handles_closed_channel() {
        let (tx, rx) = mpsc::channel::<EventLogCommand>(4);
        drop(rx); // channel now closed
        let register = EventRegister::from_sender_for_test(tx);

        let batch = vec![dummy_event(), dummy_event(), dummy_event()];
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            register.register_events(Either::Right(batch)),
        )
        .await
        .expect("register_events must return promptly on a closed channel");
    }
}

#[cfg(test)]
mod broadcast_to_telemetry_tests {
    //! Regression coverage for #5149: every inbound `BroadcastTo` used to
    //! emit TWO `update_broadcast_received` events — the generic
    //! `from_inbound_msg_v1` logger below (self-attributed, `state_hash:
    //! None`, full payload cloned for nothing) alongside the correctly
    //! sender-attributed record the UPDATE driver already emits via
    //! `NetEventLog::update_broadcast_received`
    //! (`operations/update/op_ctx_task.rs`). The fix deletes the
    //! `from_inbound_msg_v1` arm entirely rather than fixing it in place,
    //! since the driver-side record was already correct and duplicating it.
    //!
    //! `from_inbound_msg_v1` takes `&OpManager`, which needs a live `Ring` /
    //! connection manager to construct — too heavy for a unit test in this
    //! module (no lightweight test constructor exists; see the driver-level
    //! tests in `operations/update/op_ctx_task.rs` for the equivalent
    //! source-scrape pattern this mirrors, e.g.
    //! `finalize_put_at_originator_uses_wire_hop_count`). These are
    //! source-scrape pins instead: they assert the specific match arm stays
    //! deleted, and that both driver call sites resolve the real sender
    //! rather than hard-coding self.

    /// Isolate the body of `from_inbound_msg_v1` from the rest of the file so
    /// assertions below can't accidentally match text in an unrelated
    /// function.
    fn from_inbound_msg_v1_body() -> &'static str {
        const SOURCE: &str = include_str!("register.rs");
        let start = SOURCE
            .find("pub fn from_inbound_msg_v1(")
            .expect("from_inbound_msg_v1 must exist in register.rs");
        // The function ends where the next sibling method begins.
        let after_start = &SOURCE[start..];
        let end = after_start
            .find("\n    /// Create a ResyncRequestReceived event.")
            .expect(
                "from_inbound_msg_v1 anchor end not found — if you've added/reordered \
                 methods on NetEventLog, update this anchor but keep it bounding just \
                 the from_inbound_msg_v1 body",
            );
        &after_start[..end]
    }

    /// #5149: `from_inbound_msg_v1` must NOT have a dedicated match arm for
    /// `UpdateMsg::BroadcastTo` that builds an `UpdateEvent::BroadcastReceived`.
    /// That arm could only self-attribute (`requester == target == this
    /// peer`) and clone the full payload for a record whose `state_hash` was
    /// always `None` — pure duplication of the sender-attributed record the
    /// UPDATE driver already emits. `BroadcastTo` must keep falling through
    /// to the generic `NetMessageV1::Update(_) => EventKind::Ignored`
    /// wildcard a few lines below.
    #[test]
    fn from_inbound_msg_v1_has_no_broadcast_to_arm() {
        let body = from_inbound_msg_v1_body();
        // Every payload-bearing broadcast variant, not just the original.
        // #5147 added V2 forms of both; an arm for either would reintroduce the
        // #5149 duplicate exactly as an arm for `BroadcastTo` would, and would
        // additionally make the two encodings produce DIFFERENT event counts
        // for the same logical delivery — which would move the very metric the
        // #5147 rollout is judged on, in the direction that flatters it.
        for variant in [
            "UpdateMsg::BroadcastTo {",
            "UpdateMsg::BroadcastToStreaming {",
            "UpdateMsg::BroadcastToV2 {",
            "UpdateMsg::BroadcastToStreamingV2 {",
            "UpdateMsg::BroadcastToDeltaStreaming {",
            "UpdateMsg::BroadcastDeltaDigest {",
        ] {
            assert!(
                !body.contains(variant),
                "from_inbound_msg_v1 must not match `{variant}` directly — \
                 doing so reintroduces the #5149 duplicate/self-attributed \
                 update_broadcast_received event. The driver-side emitters in \
                 operations/update/op_ctx_task.rs (drive_relay_broadcast_to, \
                 apply_streaming_broadcast) already cover this event correctly \
                 for every variant."
            );
        }
        assert!(
            body.contains("NetMessageV1::Update(_)"),
            "the generic Update wildcard arm must still exist so BroadcastTo \
             (and BroadcastToStreaming) fall through to EventKind::Ignored"
        );
    }

    /// #5149: both UPDATE-driver call sites of
    /// `NetEventLog::update_broadcast_received` must resolve the requester
    /// from the real sender address (`get_peer_by_addr(sender_addr)`), never
    /// hard-code `this_peer`/self — that self-attribution is exactly what
    /// made the deleted `from_inbound_msg_v1` arm useless.
    /// Return just the body of `signature_prefix`'s function, bounded by
    /// brace depth. An unbounded `SOURCE[start..].find(..)` would keep
    /// scanning past the function's end and match a *later* function's call
    /// site, so a regression inside this function would pass vacuously —
    /// exactly the failure AGENTS.md's source-scrape-pin rule describes.
    fn fn_body<'a>(source: &'a str, signature_prefix: &str) -> &'a str {
        let start = source
            .find(signature_prefix)
            .unwrap_or_else(|| panic!("{signature_prefix} not found in op_ctx_task.rs"));
        let brace = source[start..]
            .find('{')
            .unwrap_or_else(|| panic!("{signature_prefix} must have a body"));
        let body_start = start + brace + 1;
        let bytes = source.as_bytes();
        let mut depth: i32 = 1;
        let mut i = body_start;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &source[body_start..i];
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unbalanced braces while scanning {signature_prefix}");
    }

    #[test]
    fn driver_broadcast_received_call_sites_resolve_sender_not_self() {
        const SOURCE: &str = include_str!("../operations/update/op_ctx_task.rs");
        let mut checked = 0;
        for anchor in [
            "async fn drive_relay_broadcast_to(",
            "async fn apply_streaming_broadcast(",
        ] {
            let body = fn_body(SOURCE, anchor);
            let call = body
                .find("NetEventLog::update_broadcast_received(")
                .unwrap_or_else(|| {
                    panic!("{anchor} must call NetEventLog::update_broadcast_received")
                });
            // The requester resolution immediately precedes the call as an
            // `if let Some(requester_pkl) = ... get_peer_by_addr(sender_addr)`
            // guard; look at the ~400 bytes leading up to the call site.
            let window_start = call.saturating_sub(400);
            // `get` rather than direct slicing: a non-ASCII byte in a comment
            // could put `window_start` mid-character, and panicking on that
            // would be an unrelated failure. Falling back to the whole prefix
            // only ever widens the window, never narrows it.
            let window = body.get(window_start..call).unwrap_or(&body[..call]);
            assert!(
                window.contains("get_peer_by_addr(sender_addr)"),
                "{anchor} must resolve the update_broadcast_received requester via \
                 get_peer_by_addr(sender_addr), not hard-code self — see #5149"
            );
            checked += 1;
        }
        assert_eq!(checked, 2, "expected to check both driver call sites");
    }
}

#[cfg(all(test, feature = "trace-ot"))]
mod span_completed_tests {
    use super::*;

    fn msg(kind: EventKind) -> NetLogMessage {
        NetLogMessage {
            datetime: Utc::now(),
            tx: *Transaction::NULL,
            peer_id: PeerId::random(),
            kind,
        }
    }

    fn contract_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([1u8; 32]), CodeHash::new([2u8; 32]))
    }

    // Regression for #4225: UpdateSuccess / UpdateFailure are terminal UPDATE
    // events that close their OpenTelemetry span. They previously fell through
    // the `_ => false` arm of `span_completed`, so their spans were never
    // marked complete and leaked under the `trace-ot` feature.
    #[test]
    fn update_terminal_events_complete_span() {
        let tx = Transaction::new::<crate::operations::update::UpdateMsg>();
        let key = contract_key();

        let success = msg(EventKind::Update(UpdateEvent::UpdateSuccess {
            id: tx,
            requester: PeerKeyLocation::random(),
            target: PeerKeyLocation::random(),
            key,
            timestamp: 0,
            state_hash_before: None,
            state_hash_after: None,
            state_size: None,
        }));
        assert!(
            success.span_completed(),
            "UpdateSuccess must close its span"
        );

        let failure = msg(EventKind::Update(UpdateEvent::UpdateFailure {
            id: tx,
            requester: PeerKeyLocation::random(),
            target: PeerKeyLocation::random(),
            key,
            reason: OperationFailure::Timeout,
            elapsed_ms: 0,
            timestamp: 0,
        }));
        assert!(
            failure.span_completed(),
            "UpdateFailure must close its span"
        );
    }

    // ClientTerminal is the authoritative client-visible GET terminal event.
    // It MUST close its span: for an inline success, `GetSuccess` already
    // removed the span, so a ClientTerminal not treated as completing would be
    // re-inserted as a fresh non-terminal span and leak (paired with the
    // metrics_client `process_log` Vacant-branch guard). For a streaming
    // success (no `GetSuccess` ever fired) it is the sole terminal and closes
    // the span outright.
    #[test]
    fn client_terminal_event_completes_span() {
        let tx = Transaction::new::<crate::operations::get::GetMsg>();
        for outcome in [
            GetTerminalOutcome::Success,
            GetTerminalOutcome::NotFound,
            GetTerminalOutcome::TimeoutExhausted,
        ] {
            let ev = msg(EventKind::Get(GetEvent::ClientTerminal {
                id: tx,
                requester: PeerKeyLocation::random(),
                instance_id: ContractInstanceId::new([3u8; 32]),
                key: Some(contract_key()),
                outcome,
                streamed: false,
                is_sub_op: false,
                attempts: 1,
                hop_count: None,
                fragments_received: None,
                total_fragments: None,
                stream_abort_cause: None,
                exhaustion_reason: None,
                elapsed_ms: 0,
                timestamp: 0,
            }));
            assert!(
                ev.span_completed(),
                "ClientTerminal ({outcome:?}) must close its span"
            );
        }
    }

    // A non-terminal UPDATE event must NOT close the span — guards against
    // over-broadly classifying the whole `Update` group as span-completing.
    #[test]
    fn non_terminal_update_event_does_not_complete_span() {
        let tx = Transaction::new::<crate::operations::update::UpdateMsg>();

        let request = msg(EventKind::Update(UpdateEvent::Request {
            id: tx,
            requester: PeerKeyLocation::random(),
            key: contract_key(),
            target: PeerKeyLocation::random(),
            timestamp: 0,
        }));
        assert!(
            !request.span_completed(),
            "UpdateEvent::Request is not terminal and must not close the span"
        );
    }
}

#[cfg(test)]
mod get_hop_telemetry_pins {
    //! Source-scrape pins (the real emit paths need a live `Ring`): the GET
    //! hop-diagnostic fields must keep being populated at their emit sites.
    //!
    //! Fail-closed by construction: the search text is only the production
    //! part of this file (everything before the first top-level test module,
    //! so this module's own literals can never satisfy an anchor), each
    //! region is scoped to the body of the enclosing production function, and
    //! a missing anchor panics rather than passing. Comment lines are stripped
    //! so commented-out code cannot satisfy a pin.

    fn production_source() -> &'static str {
        const SOURCE: &str = include_str!("register.rs");
        let end = SOURCE
            .find("\n#[cfg(test)]\n")
            .expect("register.rs must have a top-level test module");
        &SOURCE[..end]
    }

    /// Code (comments stripped) of the production fn starting at `sig`.
    fn fn_body(sig: &str) -> String {
        let src = production_source();
        let start = src
            .find(sig)
            .unwrap_or_else(|| panic!("production fn `{sig}` not found"));
        let open = start + src[start..].find('{').expect("fn body");
        let mut depth = 0i32;
        let mut end = None;
        for (i, b) in src.bytes().enumerate().skip(open) {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        src[open..end.expect("unterminated fn body")]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Text of `body` from `start` up to the next `end` (both must exist).
    fn region<'a>(body: &'a str, start: &str, end: &str) -> &'a str {
        let a = body
            .find(start)
            .unwrap_or_else(|| panic!("anchor `{start}` not found in fn body"));
        let b = a + body[a..]
            .find(end)
            .unwrap_or_else(|| panic!("anchor `{end}` not found after `{start}`"));
        &body[a..b]
    }

    #[test]
    fn outbound_get_response_records_result_for_inline_and_streaming() {
        let body = fn_body("pub fn from_outbound_msg(");
        let inline = region(
            &body,
            "NetMessage::V1(NetMessageV1::Get(GetMsg::Response {",
            "GetMsg::ResponseStreaming {",
        );
        assert!(
            inline.contains("found: Some(matches!(result, GetMsgResult::Found { .. }))"),
            "inline get_response_sent must record found/not_found from the message"
        );
        assert!(inline.contains("key_location: Some(Location::from(instance_id))"));
        let streaming = region(
            &body,
            "GetMsg::ResponseStreaming {",
            "NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response",
        );
        assert!(
            streaming.contains("GetMsg::ResponseCodeHash {")
                && streaming.contains("GetMsg::ResponseCodeHashStreaming {")
                && streaming.contains("EventKind::Get(GetEvent::ResponseSent {")
                && streaming.contains("found: Some(true)")
                && streaming.contains("key_location: Some(Location::from(instance_id))"),
            "streaming and code-hash Found headers must emit get_response_sent with result found"
        );
    }

    #[test]
    fn inbound_code_hash_messages_emit_put_request_and_get_success() {
        let body = fn_body("pub fn from_inbound_msg_v1(");
        let put_arm = region(
            &body,
            "NetMessageV1::Put(PutMsg::RequestCodeHash {",
            "NetMessageV1::Put(PutMsg::Response {",
        );
        assert!(
            put_arm.contains("EventKind::Put(PutEvent::Request {"),
            "inbound PutMsg::RequestCodeHash must emit PutEvent::Request"
        );
        let get_arm = region(
            &body,
            "NetMessageV1::Get(GetMsg::ResponseCodeHash {",
            "NetMessageV1::Get(GetMsg::Response {",
        );
        assert!(
            get_arm.contains("EventKind::Get(GetEvent::GetSuccess {"),
            "inbound GetMsg::ResponseCodeHash must emit GetEvent::GetSuccess"
        );
    }

    #[test]
    fn inbound_get_request_records_upstream() {
        let body = fn_body("pub fn from_inbound_msg_v1(");
        let arm = region(
            &body,
            "NetMessageV1::Get(GetMsg::Request {",
            "NetMessageV1::Get(GetMsg::Response {",
        );
        assert!(
            arm.contains("source_addr") && arm.contains("get_peer_by_addr(addr)"),
            "inbound get_request must resolve the sender into `upstream`"
        );
        assert!(arm.contains("upstream,") && arm.contains("key_location: Some("));
    }
}

#[cfg(test)]
mod monotonic_elapsed_ms_tests {
    use super::*;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    async fn test_op_manager(
        id: &str,
        port: Option<u16>,
    ) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(32);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        if let Some(port) = port {
            op_manager
                .ring
                .connection_manager
                .set_own_addr_local_for_test(format!("127.0.0.1:{port}").parse().unwrap());
        }
        (
            op_manager,
            Box::new((
                notification_rx,
                ch_channel,
                wait_for_event,
                result_router_rx,
                task_monitor,
            )),
        )
    }

    fn now_unix_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time after epoch")
            .as_millis() as u64
    }

    /// Regression test for #6514: a remote peer whose wall clock is 5 hours
    /// behind the local host mints a transaction ULID 5 hours in the past.
    /// Relay telemetry `elapsed_ms` must reflect local monotonic duration on
    /// this node (~75 ms), NOT cross-peer ULID subtraction (~18,000,000 ms).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn skewed_past_remote_ulid_reports_local_monotonic_elapsed_ms() {
        let (op_manager, _keep_alive) = test_op_manager("elapsed-skew-past", Some(25201)).await;
        let five_hours_ms: u64 = 5 * 60 * 60 * 1_000;
        let tx = Transaction::new_with_timestamp_ms_for_test::<GetMsg>(
            now_unix_ms().saturating_sub(five_hours_ms),
        );
        let instance_id = ContractInstanceId::new([0x11; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x22; 32]));

        let inbound_req = NetMessageV1::Get(GetMsg::Request {
            id: tx,
            instance_id,
            fetch_contract: false,
            htl: 5,
            visited: crate::operations::VisitedPeers::new(&tx),
            subscribe: false,
        });
        let _ = NetEventLog::from_inbound_msg_v1(&inbound_req, &op_manager, None);

        tokio::time::sleep(Duration::from_millis(75)).await;

        let inbound_not_found = NetMessageV1::Get(GetMsg::Response {
            id: tx,
            instance_id,
            result: crate::operations::get::GetMsgResult::NotFound,
            hop_count: 1,
        });
        let Either::Left(nf_log) =
            NetEventLog::from_inbound_msg_v1(&inbound_not_found, &op_manager, None)
        else {
            panic!("expected single GetNotFound log");
        };
        let EventKind::Get(GetEvent::GetNotFound { elapsed_ms, .. }) = nf_log.kind else {
            panic!("expected GetNotFound event");
        };
        assert_eq!(
            elapsed_ms, 75,
            "inbound GetNotFound elapsed_ms must measure local monotonic duration, not remote ULID clock skew"
        );

        let term_log = NetEventLog::get_terminal(
            &tx,
            &op_manager.ring,
            instance_id,
            Some(key),
            GetTerminalOutcome::NotFound,
            false,
            false,
            1,
            Some(1),
            None,
            None,
            None,
            None,
        )
        .expect("get_terminal log");
        let EventKind::Get(GetEvent::ClientTerminal {
            elapsed_ms: term_elapsed_ms,
            ..
        }) = term_log.kind
        else {
            panic!("expected ClientTerminal event");
        };
        assert_eq!(
            term_elapsed_ms, 75,
            "ClientTerminal elapsed_ms must use local monotonic duration"
        );
    }

    /// Regression test for #6514: a remote peer whose wall clock is 5 hours
    /// AHEAD of the local host previously clamped `Transaction::elapsed()` to
    /// 0 ms regardless of actual op duration. Local monotonic tracking must
    /// measure the real 120 ms elapsed time on this node.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn skewed_future_remote_ulid_reports_local_monotonic_elapsed_ms() {
        let (op_manager, _keep_alive) = test_op_manager("elapsed-skew-future", Some(25202)).await;
        let five_hours_ms: u64 = 5 * 60 * 60 * 1_000;
        let tx = Transaction::new_with_timestamp_ms_for_test::<SubscribeMsg>(
            now_unix_ms().saturating_add(five_hours_ms),
        );
        let instance_id = ContractInstanceId::new([0x33; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x44; 32]));

        let inbound_req = NetMessageV1::Subscribe(SubscribeMsg::Request {
            id: tx,
            instance_id,
            htl: 5,
            visited: crate::operations::VisitedPeers::new(&tx),
            is_renewal: false,
        });
        let _ = NetEventLog::from_inbound_msg_v1(&inbound_req, &op_manager, None);

        tokio::time::sleep(Duration::from_millis(120)).await;

        let inbound_ok = NetMessageV1::Subscribe(SubscribeMsg::Response {
            id: tx,
            instance_id,
            result: crate::operations::subscribe::SubscribeMsgResult::Subscribed { key },
            hop_count: 2,
        });
        let Either::Left(ok_log) = NetEventLog::from_inbound_msg_v1(&inbound_ok, &op_manager, None)
        else {
            panic!("expected single SubscribeSuccess log");
        };
        let EventKind::Subscribe(SubscribeEvent::SubscribeSuccess { elapsed_ms, .. }) = ok_log.kind
        else {
            panic!("expected SubscribeSuccess event");
        };
        assert_eq!(
            elapsed_ms, 120,
            "future-skewed ULID must still report true local monotonic duration (120 ms), not 0 ms"
        );
    }

    /// Regression test for #6514: during initial bootstrap before `own_addr` is
    /// learned, outbound `ConnectMsg::Request` must still record the local
    /// monotonic start timestamp so the subsequent `ConnectMsg::Response`
    /// reports the real elapsed time rather than 0 ms or remote clock skew.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn bootstrap_connect_records_start_before_own_addr_is_known() {
        let (bootstrap_om, _keep_bootstrap) =
            test_op_manager("elapsed-bootstrap-no-addr", None).await;
        assert!(
            bootstrap_om
                .ring
                .connection_manager
                .get_own_addr()
                .is_none()
        );

        let five_hours_ms: u64 = 5 * 60 * 60 * 1_000;
        let tx = Transaction::new_with_timestamp_ms_for_test::<connect::ConnectMsg>(
            now_unix_ms().saturating_sub(five_hours_ms),
        );
        let outbound_req = NetMessage::V1(NetMessageV1::Connect(connect::ConnectMsg::Request {
            id: tx,
            payload: connect::ConnectRequest {
                joiner: PeerKeyLocation::with_unknown_addr(
                    (*bootstrap_om.ring.connection_manager.pub_key).clone(),
                ),
                desired_location: Location::new(0.42),
                ttl: 5,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 8,
                native_offer: None,
            },
        }));
        // Returns empty vec because own_addr is unknown, but still records t0.
        let _ = NetEventLog::from_outbound_msg(&outbound_req, &bootstrap_om.ring, None);

        tokio::time::sleep(Duration::from_millis(90)).await;

        // Node learns its address via ObservedAddress before Response arrives.
        bootstrap_om
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:25204".parse().unwrap());
        let acceptor = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            "127.0.0.1:25205".parse().unwrap(),
        );
        let resp = NetEventLog::connect_response_received(&tx, &bootstrap_om.ring, acceptor)
            .expect("connect_response_received log");
        let EventKind::Connect(ConnectEvent::ResponseReceived { elapsed_ms, .. }) = resp.kind
        else {
            panic!("expected ConnectEvent::ResponseReceived");
        };
        assert_eq!(
            elapsed_ms, 90,
            "bootstrap connect response must measure elapsed time from pre-own_addr outbound request"
        );
    }

    /// Adversarial regression test for #6514: unsolicited responses carrying
    /// unknown skewed transaction IDs must report 0 ms without inserting into
    /// `tx_start_times`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unsolicited_response_reports_zero_without_polluting_start_table() {
        let (op_manager, _keep_alive) = test_op_manager("elapsed-unsolicited", Some(25206)).await;
        let five_hours_ms: u64 = 5 * 60 * 60 * 1_000;
        let unseen_tx = Transaction::new_with_timestamp_ms_for_test::<GetMsg>(
            now_unix_ms().saturating_sub(five_hours_ms),
        );
        let instance_id = ContractInstanceId::new([0x55; 32]);
        let unsolicited = NetMessageV1::Get(GetMsg::Response {
            id: unseen_tx,
            instance_id,
            result: crate::operations::get::GetMsgResult::NotFound,
            hop_count: 1,
        });
        let Either::Left(log) = NetEventLog::from_inbound_msg_v1(&unsolicited, &op_manager, None)
        else {
            panic!("expected single GetNotFound log");
        };
        let EventKind::Get(GetEvent::GetNotFound { elapsed_ms, .. }) = log.kind else {
            panic!("expected GetNotFound event");
        };
        assert_eq!(elapsed_ms, 0);
        assert_eq!(
            op_manager.ring.live_tx_tracker.tx_start_times_len(),
            0,
            "unsolicited response must not insert into tx_start_times"
        );
    }

    /// Extract a top-level brace-delimited block starting at `header`, stripping
    /// `//` line comments so commented-out code cannot satisfy or dodge guards.
    fn extract_brace_block(source: &str, header: &str) -> String {
        let start = source
            .find(header)
            .unwrap_or_else(|| panic!("expected `{header}` block in source"));
        let open = start
            + source[start..]
                .find('{')
                .unwrap_or_else(|| panic!("`{header}` must open a brace block"));
        let mut depth = 0i32;
        let mut end = None;
        for (i, b) in source.bytes().enumerate().skip(open) {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(i + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        source[start..end.expect("unterminated brace block")]
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Regression test for #6514: when a client driver anchors `client_tx` at
    /// entry and wire attempts mint distinct `attempt_tx` IDs (GET retry driver,
    /// PUT retry driver, summary-first PUT probe/reconcile), `get_terminal` and
    /// `put_success` keyed on `client_tx` must still report the true local
    /// monotonic elapsed duration rather than 0 ms.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn client_tx_distinct_from_attempt_tx_reports_monotonic_elapsed_ms() {
        let (op_manager, _keep_alive) =
            test_op_manager("elapsed-client-tx-split", Some(25207)).await;
        let client_tx = Transaction::new::<GetMsg>();
        let attempt_tx = Transaction::new::<GetMsg>();
        let instance_id = ContractInstanceId::new([0x66; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x77; 32]));

        op_manager.ring.record_tx_start(client_tx);
        tokio::time::sleep(Duration::from_millis(40)).await;
        // Wire attempt uses a separate tx ID.
        op_manager.ring.record_tx_start(attempt_tx);
        tokio::time::sleep(Duration::from_millis(85)).await;

        let term_log = NetEventLog::get_terminal(
            &client_tx,
            &op_manager.ring,
            instance_id,
            Some(key),
            GetTerminalOutcome::Success,
            false,
            false,
            1,
            Some(1),
            None,
            None,
            None,
            None,
        )
        .expect("get_terminal log");
        let EventKind::Get(GetEvent::ClientTerminal { elapsed_ms, .. }) = term_log.kind else {
            panic!("expected ClientTerminal");
        };
        assert_eq!(elapsed_ms, 125);

        let put_tx = Transaction::new::<PutMsg>();
        op_manager.ring.record_tx_start(put_tx);
        tokio::time::sleep(Duration::from_millis(55)).await;
        let put_log = NetEventLog::put_success(
            &put_tx,
            &op_manager.ring,
            key,
            op_manager.ring.connection_manager.own_location(),
            Some(1),
            None,
            None,
        )
        .expect("put_success log");
        let EventKind::Put(PutEvent::PutSuccess {
            elapsed_ms: put_elapsed_ms,
            ..
        }) = put_log.kind
        else {
            panic!("expected PutSuccess");
        };
        assert_eq!(put_elapsed_ms, 55);
    }

    /// A driver that runs longer than the start-time map's retention (10 to
    /// 20 min, less when a generation fills) must still report its real
    /// duration. Field case: a 28.9 MB sub-op GET that took 23 min 47 s
    /// reported `elapsed_ms 0`, which reads as an instant completion and
    /// pulls every latency figure built on it toward zero.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn get_terminal_reports_elapsed_for_a_driver_that_outlives_retention() {
        let (op_manager, _keep_alive) =
            test_op_manager("elapsed-outlives-retention", Some(25208)).await;
        let client_tx = Transaction::new::<GetMsg>();
        let instance_id = ContractInstanceId::new([0x68; 32]);

        // The driver pins its start for as long as it runs.
        let pin = op_manager.ring.pin_tx_start(client_tx);
        tokio::time::sleep(Duration::from_secs(10 * 60)).await;
        // Unrelated traffic rotates the generations meanwhile.
        op_manager
            .ring
            .record_tx_start(Transaction::new::<GetMsg>());
        tokio::time::sleep(Duration::from_secs(10 * 60)).await;
        op_manager
            .ring
            .record_tx_start(Transaction::new::<GetMsg>());
        tokio::time::sleep(Duration::from_secs(3 * 60 + 47)).await;

        let term_log = NetEventLog::get_terminal(
            &client_tx,
            &op_manager.ring,
            instance_id,
            None,
            GetTerminalOutcome::TimeoutExhausted,
            true,
            true,
            4,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("get_terminal log");
        let EventKind::Get(GetEvent::ClientTerminal { elapsed_ms, .. }) = term_log.kind else {
            panic!("expected ClientTerminal");
        };
        assert_eq!(elapsed_ms, (23 * 60 + 47) * 1000);

        // Once the driver ends, the pin goes and the map's ordinary retention
        // applies again; a pinned tx never outlives its driver.
        drop(pin);
        assert_eq!(op_manager.ring.tx_elapsed_ms_opt(client_tx), None);
        assert_eq!(op_manager.ring.live_tx_tracker.pinned_tx_starts_len(), 0);
    }

    /// Source-scrape guard for #6514: every client operation driver entry point
    /// must anchor its start time on its client transaction ID before
    /// summary-first probing or per-attempt wire txs are minted, and must
    /// PIN it (hold it for the whole run) so the terminal event reports the
    /// real duration past the start-time map's retention.
    #[test]
    fn client_drivers_anchor_client_tx_start_time_at_entry() {
        // A driver that emits an `elapsed_ms`-carrying event on its client
        // tx late in its run (GET `get_terminal`, PUT `put_success`,
        // SUBSCRIBE `subscribe_timeout`) pins the start for the whole run.
        // UPDATE emits only `update_request`, at its start, which carries no
        // `elapsed_ms`, so it only records the start.
        let pin_client = "let _tx_start_pin = op_manager.ring.pin_tx_start(client_tx);";
        let cases: &[(&str, &str, &str)] = &[
            (
                include_str!("../operations/get/op_ctx_task.rs"),
                "async fn drive_client_get_inner(",
                pin_client,
            ),
            (
                include_str!("../operations/get/op_ctx_task.rs"),
                "async fn drive_sub_op_get(",
                "let _tx_start_pin = op_manager.ring.pin_tx_start(tx);",
            ),
            (
                include_str!("../operations/put/op_ctx_task.rs"),
                "async fn drive_client_put_inner(",
                pin_client,
            ),
            (
                include_str!("../operations/subscribe/op_ctx_task.rs"),
                "async fn drive_client_subscribe_inner(",
                pin_client,
            ),
            (
                include_str!("../operations/update/op_ctx_task.rs"),
                "async fn drive_client_update(",
                "op_manager.ring.record_tx_start(client_tx);",
            ),
        ];
        for (source, fn_header, expected_call) in cases {
            let body = extract_brace_block(source, fn_header);
            // Must appear near the top of the driver body (before probing or
            // forwarding), as a statement: a commented-out call does not count.
            let brace = body.find('{').expect("fn opening brace");
            let prefix = &body[brace..body.len().min(brace + 600)];
            assert!(
                prefix.lines().any(|line| line.trim() == *expected_call),
                "{fn_header} must anchor start time via `{expected_call}` at entry (#6514)"
            );
        }
    }

    /// Source-scrape guard for #6514: no telemetry constructor in `NetEventLog`
    /// or `EventRegister` may call `Transaction::elapsed()` (under any variable
    /// name or formatting). The sole permitted `.elapsed(` call in
    /// `NetEventLog` is `start_time.elapsed().as_secs()` in `peer_shutdown`.
    #[test]
    fn register_production_code_never_calls_transaction_elapsed() {
        const SOURCE: &str = include_str!("register.rs");
        let net_event_log = extract_brace_block(SOURCE, "impl<'a> NetEventLog<'a>");
        // Positive anchors guarantee we scanned the real NetEventLog impl.
        for anchor in [
            "pub fn from_inbound_msg_v1(",
            "pub fn from_outbound_msg(",
            "pub fn get_terminal(",
            "pub fn peer_shutdown(",
        ] {
            assert!(
                net_event_log.contains(anchor),
                "NetEventLog impl missing expected anchor `{anchor}`"
            );
        }
        assert!(
            !net_event_log.contains("Transaction::elapsed"),
            "NetEventLog must not call Transaction::elapsed (#6514)"
        );
        let compact: String = net_event_log
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        let elapsed_calls = compact.matches(".elapsed(").count();
        assert_eq!(
            elapsed_calls, 1,
            "NetEventLog must contain only peer_shutdown's start_time.elapsed() call, found {elapsed_calls} `.elapsed(` calls (#6514)"
        );
        assert!(
            compact.contains("start_time.elapsed().as_secs()"),
            "the sole `.elapsed(` call in NetEventLog must be peer_shutdown's start_time.elapsed().as_secs()"
        );

        let event_register = extract_brace_block(SOURCE, "impl NetEventRegister for EventRegister");
        assert!(
            event_register.contains("fn notify_of_time_out("),
            "EventRegister impl missing expected anchor"
        );
        let er_compact: String = event_register
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert_eq!(
            er_compact.matches(".elapsed(").count(),
            0,
            "EventRegister must not call `.elapsed(` (#6514)"
        );
        assert!(
            !er_compact.contains("Transaction::elapsed"),
            "EventRegister must not call Transaction::elapsed (#6514)"
        );
    }

    /// Regression test for #6707: receiving or sending a `ConnectMsg::Response`
    /// must NOT emit `ConnectEvent::Connected` because no transport connection
    /// exists yet. Both the behavioural checks and the function-bounded source
    /// check fail if either `from_inbound_msg_v1` or `from_outbound_msg`
    /// constructs `ConnectEvent::Connected`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn connect_response_messages_do_not_emit_connect_connected() {
        let (op_manager, _keep_alive) =
            test_op_manager("no-connected-on-response", Some(25210)).await;
        let tx = Transaction::new::<connect::ConnectMsg>();
        let acceptor = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            "127.0.0.1:25211".parse().unwrap(),
        );
        let resp_v1 = NetMessageV1::Connect(connect::ConnectMsg::Response {
            id: tx,
            payload: connect::ConnectResponse {
                acceptor,
                native_decision: None,
            },
        });

        let has_connected = |either: Either<NetEventLog<'_>, Vec<NetEventLog<'_>>>| match either {
            Either::Left(ev) => ev.kind.is_connect_connected(),
            Either::Right(evs) => evs.iter().any(|ev| ev.kind.is_connect_connected()),
        };

        assert!(
            !has_connected(NetEventLog::from_inbound_msg_v1(
                &resp_v1,
                &op_manager,
                None
            )),
            "from_inbound_msg_v1 must not emit ConnectEvent::Connected on ConnectMsg::Response (#6707)"
        );
        let resp_msg = NetMessage::V1(resp_v1);
        assert!(
            !has_connected(NetEventLog::from_outbound_msg(
                &resp_msg,
                &op_manager.ring,
                None
            )),
            "from_outbound_msg must not emit ConnectEvent::Connected on ConnectMsg::Response (#6707)"
        );

        const SOURCE: &str = include_str!("register.rs");
        for fn_header in ["pub fn from_inbound_msg_v1(", "pub fn from_outbound_msg("] {
            let body = extract_brace_block(SOURCE, fn_header);
            assert!(
                !body.contains("ConnectEvent::Connected")
                    && !body.contains("Self::connected(")
                    && !body.contains("NetEventLog::connected("),
                "{fn_header} must not construct ConnectEvent::Connected (#6707)"
            );
        }
    }

    /// Regression test for #6707: `Ring::add_connection_reporting_with_tx`
    /// emits `ConnectEvent::Connected` once when a new peer is added (or when a
    /// different public key replaces an entry at the same address), carries
    /// CONNECT `tx` + monotonic `elapsed_ms` when recorded, yields `None`
    /// `elapsed_ms` for an unrecorded CONNECT `tx`, filters non-CONNECT `tx`
    /// values to `Transaction::NULL`, classifies gateway links on both regular
    /// (including IPv4-mapped IPv6) and gateway nodes, skips same-peer
    /// re-adds/relocations, and emits nothing on rejection or unknown
    /// `own_addr`.
    ///
    /// Sync wrapper serializes on `TEST_GLOBAL_STATE_LOCK` because
    /// `Ring::add_connection_reporting_with_tx` updates process-global
    /// `NETWORK_STATUS`.
    #[test]
    fn ring_add_connection_emits_connect_connected_only_on_new_ring_add() {
        let _lock = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("build current_thread runtime")
            .block_on(ring_add_connection_emits_connect_connected_only_on_new_ring_add_body());
    }

    async fn ring_add_connection_emits_connect_connected_only_on_new_ring_add_body() {
        struct CaptureRegister(Arc<tokio::sync::Mutex<Vec<NetLogMessage>>>);
        impl NetEventRegister for CaptureRegister {
            fn register_events<'a>(
                &'a self,
                logs: Either<NetEventLog<'a>, Vec<NetEventLog<'a>>>,
            ) -> futures::future::BoxFuture<'a, ()> {
                let msgs = NetLogMessage::to_log_message(logs);
                Box::pin(async move {
                    self.0.lock().await.extend(msgs);
                })
            }
            fn trait_clone(&self) -> Box<dyn NetEventRegister> {
                Box::new(Self(self.0.clone()))
            }
            fn notify_of_time_out(
                &mut self,
                _tx: Transaction,
                _op_type: &str,
                _target_peer: Option<String>,
            ) -> futures::future::BoxFuture<'_, ()> {
                Box::pin(async {})
            }
        }

        let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let config_args = crate::config::ConfigArgs {
            id: Some("ring-connected-emit".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let gw_kp = crate::transport::TransportKeypair::new();
        let gw_addr: std::net::SocketAddr = "127.0.0.1:25222".parse().unwrap();
        let gw_loc = Location::from_address(&gw_addr);
        node_config.gateways.push(crate::node::InitPeerNode::new(
            PeerKeyLocation::new(gw_kp.public().clone(), gw_addr),
            gw_loc,
        ));
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(32);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                DynamicRegister::new(vec![Box::new(CaptureRegister(captured.clone()))]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        let own_addr: std::net::SocketAddr = "127.0.0.1:25220".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(own_addr);

        // 1. New direct peer with CONNECT tx emits ConnectEvent::Connected with monotonic elapsed_ms.
        let tx = Transaction::new::<connect::ConnectMsg>();
        op_manager.ring.record_tx_start(tx);
        tokio::time::sleep(Duration::from_millis(45)).await;
        let peer_kp = crate::transport::TransportKeypair::new();
        let peer_addr: std::net::SocketAddr = "127.0.0.1:25221".parse().unwrap();
        let peer_loc = Location::from_address(&peer_addr);
        let peer_id = PeerId::new(peer_kp.public().clone(), peer_addr);
        let outcome = op_manager
            .ring
            .add_connection_reporting_with_tx(peer_loc, peer_id.clone(), false, Some(tx))
            .await;
        assert!(outcome.added);
        {
            let logs = captured.lock().await;
            assert_eq!(logs.len(), 1, "expected 1 ConnectEvent::Connected");
            assert_eq!(logs[0].tx, tx);
            assert_eq!(logs[0].peer_id.socket_addr(), own_addr);
            let EventKind::Connect(ConnectEvent::Connected {
                this,
                connected,
                elapsed_ms,
                connection_type,
                this_peer_connection_count,
                ..
            }) = &logs[0].kind
            else {
                panic!("expected ConnectEvent::Connected, got {:?}", logs[0].kind);
            };
            assert_eq!(this.socket_addr(), Some(own_addr));
            assert_eq!(connected.socket_addr(), Some(peer_addr));
            assert_eq!(*elapsed_ms, Some(45));
            assert_eq!(*connection_type, ConnectionType::Direct);
            assert_eq!(*this_peer_connection_count, 1);
        }

        // 2. Re-adding / relocating the SAME peer key at the same address must NOT duplicate.
        let relocated_loc = Location::new((peer_loc.as_f64() + 0.1).rem_euclid(1.0));
        let outcome_readd = op_manager
            .ring
            .add_connection_reporting_with_tx(relocated_loc, peer_id, false, Some(tx))
            .await;
        assert!(outcome_readd.added);
        assert_eq!(
            captured.lock().await.len(),
            1,
            "re-adding/relocating the same peer key must not emit a duplicate connect_connected"
        );

        // 3. Replacing an existing entry at `peer_addr` with a DIFFERENT public key MUST emit.
        let replacement_kp = crate::transport::TransportKeypair::new();
        let replacement_peer = PeerId::new(replacement_kp.public().clone(), peer_addr);
        let unrecorded_tx = Transaction::new::<connect::ConnectMsg>();
        let outcome_replace = op_manager
            .ring
            .add_connection_reporting_with_tx(
                peer_loc,
                replacement_peer,
                false,
                Some(unrecorded_tx),
            )
            .await;
        assert!(outcome_replace.added);
        {
            let logs = captured.lock().await;
            assert_eq!(
                logs.len(),
                2,
                "replacing an entry with a different pub_key at the same address must emit connect_connected"
            );
            assert_eq!(logs[1].tx, unrecorded_tx);
            let EventKind::Connect(ConnectEvent::Connected {
                connected,
                elapsed_ms,
                ..
            }) = &logs[1].kind
            else {
                panic!(
                    "expected ConnectEvent::Connected on key replacement, got {:?}",
                    logs[1].kind
                );
            };
            assert_eq!(connected.pub_key(), replacement_kp.public());
            assert_eq!(
                *elapsed_ms, None,
                "unrecorded CONNECT tx must report elapsed_ms: None rather than Some(0)"
            );
        }

        // 4. Rejected add (own_addr) must NOT emit ConnectEvent::Connected.
        let own_peer = PeerId::new(
            (*op_manager.ring.connection_manager.pub_key).clone(),
            own_addr,
        );
        let outcome_self = op_manager
            .ring
            .add_connection_reporting(Location::from_address(&own_addr), own_peer, false)
            .await;
        assert!(!outcome_self.added);
        assert_eq!(
            captured.lock().await.len(),
            2,
            "rejected ring add must not emit connect_connected"
        );

        // 5. Non-CONNECT transaction (e.g. GET from RingPeerNoTransport) is
        //    filtered to Transaction::NULL with elapsed_ms: None so it cannot
        //    prematurely close that op in the telemetry dashboard.
        let get_tx = Transaction::new::<GetMsg>();
        op_manager.ring.record_tx_start(get_tx);
        let non_connect_kp = crate::transport::TransportKeypair::new();
        let non_connect_addr: std::net::SocketAddr = "127.0.0.1:25224".parse().unwrap();
        let outcome_get = op_manager
            .ring
            .add_connection_reporting_with_tx(
                Location::from_address(&non_connect_addr),
                PeerId::new(non_connect_kp.public().clone(), non_connect_addr),
                false,
                Some(get_tx),
            )
            .await;
        assert!(outcome_get.added);
        {
            let logs = captured.lock().await;
            assert_eq!(logs.len(), 3);
            assert_eq!(
                logs[2].tx,
                *Transaction::NULL,
                "non-CONNECT tx must not leak into connect_connected"
            );
            let EventKind::Connect(ConnectEvent::Connected { elapsed_ms, .. }) = &logs[2].kind
            else {
                panic!("expected ConnectEvent::Connected, got {:?}", logs[2].kind);
            };
            assert_eq!(*elapsed_ms, None);
        }

        // 6. Configured gateway via IPv4-mapped IPv6 address without tx emits
        //    Transaction::NULL, elapsed_ms: None, and ConnectionType::Gateway.
        let mapped_gw_addr: std::net::SocketAddr = "[::ffff:127.0.0.1]:25222".parse().unwrap();
        let gw_peer = PeerId::new(gw_kp.public().clone(), mapped_gw_addr);
        let outcome_gw = op_manager
            .ring
            .add_connection_reporting(Location::from_address(&mapped_gw_addr), gw_peer, false)
            .await;
        assert!(outcome_gw.added);
        {
            let logs = captured.lock().await;
            assert_eq!(logs.len(), 4);
            assert_eq!(logs[3].tx, *Transaction::NULL);
            let EventKind::Connect(ConnectEvent::Connected {
                connected,
                elapsed_ms,
                connection_type,
                this_peer_connection_count,
                ..
            }) = &logs[3].kind
            else {
                panic!(
                    "expected ConnectEvent::Connected for gateway, got {:?}",
                    logs[3].kind
                );
            };
            assert_eq!(connected.socket_addr(), Some(mapped_gw_addr));
            assert_eq!(*elapsed_ms, None);
            assert_eq!(*connection_type, ConnectionType::Gateway);
            assert_eq!(*this_peer_connection_count, 3);
        }

        // 7. Unknown own_addr skips emission cleanly without panicking.
        op_manager.ring.connection_manager.clear_own_addr_for_test();
        let peer3_kp = crate::transport::TransportKeypair::new();
        let peer3_addr: std::net::SocketAddr = "127.0.0.1:25223".parse().unwrap();
        let outcome3 = op_manager
            .ring
            .add_connection_reporting(
                Location::from_address(&peer3_addr),
                PeerId::new(peer3_kp.public().clone(), peer3_addr),
                false,
            )
            .await;
        assert!(outcome3.added);
        assert_eq!(
            captured.lock().await.len(),
            4,
            "unknown own_addr must skip connect_connected without panicking"
        );

        // 8. Gateway node (`is_gateway == true`) adding a regular peer classifies as Gateway.
        let gw_captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let gw_cfg_args = crate::config::ConfigArgs {
            id: Some("ring-connected-emit-gw".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut gw_node_cfg =
            crate::node::NodeConfig::new(gw_cfg_args.build().await.expect("build gw Config"))
                .await
                .expect("build gw NodeConfig");
        gw_node_cfg.is_gateway = true;
        let (gw_notif_rx, gw_notif_tx) = crate::node::event_loop_notification_channel();
        let (gw_ops_ch, gw_ch, gw_wait) = crate::contract::contract_handler_channel();
        let gw_cm = crate::ring::ConnectionManager::new(&gw_node_cfg);
        let (gw_res_tx, gw_res_rx) = tokio::sync::mpsc::channel(32);
        let gw_mon = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let gw_om = Arc::new(
            OpManager::new(
                gw_notif_tx,
                gw_ops_ch,
                &gw_node_cfg,
                DynamicRegister::new(vec![Box::new(CaptureRegister(gw_captured.clone()))]),
                gw_cm,
                gw_res_tx,
                &gw_mon,
            )
            .expect("build gw OpManager"),
        );
        gw_om
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:25225".parse().unwrap());
        let joiner_kp = crate::transport::TransportKeypair::new();
        let joiner_addr: std::net::SocketAddr = "127.0.0.1:25226".parse().unwrap();
        assert!(
            gw_om
                .ring
                .add_connection_reporting(
                    Location::from_address(&joiner_addr),
                    PeerId::new(joiner_kp.public().clone(), joiner_addr),
                    false,
                )
                .await
                .added
        );
        {
            let logs = gw_captured.lock().await;
            assert_eq!(logs.len(), 1);
            let EventKind::Connect(ConnectEvent::Connected {
                connection_type, ..
            }) = &logs[0].kind
            else {
                panic!(
                    "expected ConnectEvent::Connected on gateway node, got {:?}",
                    logs[0].kind
                );
            };
            assert_eq!(*connection_type, ConnectionType::Gateway);
        }

        drop((
            notification_rx,
            ch_channel,
            wait_for_event,
            result_router_rx,
            task_monitor,
            gw_notif_rx,
            gw_ch,
            gw_wait,
            gw_res_rx,
            gw_mon,
        ));
    }
}
