//! Minimal handshake driver for the streamlined connect pipeline.
//!
//! The legacy handshake logic orchestrated the multi-stage `Connect` operation. With the
//! simplified state machine we only need a lightweight adapter that wires transport
//! connection attempts to/from the event loop. Higher-level routing decisions now live inside
//! `ConnectOp`.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use parking_lot::RwLock;
use tokio::sync::mpsc;

use crate::config::GlobalExecutor;
use crate::dev_tool::{Location, Transaction};
use crate::node::network_bridge::ConnectionError;
use crate::ring::{ConnectionManager, PeerKeyLocation};
use crate::router::Router;
use std::collections::HashMap;

use crate::transport::{InboundAcceptor, OutboundConnector, PeerConnectionApi, TransportPublicKey};
use crate::util::time_source::{DynTimeSource, TimeSource};

/// Events emitted by the handshake driver.
///
/// The connection field uses `Box<dyn PeerConnectionApi>` to type-erase the socket type,
/// allowing the same event loop code to work with both production (UdpTransportSocket) and
/// testing (InMemorySocket) transports.
pub(crate) enum Event {
    /// A remote peer initiated or completed a connection to us. `matched`
    /// says whether it matched an expected-inbound registration and, if so,
    /// the key the connect op dialled.
    InboundConnection {
        transaction: Option<Transaction>,
        matched: InboundMatch,
        connection: Box<dyn PeerConnectionApi>,
        transient: bool,
    },
    /// An outbound connection attempt succeeded.
    OutboundEstablished {
        transaction: Transaction,
        peer: PeerKeyLocation,
        connection: Box<dyn PeerConnectionApi>,
        transient: bool,
        /// The transport dialled: a native connection's key was proven in its
        /// handshake.
        transport: crate::operations::connect::native::DialTransport,
        /// Who asked for the dial. Only a joiner's native successes reset
        /// its demotion streak, as only its failures count toward it.
        origin: crate::transport::NatAttemptOrigin,
    },
    /// An outbound connection attempt failed.
    OutboundFailed {
        transaction: Transaction,
        peer: PeerKeyLocation,
        error: ConnectionError,
        transient: bool,
        /// The transport dialled: a native failure is followed by a UDP dial,
        /// so it records no backoff.
        transport: crate::operations::connect::native::DialTransport,
        /// How a native setup ended; `None` for a UDP dial.
        native_outcome: Option<crate::transport::NativeSetupOutcome>,
        /// Who asked for the dial. Only a joiner's native failures count
        /// toward demotion.
        origin: crate::transport::NatAttemptOrigin,
    },
}

impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Event::InboundConnection {
                transaction,
                matched,
                connection,
                transient,
            } => f
                .debug_struct("InboundConnection")
                .field("transaction", transaction)
                .field("matched", matched)
                .field("remote_addr", &connection.remote_addr())
                .field("transient", transient)
                .finish(),
            Event::OutboundEstablished {
                transaction,
                peer,
                connection,
                transient,
                transport,
                origin,
            } => f
                .debug_struct("OutboundEstablished")
                .field("transaction", transaction)
                .field("peer", peer)
                .field("remote_addr", &connection.remote_addr())
                .field("transient", transient)
                .field("transport", transport)
                .field("origin", origin)
                .finish(),
            Event::OutboundFailed {
                transaction,
                peer,
                error,
                transient,
                transport,
                native_outcome,
                origin,
            } => f
                .debug_struct("OutboundFailed")
                .field("transaction", transaction)
                .field("peer", peer)
                .field("error", error)
                .field("transient", transient)
                .field("transport", transport)
                .field("native_outcome", native_outcome)
                .field("origin", origin)
                .finish(),
        }
    }
}

/// Whether an inbound connection matched an expected-inbound registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InboundMatch {
    /// No registration for its address.
    Unexpected,
    /// A registration for its address, with the key the connect op is
    /// dialling at that address, when the registration carried one.
    Expected(Option<TransportPublicKey>),
}

/// Commands delivered from the event loop into the handshake driver.
#[derive(Debug)]
pub(crate) enum Command {
    /// Initiate a transport connection to `peer`.
    Connect {
        peer: PeerKeyLocation,
        transaction: Transaction,
        transient: bool,
        /// Why this dial is made (telemetry only).
        origin: crate::transport::NatAttemptOrigin,
        /// Which transport to dial (`Native` from the connect op only).
        transport: crate::operations::connect::native::DialTransport,
        /// This is the joiner's OWN join dial to a configured gateway (the
        /// event loop's dial for a message to a gateway it has no transport
        /// to). Only such a dial may try a native join first. A CONNECT
        /// acceptor's hole-punch dial to a gateway, and the UDP dial
        /// beside a pending native one, are `false`: `origin` says
        /// `Gateway` for them too (telemetry), so it cannot tell them apart.
        gateway_join: bool,
    },
    /// Register expectation for an inbound connection from `addr`, which the
    /// connect op is dialling under `peer_key`. A matched connection is
    /// recorded under that key, as a successful dial to it would be.
    ExpectInbound {
        addr: SocketAddr,
        peer_key: Option<TransportPublicKey>,
        transaction: Option<Transaction>,
        transient: bool,
    },
    /// Remove state associated with the connection at `addr`.
    DropConnection { addr: SocketAddr },
    /// Test only: answered once every command sent before it is processed.
    #[cfg(test)]
    Barrier(tokio::sync::oneshot::Sender<()>),
}

#[derive(Clone)]
pub(crate) struct CommandSender(mpsc::Sender<Command>);

impl CommandSender {
    /// A sender onto `tx`, for tests that drive the event-loop handlers
    /// without a handshake driver.
    #[cfg(test)]
    pub(crate) fn for_test(tx: mpsc::Sender<Command>) -> Self {
        Self(tx)
    }

    /// Non-blocking send that returns false if the channel is full or closed.
    ///
    /// This is the ONLY way to enqueue a handshake command. Every caller runs
    /// on the network event-loop task, which also drives the handshake driver
    /// that drains this channel; a blocking `.send().await` here would risk
    /// self-stalling the loop under back-pressure (#4145). The blocking `send`
    /// method was removed for that reason — callers must drop/log on a full
    /// channel (each handshake command has a recoverable fallback: redundant
    /// teardown, provisional inbound accept, or op-level retry).
    pub fn try_send(&self, cmd: Command) -> bool {
        tracing::debug!(?cmd, "handshake: try_send command");
        match self.0.try_send(cmd) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => false,
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }
}

/// Stream wrapper around the asynchronous handshake driver.
pub(crate) struct HandshakeHandler {
    events_rx: mpsc::Receiver<Event>,
}

impl HandshakeHandler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        inbound: Box<dyn InboundAcceptor>,
        outbound: Arc<dyn OutboundConnector>,
        connection_manager: ConnectionManager,
        _router: Arc<RwLock<Router>>,
        _this_location: Option<Location>,
        _is_gateway: bool,
        peer_ready: Option<Arc<std::sync::atomic::AtomicBool>>,
        clock: DynTimeSource,
    ) -> (Self, CommandSender) {
        let (cmd_tx, cmd_rx) = mpsc::channel(128);
        let (event_tx, event_rx) = mpsc::channel(128);
        let gateway_join = GatewayJoinPolicy::of(&connection_manager);

        GlobalExecutor::spawn(async move {
            run_driver(
                inbound,
                outbound,
                cmd_rx,
                event_tx,
                peer_ready,
                clock,
                Some(gateway_join),
            )
            .await;
        });

        (
            HandshakeHandler {
                events_rx: event_rx,
            },
            CommandSender(cmd_tx),
        )
    }
}

impl Stream for HandshakeHandler {
    type Item = Event;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.events_rx).poll_recv(cx)
    }
}

/// How long after its registration an expected-inbound registration's key
/// is honoured. An acceptor registers when it accepts a joiner; the joiner
/// may still be collecting acceptors for up to `OPERATION_TTL` before it
/// dials them, keeps finishing those dials for up to `DIAL_DRAIN_LIMIT` after
/// it stops collecting, and each dial may take up to
/// `OUTBOUND_CONNECT_TIMEOUT` across both stages. A connection from that
/// address after this window is not bound to the registration's key (the
/// address may since belong to someone else).
///
/// An inbound connection that arrives after the window starts without a key,
/// as one did before matched connections were bound: a later ConnectRequest or
/// ConnectPeer names it, or the unpromoted-connection sweep removes it.
pub(crate) const EXPECTED_INBOUND_WINDOW: Duration = Duration::from_secs(100);

// The window covers the joiner's collection, dial drain and one outbound dial.
// Compared in milliseconds so a sub-second part is not truncated away.
const _: () = assert!(
    EXPECTED_INBOUND_WINDOW.as_millis()
        >= crate::config::OPERATION_TTL.as_millis()
            + crate::operations::connect::op_ctx_task::DIAL_DRAIN_LIMIT.as_millis()
            + OUTBOUND_CONNECT_TIMEOUT.as_millis()
);

/// How often the handshake driver sweeps expired expectations when no
/// registration or match does it.
const EXPECTED_INBOUND_SWEEP_INTERVAL: Duration = Duration::from_secs(50);
const _: () =
    assert!(EXPECTED_INBOUND_SWEEP_INTERVAL.as_millis() * 2 <= EXPECTED_INBOUND_WINDOW.as_millis());

#[derive(Debug)]
struct ExpectedInbound {
    peer_key: Option<TransportPublicKey>,
    /// When it was registered, for [`EXPECTED_INBOUND_WINDOW`].
    registered_at: tokio::time::Instant,
    transaction: Option<Transaction>,
    transient: bool, // TODO: rename to transient in protocol once we migrate terminology
}

/// Matches accepted connections to the connect operations that expect them,
/// by socket address. Node-side bookkeeping, distinct from the transport's
/// expected-IP set (`InboundExpectations`).
///
/// Bounded by time: a registration older than [`EXPECTED_INBOUND_WINDOW`]
/// is swept on the next registration or match, and at the latest by the
/// driver's periodic sweep ([`EXPECTED_INBOUND_SWEEP_INTERVAL`]), so no
/// entry outlives the window by more than one interval. A match against one
/// that has expired but not yet been swept is reported without its key.
struct InboundMatcher {
    entries: HashMap<SocketAddr, ExpectedInbound>,
    clock: DynTimeSource,
}

impl InboundMatcher {
    fn new(clock: DynTimeSource) -> Self {
        Self {
            entries: HashMap::new(),
            clock,
        }
    }

    fn expired(&self, entry: &ExpectedInbound, now: tokio::time::Instant) -> bool {
        now.saturating_duration_since(entry.registered_at) > EXPECTED_INBOUND_WINDOW
    }

    /// Remove every registration older than the window.
    fn sweep(&mut self) {
        let now = self.clock.now();
        let before = self.entries.len();
        self.entries.retain(|_, entry| {
            now.saturating_duration_since(entry.registered_at) <= EXPECTED_INBOUND_WINDOW
        });
        let swept = before - self.entries.len();
        if swept > 0 {
            tracing::debug!(swept, "ExpectInbound: swept expired expectations");
        }
    }

    fn register(
        &mut self,
        addr: SocketAddr,
        peer_key: Option<TransportPublicKey>,
        transaction: Option<Transaction>,
        transient: bool,
    ) {
        self.sweep();
        tracing::debug!(
            remote = %addr,
            transient,
            tx = ?transaction,
            "ExpectInbound: registering expectation"
        );
        // Replace any existing expectation for the same socket to ensure the newest registration wins.
        self.entries.insert(
            addr,
            ExpectedInbound {
                peer_key,
                registered_at: self.clock.now(),
                transaction,
                transient,
            },
        );
    }

    fn drop_addr(&mut self, addr: SocketAddr) {
        self.entries.remove(&addr);
    }

    /// Take the registration for `addr`. One older than the window is
    /// returned without its key: the connection is not the one it asked for.
    fn consume(&mut self, addr: SocketAddr) -> Option<ExpectedInbound> {
        let mut entry = self.entries.remove(&addr);
        let now = self.clock.now();
        if let Some(found) = entry.as_mut() {
            if found.peer_key.is_some() && self.expired(found, now) {
                tracing::debug!(
                    remote = %addr,
                    "ExpectInbound: expectation outlived its window; not binding its key"
                );
                found.peer_key = None;
            }
        }
        self.sweep();
        if let Some(entry) = &entry {
            tracing::debug!(
                remote = %addr,
                transient = entry.transient,
                tx = ?entry.transaction,
                "ExpectInbound: matched by socket address"
            );
        }
        entry
    }

    #[cfg(test)]
    fn contains(&self, addr: SocketAddr) -> bool {
        self.entries.contains_key(&addr)
    }

    #[cfg(test)]
    fn transactions_for(&self, addr: SocketAddr) -> Option<Vec<Option<Transaction>>> {
        self.entries.get(&addr).map(|entry| vec![entry.transaction])
    }
}

async fn run_driver(
    mut inbound: Box<dyn InboundAcceptor>,
    outbound: Arc<dyn OutboundConnector>,
    mut commands_rx: mpsc::Receiver<Command>,
    events_tx: mpsc::Sender<Event>,
    peer_ready: Option<Arc<std::sync::atomic::AtomicBool>>,
    clock: DynTimeSource,
    gateway_join: Option<GatewayJoinPolicy>,
) {
    use tokio::select;

    let mut expected_inbound = InboundMatcher::new(clock);
    // Guarantees expiry when no registration or match sweeps. Paced by
    // tokio time; what is expired is decided by the injected clock. The
    // first tick is one interval out: `interval` would fire at once, and a
    // sweep then has nothing to remove.
    let mut sweep_timer = tokio::time::interval_at(
        tokio::time::Instant::now() + EXPECTED_INBOUND_SWEEP_INTERVAL,
        EXPECTED_INBOUND_SWEEP_INTERVAL,
    );
    sweep_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        select! {
            _ = sweep_timer.tick() => expected_inbound.sweep(),
            command = commands_rx.recv() => match command {
                Some(Command::Connect { peer, transaction, transient, origin, transport, gateway_join: join }) => {
                    spawn_outbound(outbound.clone(), events_tx.clone(), OutboundDial { peer, transaction, transient, origin, transport, join }, peer_ready.clone(), gateway_join.clone());
                }
                Some(Command::ExpectInbound { addr, peer_key, transaction, transient }) => {
                    expected_inbound.register(addr, peer_key, transaction, transient);
                }
                Some(Command::DropConnection { addr }) => {
                    expected_inbound.drop_addr(addr);
                }
                #[cfg(test)]
                Some(Command::Barrier(done)) => {
                    // The test may have stopped waiting.
                    #[allow(clippy::let_underscore_must_use)]
                    let _ = done.send(());
                }
                None => break,
            },
            inbound_conn = inbound.next_connection() => {
                match inbound_conn {
                    Some(conn) => {
                        if let Some(flag) = &peer_ready {
                            flag.store(true, std::sync::atomic::Ordering::SeqCst);
                        }

                        let remote_addr = conn.remote_addr();
                        // A gateway's native joiner (#5940, phase B) proved its
                        // key and was never expected: it leaves any expectation
                        // for its address to the UDP connection it names.
                        let entry = if conn.native_joiner_key().is_some() {
                            None
                        } else {
                            expected_inbound.consume(remote_addr)
                        };
                        let (matched, transaction, transient) = if let Some(entry) = entry {
                            (InboundMatch::Expected(entry.peer_key), entry.transaction, entry.transient)
                        } else {
                            tracing::debug!(
                                remote = %remote_addr,
                                "Received unexpected inbound connection (no matching expectation)"
                            );
                            (InboundMatch::Unexpected, None, false)
                        };

                        // Bounded send (#4145), NOT an unconditional drop.
                        //
                        // events_tx (cap 128) is drained by the network event-loop
                        // task. The original blocking `.send().await` here could
                        // stall this handshake driver indefinitely — and therefore
                        // stop it draining commands_rx — whenever the event loop
                        // fell behind under fan-out load.
                        //
                        // Why send_timeout rather than try_send-drop: dropping an
                        // InboundConnection is not always free. An inbound
                        // connection that satisfies a locally-initiated connect
                        // clears the event loop's `awaiting_connection` entry and
                        // its callbacks; while a dropped one is ultimately recovered
                        // (the dialing side's `spawn_outbound` resolves to
                        // OutboundEstablished/OutboundFailed within 10s, and
                        // OutboundFailed clears `awaiting_connection`), and a
                        // duplicate inbound is harmless, a bounded wait lets us
                        // PRESERVE the connection across a transient backlog instead
                        // of forcing a slower reconnect. Crucially, run_driver is
                        // NOT the event-loop task, so a bounded block here cannot
                        // reintroduce the #4145 event-loop self-stall — it only
                        // briefly pauses this accept loop.
                        //
                        // The block is on the `inbound_conn` select arm, so while it
                        // waits (up to 5s) the sibling `commands_rx.recv()` arm is
                        // also paused — the driver stops draining handshake commands
                        // for that window. That is safe: every command sender is the
                        // event loop's non-blocking `try_send` (the converted sites
                        // 2-7), which drops + logs on a full channel rather than
                        // blocking, so a paused `commands_rx` cannot wedge the event
                        // loop back. The only cost is a brief delay in applying
                        // Connect/ExpectInbound/DropConnection under heavy backlog,
                        // which is recoverable (the senders' drop paths already
                        // tolerate loss).
                        //
                        // Elapsed (event loop wedged longer than the bound): warn +
                        // drop as a last resort, keep accepting. Closed (event loop
                        // gone): break to shut the driver down.
                        const INBOUND_FORWARD_TIMEOUT: Duration = Duration::from_secs(5);
                        match events_tx
                            .send_timeout(
                                Event::InboundConnection {
                                    transaction,
                                    matched,
                                    connection: conn,
                                    transient,
                                },
                                INBOUND_FORWARD_TIMEOUT,
                            )
                            .await
                        {
                            Ok(()) => {}
                            Err(mpsc::error::SendTimeoutError::Timeout(_)) => {
                                tracing::warn!(
                                    remote = %remote_addr,
                                    timeout_secs = INBOUND_FORWARD_TIMEOUT.as_secs(),
                                    "Event channel full for the full forward timeout; \
                                     dropping inbound connection as a last resort \
                                     (dialer's connect op recovers via Outbound* / TTL). \
                                     Acceptor continues."
                                );
                            }
                            Err(mpsc::error::SendTimeoutError::Closed(_)) => {
                                tracing::debug!(
                                    remote = %remote_addr,
                                    "Event channel closed; shutting down handshake driver"
                                );
                                break;
                            }
                        }
                    }
                    None => break,
                }
            }
        }
    }
}

/// One outbound connect the driver was asked for (`Command::Connect`).
struct OutboundDial {
    peer: PeerKeyLocation,
    transaction: Transaction,
    transient: bool,
    origin: crate::transport::NatAttemptOrigin,
    transport: crate::operations::connect::native::DialTransport,
    /// See `Command::Connect::gateway_join`.
    join: bool,
}

fn spawn_outbound(
    outbound: Arc<dyn OutboundConnector>,
    events_tx: mpsc::Sender<Event>,
    dial: OutboundDial,
    peer_ready: Option<Arc<std::sync::atomic::AtomicBool>>,
    gateway_join: Option<GatewayJoinPolicy>,
) {
    GlobalExecutor::spawn(async move {
        let event = connect_outbound(
            &*outbound,
            dial,
            peer_ready.as_deref(),
            gateway_join.as_ref(),
        )
        .await;

        // channel-safety: ok — this runs in a detached per-connection task
        // (GlobalExecutor::spawn), NOT on the event loop or the run_driver
        // acceptor, so blocking here cannot stall the loop or stop commands
        // draining. Matches the "spawned task where blocking is acceptable"
        // exception in .claude/rules/channel-safety.md (#4145).
        if let Err(e) = events_tx.send(event).await {
            tracing::warn!(error = %e, "failed to send handshake event");
        }
    });
}

/// How long an outbound UDP connect may take across both stages (handing the
/// attempt to the transport and completing the handshake; #5947).
const OUTBOUND_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest a native gateway join may run: the native setup's own window
/// (8 s, `setup::NATIVE_WINDOW`) plus 1 s. The setup ends itself first; this
/// is the safety net for a setup that never reports.
const GATEWAY_NATIVE_JOIN_CAP: Duration = Duration::from_secs(9);

/// The longest a gateway join with a native attempt may take in all: the
/// native attempt, then the UDP fallback with what is left of this. The
/// fallback gets at most `OUTBOUND_CONNECT_TIMEOUT` (10 s), so after the
/// worst native attempt (9 s) it has 7 s. The bootstrap's silent-round
/// clock (`GATEWAY_ANSWER_DEADLINE`, 15 s) starts before the dial, so a join
/// rescued late in this budget can count as one silent round; that happens
/// at most once per cooldown per gateway. The event loop's resend waiter for
/// the message that caused the dial gives up after
/// `RESEND_WAITER_SECS` (20 s), so a join ends at least 4 s before it.
const GATEWAY_JOIN_BUDGET: Duration = Duration::from_secs(16);

/// The resend waiter's timeout in `p2p_protoc.rs` (the `Duration::from_secs(20)`
/// after the ConnectPeer enqueue); a test pins that it is still 20.
const RESEND_WAITER_SECS: u64 = 20;

const _: () = assert!(
    GATEWAY_JOIN_BUDGET.as_secs() + 4 <= RESEND_WAITER_SECS
        && GATEWAY_NATIVE_JOIN_CAP.as_secs() < GATEWAY_JOIN_BUDGET.as_secs()
);

/// What the driver reads to decide whether a join to a gateway tries a
/// native connection first (#5940, phase B): the node's native connect state
/// (readiness, the gateways the index marks native, the slice, the failure
/// cooldown) and its own key.
#[derive(Clone)]
pub(crate) struct GatewayJoinPolicy {
    native: Arc<crate::operations::connect::native::NativeConnectState>,
    own: TransportPublicKey,
}

impl GatewayJoinPolicy {
    pub(crate) fn of(connection_manager: &ConnectionManager) -> Self {
        Self {
            native: connection_manager.native_connect_shared(),
            own: (*connection_manager.pub_key).clone(),
        }
    }

    /// How a dial with `origin` to `peer` at `addr` connects. Only a join to
    /// a configured gateway can try native first.
    fn plan(
        &self,
        origin: crate::transport::NatAttemptOrigin,
        addr: SocketAddr,
        peer: &TransportPublicKey,
    ) -> crate::operations::connect::native::GatewayJoinPlan {
        if origin == crate::transport::NatAttemptOrigin::Gateway {
            self.native.plan_gateway_join(&self.own, addr, peer)
        } else {
            crate::operations::connect::native::GatewayJoinPlan::Legacy
        }
    }
}

/// A native join to the gateway `peer` at `addr`, within the native setup's
/// own window (8 s). Every end is counted as `gateway_native_join_<label>`
/// (and a failure's cause as `gateway_native_join_failure_<label>`). Cooldown
/// updates happen in `connect_outbound` once the join (and any UDP fallback)
/// finishes.
async fn join_gateway_native(
    outbound: &dyn OutboundConnector,
    peer: &PeerKeyLocation,
    addr: SocketAddr,
) -> Result<Box<dyn PeerConnectionApi>, crate::transport::NativeSetupOutcome> {
    use crate::transport::metrics::GatewayNativeJoin;
    let dial = crate::transport::NativeDial {
        addr,
        key: peer.pub_key.clone(),
        is_gateway: true,
        within: crate::operations::connect::native::NATIVE_CONNECT_WITHIN,
        join: true,
    };
    let result =
        match tokio::time::timeout(GATEWAY_NATIVE_JOIN_CAP, outbound.connect_native(dial)).await {
            Ok(result) => result,
            Err(_) => Err(crate::transport::NativeSetupOutcome::TimedOut),
        };
    #[cfg(any(test, feature = "testing"))]
    crate::operations::connect::native_wire_trace::record_at(
        addr,
        crate::operations::connect::native_wire_trace::NativeWireEvent::GatewayNativeJoin {
            established: result.is_ok(),
        },
    );
    match &result {
        Ok(_) => crate::transport::TRANSPORT_METRICS
            .record_gateway_native_join(GatewayNativeJoin::Established, addr),
        Err(outcome) => {
            tracing::debug!(
                %addr,
                label = outcome.label(),
                "native gateway join gave no connection"
            );
            crate::transport::TRANSPORT_METRICS
                .record_gateway_native_join(GatewayNativeJoin::Failed, addr);
            crate::transport::TRANSPORT_METRICS.record_gateway_native_join_failure(*outcome, addr);
        }
    }
    result
}

/// Run one outbound connect to `peer` and report it as the event the driver
/// emits. Sets `peer_ready` only on success.
///
/// A UDP dial to a gateway may first try a native join
/// ([`GatewayJoinPolicy`]). While `breaker::udp_fallback()` is true, a native
/// failure runs the UDP dial at once and cools the gateway down only if that
/// UDP fallback succeeds; a failed wire-level UDP dial during cooldown clears
/// the stale cooldown (local `ConnectQueueFull` and an already-exhausted join
/// budget preserve any existing cooldown). With `breaker::udp_fallback()`
/// false, a failed native join fails directly without dialling UDP. The event
/// names the transport that connected, so a native join reaches the event loop
/// as a native connection.
async fn connect_outbound(
    outbound: &dyn OutboundConnector,
    dial: OutboundDial,
    peer_ready: Option<&std::sync::atomic::AtomicBool>,
    gateway_join: Option<&GatewayJoinPolicy>,
) -> Event {
    let OutboundDial {
        peer,
        transaction,
        transient,
        origin,
        mut transport,
        join,
    } = dial;
    let addr = peer
        .socket_addr()
        .expect("Connect requires known peer address");
    let mut native_outcome = None;
    let result: Result<Box<dyn PeerConnectionApi>, ConnectionError> = match transport {
        crate::operations::connect::native::DialTransport::Udp => {
            use crate::operations::connect::native::GatewayJoinPlan;
            let plan = match gateway_join {
                Some(policy) if join => Some((policy, policy.plan(origin, addr, peer.pub_key()))),
                _ => None,
            };
            let started = tokio::time::Instant::now();
            let joined = match plan {
                Some((_, GatewayJoinPlan::NativeFirst)) => {
                    Some(join_gateway_native(outbound, &peer, addr).await)
                }
                Some((_, GatewayJoinPlan::Legacy | GatewayJoinPlan::LegacyCoolingDown)) | None => {
                    None
                }
            };
            match joined {
                Some(Ok(connection)) => {
                    if let Some((policy, _)) = plan {
                        policy.native.record_gateway_join(addr, true);
                    }
                    crate::transport::TRANSPORT_METRICS
                        .record_gateway_native_join_time(started.elapsed(), addr);
                    transport = crate::operations::connect::native::DialTransport::native_now();
                    Ok(connection)
                }
                Some(Err(outcome)) if !crate::transport::quic::breaker::udp_fallback() => {
                    if outcome == crate::transport::NativeSetupOutcome::TimedOut {
                        Err(ConnectionError::Timeout)
                    } else {
                        Err(ConnectionError::FailedConnectOp)
                    }
                }
                joined => {
                    // After a native attempt the fallback shares the join's
                    // budget (`GATEWAY_JOIN_BUDGET`). Cover both stages of
                    // `OutboundConnector::connect` (queueing the attempt on the
                    // transport and completing the handshake) under the same
                    // deadline (#5947).
                    let connect_within = match joined {
                        Some(_) => OUTBOUND_CONNECT_TIMEOUT
                            .min(GATEWAY_JOIN_BUDGET.saturating_sub(started.elapsed())),
                        None => OUTBOUND_CONNECT_TIMEOUT,
                    };
                    // Short-circuit an already-exhausted join budget so
                    // `tokio::time::timeout(Duration::ZERO, ...)` does not
                    // poll stage 1 once and enqueue a doomed `ConnectionStart`.
                    let result = if connect_within.is_zero() {
                        Err(ConnectionError::Timeout)
                    } else {
                        match tokio::time::timeout(connect_within, async {
                            outbound
                                .connect(peer.pub_key.clone(), addr, origin)
                                .await
                                .await
                        })
                        .await
                        {
                            Ok(res) => res.map_err(|err| err.into()),
                            Err(_) => Err(ConnectionError::Timeout),
                        }
                    };
                    if joined.is_some() {
                        use crate::transport::metrics::GatewayNativeJoin;
                        if result.is_ok() {
                            if let Some((policy, _)) = plan {
                                policy.native.record_gateway_join(addr, false);
                            }
                            crate::transport::TRANSPORT_METRICS
                                .record_gateway_native_join_time(started.elapsed(), addr);
                        } else if !connect_within.is_zero()
                            && !matches!(result, Err(ConnectionError::ConnectQueueFull(_)))
                            && let Some((policy, _)) = plan
                        {
                            policy.native.clear_gateway_cooldown(addr);
                        }
                        #[cfg(any(test, feature = "testing"))]
                        crate::operations::connect::native_wire_trace::record_at(
                            addr,
                            crate::operations::connect::native_wire_trace::NativeWireEvent::GatewayJoinFallback {
                                connected: result.is_ok(),
                            },
                        );
                        crate::transport::TRANSPORT_METRICS.record_gateway_native_join(
                            if result.is_ok() {
                                GatewayNativeJoin::FallbackConnected
                            } else {
                                GatewayNativeJoin::FallbackFailed
                            },
                            addr,
                        );
                    } else if let Some((policy, GatewayJoinPlan::LegacyCoolingDown)) = plan
                        && result.is_err()
                        && !matches!(result, Err(ConnectionError::ConnectQueueFull(_)))
                    {
                        policy.native.clear_gateway_cooldown(addr);
                    }
                    result
                }
            }
        }
        crate::operations::connect::native::DialTransport::Native { deadline } => {
            let dial = crate::transport::NativeDial {
                addr,
                key: peer.pub_key.clone(),
                is_gateway: matches!(origin, crate::transport::NatAttemptOrigin::Gateway),
                // What is left of the dial's deadline now, as the setup starts.
                within: deadline.saturating_duration_since(tokio::time::Instant::now()),
                join: false,
            };
            // Not a transport failure for the address: the connect op falls
            // back to a UDP dial at its fallback time, which decides that.
            outbound.connect_native(dial).await.map_err(|outcome| {
                tracing::debug!(%addr, label = outcome.label(), "native dial gave no connection");
                native_outcome = Some(outcome);
                ConnectionError::FailedConnectOp
            })
        }
    };

    // A native dial ended: the treated arm, and the setup's outcome by the side
    // the origin names. A dial of another origin (a gateway join) is in the
    // total only. Counted here, where the dial's own result is known, not
    // derived from other counters.
    if transport.is_native() {
        use crate::transport::{ConnectArm, NativeConnectSide, NativeSetupOutcome};
        let side = match origin {
            crate::transport::NatAttemptOrigin::ConnectJoiner => Some(NativeConnectSide::Joiner),
            crate::transport::NatAttemptOrigin::ConnectAcceptor => {
                Some(NativeConnectSide::Acceptor)
            }
            crate::transport::NatAttemptOrigin::Gateway
            | crate::transport::NatAttemptOrigin::RingPeerNoTransport => None,
        };
        let outcome = if result.is_ok() {
            Some(NativeSetupOutcome::Established)
        } else {
            native_outcome
        };
        if let Some(side) = side {
            let metrics = &crate::transport::TRANSPORT_METRICS;
            metrics.record_connect_arm(ConnectArm::Treated, side, result.is_ok());
            if let Some(outcome) = outcome {
                metrics.record_connect_native_setup_by_side(side, outcome);
            }
        }
    }

    // Only mark peer as ready after a successful connection
    if result.is_ok() {
        if let Some(flag) = peer_ready {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    match result {
        Ok(connection) => Event::OutboundEstablished {
            transaction,
            peer,
            connection,
            transient,
            transport,
            origin,
        },
        Err(error) => Event::OutboundFailed {
            transaction,
            peer,
            error,
            transient,
            transport,
            native_outcome,
            origin,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::connect::ConnectMsg;
    use crate::transport::{TransportError, TransportKeypair};
    use std::net::{IpAddr, Ipv4Addr};

    fn matcher() -> InboundMatcher {
        InboundMatcher::new(Arc::new(crate::util::time_source::InstantTimeSrc::new()))
    }

    fn make_peer(port: u16) -> PeerKeyLocation {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        let keypair = TransportKeypair::new();
        PeerKeyLocation::new(keypair.public().clone(), addr)
    }

    /// A connection that does nothing; only its identity as a
    /// `Box<dyn PeerConnectionApi>` matters to these tests.
    struct NullConnection(SocketAddr);

    impl PeerConnectionApi for NullConnection {
        fn set_peer_identity(&mut self, _key: crate::transport::TransportPublicKey) {}

        fn remote_addr(&self) -> SocketAddr {
            self.0
        }

        fn remote_version(&self) -> Option<(u8, u8, u16)> {
            None
        }

        fn send_bytes(
            &mut self,
            _data: Vec<u8>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
        {
            Box::pin(async { Ok(()) })
        }

        fn recv(
            &mut self,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>>
        {
            Box::pin(std::future::pending())
        }

        fn set_inbound_stream_registry(
            &mut self,
            _registry: Arc<dyn crate::transport::InboundStreamRegistry>,
        ) {
        }

        fn send_stream_data(
            &mut self,
            _stream_id: crate::transport::StreamId,
            _data: bytes::Bytes,
            _metadata: Option<bytes::Bytes>,
            _completion_tx: Option<
                tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>,
            >,
            _progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
        {
            unreachable!("not used by these tests")
        }

        fn pipe_stream_data(
            &mut self,
            _outbound_stream_id: crate::transport::StreamId,
            _inbound_handle: crate::transport::IncomingStream,
            _metadata: Option<bytes::Bytes>,
            _progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
        {
            unreachable!("not used by these tests")
        }
    }

    /// A gateway's native joiner (#5940, phase B), as its transport hands
    /// it over: a [`NullConnection`] with a proven key.
    struct JoinConnection(NullConnection, crate::transport::TransportPublicKey);

    impl PeerConnectionApi for JoinConnection {
        fn native_joiner_key(&self) -> Option<crate::transport::TransportPublicKey> {
            Some(self.1.clone())
        }

        fn set_peer_identity(&mut self, key: crate::transport::TransportPublicKey) {
            self.0.set_peer_identity(key)
        }

        fn remote_addr(&self) -> SocketAddr {
            self.0.remote_addr()
        }

        fn remote_version(&self) -> Option<(u8, u8, u16)> {
            self.0.remote_version()
        }

        fn send_bytes(
            &mut self,
            data: Vec<u8>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
        {
            self.0.send_bytes(data)
        }

        fn recv(
            &mut self,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>>
        {
            self.0.recv()
        }

        fn set_inbound_stream_registry(
            &mut self,
            registry: Arc<dyn crate::transport::InboundStreamRegistry>,
        ) {
            self.0.set_inbound_stream_registry(registry)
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
        ) -> Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
        {
            self.0
                .send_stream_data(stream_id, data, metadata, completion_tx, progress)
        }

        fn pipe_stream_data(
            &mut self,
            outbound_stream_id: crate::transport::StreamId,
            inbound_handle: crate::transport::IncomingStream,
            metadata: Option<bytes::Bytes>,
            progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
        {
            self.0
                .pipe_stream_data(outbound_stream_id, inbound_handle, metadata, progress)
        }
    }

    /// A native join is reported as unexpected and leaves the expectation
    /// for its address in place, for the UDP connection the expectation
    /// names.
    #[tokio::test(start_paused = true)]
    async fn a_native_join_leaves_an_expectation_for_its_address() {
        let (conn_tx, conn_rx) = mpsc::channel(4);
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = mpsc::channel(4);
        let _driver = GlobalExecutor::spawn(run_driver(
            Box::new(ChannelAcceptor(conn_rx)),
            Arc::new(ScriptedConnector {
                enqueue: Duration::ZERO,
                handshake: Handshake::Hangs,
                origins: Default::default(),
                native_dials: Default::default(),
            }),
            cmd_rx,
            event_tx,
            None,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            None,
        ));
        let addr: SocketAddr = "127.0.0.1:4310".parse().unwrap();
        let expected = TransportKeypair::new().public().clone();
        cmd_tx
            .send(Command::ExpectInbound {
                addr,
                peer_key: Some(expected.clone()),
                transaction: None,
                transient: false,
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        let joiner = TransportKeypair::new().public().clone();
        conn_tx
            .send(Box::new(JoinConnection(NullConnection(addr), joiner)))
            .await
            .ok()
            .unwrap();
        let Some(Event::InboundConnection { matched, .. }) = event_rx.recv().await else {
            panic!("expected an InboundConnection");
        };
        assert_eq!(matched, InboundMatch::Unexpected, "the native join");
        conn_tx
            .send(Box::new(NullConnection(addr)))
            .await
            .ok()
            .unwrap();
        let Some(Event::InboundConnection { matched, .. }) = event_rx.recv().await else {
            panic!("expected an InboundConnection");
        };
        assert_eq!(
            matched,
            InboundMatch::Expected(Some(expected)),
            "the expectation is still there"
        );
    }

    /// An `InboundAcceptor` that yields whatever the test sends it, and
    /// `None` once the test drops the sender.
    struct ChannelAcceptor(mpsc::Receiver<Box<dyn PeerConnectionApi>>);

    impl InboundAcceptor for ChannelAcceptor {
        fn next_connection(&mut self) -> crate::transport::NextConnection<'_> {
            Box::pin(self.0.recv())
        }
    }

    /// A `Connect` command reaches the connector with its origin.
    #[tokio::test(start_paused = true)]
    async fn run_driver_passes_the_connect_commands_origin_to_the_connector() {
        let (_conn_tx, conn_rx) = mpsc::channel(4);
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = mpsc::channel(4);
        let connector = Arc::new(ScriptedConnector {
            enqueue: Duration::ZERO,
            handshake: Handshake::Succeeds,
            origins: Default::default(),
            native_dials: Default::default(),
        });
        let driver = GlobalExecutor::spawn(run_driver(
            Box::new(ChannelAcceptor(conn_rx)),
            connector.clone(),
            cmd_rx,
            event_tx,
            None,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            None,
        ));
        cmd_tx
            .send(Command::Connect {
                peer: make_peer(4310),
                transaction: Transaction::new::<ConnectMsg>(),
                transient: false,
                origin: crate::transport::NatAttemptOrigin::Gateway,
                transport: crate::operations::connect::native::DialTransport::Udp,
                gateway_join: false,
            })
            .await
            .unwrap();
        let Some(Event::OutboundEstablished { .. }) = event_rx.recv().await else {
            panic!("expected OutboundEstablished");
        };
        assert_eq!(
            *connector.origins.lock(),
            vec![crate::transport::NatAttemptOrigin::Gateway]
        );
        driver.abort();
    }

    /// The accept loop, driven through `Box<dyn InboundAcceptor>`: an
    /// expected connection is reported as matched, with the key, transaction
    /// and transient flag its registration carried; an unexpected one with
    /// none of them; each accept marks
    /// the peer ready; and the driver stops when the acceptor yields `None`.
    #[tokio::test(start_paused = true)]
    async fn run_driver_reports_accepted_connections_and_stops_with_the_acceptor() {
        let (conn_tx, conn_rx) = mpsc::channel(4);
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = mpsc::channel(4);
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let driver = GlobalExecutor::spawn(run_driver(
            Box::new(ChannelAcceptor(conn_rx)),
            Arc::new(ScriptedConnector {
                enqueue: Duration::ZERO,
                handshake: Handshake::Hangs,
                origins: Default::default(),
                native_dials: Default::default(),
            }),
            cmd_rx,
            event_tx,
            Some(ready.clone()),
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            None,
        ));

        let expected_addr: SocketAddr = "127.0.0.1:4300".parse().unwrap();
        let expected_key = TransportKeypair::new().public().clone();
        let tx = Transaction::new::<ConnectMsg>();
        cmd_tx
            .send(Command::ExpectInbound {
                addr: expected_addr,
                peer_key: Some(expected_key.clone()),
                transaction: Some(tx),
                transient: true,
            })
            .await
            .unwrap();
        // Let the driver register the expectation before anything arrives.
        tokio::time::sleep(Duration::from_millis(1)).await;

        conn_tx
            .send(Box::new(NullConnection(expected_addr)))
            .await
            .ok()
            .unwrap();
        let Some(Event::InboundConnection {
            transaction,
            matched,
            connection,
            transient,
        }) = event_rx.recv().await
        else {
            panic!("expected an InboundConnection");
        };
        assert_eq!(matched, InboundMatch::Expected(Some(expected_key)));
        assert_eq!(transaction, Some(tx));
        assert!(transient);
        assert_eq!(connection.remote_addr(), expected_addr);
        assert!(ready.load(std::sync::atomic::Ordering::SeqCst));

        let stranger: SocketAddr = "192.0.2.9:4301".parse().unwrap();
        conn_tx
            .send(Box::new(NullConnection(stranger)))
            .await
            .ok()
            .unwrap();
        let Some(Event::InboundConnection {
            transaction,
            matched,
            connection,
            transient,
        }) = event_rx.recv().await
        else {
            panic!("expected an InboundConnection");
        };
        assert_eq!(matched, InboundMatch::Unexpected);
        assert_eq!(transaction, None);
        assert!(!transient);
        assert_eq!(connection.remote_addr(), stranger);
        ready.store(false, std::sync::atomic::Ordering::SeqCst);
        // Read only after the event, which the driver sends after setting it.
        conn_tx
            .send(Box::new(NullConnection(stranger)))
            .await
            .ok()
            .unwrap();
        assert!(event_rx.recv().await.is_some());
        assert!(
            ready.load(std::sync::atomic::Ordering::SeqCst),
            "every accept marks the peer ready, not only the first"
        );

        drop(conn_tx);
        driver.await.expect("the driver ends cleanly");
        assert!(event_rx.recv().await.is_none(), "the driver has stopped");
    }

    /// What a scripted connector's handshake stage does.
    #[derive(Clone, Copy)]
    enum Handshake {
        Succeeds,
        Fails,
        Hangs,
    }

    /// An `OutboundConnector` whose two stages are scripted: the first
    /// takes `enqueue` (virtual time), the second does `handshake`.
    struct ScriptedConnector {
        enqueue: Duration,
        handshake: Handshake,
        /// The origin each `connect` was called with.
        origins: parking_lot::Mutex<Vec<crate::transport::NatAttemptOrigin>>,
        /// Each native dial `connect_native` was called with.
        native_dials: parking_lot::Mutex<Vec<crate::transport::NativeDial>>,
    }

    impl OutboundConnector for ScriptedConnector {
        // Two stages by design: see `OutboundConnector::connect`.
        #[allow(clippy::async_yields_async)]
        fn connect(
            &self,
            _remote_public_key: crate::transport::TransportPublicKey,
            remote_addr: SocketAddr,
            origin: crate::transport::NatAttemptOrigin,
        ) -> Pin<
            Box<dyn std::future::Future<Output = crate::transport::PendingConnection> + Send + '_>,
        > {
            self.origins.lock().push(origin);
            let (enqueue, handshake) = (self.enqueue, self.handshake);
            Box::pin(async move {
                tokio::time::sleep(enqueue).await;
                let pending: crate::transport::PendingConnection = match handshake {
                    Handshake::Succeeds => Box::pin(async move {
                        Ok(Box::new(NullConnection(remote_addr)) as Box<dyn PeerConnectionApi>)
                    }),
                    Handshake::Fails => Box::pin(async {
                        Err(TransportError::ConnectionEstablishmentFailure {
                            cause: "refused".into(),
                        })
                    }),
                    Handshake::Hangs => Box::pin(std::future::pending()),
                };
                pending
            })
        }

        fn connect_native(
            &self,
            dial: crate::transport::NativeDial,
        ) -> crate::transport::NativeConnectFuture<'_> {
            self.native_dials.lock().push(dial);
            Box::pin(async { Err(crate::transport::NativeSetupOutcome::Unavailable) })
        }
    }

    struct ConnectRun {
        event: Event,
        peer: PeerKeyLocation,
        transaction: Transaction,
        ready: bool,
        elapsed: Duration,
        /// The origins the connector was called with.
        origins: Vec<crate::transport::NatAttemptOrigin>,
    }

    /// The origin `run_connect` dials with; any variant would do, as long as
    /// the connector sees exactly it.
    const RUN_ORIGIN: crate::transport::NatAttemptOrigin =
        crate::transport::NatAttemptOrigin::RingPeerNoTransport;

    /// Run `connect_outbound` against a scripted connector.
    async fn run_connect(enqueue: Duration, handshake: Handshake) -> ConnectRun {
        let connector = ScriptedConnector {
            enqueue,
            handshake,
            origins: Default::default(),
            native_dials: Default::default(),
        };
        let ready = std::sync::atomic::AtomicBool::new(false);
        let peer = make_peer(4200);
        let transaction = Transaction::new::<ConnectMsg>();
        let start = tokio::time::Instant::now();
        let event = connect_outbound(
            &connector,
            super::OutboundDial {
                peer: peer.clone(),
                transaction,
                transient: true,
                origin: RUN_ORIGIN,
                transport: crate::operations::connect::native::DialTransport::Udp,
                join: false,
            },
            Some(&ready),
            None,
        )
        .await;
        ConnectRun {
            event,
            peer,
            transaction,
            ready: ready.load(std::sync::atomic::Ordering::SeqCst),
            elapsed: start.elapsed(),
            origins: connector.origins.into_inner(),
        }
    }

    /// A connector whose native setup gives a connection or `TimedOut`.
    struct NativeOnly {
        succeeds: bool,
    }

    impl OutboundConnector for NativeOnly {
        // Two stages by design: see `OutboundConnector::connect`.
        #[allow(clippy::async_yields_async)]
        fn connect(
            &self,
            _remote_public_key: crate::transport::TransportPublicKey,
            _remote_addr: SocketAddr,
            _origin: crate::transport::NatAttemptOrigin,
        ) -> Pin<
            Box<dyn std::future::Future<Output = crate::transport::PendingConnection> + Send + '_>,
        > {
            Box::pin(async {
                let pending: crate::transport::PendingConnection = Box::pin(std::future::pending());
                pending
            })
        }

        fn connect_native(
            &self,
            dial: crate::transport::NativeDial,
        ) -> crate::transport::NativeConnectFuture<'_> {
            let succeeds = self.succeeds;
            Box::pin(async move {
                if succeeds {
                    Ok(Box::new(NullConnection(dial.addr)) as Box<dyn PeerConnectionApi>)
                } else {
                    Err(crate::transport::NativeSetupOutcome::TimedOut)
                }
            })
        }
    }

    /// A native dial of a CONNECT counts as the treated arm and under its
    /// setup outcome, by the side its origin names; a native dial of another
    /// origin (a gateway join) counts for neither; a UDP dial for neither.
    #[tokio::test(start_paused = true)]
    async fn a_native_dial_counts_as_treated_by_the_side_of_its_origin() {
        use crate::transport::NatAttemptOrigin as Origin;
        use crate::transport::NativeSetupOutcome as Outcome;
        use crate::transport::metrics::{
            CONNECT_ARM_ON_THIS_THREAD, CONNECT_SETUP_BY_SIDE_ON_THIS_THREAD, ConnectArmCounter,
        };
        let cases = [
            (
                Origin::ConnectJoiner,
                true,
                vec![
                    ConnectArmCounter::TreatedAttemptsJoiner,
                    ConnectArmCounter::TreatedEstablishedJoiner,
                ],
                Some((0, Outcome::Established)),
            ),
            (
                Origin::ConnectJoiner,
                false,
                vec![ConnectArmCounter::TreatedAttemptsJoiner],
                Some((0, Outcome::TimedOut)),
            ),
            (
                Origin::ConnectAcceptor,
                true,
                vec![
                    ConnectArmCounter::TreatedAttemptsAcceptor,
                    ConnectArmCounter::TreatedEstablishedAcceptor,
                ],
                Some((1, Outcome::Established)),
            ),
            (
                Origin::ConnectAcceptor,
                false,
                vec![ConnectArmCounter::TreatedAttemptsAcceptor],
                Some((1, Outcome::TimedOut)),
            ),
            (Origin::Gateway, true, vec![], None),
            (Origin::Gateway, false, vec![], None),
        ];
        for (origin, succeeds, arm_moves, setup_moves) in cases {
            let arm_before = CONNECT_ARM_ON_THIS_THREAD.with(|c| c.get());
            let setup_before = CONNECT_SETUP_BY_SIDE_ON_THIS_THREAD.with(|c| c.get());
            let _ = connect_outbound(
                &NativeOnly { succeeds },
                super::OutboundDial {
                    peer: make_peer(4210),
                    transaction: Transaction::new::<ConnectMsg>(),
                    transient: false,
                    origin,
                    transport: crate::operations::connect::native::DialTransport::Native {
                        deadline: tokio::time::Instant::now() + Duration::from_secs(5),
                    },
                    join: false,
                },
                None,
                None,
            )
            .await;
            let mut want_arm = arm_before;
            for counter in &arm_moves {
                want_arm[*counter as usize] += 1;
            }
            assert_eq!(
                CONNECT_ARM_ON_THIS_THREAD.with(|c| c.get()),
                want_arm,
                "{origin:?} succeeds {succeeds}: arm"
            );
            let mut want_setup = setup_before;
            if let Some((side, outcome)) = setup_moves {
                want_setup[side][outcome as usize] += 1;
            }
            assert_eq!(
                CONNECT_SETUP_BY_SIDE_ON_THIS_THREAD.with(|c| c.get()),
                want_setup,
                "{origin:?} succeeds {succeeds}: setup by side"
            );
        }
        // A UDP dial counts for neither.
        let arm_before = CONNECT_ARM_ON_THIS_THREAD.with(|c| c.get());
        let _ = run_connect(Duration::ZERO, Handshake::Succeeds).await;
        assert_eq!(CONNECT_ARM_ON_THIS_THREAD.with(|c| c.get()), arm_before);
    }

    /// A native dial hands the setup what is left of its deadline when the
    /// setup starts (10.2 items 11 and 12): the time the dial took to get
    /// here comes out of the window.
    #[tokio::test(start_paused = true)]
    async fn a_native_dial_hands_the_setup_what_is_left_of_its_deadline() {
        let connector = ScriptedConnector {
            enqueue: Duration::ZERO,
            handshake: Handshake::Succeeds,
            origins: Default::default(),
            native_dials: Default::default(),
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
        // The dial waited 2 s on its way to the transport.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let peer = make_peer(4201);
        let event = connect_outbound(
            &connector,
            super::OutboundDial {
                peer: peer.clone(),
                transaction: Transaction::new::<ConnectMsg>(),
                transient: false,
                origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
                transport: crate::operations::connect::native::DialTransport::Native { deadline },
                join: false,
            },
            None,
            None,
        )
        .await;
        assert!(matches!(event, Event::OutboundFailed { .. }));
        let dials = connector.native_dials.lock();
        assert_eq!(dials.len(), 1, "one native dial");
        assert_eq!(dials[0].within, Duration::from_secs(5));
        assert_eq!(Some(dials[0].addr), peer.socket_addr());
    }

    /// A completed handshake becomes `OutboundEstablished` carrying the peer,
    /// transaction and transient flag, and marks the peer ready.
    #[tokio::test(start_paused = true)]
    async fn outbound_connect_success_is_established_and_marks_ready() {
        let run = run_connect(Duration::ZERO, Handshake::Succeeds).await;
        let Event::OutboundEstablished {
            transaction,
            peer,
            connection,
            transient,
            transport: _,
            origin,
        } = run.event
        else {
            panic!("expected OutboundEstablished, got {:?}", run.event);
        };
        assert_eq!(peer, run.peer);
        assert_eq!(transaction, run.transaction);
        assert_eq!(connection.remote_addr(), run.peer.socket_addr().unwrap());
        assert!(transient);
        assert!(run.ready, "a successful connect marks the peer ready");
        assert_eq!(origin, RUN_ORIGIN, "the event carries the dial's origin");
        assert_eq!(
            run.origins,
            vec![RUN_ORIGIN],
            "the connector gets the dial's origin, once"
        );
    }

    /// A failed handshake becomes `OutboundFailed` with the transport error
    /// converted as before, and does not mark the peer ready.
    #[tokio::test(start_paused = true)]
    async fn outbound_connect_failure_is_failed_and_leaves_ready_unset() {
        let run = run_connect(Duration::ZERO, Handshake::Fails).await;
        let Event::OutboundFailed {
            transaction,
            peer,
            error,
            transient,
            transport: _,
            native_outcome: _,
            origin: _,
        } = run.event
        else {
            panic!("expected OutboundFailed, got {:?}", run.event);
        };
        assert_eq!(peer, run.peer);
        assert_eq!(transaction, run.transaction);
        assert!(transient);
        let expected = ConnectionError::from(TransportError::ConnectionEstablishmentFailure {
            cause: "refused".into(),
        });
        assert!(
            matches!(error, ConnectionError::TransportError(_)),
            "{error:?}"
        );
        assert_eq!(error.to_string(), expected.to_string());
        assert!(!run.ready);
    }

    /// A handshake that never finishes fails as `Timeout` after exactly the
    /// connect timeout.
    #[tokio::test(start_paused = true)]
    async fn outbound_connect_that_hangs_times_out_after_ten_seconds() {
        let run = run_connect(Duration::ZERO, Handshake::Hangs).await;
        let Event::OutboundFailed { error, .. } = run.event else {
            panic!("expected OutboundFailed, got {:?}", run.event);
        };
        assert!(matches!(error, ConnectionError::Timeout), "{error:?}");
        assert_eq!(run.elapsed, Duration::from_secs(10));
        assert!(!run.ready);
    }

    /// Both stages of an outbound connect (enqueueing on the transport and
    /// completing the handshake) are covered by `OUTBOUND_CONNECT_TIMEOUT`:
    /// an attempt stalled in the enqueue stage fails as `Timeout` at 10 s
    /// rather than waiting forever (#5947).
    #[tokio::test(start_paused = true)]
    async fn outbound_connect_enqueue_stage_is_bounded_by_the_timeout() {
        let run = run_connect(Duration::from_secs(15), Handshake::Succeeds).await;
        let Event::OutboundFailed { error, .. } = run.event else {
            panic!("expected OutboundFailed, got {:?}", run.event);
        };
        assert!(matches!(error, ConnectionError::Timeout), "{error:?}");
        assert_eq!(run.elapsed, OUTBOUND_CONNECT_TIMEOUT);
        assert!(!run.ready);
    }

    /// Enqueue time and handshake time share a single `OUTBOUND_CONNECT_TIMEOUT`
    /// budget (not two separate 10 s windows).
    #[tokio::test(start_paused = true)]
    async fn outbound_connect_shares_one_timeout_across_enqueue_and_handshake() {
        let timed_out = run_connect(Duration::from_secs(4), Handshake::Hangs).await;
        let Event::OutboundFailed { error, .. } = timed_out.event else {
            panic!("expected OutboundFailed, got {:?}", timed_out.event);
        };
        assert!(matches!(error, ConnectionError::Timeout), "{error:?}");
        assert_eq!(timed_out.elapsed, OUTBOUND_CONNECT_TIMEOUT);
        assert!(!timed_out.ready);

        // When enqueue finishes inside the budget and the handshake completes
        // immediately after, the connect still succeeds.
        let succeeded = run_connect(Duration::from_secs(4), Handshake::Succeeds).await;
        assert!(
            matches!(succeeded.event, Event::OutboundEstablished { .. }),
            "{:?}",
            succeeded.event
        );
        assert_eq!(succeeded.elapsed, Duration::from_secs(4));
        assert!(succeeded.ready);
    }

    /// A `Command::Connect` driven through `run_driver` emits `OutboundFailed`
    /// even when the connector's enqueue stage never resolves, so the event
    /// loop's pending-connect bookkeeping is always released (#5947).
    #[tokio::test(start_paused = true)]
    async fn driver_emits_outbound_failed_when_enqueue_stage_hangs() {
        let (_conn_tx, conn_rx) = mpsc::channel(4);
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = mpsc::channel(4);
        let driver = GlobalExecutor::spawn(run_driver(
            Box::new(ChannelAcceptor(conn_rx)),
            Arc::new(ScriptedConnector {
                enqueue: Duration::from_secs(3600),
                handshake: Handshake::Succeeds,
                origins: Default::default(),
                native_dials: Default::default(),
            }),
            cmd_rx,
            event_tx,
            None,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            None,
        ));

        let peer = make_peer(4202);
        let transaction = Transaction::new::<ConnectMsg>();
        let start = tokio::time::Instant::now();
        cmd_tx
            .send(Command::Connect {
                peer: peer.clone(),
                transaction,
                transient: false,
                origin: RUN_ORIGIN,
                transport: crate::operations::connect::native::DialTransport::Udp,
                gateway_join: false,
            })
            .await
            .unwrap();

        let event = tokio::time::timeout(Duration::from_secs(30), event_rx.recv())
            .await
            .expect("driver must emit OutboundFailed instead of hanging")
            .expect("driver event channel open");
        let elapsed = start.elapsed();
        let Event::OutboundFailed {
            transaction: got_tx,
            peer: got_peer,
            error,
            ..
        } = event
        else {
            panic!("expected OutboundFailed, got {event:?}");
        };
        assert_eq!(got_tx, transaction);
        assert_eq!(got_peer, peer);
        assert!(matches!(error, ConnectionError::Timeout), "{error:?}");
        assert_eq!(elapsed, OUTBOUND_CONNECT_TIMEOUT);

        drop(cmd_tx);
        driver.await.unwrap();
    }

    /// End-to-end seam test: `run_driver` backed by a real
    /// `OutboundConnectionHandler` whose `send_queue` is full emits
    /// `Event::OutboundFailed { error: ConnectionError::ConnectQueueFull(addr) }`
    /// at the transport's 2 s enqueue bound instead of hanging (#5947).
    #[tokio::test(start_paused = true)]
    async fn driver_with_real_full_transport_queue_emits_connect_queue_full() {
        let (handler, _keep_receiver_alive) = crate::transport::OutboundConnectionHandler::<
            tokio::net::UdpSocket,
        >::with_full_queue_for_test();
        let (_conn_tx, conn_rx) = mpsc::channel(4);
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = mpsc::channel(4);
        let driver = GlobalExecutor::spawn(run_driver(
            Box::new(ChannelAcceptor(conn_rx)),
            Arc::new(handler),
            cmd_rx,
            event_tx,
            None,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            None,
        ));

        let peer = make_peer(4203);
        let addr = peer.socket_addr().unwrap();
        let transaction = Transaction::new::<ConnectMsg>();
        let start = tokio::time::Instant::now();
        cmd_tx
            .send(Command::Connect {
                peer: peer.clone(),
                transaction,
                transient: false,
                origin: RUN_ORIGIN,
                transport: crate::operations::connect::native::DialTransport::Udp,
                gateway_join: false,
            })
            .await
            .unwrap();

        let event = tokio::time::timeout(Duration::from_secs(10), event_rx.recv())
            .await
            .expect("driver must emit OutboundFailed instead of hanging")
            .expect("driver event channel open");
        let elapsed = start.elapsed();
        let Event::OutboundFailed {
            transaction: got_tx,
            peer: got_peer,
            error,
            ..
        } = event
        else {
            panic!("expected OutboundFailed, got {event:?}");
        };
        assert_eq!(got_tx, transaction);
        assert_eq!(got_peer, peer);
        assert!(
            matches!(error, ConnectionError::ConnectQueueFull(got) if got == addr),
            "expected ConnectQueueFull({addr}), got {error:?}"
        );
        assert_eq!(
            elapsed,
            crate::transport::connection_handler::CONNECT_ENQUEUE_TIMEOUT
        );

        drop(cmd_tx);
        driver.await.unwrap();
    }

    #[test]
    fn tracker_returns_registered_entry_exactly_once() {
        let mut tracker = matcher();
        let addr = make_peer(4100).socket_addr().unwrap();
        let tx = Transaction::new::<ConnectMsg>();
        tracker.register(addr, None, Some(tx), true);

        let entry = tracker
            .consume(addr)
            .expect("expected registered inbound entry");
        assert_eq!(entry.transaction, Some(tx));
        assert!(entry.transient);
        assert!(tracker.consume(addr).is_none());
    }

    fn key() -> TransportPublicKey {
        TransportKeypair::new().public().clone()
    }

    /// Inside the window a match carries the registration's key; at the
    /// window's end it still does.
    #[test]
    fn a_match_inside_the_window_carries_the_key() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let mut tracker = InboundMatcher::new(Arc::new(clock.clone()));
        let addr = make_peer(4110).socket_addr().unwrap();
        let peer_key = key();
        tracker.register(addr, Some(peer_key.clone()), None, false);
        clock.advance_time(EXPECTED_INBOUND_WINDOW);
        let entry = tracker.consume(addr).expect("registered");
        assert_eq!(entry.peer_key, Some(peer_key));
    }

    /// A match against a registration that has outlived the window is still
    /// a match, but without the key: the address may now be someone else's.
    #[test]
    fn a_match_after_the_window_carries_no_key() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let mut tracker = InboundMatcher::new(Arc::new(clock.clone()));
        let addr = make_peer(4120).socket_addr().unwrap();
        tracker.register(addr, Some(key()), None, false);
        clock.advance_time(EXPECTED_INBOUND_WINDOW + Duration::from_millis(1));
        let entry = tracker.consume(addr).expect("still matched");
        assert_eq!(entry.peer_key, None);
        assert!(tracker.consume(addr).is_none(), "consumed once");
    }

    /// With no further registration or match, the driver's periodic sweep
    /// still removes an expired registration: a connection from its address
    /// afterwards is unexpected rather than matched.
    #[tokio::test(start_paused = true)]
    async fn the_driver_sweeps_expired_registrations_without_traffic() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let (conn_tx, conn_rx) = mpsc::channel(4);
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = mpsc::channel(4);
        let driver = GlobalExecutor::spawn(run_driver(
            Box::new(ChannelAcceptor(conn_rx)),
            Arc::new(ScriptedConnector {
                enqueue: Duration::ZERO,
                handshake: Handshake::Hangs,
                origins: Default::default(),
                native_dials: Default::default(),
            }),
            cmd_rx,
            event_tx,
            None,
            Arc::new(clock.clone()),
            None,
        ));
        let addr: SocketAddr = "127.0.0.1:4140".parse().unwrap();
        cmd_tx
            .send(Command::ExpectInbound {
                addr,
                peer_key: Some(key()),
                transaction: None,
                transient: false,
            })
            .await
            .unwrap();
        let (done, processed) = tokio::sync::oneshot::channel();
        cmd_tx.send(Command::Barrier(done)).await.unwrap();
        processed.await.unwrap();

        // The registration expires; only the timer can sweep it now.
        clock.advance_time(EXPECTED_INBOUND_WINDOW + Duration::from_secs(1));
        tokio::time::sleep(EXPECTED_INBOUND_SWEEP_INTERVAL + Duration::from_secs(1)).await;

        conn_tx
            .send(Box::new(NullConnection(addr)))
            .await
            .ok()
            .unwrap();
        let Some(Event::InboundConnection { matched, .. }) = event_rx.recv().await else {
            panic!("expected an InboundConnection");
        };
        assert_eq!(
            matched,
            InboundMatch::Unexpected,
            "the expired entry was swept"
        );
        driver.abort();
    }

    /// Expired registrations are swept on the next registration and on the
    /// next match, so the map does not keep them.
    #[test]
    fn expired_registrations_are_swept() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let mut tracker = InboundMatcher::new(Arc::new(clock.clone()));
        let (old, recent, other) = (
            make_peer(4130).socket_addr().unwrap(),
            make_peer(4131).socket_addr().unwrap(),
            make_peer(4132).socket_addr().unwrap(),
        );
        tracker.register(old, Some(key()), None, false);
        clock.advance_time(EXPECTED_INBOUND_WINDOW + Duration::from_millis(1));
        tracker.register(recent, Some(key()), None, false);
        assert!(!tracker.contains(old), "swept on registration");
        assert!(tracker.contains(recent));

        clock.advance_time(EXPECTED_INBOUND_WINDOW + Duration::from_millis(1));
        assert!(tracker.consume(other).is_none());
        assert!(!tracker.contains(recent), "swept on a match");
        assert!(tracker.entries.is_empty());
    }

    #[test]
    fn tracker_drop_removes_entry() {
        let mut tracker = matcher();
        let addr = make_peer(4200).socket_addr().unwrap();
        tracker.register(addr, None, None, false);
        assert!(tracker.contains(addr));

        tracker.drop_addr(addr);
        assert!(!tracker.contains(addr));
        assert!(tracker.consume(addr).is_none());
    }

    #[test]
    fn tracker_overwrites_existing_expectation() {
        let mut tracker = matcher();
        let addr = make_peer(4300).socket_addr().unwrap();
        tracker.register(addr, None, None, false);
        let new_tx = Transaction::new::<ConnectMsg>();
        tracker.register(addr, None, Some(new_tx), true);
        let transactions = tracker.transactions_for(addr).expect("entry should exist");
        assert_eq!(transactions, vec![Some(new_tx)]);

        let entry = tracker
            .consume(addr)
            .expect("entry should be present after overwrite");
        assert_eq!(entry.transaction, Some(new_tx));
        assert!(entry.transient);
    }

    #[test]
    fn tracker_keeps_peers_separate_on_same_ip() {
        let mut tracker = matcher();
        let addr_a = make_peer(4400).socket_addr().unwrap();
        let addr_b = make_peer(4401).socket_addr().unwrap();

        tracker.register(addr_a, None, None, false);
        tracker.register(addr_b, None, None, true);

        let first = tracker
            .consume(addr_a)
            .expect("first peer should be matched by exact socket");
        assert!(!first.transient);

        let second = tracker
            .consume(addr_b)
            .expect("second peer should still be tracked independently");
        assert!(second.transient);
    }

    #[test]
    fn command_sender_try_send_returns_false_when_full() {
        // Channel capacity 1 — fill it, then verify try_send returns false
        let (tx, _rx) = mpsc::channel(1);
        let sender = CommandSender(tx);
        let addr = make_peer(4500).socket_addr().unwrap();

        // First send should succeed
        assert!(sender.try_send(Command::DropConnection { addr }));
        // Channel is now full — second send should return false, not block
        assert!(!sender.try_send(Command::DropConnection { addr }));
    }

    #[test]
    fn command_sender_try_send_returns_false_when_closed() {
        let (tx, rx) = mpsc::channel(16);
        let sender = CommandSender(tx);
        let addr = make_peer(4600).socket_addr().unwrap();
        drop(rx); // Close the channel

        assert!(!sender.try_send(Command::DropConnection { addr }));
    }

    /// SITE 8 source-scrape pin (#4145): the run_driver inbound-accept arm must
    /// forward via the BOUNDED `events_tx.send_timeout(` (NOT an unconditional
    /// drop and NOT a blocking `.send().await`), and must distinguish Timeout
    /// (drop as last resort + keep accepting) from Closed (break). run_driver is
    /// not the event-loop task, so a bounded block here cannot reintroduce the
    /// #4145 self-stall; the bound preserves the inbound connection across a
    /// transient backlog instead of dropping it.
    #[test]
    fn run_driver_inbound_accept_is_bounded_send() {
        let full = include_str!("handshake.rs");
        // Scan production only (everything before the `mod tests {` block), so
        // this pin does not match the marker strings in its own assertions.
        let cut = full
            .find("\nmod tests {")
            .expect("handshake.rs must have a `mod tests {` block");
        let src = &full[..cut];

        // Anchor indentation-independently on the bounded send_timeout call in
        // run_driver (there is exactly one in production). Its presence is itself
        // the primary assertion: the forward must NOT be a blocking .send().await
        // (the spawn_outbound blocking send is `events_tx.send(event)`, a
        // different receiver expression) and must NOT be an unconditional
        // try_send-drop.
        let send_at = src.find(".send_timeout(").unwrap_or_else(|| {
            panic!(
                "#4145 SITE 8: run_driver's inbound-accept arm must forward via \
                 events_tx.send_timeout(Event::InboundConnection ...), not a blocking \
                 send or an unconditional try_send-drop."
            )
        });
        // Window from the send_timeout call through its Timeout/Closed match
        // arms (the Closed arm is ~22 lines / ~1.3k chars after the call).
        let end = (send_at + 1600).min(src.len());
        let arm = &src[send_at..end];
        assert!(
            arm.contains("SendTimeoutError::Timeout") && arm.contains("SendTimeoutError::Closed"),
            "#4145 SITE 8: the accept arm must explicitly distinguish Timeout \
             (drop + continue) from Closed (break). Slice:\n{arm}"
        );
        // The unconditional-drop form (try_send) must NOT be how the inbound
        // connection is forwarded anywhere in production — that would needlessly
        // drop a recoverable inbound connection.
        assert!(
            !src.contains("try_send(Event::InboundConnection"),
            "#4145 SITE 8: inbound forward must use the bounded send_timeout, not an \
             unconditional try_send-drop (see review item 3)."
        );
    }

    /// SITE 8 behavioral pin for the bounded send_timeout semantics:
    /// - a channel that drains WITHIN the bound must SUCCEED (connection preserved,
    ///   not dropped);
    /// - a channel that stays full PAST the bound returns Timeout (drop + continue);
    /// - a closed channel returns Closed (break).
    #[tokio::test(start_paused = true)]
    async fn bounded_inbound_send_preserves_then_times_out_then_closes() {
        use std::time::Duration;

        // (1) Drains within the bound -> Ok (preserved, NOT dropped).
        // Channel cap 1, pre-filled. A drainer frees the slot at t=1s, well
        // inside the 5s bound, so the bounded send must succeed.
        let (tx, mut rx) = mpsc::channel::<u32>(1);
        tx.try_send(1).expect("fill the single slot");
        let drainer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(
                rx.recv().await,
                Some(1),
                "drainer frees the pre-filled slot"
            );
            rx // keep rx alive (and now holding `2` after the send below lands)
        });
        let res = tx.send_timeout(2, Duration::from_secs(5)).await;
        assert!(
            res.is_ok(),
            "a channel that drains within the bound must preserve the connection (Ok), got {res:?}"
        );
        let mut rx = drainer.await.unwrap();
        // After (1) the channel holds `2` (the send that just succeeded). Drain
        // it so we start (2) from a known-empty channel.
        assert_eq!(rx.recv().await, Some(2), "drain the value sent in step (1)");

        // (2) Full past the bound -> Timeout (drop + continue).
        // Fill the slot and never drain; the paused clock auto-advances when the
        // runtime is otherwise idle, so the 5s timeout elapses deterministically.
        tx.try_send(3).expect("re-fill the single slot");
        let res = tx.send_timeout(4, Duration::from_secs(5)).await;
        assert!(
            matches!(res, Err(mpsc::error::SendTimeoutError::Timeout(_))),
            "a channel full past the bound must time out (drop as last resort), got {res:?}"
        );

        // (3) Closed -> Closed (break). Drain the `3` from step (2), then drop the
        // receiver so the cause is unambiguously Closed (not Timeout).
        assert_eq!(rx.recv().await, Some(3), "drain the value from step (2)");
        drop(rx);
        let res = tx.send_timeout(5, Duration::from_secs(5)).await;
        assert!(
            matches!(res, Err(mpsc::error::SendTimeoutError::Closed(_))),
            "a closed channel (event loop gone) must report Closed (break), got {res:?}"
        );
    }

    /// A connector for the gateway-join tests: the native setup gives a
    /// connection or fails as scripted, and every call is recorded.
    struct GatewayConnector {
        native_ok: bool,
        native_err: crate::transport::NativeSetupOutcome,
        /// How long the native setup takes before it ends.
        native_takes: Duration,
        /// How long the UDP enqueue stage takes before returning the handshake future.
        udp_enqueue: Duration,
        udp: Handshake,
        native_dials: parking_lot::Mutex<Vec<crate::transport::NativeDial>>,
        udp_origins: parking_lot::Mutex<Vec<crate::transport::NatAttemptOrigin>>,
    }

    impl GatewayConnector {
        fn new(native_ok: bool, udp: Handshake) -> Self {
            Self {
                native_ok,
                native_err: crate::transport::NativeSetupOutcome::TimedOut,
                native_takes: Duration::ZERO,
                udp_enqueue: Duration::ZERO,
                udp,
                native_dials: Default::default(),
                udp_origins: Default::default(),
            }
        }
    }

    impl OutboundConnector for GatewayConnector {
        #[allow(clippy::async_yields_async)]
        fn connect(
            &self,
            _remote_public_key: crate::transport::TransportPublicKey,
            remote_addr: SocketAddr,
            origin: crate::transport::NatAttemptOrigin,
        ) -> Pin<
            Box<dyn std::future::Future<Output = crate::transport::PendingConnection> + Send + '_>,
        > {
            self.udp_origins.lock().push(origin);
            let (udp_enqueue, udp) = (self.udp_enqueue, self.udp);
            Box::pin(async move {
                tokio::time::sleep(udp_enqueue).await;
                let pending: crate::transport::PendingConnection = match udp {
                    Handshake::Succeeds => Box::pin(async move {
                        Ok(Box::new(NullConnection(remote_addr)) as Box<dyn PeerConnectionApi>)
                    }),
                    Handshake::Fails => Box::pin(async {
                        Err(TransportError::ConnectionEstablishmentFailure {
                            cause: "refused".into(),
                        })
                    }),
                    Handshake::Hangs => Box::pin(std::future::pending()),
                };
                pending
            })
        }

        fn connect_native(
            &self,
            dial: crate::transport::NativeDial,
        ) -> crate::transport::NativeConnectFuture<'_> {
            let addr = dial.addr;
            self.native_dials.lock().push(dial);
            let (ok, err, takes) = (self.native_ok, self.native_err, self.native_takes);
            Box::pin(async move {
                tokio::time::sleep(takes).await;
                if ok {
                    Ok(Box::new(NullConnection(addr)) as Box<dyn PeerConnectionApi>)
                } else {
                    Err(err)
                }
            })
        }
    }

    /// A policy for a node that can dial native, at 100%, with `marked`
    /// gateways native in the index. Keep the returned sender alive: the
    /// endpoint reads as down once it is dropped.
    fn gateway_policy(
        marked: &[SocketAddr],
    ) -> (
        GatewayJoinPolicy,
        tokio::sync::watch::Sender<crate::transport::QuicAvailability>,
    ) {
        use crate::transport::{QuicAvailability, QuicAvailabilityWatch};
        let (endpoint, watch) = QuicAvailabilityWatch::for_test(QuicAvailability::Up);
        let native = crate::operations::connect::native::NativeConnectState::new(None)
            .with_gateway_join_override(Some(100));
        native.set_endpoint(watch, true);
        native.set_native_gateways(marked.iter().copied());
        let own = TransportKeypair::new().public().clone();
        (
            GatewayJoinPolicy {
                native: Arc::new(native),
                own,
            },
            endpoint,
        )
    }

    async fn dial_gateway(
        connector: &GatewayConnector,
        peer: &PeerKeyLocation,
        origin: crate::transport::NatAttemptOrigin,
        policy: Option<&GatewayJoinPolicy>,
    ) -> Event {
        dial_gateway_as(connector, peer, origin, policy, true).await
    }

    /// [`dial_gateway`], `join` saying whether it is the joiner's own join dial.
    async fn dial_gateway_as(
        connector: &GatewayConnector,
        peer: &PeerKeyLocation,
        origin: crate::transport::NatAttemptOrigin,
        policy: Option<&GatewayJoinPolicy>,
        join: bool,
    ) -> Event {
        connect_outbound(
            connector,
            super::OutboundDial {
                peer: peer.clone(),
                transaction: Transaction::new::<ConnectMsg>(),
                transient: true,
                origin,
                transport: crate::operations::connect::native::DialTransport::Udp,
                join,
            },
            None,
            policy,
        )
        .await
    }

    fn connected_transport(event: &Event) -> crate::operations::connect::native::DialTransport {
        match event {
            Event::OutboundEstablished { transport, .. } => *transport,
            Event::InboundConnection { .. } | Event::OutboundFailed { .. } => {
                panic!("expected OutboundEstablished")
            }
        }
    }

    /// A join to a marked gateway tries a native join first (the client,
    /// marked as a gateway join) and, when it connects, never dials UDP; the
    /// event names the native transport, so the event loop keeps a native
    /// connection.
    #[tokio::test(start_paused = true)]
    async fn a_marked_gateway_is_joined_natively_first() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4301);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let connector = GatewayConnector::new(true, Handshake::Succeeds);
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(connected_transport(&event).is_native());
        assert!(connector.udp_origins.lock().is_empty(), "no UDP dial");
        let dials = connector.native_dials.lock();
        assert_eq!(dials.len(), 1);
        assert!(dials[0].join && dials[0].is_gateway);
        assert_eq!(&dials[0].key, gateway.pub_key());
        assert_eq!(
            gateway_join_events(&gateway),
            ["Established", "Lt1S"],
            "counted as a native join, with its time"
        );
    }

    /// The gateway-join telemetry recorded for `gateway`, in order.
    fn gateway_join_events(gateway: &PeerKeyLocation) -> Vec<String> {
        crate::transport::TRANSPORT_METRICS.quic_events_of(gateway.socket_addr().unwrap())
    }

    /// A failed native join is followed at once by today's UDP join, with
    /// the gateway origin, and the event names UDP. The gateway then cools
    /// down: the next join goes straight to UDP.
    #[tokio::test(start_paused = true)]
    async fn a_failed_native_join_falls_back_to_udp_then_cools_down() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4302);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let mut connector = GatewayConnector::new(false, Handshake::Succeeds);
        // The native attempt runs its whole window before it gives up.
        connector.native_takes = Duration::from_secs(8);
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(!connected_transport(&event).is_native());
        assert_eq!(*connector.udp_origins.lock(), vec![Gateway]);
        assert_eq!(connector.native_dials.lock().len(), 1);
        // A rescue: the legacy join connected after the native one failed.
        // Its time counts the failed native attempt (8 s), not only the
        // legacy join.
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut", "Lt10S", "FallbackConnected"]
        );

        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(!connected_transport(&event).is_native());
        assert_eq!(connector.native_dials.lock().len(), 1, "cooling down");
        assert_eq!(connector.udp_origins.lock().len(), 2);
        assert_eq!(
            gateway_join_events(&gateway)[4..],
            ["SkippedCooldown"],
            "a skipped join is counted, and only that"
        );
        // A successful UDP dial during cooldown keeps the cooldown intact.
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(!connected_transport(&event).is_native());
        assert_eq!(
            connector.native_dials.lock().len(),
            1,
            "still cooling down after successful UDP dial"
        );
        assert_eq!(connector.udp_origins.lock().len(), 3);
        assert_eq!(
            gateway_join_events(&gateway)[4..],
            ["SkippedCooldown", "SkippedCooldown"]
        );
    }

    /// When the fallback fails too, the dial fails as a UDP dial (no native
    /// outcome), as a plain UDP join would.
    #[tokio::test(start_paused = true)]
    async fn a_failed_fallback_fails_the_dial_as_udp() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4303);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let connector = GatewayConnector::new(false, Handshake::Fails);
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        let Event::OutboundFailed {
            transport,
            native_outcome,
            ..
        } = event
        else {
            panic!("expected OutboundFailed");
        };
        assert!(!transport.is_native());
        assert!(native_outcome.is_none());
        assert_eq!(connector.native_dials.lock().len(), 1);
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut", "FallbackFailed"],
            "no time for a join that gave no connection"
        );
    }

    /// Only a join to a marked gateway tries native: an unmarked gateway, a
    /// dial with another origin, and a driver with no policy all dial UDP
    /// only.
    #[tokio::test(start_paused = true)]
    async fn only_a_join_to_a_marked_gateway_tries_native() {
        use crate::transport::NatAttemptOrigin::{ConnectJoiner, Gateway, RingPeerNoTransport};
        let marked = make_peer(4304);
        let unmarked = make_peer(4305);
        let (policy, _endpoint) = gateway_policy(&[marked.socket_addr().unwrap()]);
        let connector = GatewayConnector::new(true, Handshake::Succeeds);
        for (peer, origin, policy) in [
            (&unmarked, Gateway, Some(&policy)),
            (&marked, ConnectJoiner, Some(&policy)),
            (&marked, RingPeerNoTransport, Some(&policy)),
            (&marked, Gateway, None),
        ] {
            let event = dial_gateway(&connector, peer, origin, policy).await;
            assert!(!connected_transport(&event).is_native(), "{origin:?}");
        }
        assert!(connector.native_dials.lock().is_empty());
        assert_eq!(connector.udp_origins.lock().len(), 4);
        assert!(gateway_join_events(&marked).is_empty());
        assert!(gateway_join_events(&unmarked).is_empty());
    }

    /// Only the joiner's OWN join dial may try native first. Every dial to a
    /// gateway reports the `Gateway` origin (telemetry), including a CONNECT
    /// acceptor's hole-punch dial and the UDP dial beside a native one, so the
    /// origin cannot tell them apart; `join` does.
    #[tokio::test(start_paused = true)]
    async fn a_gateway_dial_that_is_not_the_joiners_own_join_stays_udp() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4306);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let connector = GatewayConnector::new(true, Handshake::Succeeds);
        let event = dial_gateway_as(&connector, &gateway, Gateway, Some(&policy), false).await;
        assert!(!connected_transport(&event).is_native());
        assert!(
            connector.native_dials.lock().is_empty(),
            "no native attempt"
        );
        assert_eq!(*connector.udp_origins.lock(), vec![Gateway]);
        assert!(
            gateway_join_events(&gateway).is_empty(),
            "not counted as a native join, nor as skipped"
        );
        // The same dial as the joiner's own join does go native.
        let event = dial_gateway_as(&connector, &gateway, Gateway, Some(&policy), true).await;
        assert!(connected_transport(&event).is_native());
    }

    /// A native setup that never reports is cut at `GATEWAY_NATIVE_JOIN_CAP`,
    /// counted as timed out, and the UDP join follows at once.
    #[tokio::test(start_paused = true)]
    async fn a_native_join_that_never_reports_is_cut_at_its_cap() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4307);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let mut connector = GatewayConnector::new(true, Handshake::Succeeds);
        connector.native_takes = Duration::from_secs(3600);
        let start = tokio::time::Instant::now();
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert_eq!(start.elapsed(), GATEWAY_NATIVE_JOIN_CAP);
        assert!(!connected_transport(&event).is_native());
        assert_eq!(*connector.udp_origins.lock(), vec![Gateway]);
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut", "Lt10S", "FallbackConnected"]
        );
    }

    /// After a native attempt the UDP fallback shares the join's budget, so
    /// the whole join ends before the event loop's resend waiter gives up.
    #[tokio::test(start_paused = true)]
    async fn a_join_with_a_native_attempt_ends_within_its_budget() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4308);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let mut connector = GatewayConnector::new(false, Handshake::Hangs);
        connector.native_takes = Duration::from_secs(8);
        let start = tokio::time::Instant::now();
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(matches!(
            event,
            Event::OutboundFailed {
                error: ConnectionError::Timeout,
                ..
            }
        ));
        assert_eq!(start.elapsed(), GATEWAY_JOIN_BUDGET);
        assert!(
            start.elapsed() + Duration::from_secs(4) <= Duration::from_secs(RESEND_WAITER_SECS)
        );
        // A join with no native attempt keeps the full UDP timeout.
        let unmarked = make_peer(4309);
        let start = tokio::time::Instant::now();
        let event = dial_gateway(&connector, &unmarked, Gateway, Some(&policy)).await;
        assert!(matches!(event, Event::OutboundFailed { .. }));
        assert_eq!(start.elapsed(), OUTBOUND_CONNECT_TIMEOUT);
    }

    /// Even if the UDP fallback stalls in its enqueue stage after a failed
    /// native gateway join, the whole join still ends within `GATEWAY_JOIN_BUDGET`
    /// and does not cool the gateway down (#5947).
    #[tokio::test(start_paused = true)]
    async fn a_gateway_fallback_stalled_in_enqueue_ends_within_join_budget() {
        use crate::operations::connect::native::GatewayJoinPlan;
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4315);
        let addr = gateway.socket_addr().unwrap();
        let (policy, _endpoint) = gateway_policy(&[addr]);
        let mut connector = GatewayConnector::new(false, Handshake::Succeeds);
        connector.native_takes = Duration::from_secs(8);
        connector.udp_enqueue = Duration::from_secs(3600);
        let start = tokio::time::Instant::now();
        let event = tokio::time::timeout(
            Duration::from_secs(30),
            dial_gateway(&connector, &gateway, Gateway, Some(&policy)),
        )
        .await
        .expect("gateway fallback must not hang on stalled enqueue");
        assert!(matches!(
            event,
            Event::OutboundFailed {
                error: ConnectionError::Timeout,
                ..
            }
        ));
        assert_eq!(start.elapsed(), GATEWAY_JOIN_BUDGET);
        assert_eq!(
            policy.plan(Gateway, addr, gateway.pub_key()),
            GatewayJoinPlan::NativeFirst,
            "stalled fallback must not cool the gateway down"
        );
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut", "FallbackFailed"]
        );
    }

    /// If `GATEWAY_JOIN_BUDGET` is already exhausted when the UDP fallback
    /// starts (`connect_within == Duration::ZERO`), `connect_outbound` must
    /// fail immediately with `Timeout` without calling `outbound.connect`
    /// (avoiding an orphaned `ConnectionStart` on a healthy send queue).
    #[tokio::test(start_paused = true)]
    async fn exhausted_gateway_join_budget_skips_udp_fallback_enqueue() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4316);
        let addr = gateway.socket_addr().unwrap();
        let (policy, _endpoint) = gateway_policy(&[addr]);
        // Advance Tokio time past `GATEWAY_JOIN_BUDGET` inside `connect_native`
        // to simulate a long scheduler pause: `join_gateway_native` times out
        // with `started.elapsed() >= GATEWAY_JOIN_BUDGET`, so `connect_within`
        // saturates to `Duration::ZERO`.
        struct YieldAfterNative {
            udp_calls: std::sync::atomic::AtomicUsize,
        }
        impl OutboundConnector for YieldAfterNative {
            #[allow(clippy::async_yields_async)]
            fn connect(
                &self,
                _remote_public_key: crate::transport::TransportPublicKey,
                _remote_addr: SocketAddr,
                _origin: crate::transport::NatAttemptOrigin,
            ) -> Pin<
                Box<
                    dyn std::future::Future<Output = crate::transport::PendingConnection>
                        + Send
                        + '_,
                >,
            > {
                self.udp_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async {
                    let pending: crate::transport::PendingConnection =
                        Box::pin(std::future::pending());
                    pending
                })
            }

            fn connect_native(
                &self,
                _dial: crate::transport::NativeDial,
            ) -> crate::transport::NativeConnectFuture<'_> {
                Box::pin(async {
                    // Advance past `GATEWAY_JOIN_BUDGET` so `join_gateway_native`'s
                    // outer `GATEWAY_NATIVE_JOIN_CAP` timeout cancels this future
                    // with `started.elapsed() >= GATEWAY_JOIN_BUDGET`, leaving
                    // `connect_within == Duration::ZERO`.
                    tokio::time::advance(GATEWAY_JOIN_BUDGET).await;
                    Err(crate::transport::NativeSetupOutcome::TimedOut)
                })
            }
        }
        let connector = YieldAfterNative {
            udp_calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let event = connect_outbound(
            &connector,
            super::OutboundDial {
                peer: gateway.clone(),
                transaction: Transaction::new::<ConnectMsg>(),
                transient: true,
                origin: Gateway,
                transport: crate::operations::connect::native::DialTransport::Udp,
                join: true,
            },
            None,
            Some(&policy),
        )
        .await;
        assert!(matches!(
            event,
            Event::OutboundFailed {
                error: ConnectionError::Timeout,
                ..
            }
        ));
        assert_eq!(
            connector
                .udp_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "exhausted budget must not call outbound.connect"
        );
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut", "FallbackFailed"]
        );
    }

    /// Local connect-queue contention (`ConnectQueueFull`) during a gateway's
    /// `LegacyCoolingDown` window never reached the wire, so it must NOT clear
    /// the cooldown and send the next join back into a broken native path.
    #[tokio::test(start_paused = true)]
    async fn connect_queue_full_during_gateway_cooldown_preserves_cooldown() {
        use crate::operations::connect::native::GatewayJoinPlan;
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4317);
        let addr = gateway.socket_addr().unwrap();
        let (policy, _endpoint) = gateway_policy(&[addr]);

        // Enter cooldown via a failed native attempt rescued by UDP.
        let rescue = GatewayConnector::new(false, Handshake::Succeeds);
        let event = dial_gateway(&rescue, &gateway, Gateway, Some(&policy)).await;
        assert!(!connected_transport(&event).is_native());
        assert_eq!(
            policy.plan(Gateway, addr, gateway.pub_key()),
            GatewayJoinPlan::LegacyCoolingDown
        );

        // Next join hits a locally full transport send_queue.
        let (full_handler, _keep_rx) = crate::transport::OutboundConnectionHandler::<
            tokio::net::UdpSocket,
        >::with_full_queue_for_test();
        let event = connect_outbound(
            &full_handler,
            super::OutboundDial {
                peer: gateway.clone(),
                transaction: Transaction::new::<ConnectMsg>(),
                transient: true,
                origin: Gateway,
                transport: crate::operations::connect::native::DialTransport::Udp,
                join: true,
            },
            None,
            Some(&policy),
        )
        .await;
        assert!(matches!(
            event,
            Event::OutboundFailed {
                error: ConnectionError::ConnectQueueFull(got),
                ..
            } if got == addr
        ));
        assert_eq!(
            policy.plan(Gateway, addr, gateway.pub_key()),
            GatewayJoinPlan::LegacyCoolingDown,
            "local ConnectQueueFull must not clear gateway cooldown"
        );
    }

    /// The budget's margin is against the resend waiter in `p2p_protoc.rs`;
    /// pin that its timeout is still the number the margin assumes.
    #[test]
    fn the_resend_waiter_still_waits_what_the_join_budget_assumes() {
        const SOURCE: &str = include_str!("p2p_protoc.rs");
        let after = SOURCE
            .find("origin: unconnected_dial_origin(is_configured_gw),")
            .expect("the unconnected dial");
        let waiter = &SOURCE[after..];
        let at = waiter
            .find("timeout(")
            .expect("the resend waiter follows the dial");
        let waiter: String = waiter[at..at + 120].split_whitespace().collect();
        assert!(
            waiter.starts_with(&format!(
                "timeout(Duration::from_secs({RESEND_WAITER_SECS}),"
            )),
            "{waiter}"
        );
    }

    /// The node's production wiring, from the index to the dial: a gateway
    /// the index marks native reaches `InitPeerNode`, then the connection
    /// manager's native state, then the handshake driver's policy, and a join
    /// to it dials native first. Each hop has a mutation that only this test
    /// notices: the mark dropped in `NodeConfig::new`, `native_addr` empty,
    /// the gateways not set in `ConnectionManager::new`, no policy given to
    /// `HandshakeHandler::new`.
    #[tokio::test]
    async fn a_node_built_from_a_marked_gateway_joins_it_natively_first() {
        use crate::config::{Address, GatewayConfig};
        use crate::transport::{QuicAvailability, QuicAvailabilityWatch};
        use futures::StreamExt;
        let gateway = make_peer(4311);
        let addr = gateway.socket_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("gateway.pub");
        std::fs::write(&key_path, hex::encode(gateway.pub_key().as_bytes())).unwrap();
        let mut config = crate::config::ConfigArgs {
            id: Some("handshake-marked-gateway".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        }
        .build()
        .await
        .expect("build Config");
        config.gateways = vec![GatewayConfig {
            address: Address::HostAddress(addr),
            public_key_path: key_path,
            location: None,
            native: true,
        }];
        let mut node_config = crate::node::NodeConfig::new(config)
            .await
            .expect("build NodeConfig");
        assert_eq!(
            node_config.gateways[0].native_addr(),
            Some(addr),
            "the index's mark reaches the node's gateway"
        );
        node_config.native_gateway_join_override = Some(100);
        let connection_manager = ConnectionManager::new(&node_config);
        let (_endpoint, watch) = QuicAvailabilityWatch::for_test(QuicAvailability::Up);
        connection_manager
            .native_connect()
            .set_endpoint(watch, true);

        let connector = Arc::new(GatewayConnector::new(true, Handshake::Succeeds));
        let (_conn_tx, conn_rx) = mpsc::channel(1);
        let (mut handler, commands) = HandshakeHandler::new(
            Box::new(ChannelAcceptor(conn_rx)),
            connector.clone(),
            connection_manager,
            Arc::new(RwLock::new(Router::new(&[]))),
            None,
            false,
            None,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        );
        assert!(commands.try_send(Command::Connect {
            peer: gateway.clone(),
            transaction: Transaction::new::<ConnectMsg>(),
            transient: true,
            origin: crate::transport::NatAttemptOrigin::Gateway,
            transport: crate::operations::connect::native::DialTransport::Udp,
            gateway_join: true,
        }));
        let event = tokio::time::timeout(Duration::from_secs(5), handler.next())
            .await
            .expect("the driver reports the join")
            .expect("an event");
        assert!(
            connected_transport(&event).is_native(),
            "a join to a marked gateway dials native first"
        );
        assert!(connector.udp_origins.lock().is_empty(), "no UDP dial");
    }

    /// With no UDP fallback (phase D), a failed native gateway join fails
    /// directly without dialling UDP or cooling the gateway down: the event
    /// reports `DialTransport::Udp` and `native_outcome: None` (so lifecycle
    /// peer backoff still runs without polluting P2P connect metrics), maps
    /// `TimedOut` to `ConnectionError::Timeout` and other outcomes to
    /// `ConnectionError::FailedConnectOp`, and the next join retries native
    /// immediately.
    #[tokio::test(start_paused = true)]
    async fn with_no_udp_fallback_a_failed_native_gateway_join_does_not_dial_udp_or_cool_down() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "with_no_udp_fallback_a_failed_native_gateway_join_does_not_dial_udp_or_cool_down",
        ) {
            return;
        }
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4312);
        let (policy, _endpoint) = gateway_policy(&[gateway.socket_addr().unwrap()]);
        let mut connector = GatewayConnector::new(false, Handshake::Succeeds);
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        let Event::OutboundFailed {
            error,
            transport,
            native_outcome,
            ..
        } = event
        else {
            panic!("expected OutboundFailed");
        };
        assert!(matches!(error, ConnectionError::Timeout), "{error:?}");
        assert!(!transport.is_native());
        assert!(native_outcome.is_none());
        assert!(
            connector.udp_origins.lock().is_empty(),
            "no legacy UDP dial when UDP fallback is off"
        );
        assert_eq!(connector.native_dials.lock().len(), 1);
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut"],
            "no FallbackConnected/FallbackFailed metric"
        );

        // Non-timeout native failure maps to `FailedConnectOp`, still skips
        // UDP, and retries native immediately with no cooldown.
        connector.native_err = crate::transport::NativeSetupOutcome::HandshakeFailed;
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        let Event::OutboundFailed {
            error,
            transport,
            native_outcome,
            ..
        } = event
        else {
            panic!("expected OutboundFailed");
        };
        assert!(
            matches!(error, ConnectionError::FailedConnectOp),
            "{error:?}"
        );
        assert!(!transport.is_native());
        assert!(native_outcome.is_none());
        assert!(connector.udp_origins.lock().is_empty());
        assert_eq!(
            connector.native_dials.lock().len(),
            2,
            "no cooldown: second join retried native immediately"
        );
        assert_eq!(
            gateway_join_events(&gateway),
            ["Failed", "TimedOut", "Failed", "HandshakeFailed"]
        );
    }

    /// While UDP fallback is enabled, a failed native gateway join whose UDP
    /// fallback ALSO fails (gateway restarting, transient outage, or a phase D
    /// gateway rejecting legacy UDP) must not cool the gateway down: the next
    /// join retries native immediately.
    #[tokio::test(start_paused = true)]
    async fn a_failed_udp_fallback_does_not_cool_the_gateway_down() {
        use crate::operations::connect::native::GatewayJoinPlan;
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4313);
        let addr = gateway.socket_addr().unwrap();
        let (policy, _endpoint) = gateway_policy(&[addr]);
        let connector = GatewayConnector::new(false, Handshake::Fails);

        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(matches!(event, Event::OutboundFailed { .. }));
        assert_eq!(connector.native_dials.lock().len(), 1);
        assert_eq!(*connector.udp_origins.lock(), vec![Gateway]);
        assert_eq!(
            policy.plan(Gateway, addr, gateway.pub_key()),
            GatewayJoinPlan::NativeFirst,
            "failed UDP fallback must not enter cooldown"
        );

        // Next join retries native immediately instead of skipping on cooldown.
        let event = dial_gateway(&connector, &gateway, Gateway, Some(&policy)).await;
        assert!(matches!(event, Event::OutboundFailed { .. }));
        assert_eq!(connector.native_dials.lock().len(), 2);
        assert_eq!(
            gateway_join_events(&gateway),
            [
                "Failed",
                "TimedOut",
                "FallbackFailed",
                "Failed",
                "TimedOut",
                "FallbackFailed"
            ]
        );

        // Even if a concurrent link-close inserted a cooldown while a
        // `NativeFirst` dial was in flight, failing UDP fallback clears it.
        let mut slow = GatewayConnector::new(false, Handshake::Fails);
        slow.native_takes = Duration::from_secs(2);
        let policy_ref = &policy;
        let dial_fut = dial_gateway(&slow, &gateway, Gateway, Some(policy_ref));
        let inject_fut = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            policy_ref.native.gateway_link_closed(addr, true, false);
        };
        let (event, ()) = tokio::join!(dial_fut, inject_fut);
        assert!(matches!(event, Event::OutboundFailed { .. }));
        assert_eq!(
            policy.plan(Gateway, addr, gateway.pub_key()),
            GatewayJoinPlan::NativeFirst,
            "failed UDP fallback clears a concurrently inserted cooldown"
        );
    }

    /// When a gateway is cooling down and a UDP dial during that cooldown
    /// fails (for example, a gateway upgraded to phase D rejecting legacy
    /// UDP), the failure clears the stale cooldown so the very next join
    /// retries QUIC native immediately.
    #[tokio::test(start_paused = true)]
    async fn a_failed_udp_dial_during_cooldown_clears_cooldown_for_the_next_join() {
        use crate::transport::NatAttemptOrigin::Gateway;
        let gateway = make_peer(4314);
        let addr = gateway.socket_addr().unwrap();
        let (policy, _endpoint) = gateway_policy(&[addr]);

        // Enter cooldown via a native failure rescued by UDP.
        let rescue_connector = GatewayConnector::new(false, Handshake::Succeeds);
        let event = dial_gateway(&rescue_connector, &gateway, Gateway, Some(&policy)).await;
        assert!(!connected_transport(&event).is_native());

        // Now legacy UDP fails (e.g. phase D legacy responder), while QUIC
        // native works. The cooling-down dial tries UDP, fails, and clears the
        // cooldown.
        let phase_d_connector = GatewayConnector::new(true, Handshake::Fails);
        let event = dial_gateway(&phase_d_connector, &gateway, Gateway, Some(&policy)).await;
        assert!(matches!(event, Event::OutboundFailed { .. }));
        assert!(
            phase_d_connector.native_dials.lock().is_empty(),
            "cooldown skipped native on this attempt"
        );
        assert_eq!(*phase_d_connector.udp_origins.lock(), vec![Gateway]);

        // The next join retries QUIC native immediately and succeeds.
        let event = dial_gateway(&phase_d_connector, &gateway, Gateway, Some(&policy)).await;
        assert!(
            connected_transport(&event).is_native(),
            "cleared cooldown lets the next join connect natively"
        );
        assert_eq!(phase_d_connector.native_dials.lock().len(), 1);
        assert_eq!(phase_d_connector.udp_origins.lock().len(), 1);
    }
}
