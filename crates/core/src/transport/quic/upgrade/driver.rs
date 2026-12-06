//! Carries out [`UpgradeMachine`]'s actions for every UDP session of a node
//! (#5940, step e5a-5b).
//!
//! # Shape
//!
//! [`QuicUpgrades`] is per node: the endpoint, the policy, the routes from an
//! address to its session, the peer keys of live sessions and the backoff
//! store. [`QuicPathState`] is the session's part, a field of `PeerConnection`.
//! It owns a driver task that runs the session's machine.
//!
//! The driver is a task and not an arm of `PeerConnection::recv`, for two
//! reasons. `recv` is cancelled on every outbound message, and the machine's
//! caller contract needs a whole step (an `Offer` sent, then `OfferSent`
//! reported) to run to its end. And with QUIC off there is then no task, no
//! select arm and no random draw, so `recv` runs exactly as it did before.
//!
//! The only thing `recv` does for an upgrade is hand a received message to the
//! session with `try_send`. Nothing here waits inside `recv`, and the driver
//! holds no reference to `recv`'s liveness state (`last_received_nanos`,
//! `last_inbound_nanos`), so nothing that arrives over QUIC can refresh the UDP
//! session. An active path writes one other stamp, read only by the node's check
//! of whether a key's holder has gone quiet ([`Session::quic_receipt_nanos`]).
//! With QUIC off a received Offer sets a flag, and the reply goes out at
//! the top of `recv`'s loop, where a cancelled send is tried again.
//!
//! # The caller contract of [`UpgradeMachine`]
//!
//! - A step and the sends it asks for run in the driver, one event at a time.
//!   `OfferSent` is stepped right after the send and before the inbox is read
//!   again, so no reply can be stepped first.
//! - `allow_peer` runs before the `Offer`. A `TearDown` removes an `Offer` not
//!   sent yet ([`Session::apply`]); one that comes from another task (a newer
//!   session ending this one) is seen by the check just before the send.
//! - [`Session::end`] steps `SessionEnded` and only then reads `backoff_seed`;
//!   `None` files nothing.
//! - [`Session::promote`] ends any older session of the peer key, which files
//!   its seed, before it steps `Promoted` on this one. [`SeedStore`] compares
//!   session numbers, so an older session's seed never replaces a newer one's.
//!   The lock order is a `by_key` shard, then a session's state; nothing holding
//!   a session's state takes `by_key`.
//! - Every session reads `now` from its connection's `time_source`, the
//!   listener's clock clone. A client and a server machine are one machine, with
//!   the session's lifetime.
//!
//! # Shadow and data
//!
//! A path is built on the peer's UDP budget, with [`QuicPathLimits::SHADOW`] unless
//! this node's data bit is set for the peer (`UpgradeMachine::accepts_data`). With
//! the bit set it accepts data at once, and what arrives goes to the session's data
//! channels ([`data_channels`]), which `PeerConnection::recv` reads. They live as
//! long as the session, so a message already in a channel when its path ends is
//! still delivered. One still waiting for room in a full channel is dropped with
//! the path and counted. [`Action::EnableData`] lets the path send data once both bits are
//! set, and from then on the session's [`QuicPathState::data_route`] gives the
//! connection the path to send its data on ([`super::data_route`]). With no route
//! it sends on UDP, and the path carries control frames only.

mod native;
#[cfg(test)]
pub(in crate::transport) mod tests;

pub(crate) use native::NativeDial;

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::data_route::{DataRoute, RouteNote, UdpShorts};
use super::machine::{
    Action, BackoffSeed, CONTROL_SEND_TIMEOUT, Event, FALLBACK_CHURN_WINDOW, FallbackCause, Inputs,
    Outcome, RECENT_FALLBACKS_MAX, Role, UpgradeMachine,
};
use super::policy::{QuicPathPermits, QuicPolicy};
use crate::config::{GlobalExecutor, GlobalRng};
use crate::simulation::{RealTime, TimeSource, VirtualTime};
use crate::transport::boundary::QuicPathEnd;
use crate::transport::crypto::TransportPublicKey;
use crate::transport::metrics::{QuicCloseCode, QuicFallback, QuicUpgradeOutcome};
use crate::transport::peer_connection::UdpSender;
use crate::transport::peer_connection::inbound_budget::SharedInboundBudget;
use crate::transport::peer_connection::native_connection::NativePeerConnection;
use crate::transport::quic::config::QuicRateLimit;
use crate::transport::quic::control::ControlError;
use crate::transport::quic::identity::PeerKey;
use crate::transport::quic::native::waiters::NativeWaiters;
use crate::transport::quic::path::pacer::{LimitPacer, SendPacer};
use crate::transport::quic::path::{
    BoundedSend, QuicDataInbox, QuicDataSenders, QuicPath, QuicPathLimits, data_channels,
};
use crate::transport::quic::{
    EndpointAttempt, JoinerIncoming, QuicConnection, QuicEndpoint, QuicIncoming, QuicPeerPermit,
};
use crate::transport::symmetric_message::DeclineReason;
use crate::transport::symmetric_message::UpgradeControl;
use crate::transport::{
    QuicErrorKind, QuicRefusal, Socket, TRANSPORT_METRICS, normalize_mapped_addr,
};

/// A native join that completed at a gateway: the connection, the version
/// in the joiner's Hello, and the joiner's charge against the connection
/// cap, held until the node promotes the connection or it closes.
pub(in crate::transport::quic) struct GatewayJoined {
    pub(in crate::transport::quic) connection: QuicConnection,
    pub(in crate::transport::quic) version: (u8, u8, u16),
    pub(in crate::transport::quic) charge: crate::transport::quic::JoinerCharge,
}

/// An admitted native join at a gateway (`quic::admission`): the handshake
/// and the Hello exchange, within [`NATIVE_JOIN_WINDOW`] on `clock`, where
/// the exchange includes the client's acknowledgement of the gateway's Hello
/// (a close stops retransmission, so closing earlier could lose it). A join
/// that gets this far is handed to the node ([`QuicUpgrades::hand_off_join`]);
/// any other end says what to count.
pub(in crate::transport::quic) async fn establish_gateway_join<T: TimeSource>(
    joiner: JoinerIncoming,
    clock: &T,
) -> Result<GatewayJoined, crate::transport::metrics::GatewayAdmission> {
    use crate::transport::metrics::GatewayAdmission;
    use crate::transport::quic::JoinerError;
    // The window counts from the moment the join was queued, so a join that
    // waited for a slot has that much less (and holds its cap charge for the
    // window in all, not the window plus the wait).
    let queued_for = joiner.queued_at().map_or(Duration::ZERO, |at| {
        Duration::from_nanos(clock.now_nanos().saturating_sub(at))
    });
    let start = clock.now().saturating_sub(queued_for);
    let window = NATIVE_JOIN_WINDOW.saturating_sub(queued_for);
    if window.is_zero() {
        return Err(GatewayAdmission::HandshakeFailed);
    }
    let hello_version = joiner.hello_version();
    let Some(established) = clock.timeout(window, joiner.establish()).await else {
        return Err(GatewayAdmission::HandshakeFailed);
    };
    // The joiner's charge against the connection cap travels with the
    // connection: a failed handshake or an elapsed window drops it with the
    // future above, a failed Hello here.
    let (connection, charge) = match established {
        Ok(established) => established,
        Err(JoinerError::Unproven) => return Err(GatewayAdmission::Unproven),
        Err(JoinerError::Handshake(error)) => {
            tracing::debug!(%error, "An admitted native join's handshake failed");
            return Err(GatewayAdmission::HandshakeFailed);
        }
    };
    let own = crate::transport::quic::native::setup::own_hello(
        connection.inner().remote_address(),
        0,
        hello_version,
    );
    let left = NATIVE_JOIN_WINDOW.saturating_sub(clock.now().saturating_sub(start));
    match crate::transport::quic::native::exchange::exchange_confirmed(
        &connection,
        &own,
        false,
        clock,
        left,
    )
    .await
    {
        Ok(peer) => Ok(GatewayJoined {
            connection,
            version: peer.version,
            charge,
        }),
        Err(error) => {
            tracing::debug!(%error, "An admitted native join's Hello exchange failed");
            Err(GatewayAdmission::HelloFailed)
        }
    }
}

/// [`establish_gateway_join`], closing a completed join at once and counting
/// it `joined`: a gateway with no node to hand joins to.
#[cfg(test)]
pub(in crate::transport::quic) async fn join_gateway<T: TimeSource>(
    joiner: JoinerIncoming,
    clock: &T,
) -> crate::transport::metrics::GatewayAdmission {
    match establish_gateway_join(joiner, clock).await {
        Ok(joined) => {
            joined
                .connection
                .close(crate::transport::metrics::QuicCloseCode::NodeDroppedPeer);
            crate::transport::metrics::GatewayAdmission::Joined
        }
        Err(outcome) => outcome,
    }
}

/// Admitted joins waiting for [`run_gateway_joins`] to take them.
const GATEWAY_JOIN_QUEUE: usize = 64;

/// Gateway joins [`run_gateway_joins`] runs at once. At the global admission
/// rate (`admission::GLOBAL_RATE_PER_SEC`, 50 a second plus a burst of 50)
/// and the join window (8 s) at most about 450 run at once, so this binds only
/// if joins outlive their window, which their own timeout prevents.
const GATEWAY_JOINS_MAX: usize = 512;

/// The registered task that runs every admitted gateway join
/// ([`establish_gateway_join`], then [`QuicUpgrades::hand_off_join`]) as a future of its own, at most [`GATEWAY_JOINS_MAX`]
/// at once (the queue backs up past that, and a full queue gives admissions
/// back). A join that panics is counted (`join_panicked`) and logged, and the
/// task goes on. Once the queue's sender is gone (the hub dropped), it
/// finishes the joins it holds and parks, as the attempt router does, so the
/// monitor does not read its end as a failure.
async fn run_gateway_joins(
    mut queue: mpsc::Receiver<JoinerIncoming>,
    clock: PathClock,
    hub: Weak<QuicUpgrades>,
) {
    use crate::transport::metrics::GatewayAdmission;
    use futures::FutureExt;
    use futures::stream::{FuturesUnordered, StreamExt};
    let mut running = FuturesUnordered::new();
    let mut open = true;
    loop {
        // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a
        // simulation does not seed (see `every_quic_select_is_biased`). A finished join first:
        // ready at most once per running join, so it cannot keep the queue from being read, and it
        // frees a slot and records the outcome before the next admission. The queue is read
        // whenever no join has just finished, up to `GATEWAY_JOINS_MAX` at once. Cancellation:
        // `queue.recv` is cancel-safe and `running` is polled in place.
        tokio::select! {
            biased;
            Some(ended) = running.next(), if !running.is_empty() => {
                // Typed here: `running` gets its type from the push in the arm below.
                let ended: Result<GatewayAdmission, Box<dyn std::any::Any + Send>> = ended;
                let outcome = ended.unwrap_or_else(|_| {
                    tracing::error!("A gateway join panicked");
                    GatewayAdmission::JoinPanicked
                });
                TRANSPORT_METRICS.record_gateway_admission(outcome);
            }
            joiner = queue.recv(), if open && running.len() < GATEWAY_JOINS_MAX => match joiner {
                Some(joiner) => {
                    let (clock, hub) = (clock.clone(), hub.clone());
                    running.push(
                        std::panic::AssertUnwindSafe(async move {
                            match establish_gateway_join(joiner, &clock).await {
                                Ok(joined) => match hub.upgrade() {
                                    Some(hub) => hub.hand_off_join(joined),
                                    // The stack is gone (a rebuild replaced
                                    // it, or the node is stopping): the join
                                    // is dropped, which closes it.
                                    None => GatewayAdmission::StackGone,
                                },
                                Err(outcome) => outcome,
                            }
                        })
                        .catch_unwind(),
                    );
                }
                None => open = false,
            },
            else => break,
        }
    }
    tracing::debug!("Gateway join task stopped; parking");
    drop(queue);
    std::future::pending::<()>().await;
}

/// How long an admitted native join has for its handshake and Hello: a
/// native setup's window (`native::setup::NATIVE_WINDOW`).
const NATIVE_JOIN_WINDOW: Duration = crate::transport::quic::native::setup::NATIVE_WINDOW;

/// Pending events of one session. Peer-sent messages are dropped when it is full
/// (`try_send`), and the session's own tasks wait for room.
const SESSION_INBOX_CAPACITY: usize = 32;

/// Peer keys the backoff store remembers. An entry is a key and a [`FiledSeed`],
/// both of fixed size (under 100 B with the LRU's links), so the store is at most
/// a few hundred KiB, whatever peers do. The least recently used entry goes
/// first; losing one costs that peer one early offer, which the peer's own
/// backoff then answers.
const SEED_STORE_ENTRIES: NonZeroUsize = NonZeroUsize::new(4096).expect("not zero");

/// A connection sends at most one `Decline` per this long. A `Decline` needs no
/// operation state and is tracked and retransmitted, so without a bound a peer
/// grows this node's memory and upload with its own, one Offer per packet id.
/// Shorter than the shortest retry after an uncharged decline
/// (`BACKOFF_MIN` less its 20% jitter, 48 s), so an honest offerer is never held
/// back and charged for a decline that names no fault.
const DECLINE_INTERVAL: Duration = Duration::from_secs(45);

/// The bound on `Decline` replies, one per connection, on the connection's clock:
/// a field of `PeerConnection` with QUIC off and of the driver with QUIC on. An
/// offerer whose reply is held back, which only a faster-than-honest one can be,
/// times out as `NoReply`, the same penalty as `Disabled`.
#[derive(Default)]
pub(in crate::transport) struct DeclineGate {
    last_nanos: Option<u64>,
}

impl DeclineGate {
    /// Whether a `Decline` may be sent now. A `false` is counted here.
    pub(in crate::transport) fn admit(&mut self, now_nanos: u64) -> bool {
        let held_back = self.last_nanos.is_some_and(|last| {
            now_nanos.saturating_sub(last) < DECLINE_INTERVAL.as_nanos() as u64
        });
        if held_back {
            TRANSPORT_METRICS.record_upgrade_decline_suppressed();
            return false;
        }
        self.last_nanos = Some(now_nanos);
        true
    }
}

/// The clock of the node's QUIC paths: the one quinn runs on. In production
/// `RealTime`, in a simulation the network's `VirtualTime`.
#[derive(Clone)]
pub(in crate::transport) enum PathClock {
    Real(RealTime),
    Virtual(VirtualTime),
}

impl PathClock {
    /// The wall clock: the system's, or in a simulation the Unix epoch plus the
    /// network's virtual time, so a simulation can place a ramp start on it.
    /// The real arm reads `SystemTime::now()`, not the path's time source,
    /// which is monotonic with no epoch to compare a Unix ramp start against.
    /// A backward step of the system clock lowers the share; that recycles
    /// nothing (a path with data is never rechecked), so a pair carrying data
    /// stays, but a pair whose next session starts during the step may lose
    /// its bit until the clock is back.
    pub(in crate::transport) fn wall_now(&self) -> std::time::SystemTime {
        match self {
            Self::Real(_) => std::time::SystemTime::now(),
            Self::Virtual(time) => std::time::UNIX_EPOCH + Duration::from_nanos(time.now_nanos()),
        }
    }
}

impl TimeSource for PathClock {
    fn now_nanos(&self) -> u64 {
        match self {
            Self::Real(time) => time.now_nanos(),
            Self::Virtual(time) => time.now_nanos(),
        }
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        match self {
            Self::Real(time) => time.sleep(duration),
            Self::Virtual(time) => time.sleep(duration),
        }
    }

    fn sleep_until(&self, deadline_nanos: u64) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        match self {
            Self::Real(time) => time.sleep_until(deadline_nanos),
            Self::Virtual(time) => time.sleep_until(deadline_nanos),
        }
    }

    fn sleep_cancelable(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        match self {
            Self::Real(time) => time.sleep_cancelable(duration),
            Self::Virtual(time) => time.sleep_cancelable(duration),
        }
    }

    fn sleep_until_cancelable(
        &self,
        deadline_nanos: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        match self {
            Self::Real(time) => time.sleep_until_cancelable(deadline_nanos),
            Self::Virtual(time) => time.sleep_until_cancelable(deadline_nanos),
        }
    }

    fn timeout<F, T>(
        &self,
        duration: Duration,
        future: F,
    ) -> Pin<Box<dyn Future<Output = Option<T>> + Send>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        match self {
            Self::Real(time) => time.timeout(duration, future),
            Self::Virtual(time) => time.timeout(duration, future),
        }
    }

    fn connection_idle_timeout(&self) -> Duration {
        match self {
            Self::Real(time) => time.connection_idle_timeout(),
            Self::Virtual(time) => time.connection_idle_timeout(),
        }
    }

    fn supports_keepalive(&self) -> bool {
        match self {
            Self::Real(time) => time.supports_keepalive(),
            Self::Virtual(time) => time.supports_keepalive(),
        }
    }
}

/// A seed and the session that filed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FiledSeed {
    session: u64,
    seed: BackoffSeed,
}

/// The backoff each peer key's last session left, for the session that replaces
/// it. Bounded by [`SEED_STORE_ENTRIES`] with fixed-size values.
struct SeedStore {
    filed: lru::LruCache<TransportPublicKey, FiledSeed>,
}

impl SeedStore {
    fn new(entries: NonZeroUsize) -> Self {
        Self {
            filed: lru::LruCache::sparse(entries),
        }
    }

    /// File `seed` for `key`, unless a later session already filed one: a max
    /// merge would undo the clear a stable path made, so the session number
    /// decides.
    fn file(&mut self, key: &TransportPublicKey, session: u64, seed: BackoffSeed) {
        if self
            .filed
            .peek(key)
            .is_some_and(|filed| filed.session > session)
        {
            return;
        }
        self.filed.put(key.clone(), FiledSeed { session, seed });
    }

    /// What the last session of `key` left, or the default.
    fn seed_for(&mut self, key: &TransportPublicKey) -> BackoffSeed {
        self.filed
            .get(key)
            .map(|filed| filed.seed)
            .unwrap_or_default()
    }
}

/// What a session's driver is told.
enum SessionEvent {
    /// An upgrade message arrived on the UDP session.
    Upgrade(UpgradeControl),
    /// A connection attempt from this session's address.
    Incoming(Box<QuicIncoming>),
    /// The dial or the accepted attempt of `attempt` finished its handshake.
    Connected {
        attempt: u32,
        connection: QuicConnection,
    },
    /// The dial or the accepted attempt of `attempt` failed.
    ConnectFailed { attempt: u32, kind: QuicErrorKind },
    /// A control frame arrived on the path of `attempt`.
    ControlFrame { attempt: u32, payload: Bytes },
    /// A `Ready` or `ReadyAck` send of `attempt` ended.
    ControlSent { attempt: u32, outcome: BoundedSend },
    /// The connection of `attempt` ended.
    PathClosed { attempt: u32, kind: QuicErrorKind },
    /// The machine may have a new deadline.
    Rearm,
}

/// A send the driver makes on the UDP session, after the step that asked for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UdpSend {
    /// Report `OfferSent` once it is sent, if the attempt is still live.
    Offer {
        attempt: u32,
        caps: u32,
    },
    Reply(UpgradeControl),
}

/// An attempt's place in the `quic_paths_*` gauges: counted as offered or
/// dialing from creation, as active once the machine reports the path
/// established, and out again when the attempt is dropped. A guard, so no
/// way of ending an attempt leaves a gauge high.
struct PathGauge {
    remote: SocketAddr,
    /// When the path became active, on the session clock.
    active_since: Option<Duration>,
}

impl PathGauge {
    fn new(remote: SocketAddr) -> Self {
        TRANSPORT_METRICS.quic_path_attempting(remote);
        Self {
            remote,
            active_since: None,
        }
    }

    fn activate(&mut self, now: Duration) {
        if self.active_since.is_none() {
            self.active_since = Some(now);
            TRANSPORT_METRICS.quic_path_activated(self.remote);
        }
    }
}

impl Drop for PathGauge {
    fn drop(&mut self) {
        TRANSPORT_METRICS.quic_path_left(self.active_since.is_some(), self.remote);
    }
}

/// What one attempt holds. Dropping it drops all of it.
struct Attempt {
    id: u32,
    gauge: PathGauge,
    /// The server's `allow_peer` permit.
    allow: Option<QuicPeerPermit>,
    /// A routed connection attempt is finishing its handshake.
    establishing: bool,
    path: Option<Arc<QuicPath>>,
    /// What a connection reads to send data on `path`, once both sides set the
    /// data bit. The route's worker is not in `tasks`: it outlives the attempt
    /// to hand what it holds to UDP.
    route: Option<DataRoute>,
    /// The session's [`Session::routed`], set while `route` is held. Cleared when
    /// the attempt goes, which happens only under the session's lock, as is the
    /// node's `quic_live_data_paths` gauge the route's path raised.
    routed: Option<Arc<AtomicBool>>,
    /// The dial or establish task, the control sends and the path's pump.
    tasks: Vec<JoinHandle<()>>,
}

impl Attempt {
    fn new(id: u32, remote: SocketAddr) -> Self {
        Self {
            id,
            gauge: PathGauge::new(remote),
            allow: None,
            establishing: false,
            path: None,
            route: None,
            routed: None,
            tasks: Vec::new(),
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Some(routed) = &self.routed {
            routed.store(false, Ordering::Release);
        }
        if let Some(route) = &self.route {
            route.path().end_as_data_path();
        }
    }
}

struct SessionState {
    machine: UpgradeMachine,
    attempt: Option<Attempt>,
    /// The key the node promoted the session under.
    peer_key: Option<TransportPublicKey>,
    ended: bool,
    /// When this node sent its Offer or Accept, on the session clock, until
    /// the path is established.
    setup_started: Option<Duration>,
    /// Why this node closed the latest path's connection, if it did: read when
    /// the path's fallback is counted, which may be after the attempt that
    /// held the path is gone.
    close_record: Option<crate::transport::quic::CloseRecord>,
    /// The label each recent fallback was counted under, oldest first, as
    /// the machine keeps their causes (`machine::RECENT_FALLBACKS_MAX`): a
    /// churned fallback is counted at the session's end under the label its
    /// fallback had, not one resolved then against a later path's record.
    fallback_labels: VecDeque<(Duration, FallbackCause, QuicFallback)>,
}

/// One UDP session's upgrade. The driver, the connection and a newer session of
/// the same peer key can each reach it; the state's lock is never held across an
/// await.
struct Session {
    /// Order of creation in this node. See [`SeedStore::file`].
    id: u64,
    remote: SocketAddr,
    remote_version: Option<(u8, u8, u16)>,
    hub: Arc<QuicUpgrades>,
    inbox: mpsc::Sender<SessionEvent>,
    budget: SharedInboundBudget,
    /// Where every path of this session delivers data.
    data: QuicDataSenders,
    /// What a path's short queue falls back on.
    udp: Arc<dyn UdpShorts>,
    /// What paces each path's data sends, when the connection has a bandwidth
    /// limit (`path::pacer`): the connection's token bucket. `None` with no
    /// limit.
    pacer: Option<Arc<dyn SendPacer>>,
    /// Whether the live attempt may hold a data route, read without the lock by
    /// every send of the connection ([`Self::data_route`]). Set only after the
    /// route is in place and cleared when the attempt goes, both under the lock,
    /// so `false` is always true of the route: a node without one never takes
    /// the lock to send. `true` may be stale, and the lock then decides.
    routed: Arc<AtomicBool>,
    /// When an active path of this session last heard from the peer, on [`Self::now`].
    /// Half of the connection's `ReceiptStamp`. Written from the path's watch
    /// because the path runs on another clock in simulation.
    quic_receipt_nanos: Arc<AtomicU64>,
    /// The connection's `TimeSource::now`, the listener's clock.
    now: Arc<dyn Fn() -> Duration + Send + Sync>,
    state: Mutex<SessionState>,
}

/// The node's upgrades. See the module docs.
pub(in crate::transport) struct QuicUpgrades {
    endpoint: QuicEndpoint,
    policy: QuicPolicy,
    local_key: TransportPublicKey,
    path_clock: PathClock,
    /// The session of each address. An attempt is routed here, and a session
    /// removes only its own entry when it ends.
    routes: DashMap<SocketAddr, (u64, mpsc::Sender<SessionEvent>)>,
    /// The session each key was last promoted under. A session removes only its
    /// own entry when it ends.
    by_key: DashMap<TransportPublicKey, Weak<Session>>,
    seeds: Mutex<SeedStore>,
    next_session: AtomicU64,
    /// Peer-sent upgrade messages dropped because an inbox was full. Only
    /// throttles the warning; the exported count is
    /// `quic_upgrade_inbox_overflow`.
    inbox_overflow: AtomicU64,
    /// Native servers waiting for their peer's attempt, which the router hands
    /// every native attempt to (`native::waiters`). Filled only by the native
    /// accept.
    native: Arc<NativeWaiters>,
    /// The node's one punch budget, charged by every native setup in either
    /// role (`native` module).
    punch_budget: crate::transport::quic::native::punch::PunchBudget,
    /// Slots for native setups at once, `QuicPolicy::native_setups_max`.
    native_setups: Arc<tokio::sync::Semaphore>,
    /// The queue of admitted gateway joins (`quic::admission`), read by the
    /// registered task that runs them ([`run_gateway_joins`]). Set by
    /// [`Self::spawn_attempt_router`] only when the endpoint admits joins.
    gateway_joins: std::sync::OnceLock<mpsc::Sender<JoinerIncoming>>,
    /// Where completed gateway joins go: the node's inbound connections
    /// (`InboundConnectionHandler`). Set once by the listener; without it a
    /// completed join is closed ([`Self::hand_off_join`]).
    join_handoff: std::sync::OnceLock<mpsc::Sender<NativePeerConnection>>,
    /// The node's bandwidth settings, which pace a native connection's data
    /// as a session's settings pace an upgrade path's.
    native_rate: crate::transport::quic::config::QuicRateLimit,
    #[cfg(any(test, feature = "testing"))]
    trace: Option<super::sim_trace::NodeTrace>,
    /// Where a test's paths keep their node-wide counts in place of
    /// `TRANSPORT_METRICS`.
    #[cfg(test)]
    test_counters: Option<&'static crate::transport::metrics::QuicDataCounters>,
}

impl QuicUpgrades {
    pub(in crate::transport) fn new(
        endpoint: QuicEndpoint,
        policy: QuicPolicy,
        local_key: TransportPublicKey,
        path_clock: PathClock,
        native_rate: crate::transport::quic::config::QuicRateLimit,
        #[cfg(any(test, feature = "testing"))] trace: Option<super::sim_trace::NodeTrace>,
    ) -> Arc<Self> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(trace) = &trace {
            trace.register_permits(policy.permits().clone());
        }
        let native_setups = Arc::new(tokio::sync::Semaphore::new(policy.native_setups_max()));
        // Native joiners at a gateway count against the same cap as paths
        // (`admission`, item 5); until this runs none is admitted.
        endpoint.attach_joiner_cap(policy.permits().clone());
        Arc::new(Self {
            endpoint,
            policy,
            local_key,
            path_clock,
            routes: crate::util::compact_dashmap(),
            by_key: crate::util::compact_dashmap(),
            seeds: Mutex::new(SeedStore::new(SEED_STORE_ENTRIES)),
            next_session: AtomicU64::new(1),
            inbox_overflow: AtomicU64::new(0),
            native: Arc::default(),
            punch_budget: crate::transport::quic::native::punch::PunchBudget::default(),
            native_setups,
            gateway_joins: std::sync::OnceLock::new(),
            join_handoff: std::sync::OnceLock::new(),
            native_rate,
            #[cfg(any(test, feature = "testing"))]
            trace,
            #[cfg(test)]
            test_counters: None,
        })
    }

    /// Start the task that routes each connection attempt from `attempts` to the
    /// session of its address. It holds this value weakly, so it does not keep
    /// the endpoint alive, and it parks when `attempts` closes, as the accept loop
    /// does, since the monitor reads any end of a registered task as a failure.
    ///
    /// Each task it starts is handed to `register`: the node's monitor for
    /// the first endpoint, the rebuild loop for one built in place of a dead
    /// one (`quic::rebuild`).
    pub(in crate::transport) fn spawn_attempt_router_with(
        self: &Arc<Self>,
        register: &mut dyn FnMut(&'static str, JoinHandle<()>),
        mut attempts: mpsc::Receiver<EndpointAttempt>,
    ) {
        let hub = Arc::downgrade(self);
        let availability = self.endpoint.availability();
        let handle = GlobalExecutor::spawn(async move {
            while let Some(incoming) = attempts.recv().await {
                // #6184: once the endpoint is not Up, a panic in a quinn
                // driver may have poisoned its lock, which `ignore`, `retry`
                // and `accept` unwrap: an attempt queued before the death
                // would panic this monitored task. Dropping it is safe
                // (quinn's `Incoming::drop` skips a poisoned lock).
                if availability.get() != crate::transport::quic::QuicAvailability::Up {
                    drop(incoming);
                    continue;
                }
                match hub.upgrade() {
                    Some(hub) => hub.dispatch(incoming),
                    None => incoming.ignore(),
                }
            }
            tracing::debug!("QUIC attempt router stopped; parking");
            drop(attempts);
            std::future::pending::<()>().await;
        });
        register("quic_attempt_router", handle);
        if self.endpoint.gateway_admission_enabled() {
            let (joins, queue) = mpsc::channel(GATEWAY_JOIN_QUEUE);
            if self.gateway_joins.set(joins).is_ok() {
                let clock = self.path_clock.clone();
                let handle =
                    GlobalExecutor::spawn(run_gateway_joins(queue, clock, Arc::downgrade(self)));
                register("quic_gateway_joins", handle);
            }
        }
    }

    /// Route one attempt: an admitted joiner to the queue of gateway joins
    /// ([`run_gateway_joins`]); an attempt from an address allowed as native
    /// only to a native waiter, never to an upgrade session; any other to the
    /// session of its address.
    fn dispatch(&self, attempt: EndpointAttempt) {
        let incoming = match attempt {
            EndpointAttempt::Allowed(incoming) => incoming,
            EndpointAttempt::Joiner(joiner) => {
                self.queue_gateway_join(joiner);
                return;
            }
        };
        if incoming.is_native() {
            let route = self.native.route(incoming);
            tracing::debug!(?route, "Routed a native QUIC connection attempt");
        } else {
            self.route(incoming);
        }
    }

    /// The node's QUIC path permits, which an endpoint built in place of this
    /// one's counts against too (`quic::rebuild`), so the cap holds across
    /// endpoints.
    pub(in crate::transport) fn permits(&self) -> &QuicPathPermits {
        self.policy.permits()
    }

    /// The native waiters the router hands native attempts to.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::transport) fn native_waiters(&self) -> &Arc<NativeWaiters> {
        &self.native
    }

    /// Hand an admitted joiner to the task that runs gateway joins. A full
    /// queue, or none (an endpoint that does not admit joins), drops it,
    /// which gives its admission back.
    fn queue_gateway_join(&self, mut joiner: JoinerIncoming) {
        use crate::transport::metrics::GatewayAdmission;
        let Some(joins) = self.gateway_joins.get() else {
            joiner.ignore();
            return;
        };
        joiner.stamp(self.path_clock.now_nanos());
        if let Err(refused) = joins.try_send(joiner) {
            let joiner = match refused {
                mpsc::error::TrySendError::Full(joiner) => {
                    TRANSPORT_METRICS.record_gateway_admission(GatewayAdmission::JoinQueueFull);
                    tracing::debug!(
                        source = %joiner.source(),
                        "Gateway join queue full; dropping an admitted join"
                    );
                    joiner
                }
                mpsc::error::TrySendError::Closed(joiner) => joiner,
            };
            joiner.ignore();
        }
    }

    /// Where completed gateway joins go (`InboundConnectionHandler`). Only
    /// the first call counts.
    pub(in crate::transport) fn set_join_handoff(
        &self,
        to_node: mpsc::Sender<NativePeerConnection>,
    ) {
        drop(self.join_handoff.set(to_node));
    }

    /// Hand a completed gateway join to the node as an inbound native
    /// connection holding the joiner's charge, without waiting: counted
    /// `joined`. With no room in the hand-off queue, or no node to take it,
    /// the join is closed and counted `handoff_full`.
    pub(in crate::transport::quic) fn hand_off_join(
        &self,
        joined: GatewayJoined,
    ) -> crate::transport::metrics::GatewayAdmission {
        use crate::transport::metrics::GatewayAdmission;
        let Some(to_node) = self.join_handoff.get() else {
            joined
                .connection
                .close(crate::transport::metrics::QuicCloseCode::NodeDroppedPeer);
            return GatewayAdmission::HandoffFull;
        };
        let remote = normalize_mapped_addr(joined.connection.inner().remote_address());
        // The joiner proved its key in the handshake.
        let proven = crate::transport::quic::identity::proven_client_key(joined.connection.inner());
        let connection = self
            .native_connection(joined.connection, joined.version, remote)
            .with_joiner_charge(joined.charge);
        match to_node.try_send(connection) {
            Ok(()) => {
                // Handed over: a later setup to this peer, at this address
                // and key, draws on its allowance.
                if let Some(key) = proven {
                    self.punch_budget.mark_proven_joined(
                        remote,
                        key.transport_key(),
                        self.path_clock.now(),
                    );
                }
                GatewayAdmission::Joined
            }
            // Dropping the connection closes it and releases the charge.
            Err(_) => {
                tracing::debug!(%remote, "No room to hand a native join to the node; closing it");
                GatewayAdmission::HandoffFull
            }
        }
    }

    fn route(&self, incoming: QuicIncoming) {
        let addr = incoming.source();
        let sender = self.routes.get(&addr).map(|route| route.value().1.clone());
        let unrouted = match sender {
            None => Some(incoming),
            Some(sender) => match sender.try_send(SessionEvent::Incoming(Box::new(incoming))) {
                Ok(()) => None,
                Err(
                    mpsc::error::TrySendError::Full(event)
                    | mpsc::error::TrySendError::Closed(event),
                ) => match event {
                    SessionEvent::Incoming(incoming) => Some(*incoming),
                    SessionEvent::Upgrade(_)
                    | SessionEvent::Connected { .. }
                    | SessionEvent::ConnectFailed { .. }
                    | SessionEvent::ControlFrame { .. }
                    | SessionEvent::ControlSent { .. }
                    | SessionEvent::PathClosed { .. }
                    | SessionEvent::Rearm => None,
                },
            },
        };
        if let Some(incoming) = unrouted {
            TRANSPORT_METRICS.record_quic_upgrade(QuicUpgradeOutcome::AttemptUnrouted, addr);
            tracing::debug!(%addr, "Ignoring a QUIC connection attempt no session wanted");
            incoming.ignore();
        }
    }

    /// Start the upgrade of a new UDP session. The inbox is what its paths deliver
    /// to, for the connection's `recv`.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::transport) fn open_session<S: Socket, T: TimeSource>(
        self: &Arc<Self>,
        remote: SocketAddr,
        remote_version: Option<(u8, u8, u16)>,
        budget: SharedInboundBudget,
        quic_receipt_nanos: Arc<AtomicU64>,
        sender: UdpSender<S, T>,
        rate_limit: Option<QuicRateLimit>,
        time: T,
    ) -> (QuicPathState, QuicDataInbox) {
        let sender = Arc::new(sender);
        let (data, data_inbox) = data_channels();
        let (inbox, inbox_rx) = mpsc::channel(SESSION_INBOX_CAPACITY);
        let id = self.next_session.fetch_add(1, Ordering::Relaxed);
        let remote = normalize_mapped_addr(remote);
        // A connection replaced at this address has not necessarily dropped yet.
        // Its session removes only its own route, so the new one stands.
        self.routes.insert(remote, (id, inbox.clone()));
        let clock = time.clone();
        let session = Arc::new(Session {
            id,
            remote,
            remote_version,
            hub: Arc::clone(self),
            inbox,
            budget,
            data,
            udp: sender.clone(),
            // On the path's clock, the one a send's deadlines run on.
            pacer: rate_limit
                .and_then(|limit| LimitPacer::new(limit, self.path_clock.clone()))
                .map(|pacer| Arc::new(pacer) as Arc<dyn SendPacer>),
            routed: Arc::new(AtomicBool::new(false)),
            quic_receipt_nanos,
            now: Arc::new(move || clock.now()),
            state: Mutex::new(SessionState {
                machine: UpgradeMachine::new(self.local_key.clone()),
                attempt: None,
                peer_key: None,
                ended: false,
                setup_started: None,
                close_record: None,
                fallback_labels: VecDeque::new(),
            }),
        });
        let driver = GlobalExecutor::spawn(report_panics(
            remote,
            drive(Arc::clone(&session), inbox_rx, sender, time),
        ));
        (QuicPathState { session, driver }, data_inbox)
    }

    /// Whether a test made this node's record of its peers' keys wrong.
    fn record_is_wrong(&self) -> bool {
        #[cfg(any(test, feature = "testing"))]
        if let Some(trace) = &self.trace {
            return trace.wrong_record();
        }
        false
    }

    /// Deliver to this node an Initial with `source` as its source address,
    /// when a test asked for one on each allowed attempt.
    #[cfg(any(test, feature = "testing"))]
    fn send_test_initial(&self, source: SocketAddr) {
        let Some(trace) = self.trace.as_ref().filter(|t| t.initial_on_each_attempt()) else {
            return;
        };
        let datagram = self
            .endpoint
            .initial_datagram(trace.addr(), &self.local_key);
        trace.deliver_to_node(datagram, source);
    }

    /// The peer's version as the machine reads it.
    fn peer_version(
        &self,
        peer: SocketAddr,
        reported: Option<(u8, u8, u16)>,
    ) -> Option<(u8, u8, u16)> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(trace) = &self.trace {
            return trace.peer_version(peer, reported);
        }
        #[cfg(not(any(test, feature = "testing")))]
        let _ = peer;
        reported
    }

    /// What a test's trace notes of a data-share decision for `peer`: the pair's
    /// bucket and the share now (`slice`).
    #[cfg(any(test, feature = "testing"))]
    fn share_note(&self, peer: &TransportPublicKey, caps: u32) -> String {
        let (share, now) = self
            .trace_ramp()
            .unwrap_or((self.policy.share(), self.path_clock.wall_now()));
        format!(
            "data share: bucket {}, percent {}, caps {caps}",
            super::slice::bucket(&self.local_key, peer),
            share.percent_at(now),
        )
    }

    /// The ramp a test's trace gives, and the wall clock now to read it at,
    /// for a node with no `quic-data-percent`. A start before the epoch (one
    /// before the run began, on the virtual wall clock) moves both forward by
    /// the same amount: the share reads only the time since the start.
    #[cfg(any(test, feature = "testing"))]
    fn trace_ramp(&self) -> Option<(super::policy::DataShare, std::time::SystemTime)> {
        if self.policy.percent_set() {
            return None;
        }
        let trace = self.trace.as_ref()?;
        // The emergency-stop release has no ramp, whatever this build's
        // `QUIC_DATA_RAMP_START` is, so the node reads the fixed share.
        if trace.runs_without_ramp() {
            return Some((
                super::policy::DataShare::Fixed(super::policy::QUIC_DATA_PERCENT),
                self.path_clock.wall_now(),
            ));
        }
        let start = trace.data_ramp_start()?;
        let shift = Duration::from_secs(start.min(0).unsigned_abs());
        let share = super::policy::DataShare::Ramp {
            start_unix_secs: start.max(0).unsigned_abs(),
        };
        Some((share, self.path_clock.wall_now() + shift))
    }

    /// Whether this node's data bit can still come on ([`QuicPolicy::bit_may_come_on`]).
    /// A test's trace may give the ramp a start of its own.
    fn bit_may_come_on(&self) -> bool {
        #[cfg(any(test, feature = "testing"))]
        if let Some((share, _)) = self.trace_ramp() {
            return self.policy.bit_may_come_on_with(share);
        }
        self.policy.bit_may_come_on()
    }

    /// This node's caps on a path to `peer`, from the share at the wall clock now
    /// ([`QuicPolicy::own_caps`]). A test's trace may give the ramp a start of
    /// its own.
    fn own_caps(&self, peer: &TransportPublicKey) -> u32 {
        #[cfg(any(test, feature = "testing"))]
        if let Some((share, now)) = self.trace_ramp() {
            return self.policy.own_caps_with(share, &self.local_key, peer, now);
        }
        self.policy
            .own_caps(&self.local_key, peer, self.path_clock.wall_now())
    }

    fn file_seed(&self, key: &TransportPublicKey, session: u64, seed: BackoffSeed) {
        self.seeds.lock().file(key, session, seed);
    }
}

/// Why this node closed the session's latest path, if it recorded why.
fn closed_for(state: &SessionState) -> Option<QuicPathEnd> {
    state.close_record.as_ref().and_then(|record| record.get())
}

/// The counter label of a fallback cause. A path this node closed itself
/// (`closed_for`, recorded before the close is sent) ends for quinn as
/// `LocallyClosed`, which reads as a lost connection (`Reset`) here, as does a
/// send failing on it afterwards; it is counted by the recorded reason instead,
/// so a peer's reset and this node's own close are told apart. Only `Reset` is
/// relabelled: any other cause says the path ended some other way first. Of the
/// path ends, only the ones a closer records for this node's own close get a
/// local label; `ClosedByPeer` and `Lost` describe no close of this node's and
/// stay `reset` should one ever be recorded.
fn fallback_label(cause: FallbackCause, closed_for: Option<QuicPathEnd>) -> QuicFallback {
    match cause {
        FallbackCause::Idle => QuicFallback::Idle,
        FallbackCause::Reset => match closed_for {
            None => QuicFallback::Reset,
            Some(QuicPathEnd::Stalled | QuicPathEnd::NotAcknowledging) => {
                QuicFallback::LivenessClosed
            }
            Some(
                QuicPathEnd::SendAborts
                | QuicPathEnd::PeerOverBudget
                | QuicPathEnd::RefusedData
                | QuicPathEnd::PeerRefusedData
                | QuicPathEnd::ReceiveTaskPanicked
                | QuicPathEnd::ClosedLocally,
            ) => QuicFallback::LocallyClosed,
            Some(QuicPathEnd::ClosedByPeer | QuicPathEnd::Lost) => QuicFallback::Reset,
        },
        FallbackCause::Protocol => QuicFallback::Protocol,
        FallbackCause::DowngradeReceived => QuicFallback::DowngradeReceived,
        FallbackCause::EndpointDown => QuicFallback::EndpointDown,
        FallbackCause::SessionEndedReceived => QuicFallback::SessionEndedReceived,
        FallbackCause::OverBudgetReceived => QuicFallback::OverBudgetReceived,
    }
}

impl Session {
    /// Take `event` on the machine. An ended session takes nothing.
    fn handle(&self, event: SessionEvent) -> Vec<UdpSend> {
        let mut state = self.state.lock();
        if state.ended {
            match event {
                SessionEvent::Incoming(incoming) => incoming.ignore(),
                // The session ended while this dial was out.
                SessionEvent::Connected { connection, .. } => {
                    connection.close(QuicCloseCode::SessionEnded)
                }
                SessionEvent::Upgrade(_)
                | SessionEvent::ConnectFailed { .. }
                | SessionEvent::ControlFrame { .. }
                | SessionEvent::ControlSent { .. }
                | SessionEvent::PathClosed { .. }
                | SessionEvent::Rearm => {}
            }
            return Vec::new();
        }
        let actions = match event {
            SessionEvent::Upgrade(control) => self.step(&mut state, Event::Upgrade(control)),
            SessionEvent::Incoming(incoming) => {
                self.on_incoming(&mut state, *incoming);
                Vec::new()
            }
            SessionEvent::Connected {
                attempt,
                connection,
            } => self.on_connected(&mut state, attempt, connection),
            SessionEvent::ConnectFailed { attempt, kind }
            | SessionEvent::PathClosed { attempt, kind } => {
                self.step(&mut state, Event::PathFailed { attempt, kind })
            }
            SessionEvent::ControlFrame { attempt, payload } => {
                self.on_control_frame(&mut state, attempt, &payload)
            }
            SessionEvent::ControlSent { attempt, outcome } => {
                self.step(&mut state, Event::ControlSent { attempt, outcome })
            }
            SessionEvent::Rearm => Vec::new(),
        };
        self.apply(&mut state, actions)
    }

    /// Step the machine with no I/O beyond what the actions need, for an event
    /// that comes from the driver itself.
    fn take(&self, event: Event) -> Vec<UdpSend> {
        let mut state = self.state.lock();
        if state.ended {
            return Vec::new();
        }
        let actions = self.step(&mut state, event);
        self.apply(&mut state, actions)
    }

    fn step(&self, state: &mut SessionState, event: Event) -> Vec<Action> {
        let key = state.peer_key.clone();
        let own_caps = || {
            key.as_ref().map_or(0, |key| {
                let caps = self.hub.own_caps(key);
                self.note_share(key, caps);
                caps
            })
        };
        let bit_may_come_on = || self.hub.bit_may_come_on();
        let inputs = Inputs {
            now: (self.now)(),
            sample: GlobalRng::random_range(0.0..1.0),
            policy: &self.hub.policy,
            own_caps: &own_caps,
            bit_may_come_on: &bit_may_come_on,
        };
        state.machine.step(inputs, event)
    }

    /// Carry out `actions`, in order, and return the sends for the driver to
    /// make. Nothing here waits: `allow_peer`, spawning and closing do not.
    fn apply(&self, state: &mut SessionState, actions: Vec<Action>) -> Vec<UdpSend> {
        let mut queue = VecDeque::from(actions);
        let mut sends = Vec::new();
        while let Some(action) = queue.pop_front() {
            match action {
                Action::AllowPeerThenOffer { attempt, caps } => {
                    match self.allow_peer(state, attempt) {
                        Ok(()) => sends.push(UdpSend::Offer { attempt, caps }),
                        Err(kind) => {
                            queue.extend(self.step(state, Event::PathFailed { attempt, kind }))
                        }
                    }
                }
                Action::SendUpgrade(control) => sends.push(UdpSend::Reply(control)),
                Action::Dial { attempt } => self.dial(state, attempt),
                Action::SendControl(control) => self.send_control(state, control),
                Action::EnableData { attempt } => self.enable_data(state, attempt),
                Action::TearDown { attempt, code } => {
                    // A later step of this same batch must not send it.
                    sends.retain(|send| {
                        !matches!(send, UdpSend::Offer { attempt: offered, .. } if *offered == attempt)
                    });
                    self.tear_down(state, attempt, code);
                }
                Action::Record(outcome) => {
                    tracing::debug!(peer = %self.remote, session = self.id, ?outcome, "QUIC upgrade");
                    self.note(|| format!("{outcome:?}"));
                    self.count(state, outcome);
                }
            }
        }
        sends
    }

    /// Count what the machine decided. Exhaustive, so a new outcome does not
    /// compile until it has a counter.
    fn count(&self, state: &mut SessionState, outcome: Outcome) {
        use QuicUpgradeOutcome as C;
        let now = (self.now)();
        let count = |counter| TRANSPORT_METRICS.record_quic_upgrade(counter, self.remote);
        let declined = |reason: Option<DeclineReason>| match reason {
            Some(DeclineReason::Disabled) => C::DeclinedDisabled,
            Some(DeclineReason::Backoff) => C::DeclinedBackoff,
            Some(DeclineReason::Busy) => C::DeclinedBusy,
            Some(DeclineReason::NotReady) => C::DeclinedNotReady,
            None => C::DeclinedUnknown,
        };
        match outcome {
            Outcome::Offered => {
                state.setup_started = Some(now);
                count(C::Offered);
            }
            Outcome::Accepted => count(C::Accepted),
            Outcome::AcceptSent => {
                state.setup_started = Some(now);
                count(C::AcceptSent);
            }
            Outcome::Established(role) => {
                count(C::Established);
                if role == Role::Server {
                    count(C::EstablishedAsOfferer);
                }
                if let Some(started) = state.setup_started.take() {
                    TRANSPORT_METRICS
                        .record_quic_establish_latency(now.saturating_sub(started), self.remote);
                }
                if let Some(held) = state.attempt.as_mut() {
                    held.gauge.activate(now);
                    if let Some(path) = &held.path {
                        path.report_receipts_to(self.receipt_writer());
                    }
                }
            }
            // Not in `QuicUpgradeOutcome`, which is at 32, the longest array serde
            // and `Default` take: `quic_enabled_data_paths` (`metrics::quic_data`).
            Outcome::DataEnabled => {
                if let Some(path) = state.attempt.as_ref().and_then(|held| held.path.as_ref()) {
                    path.stats().node().record_data_enabled();
                }
            }
            // Not a fallback, and counted by its close code
            // (`quic_close_sent_recycle_for_data`, `quic_close_received_recycle_for_data`).
            Outcome::RecycledForData { .. } => {}
            Outcome::Declined { reason, uncharged } => {
                count(declined(reason));
                if uncharged {
                    count(C::DeclinedUncharged);
                }
            }
            // Counted where the decline passes the rate gate, since the gate
            // can hold it back after the machine decided (`count_decline_sent`).
            Outcome::DeclineSent(_) => {}
            Outcome::IneligibleVersion => count(C::IneligibleVersion),
            Outcome::NoReply => count(C::NoReply),
            Outcome::Timeout => count(C::Timeout),
            Outcome::HandshakeFailed => count(C::HandshakeFailed),
            Outcome::IdentityMismatch => count(C::IdentityMismatch),
            Outcome::RoleConflict => count(C::RoleConflict),
            Outcome::AllowSetFull => count(C::AllowSetFull),
            Outcome::KeyConflict => count(C::KeyConflict),
            Outcome::ControlRefused => count(C::ControlRefused),
            Outcome::SetupDowngraded => count(C::SetupDowngraded),
            Outcome::SetupEndpointDown => count(C::SetupEndpointDown),
            Outcome::SessionEnded { was_active } => count(if was_active {
                C::SessionEndedActive
            } else {
                C::SessionEndedSetup
            }),
            Outcome::Fallback(cause) => {
                let label = fallback_label(cause, closed_for(state));
                // As the machine keeps them (`note_fallback`).
                state
                    .fallback_labels
                    .retain(|(at, _, _)| now.saturating_sub(*at) <= FALLBACK_CHURN_WINDOW);
                if state.fallback_labels.len() == RECENT_FALLBACKS_MAX {
                    state.fallback_labels.pop_front();
                }
                state.fallback_labels.push_back((now, cause, label));
                TRANSPORT_METRICS.record_quic_fallback(label, self.remote)
            }
            // Recorded by the machine in the same step as its fallback.
            Outcome::CarryingFallback(cause) => {
                let label = match state.fallback_labels.back() {
                    Some((_, counted, label)) if *counted == cause => *label,
                    _ => fallback_label(cause, closed_for(state)),
                };
                TRANSPORT_METRICS.record_quic_carried_fallback(label, self.remote)
            }
            // The machine reports the fallbacks it remembers within its window
            // oldest first, so the oldest remembered one of the same cause
            // within the window is this one.
            Outcome::ChurnedFallback(cause) => {
                let label = match state.fallback_labels.iter().position(|(at, counted, _)| {
                    *counted == cause && now.saturating_sub(*at) <= FALLBACK_CHURN_WINDOW
                }) {
                    Some(at) => state.fallback_labels.remove(at).map(|(_, _, label)| label),
                    None => None,
                }
                .unwrap_or_else(|| fallback_label(cause, None));
                TRANSPORT_METRICS.record_quic_churned_fallback(label, self.remote)
            }
        }
    }

    /// Count a `Decline` this node sends, by reason. Called after the decline
    /// rate gate admits it, so a held-back decline is not counted.
    fn count_decline_sent(&self, reason: u8) {
        use QuicUpgradeOutcome as C;
        let counter = match DeclineReason::from_wire(reason) {
            Some(DeclineReason::Disabled) => C::DeclineSentDisabled,
            Some(DeclineReason::Backoff) => C::DeclineSentBackoff,
            Some(DeclineReason::Busy) => C::DeclineSentBusy,
            Some(DeclineReason::NotReady) => C::DeclineSentNotReady,
            // This node only sends reasons it knows.
            None => return,
        };
        TRANSPORT_METRICS.record_quic_upgrade(counter, self.remote);
    }

    /// Put the promoted key on the allow-set for `attempt`. The key comes only
    /// from the node's record: a machine with a role has one.
    fn allow_peer(&self, state: &mut SessionState, attempt: u32) -> Result<(), QuicErrorKind> {
        let Some(key) = state.peer_key.as_ref() else {
            return Err(QuicErrorKind::Refused {
                reason: QuicRefusal::Local,
            });
        };
        let permit = self
            .hub
            .endpoint
            .allow_peer(self.remote, key)
            .map_err(|error| self.hub.endpoint.error_kind(error))?;
        let mut held = Attempt::new(attempt, self.remote);
        held.allow = Some(permit);
        state.attempt = Some(held);
        #[cfg(any(test, feature = "testing"))]
        self.hub.send_test_initial(self.remote);
        Ok(())
    }

    fn dial(&self, state: &mut SessionState, attempt: u32) {
        let Some(key) = state.peer_key.clone() else {
            return;
        };
        let hub = Arc::clone(&self.hub);
        let inbox = self.inbox.clone();
        let remote = self.remote;
        let mut held = Attempt::new(attempt, self.remote);
        held.tasks.push(GlobalExecutor::spawn(async move {
            let event = match hub.endpoint.connect(remote, &key).await {
                Ok(connection) => SessionEvent::Connected {
                    attempt,
                    connection,
                },
                Err(error) => SessionEvent::ConnectFailed {
                    attempt,
                    kind: hub.endpoint.error_kind(error),
                },
            };
            report(&inbox, event).await;
        }));
        state.attempt = Some(held);
    }

    /// Finish the handshake of an attempt from this session's address, if the
    /// live attempt is waiting for one. The machine's deadline bounds the task:
    /// its `TearDown` drops the attempt, which aborts the task.
    ///
    /// A UDP source address proves nothing, and only one attempt can take the
    /// slot, so an attempt that has not returned a Retry token is answered with
    /// a Retry and leaves the slot open. The client answers the Retry inside
    /// quinn, within its dial, and its next Initial arrives here validated. That
    /// costs one round trip, on the same deadline.
    fn on_incoming(&self, state: &mut SessionState, incoming: QuicIncoming) {
        let waiting = state
            .attempt
            .as_mut()
            .filter(|held| held.allow.is_some() && held.path.is_none() && !held.establishing);
        let Some(held) = waiting else {
            TRANSPORT_METRICS.record_quic_upgrade(QuicUpgradeOutcome::AttemptUnrouted, self.remote);
            incoming.ignore();
            return;
        };
        if !incoming.address_validated() {
            TRANSPORT_METRICS.record_quic_upgrade(QuicUpgradeOutcome::AttemptRetried, self.remote);
            self.note(|| "retried an unvalidated attempt".to_string());
            incoming.retry();
            return;
        }
        held.establishing = true;
        let attempt = held.id;
        let hub = Arc::clone(&self.hub);
        let inbox = self.inbox.clone();
        held.tasks.push(GlobalExecutor::spawn(async move {
            let event = match incoming.establish().await {
                Ok(connection) => SessionEvent::Connected {
                    attempt,
                    connection,
                },
                Err(error) => SessionEvent::ConnectFailed {
                    attempt,
                    kind: hub.endpoint.error_kind(error),
                },
            };
            report(&inbox, event).await;
        }));
    }

    /// A connection arrived. One for anything but the live attempt is stale, and
    /// closed: attempt ids restart per session.
    fn on_connected(
        &self,
        state: &mut SessionState,
        attempt: u32,
        connection: QuicConnection,
    ) -> Vec<Action> {
        let live = state.machine.live_attempt() == Some(attempt)
            && state
                .attempt
                .as_ref()
                .is_some_and(|held| held.id == attempt && held.path.is_none());
        if !live {
            self.note(|| format!("stale connection of attempt {attempt}"));
            connection.close(QuicCloseCode::Downgrade);
            return Vec::new();
        }
        let matches_record = !self.hub.record_is_wrong()
            && state
                .peer_key
                .as_ref()
                .and_then(|key| PeerKey::of(key).ok())
                .is_some_and(|record| record == *connection.peer_key());
        self.build_path(state, attempt, connection);
        let event = if matches_record {
            Event::PathEstablished { attempt }
        } else {
            tracing::warn!(
                peer = %self.remote,
                session = self.id,
                "The key proved on a QUIC path is not the key on record; closing the path"
            );
            Event::IdentityMismatch { attempt }
        };
        self.step(state, event)
    }

    /// What an active path calls when it hears from the peer.
    fn receipt_writer(&self) -> Box<dyn Fn() + Send + Sync> {
        let stamp = Arc::clone(&self.quic_receipt_nanos);
        let now = Arc::clone(&self.now);
        Box::new(move || stamp.store(now().as_nanos() as u64, Ordering::Release))
    }

    /// Both sides set the data bit, so the path takes the connection's data.
    ///
    /// No check of the peer's version: the bit it sent proves it reads. The
    /// first release to read (0.2.154) is the first that can set the bit, since
    /// every earlier one has no known caps, clears the bit on decode and sends 0,
    /// and a build that cannot read sets no bit (`QUIC_DATA_RECEIVER_READY`). A
    /// node rolled back has restarted, so its paths are gone and it negotiates
    /// again from what it runs now.
    fn enable_data(&self, state: &mut SessionState, attempt: u32) {
        debug_assert!(state.machine.carries_data(), "attempt {attempt}");
        let Some(held) = state.attempt.as_mut().filter(|held| held.id == attempt) else {
            return;
        };
        let Some(path) = held.path.as_ref() else {
            return;
        };
        // The machine enables data once per activation. A second route would
        // leave the first one's worker and queue with nobody sending to them.
        debug_assert!(
            held.route.is_none(),
            "attempt {attempt} has a route already"
        );
        if held.route.is_some() {
            return;
        }
        path.enable_data();
        if let Some(pacer) = &self.pacer {
            path.pace_with(Arc::clone(pacer));
        }
        let (route, worker) = DataRoute::new(
            Arc::clone(path),
            self.hub.path_clock.clone(),
            Arc::clone(&self.udp),
            self.route_note(),
        );
        held.route = Some(route);
        held.routed = Some(Arc::clone(&self.routed));
        self.routed.store(true, Ordering::Release);
        // Lowered by a refusal or by the attempt's drop, whichever is first.
        path.count_as_data_path();
        // Bounded by the path: it ends when the connection does and what it holds
        // is gone, so the handle is not monitored and is not in `held.tasks`.
        drop(GlobalExecutor::spawn(report_panics(self.remote, worker)));
    }

    /// The path to send this connection's data on: the live attempt's, once both
    /// sides set the data bit (the attempt holds a route only then), unless the
    /// peer refused data or the path is suspect ([`QuicPath::is_suspect`]: a send
    /// timed out with nothing acknowledged, so new data goes on UDP until the peer
    /// acknowledges again). `None` in shadow and after a teardown, which takes the
    /// attempt under this same lock in the step that leaves `Active`, so a path
    /// that ended stops taking sends at once. The lock is short and never held
    /// across an await. A route read just before a teardown still works: what it
    /// takes goes on UDP.
    ///
    /// With no route, as in shadow and with QUIC off on the peer, it reads one
    /// atomic and takes no lock.
    fn data_route(&self) -> Option<DataRoute> {
        if !self.routed.load(Ordering::Acquire) {
            return None;
        }
        let state = self.state.lock();
        let route = state.attempt.as_ref()?.route.as_ref()?;
        if route.path().is_suspect() {
            return None;
        }
        if !route.path().sends_data() {
            // A refusal is for good on this path, so its route is off the fast
            // path too. A new attempt sets the flag again under this lock.
            self.routed.store(false, Ordering::Release);
            return None;
        }
        Some(route.clone())
    }

    /// Where a route records what its sends did, in a test.
    fn route_note(&self) -> RouteNote {
        #[cfg(any(test, feature = "testing"))]
        {
            RouteNote::new(self.hub.trace.clone(), self.remote, self.id)
        }
        #[cfg(not(any(test, feature = "testing")))]
        RouteNote::default()
    }

    fn build_path(&self, state: &mut SessionState, attempt: u32, connection: QuicConnection) {
        // At once, not when the peer's bit arrives: the peer's first stream can
        // overtake the frame that carries it.
        #[cfg_attr(not(any(test, feature = "testing")), allow(unused_mut))]
        let mut limits = if state.machine.accepts_data() {
            QuicPathLimits::DEFAULT
        } else {
            QuicPathLimits::SHADOW
        };
        #[cfg(any(test, feature = "testing"))]
        if self
            .hub
            .trace
            .as_ref()
            .is_some_and(|trace| trace.refuses_data_while_advertising())
        {
            limits = QuicPathLimits::SHADOW;
        }
        #[cfg(test)]
        {
            limits.counters = self.hub.test_counters;
        }
        let (path, controls) = QuicPath::with_budget(
            connection,
            self.hub.path_clock.clone(),
            limits,
            self.budget.clone(),
            self.data.clone(),
            Some(self.hub.endpoint.buffer_budget()),
            self.hub.endpoint.link_quality(),
        );
        let pump = spawn_pump(
            attempt,
            self.remote,
            path.quinn_connection(),
            controls,
            Arc::clone(&self.hub),
            self.inbox.clone(),
        );
        if let Some(held) = state.attempt.as_mut() {
            held.tasks.push(pump);
            state.close_record = Some(path.close_record());
            held.path = Some(Arc::new(path));
            // The established `QuicConnection` holds its own `QuicSourcePermit`
            // and `KeyHold` (`holds == 1`, preserving `KeyConflict`), so the
            // handshake-time `QuicPeerPermit` is no longer needed; dropping it
            // lets `EndpointCore::accept_attempt` admit a later native rejoin
            // from the same address instead of routing it to `on_incoming`
            // where `held.path.is_some()` ignores it as `AttemptUnrouted`.
            held.allow = None;
        }
    }

    fn on_control_frame(
        &self,
        state: &mut SessionState,
        attempt: u32,
        payload: &[u8],
    ) -> Vec<Action> {
        let Some(path) = state
            .attempt
            .as_ref()
            .filter(|held| held.id == attempt)
            .and_then(|held| held.path.as_ref())
        else {
            return Vec::new();
        };
        let decoded: Result<_, ControlError> = path.decode_control(payload);
        match decoded {
            Ok(control) => self.step(state, Event::Control(control)),
            Err(error) => self.step(state, Event::ControlRefused { attempt, error }),
        }
    }

    /// Send a control frame on the live attempt's path, bounded, in a task. The
    /// only kind of send a path without both data bits makes. The frame's
    /// stream is reserved here, before the task runs (`QuicPath::control_first`),
    /// so data enabled later in the same step (a client's `ReadyAck`) does not
    /// take the peer's stream slots ahead of it.
    fn send_control(
        &self,
        state: &mut SessionState,
        control: crate::transport::quic::control::QuicControl,
    ) {
        let attempt = control.attempt();
        let Some(held) = state.attempt.as_mut().filter(|held| held.id == attempt) else {
            return;
        };
        let Some(path) = held.path.as_ref().map(Arc::clone) else {
            return;
        };
        let first = path.control_first();
        let clock = self.hub.path_clock.clone();
        let inbox = self.inbox.clone();
        held.tasks.push(GlobalExecutor::spawn(async move {
            let outcome = path
                .send_control_first(&clock, CONTROL_SEND_TIMEOUT, control, first)
                .await;
            report(&inbox, SessionEvent::ControlSent { attempt, outcome }).await;
        }));
    }

    fn tear_down(&self, state: &mut SessionState, attempt: u32, code: QuicCloseCode) {
        let Some(held) = state.attempt.take_if(|held| held.id == attempt) else {
            return;
        };
        // Only the teardown of an active path ends one, so this is where its
        // age is known. A recycle for data (either side's) is no failure and
        // comes about a recheck after activation, so it is left out of the
        // ages: counted in them it would fill `lt_1m` / `lt_10m` through the
        // ramp and hide real short-lived paths. It is counted by its close
        // code alone.
        if let Some(since) = held.gauge.active_since
            && code != QuicCloseCode::RecycleForData
        {
            TRANSPORT_METRICS
                .record_quic_path_closed((self.now)().saturating_sub(since), self.remote);
        }
        if let Some(path) = &held.path {
            path.close(code);
            self.note(|| format!("closed path with {code:?}"));
            self.note(|| {
                use crate::transport::quic::path::QuicInboundOutcome as Q;
                let stats = path.stats();
                format!(
                    "path carried data: refused {}, delivered {}",
                    stats.count(Q::RefusedNotAcceptingData),
                    stats.count(Q::DeliveredShort) + stats.count(Q::AnnouncedStream)
                )
            });
            self.note(|| {
                use crate::transport::quic::path::QuicInboundOutcome as Q;
                format!(
                    "path closed refusing data: {}",
                    path.stats().count(Q::ClosedRefusingData)
                )
            });
            self.note(|| {
                use crate::transport::quic::path::QuicSendEvent as E;
                let stats = path.stats();
                format!(
                    "path was suspect: entered {}, left {}",
                    stats.send_event_count(E::SuspectEntered),
                    stats.send_event_count(E::SuspectLeft)
                )
            });
            self.note(|| {
                use crate::transport::quic::path::QuicSendEvent as E;
                format!(
                    "path stall-closed: {}, first closed by this node with: {:?}",
                    path.stats().send_event_count(E::StalledClosed),
                    path.closed_with()
                )
            });
            self.note(|| {
                use crate::transport::quic::path::QuicSendResult as R;
                let stats = path.stats();
                format!(
                    "path sent data: sent {}, maybe {}, on udp {}, dropped {}",
                    stats.send_total(R::Sent),
                    stats.send_total(R::MaybeDelivered),
                    stats.send_total(R::NotOpenedUdp) + stats.send_total(R::FailedUdp),
                    stats.send_total(R::Dropped)
                )
            });
        }
    }

    /// When the machine next needs a `Tick`, in nanoseconds of the session's clock.
    fn deadline_nanos(&self) -> Option<u64> {
        let state = self.state.lock();
        if state.ended {
            return None;
        }
        state.machine.deadline().map(|at| at.as_nanos() as u64)
    }

    /// Whether `attempt` still holds what its `allow_peer` gave it.
    fn attempt_is_live(&self, attempt: u32) -> bool {
        let state = self.state.lock();
        !state.ended
            && state.machine.live_attempt() == Some(attempt)
            && state
                .attempt
                .as_ref()
                .is_some_and(|held| held.id == attempt)
    }

    /// The node promoted this session under `key`: end any older session of the
    /// key, which files its seed, then start this one with the seed filed for it.
    /// Not waiting: a session is reached through its lock, and every step here is
    /// a local close or a map update.
    fn promote(self: &Arc<Self>, key: TransportPublicKey) {
        // The compare and the write are one step under the entry's guard, so of
        // any number of sessions of a key the newest stands. `peer_key` is set
        // under the guard too: `end` finds this entry through it, and waits for
        // the guard, so an entry written here is never left behind.
        let entry = self.hub.by_key.entry(key.clone());
        {
            let mut state = self.state.lock();
            if state.ended {
                return;
            }
            state.peer_key = Some(key.clone());
        }
        let older = match entry {
            Entry::Vacant(slot) => {
                slot.insert(Arc::downgrade(self));
                None
            }
            Entry::Occupied(mut slot) => {
                let live = slot.get().upgrade().filter(|held| !held.state.lock().ended);
                match live {
                    Some(held) if held.id > self.id => {
                        // A newer session of this key got here first, so this one
                        // is the older of the two, and it ends. It files nothing:
                        // it has taken no seed.
                        drop(slot);
                        self.end();
                        return;
                    }
                    Some(held) if held.id == self.id => None,
                    held => {
                        slot.insert(Arc::downgrade(self));
                        held
                    }
                }
            }
        };
        if let Some(older) = older {
            older.end();
        }
        let backoff = self.hub.seeds.lock().seed_for(&key);
        let own_caps = self.hub.own_caps(&key);
        self.note_share(&key, own_caps);
        let sends = {
            let mut state = self.state.lock();
            if state.ended {
                return;
            }
            let actions = self.step(
                &mut state,
                Event::Promoted {
                    peer_key: key,
                    remote_version: self.hub.peer_version(self.remote, self.remote_version),
                    backoff,
                    own_caps,
                },
            );
            self.apply(&mut state, actions)
        };
        debug_assert!(sends.is_empty(), "a promotion sends nothing: {sends:?}");
        // Lossy on purpose: a full inbox means the driver is about to go round its
        // loop, and it reads the deadline each time.
        let _unused = self.inbox.try_send(SessionEvent::Rearm);
    }

    /// The UDP session is gone or replaced: its path ends with it, and what the
    /// machine leaves is filed for the next session of the key. Runs once.
    fn end(&self) {
        {
            let mut state = self.state.lock();
            if state.ended {
                return;
            }
            // A session that ends under a data path (`quic_session_ended_with_data_path_*`):
            // one whose route the peer has not refused data on.
            let data_path = state.attempt.as_ref().and_then(|held| {
                let since = held.gauge.active_since?;
                let route = held.route.as_ref()?;
                route
                    .path()
                    .sends_data()
                    .then(|| (route.path().stats().node(), since))
            });
            if let Some((counters, since)) = data_path {
                counters.record_session_ended_with_data_path((self.now)().saturating_sub(since));
            }
            let actions = self.step(&mut state, Event::SessionEnded);
            let sends = self.apply(&mut state, actions);
            debug_assert!(
                sends.is_empty(),
                "ending a session sends nothing: {sends:?}"
            );
            state.ended = true;
            if let (Some(seed), Some(key)) = (state.machine.backoff_seed(), state.peer_key.as_ref())
            {
                self.hub.file_seed(key, self.id, seed);
            }
            state.attempt = None;
        }
        self.hub
            .routes
            .remove_if(&self.remote, |_, route| route.0 == self.id);
        let key = self.state.lock().peer_key.clone();
        if let Some(key) = key {
            self.hub.by_key.remove_if(&key, |_, held| {
                held.upgrade().is_none_or(|held| held.id == self.id)
            });
        }
        self.note(|| "session ended".to_string());
    }

    /// Note a data-share decision for the peer in a test's trace
    /// (`data share: bucket B, percent P, caps C`).
    fn note_share(&self, peer: &TransportPublicKey, caps: u32) {
        #[cfg(any(test, feature = "testing"))]
        self.note(|| self.hub.share_note(peer, caps));
        #[cfg(not(any(test, feature = "testing")))]
        let _ = (peer, caps);
    }

    /// Write a line to a test's trace, when it has one.
    fn note(&self, what: impl FnOnce() -> String) {
        #[cfg(any(test, feature = "testing"))]
        if let Some(trace) = &self.hub.trace {
            trace.record(self.remote, self.id, what());
        }
        #[cfg(not(any(test, feature = "testing")))]
        let _ = what;
    }
}

/// Tell a session's driver what a helper task found. A helper is not an event
/// loop: it is aborted with its attempt, nothing else waits for it, and the
/// driver does not wait for helpers, so waiting for room here cannot stall
/// anything else (channel-safety.md, same-runtime internal consumers).
async fn report(inbox: &mpsc::Sender<SessionEvent>, event: SessionEvent) {
    // channel-safety: ok, per the doc comment above.
    if inbox.send(event).await.is_err() {
        tracing::trace!("QUIC session already gone");
    }
}

/// Run `task`. If it panics, count that and raise the same panic again, so the
/// runtime sees what it saw before.
async fn report_panics(remote: SocketAddr, task: impl Future<Output = ()>) {
    use futures::FutureExt;
    if let Err(payload) = std::panic::AssertUnwindSafe(task).catch_unwind().await {
        TRANSPORT_METRICS.record_quic_upgrade(QuicUpgradeOutcome::TaskPanicked, remote);
        std::panic::resume_unwind(payload);
    }
}

/// Forward a path's control frames, and its end, to the session's driver.
fn spawn_pump(
    attempt: u32,
    remote: SocketAddr,
    connection: quinn::Connection,
    mut controls: mpsc::Receiver<Bytes>,
    hub: Arc<QuicUpgrades>,
    inbox: mpsc::Sender<SessionEvent>,
) -> JoinHandle<()> {
    GlobalExecutor::spawn(report_panics(remote, async move {
        let mut open = true;
        loop {
            crate::deterministic_select! {
                frame = controls.recv(), if open => {
                    match frame {
                        Some(payload) => {
                            report(&inbox, SessionEvent::ControlFrame { attempt, payload }).await;
                        }
                        None => open = false,
                    }
                },
                reason = connection.closed() => {
                    let kind = hub.endpoint.error_kind(reason);
                    report(&inbox, SessionEvent::PathClosed { attempt, kind }).await;
                    return;
                },
            }
        }
    }))
}

/// Ends the session when the driver stops for any reason: the connection dropped
/// it, or it panicked, in which case the path must not outlive it.
struct EndOnExit(Arc<Session>);

impl Drop for EndOnExit {
    fn drop(&mut self) {
        self.0.end();
    }
}

/// Run one session's machine until the connection drops it.
async fn drive<S: Socket, T: TimeSource>(
    session: Arc<Session>,
    mut inbox: mpsc::Receiver<SessionEvent>,
    sender: Arc<UdpSender<S, T>>,
    time: T,
) {
    let _end = EndOnExit(Arc::clone(&session));
    let mut availability = session.hub.endpoint.availability();
    let mut watching_endpoint = true;
    let mut timer: Option<(u64, crate::simulation::BoxedSleep)> = None;
    let mut declines = DeclineGate::default();
    loop {
        let deadline = session.deadline_nanos();
        if timer.as_ref().map(|(at, _)| *at) != deadline {
            timer = deadline.map(|at| (at, time.sleep_until(at)));
        }
        let armed = timer.is_some();
        let sends = crate::deterministic_select! {
            event = inbox.recv() => {
                match event {
                    Some(event) => session.handle(event),
                    // The session holds a sender, so this does not happen while
                    // it is alive.
                    None => return,
                }
            },
            availability = availability.not_up(), if watching_endpoint => {
                watching_endpoint = false;
                session.take(Event::EndpointNotUp(availability))
            },
            _ = std::future::poll_fn(|cx| match timer.as_mut() {
                Some((_, sleep)) => sleep.as_mut().poll(cx),
                None => std::task::Poll::Pending,
            }), if armed => {
                timer = None;
                session.take(Event::Tick)
            },
        };
        let mut sends = VecDeque::from(sends);
        while let Some(send) = sends.pop_front() {
            match send {
                UdpSend::Offer { attempt, caps } => {
                    // The session may have been ended by a newer one, from another
                    // task, since the step that asked for this. The check is not
                    // atomic with the send, so one Offer per attempt can still go
                    // out for a session just ended. Its allow-set entry is gone,
                    // so the peer's dial fails as after a lost datagram.
                    if !session.attempt_is_live(attempt) {
                        continue;
                    }
                    let offer = UpgradeControl::Offer { attempt, caps };
                    session.note(|| format!("sent {offer:?}"));
                    match sender.send_upgrade(offer).await {
                        // Before the driver reads the inbox again, so no reply
                        // to this offer can be stepped first.
                        Ok(()) => sends.extend(session.take(Event::OfferSent { attempt })),
                        // No `OfferSent`, so the machine's Offer deadline still
                        // runs: a send that failed here is charged as `NoReply`.
                        Err(error) => {
                            tracing::debug!(%error, attempt, "QUIC upgrade offer not sent");
                        }
                    }
                }
                UdpSend::Reply(control) => {
                    if matches!(control, UpgradeControl::Decline { .. })
                        && !declines.admit(time.now_nanos())
                    {
                        session.note(|| format!("held back {control:?}"));
                        continue;
                    }
                    if let UpgradeControl::Decline { reason, .. } = control {
                        session.count_decline_sent(reason);
                    }
                    session.note(|| format!("sent {control:?}"));
                    if let Err(error) = sender.send_upgrade(control).await {
                        tracing::debug!(%error, ?control, "QUIC upgrade reply not sent");
                    }
                }
            }
        }
    }
}

/// How a new connection joins its node's upgrades. With QUIC off, or with an
/// endpoint that could not be built, it holds no upgrades. Holds them weakly: the
/// listener owns them, and a handler must not keep the endpoint alive after it.
/// Clones share one place: when the node rebuilds its endpoint
/// (`quic::rebuild`) the listener points it at the new upgrades
/// ([`Self::replace`]), and every clone sees them.
#[derive(Clone, Default)]
pub(in crate::transport) struct UpgradeSite {
    upgrades: Arc<parking_lot::RwLock<Weak<QuicUpgrades>>>,
    #[cfg(any(test, feature = "testing"))]
    trace: Option<super::sim_trace::NodeTrace>,
}

impl UpgradeSite {
    pub(in crate::transport) fn new(
        upgrades: Option<&Arc<QuicUpgrades>>,
        #[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
        local_addr: SocketAddr,
    ) -> Self {
        Self {
            upgrades: Arc::new(parking_lot::RwLock::new(
                upgrades.map_or_else(Weak::new, Arc::downgrade),
            )),
            #[cfg(any(test, feature = "testing"))]
            trace: crate::transport::in_memory_socket::quic_upgrade_trace_at(local_addr),
        }
    }

    pub(in crate::transport) fn upgrades(&self) -> Option<Arc<QuicUpgrades>> {
        self.upgrades.read().upgrade()
    }

    /// Point this site, and every clone of it, at `upgrades`: those of an
    /// endpoint the node built in place of a dead one (`quic::rebuild`).
    pub(in crate::transport) fn replace(&self, upgrades: Option<&Arc<QuicUpgrades>>) {
        *self.upgrades.write() = upgrades.map_or_else(Weak::new, Arc::downgrade);
    }

    /// Where this node's upgrade messages are recorded for a test.
    #[cfg(any(test, feature = "testing"))]
    pub(in crate::transport) fn trace(&self) -> Option<super::sim_trace::NodeTrace> {
        self.trace.clone()
    }
}

/// A connection's QUIC upgrade: the path, once there is one, and what drives it.
/// A field of `PeerConnection`, declared before its inbound budget, so the path
/// on that budget goes first. Dropping this ends the session.
pub(in crate::transport) struct QuicPathState {
    session: Arc<Session>,
    driver: JoinHandle<()>,
}

impl QuicPathState {
    /// Whether this session paces its paths' data sends.
    #[cfg(test)]
    pub(in crate::transport) fn paces_data(&self) -> bool {
        self.session.pacer.is_some()
    }

    /// The pacer this session gives its paths, if any.
    #[cfg(test)]
    pub(in crate::transport) fn pacer(&self) -> Option<Arc<dyn SendPacer>> {
        self.session.pacer.clone()
    }

    /// An upgrade message arrived on the UDP session. Never waits: `recv` calls
    /// this. A message dropped on a full inbox costs what a lost datagram costs,
    /// and the machine's deadlines cover that.
    pub(in crate::transport) fn on_upgrade(&self, control: UpgradeControl) {
        if let Err(error) = self.session.inbox.try_send(SessionEvent::Upgrade(control)) {
            if matches!(error, mpsc::error::TrySendError::Full(_)) {
                TRANSPORT_METRICS
                    .record_quic_upgrade(QuicUpgradeOutcome::InboxOverflow, self.session.remote);
            }
            let count = self
                .session
                .hub
                .inbox_overflow
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            if count == 1 || count % 1024 == 0 {
                tracing::warn!(
                    peer = %self.session.remote,
                    dropped = count,
                    full = matches!(error, mpsc::error::TrySendError::Full(_)),
                    "QUIC upgrade inbox refused a message; dropping it"
                );
            }
        }
    }

    /// The node promoted this connection under `key` and the transport took it.
    pub(in crate::transport) fn promote(&self, key: TransportPublicKey) {
        self.session.promote(key);
    }

    /// Hand the driver what a path's pump hands it for a control frame, and the
    /// path's end.
    #[cfg(test)]
    pub(in crate::transport) fn inject_quic_inbound(&self) {
        for event in [
            SessionEvent::ControlFrame {
                attempt: 1,
                payload: Bytes::from_static(&[1, 0, 0, 0, 0, 1, 0, 0, 0, 0]),
            },
            SessionEvent::PathClosed {
                attempt: 1,
                kind: QuicErrorKind::TimedOut,
            },
        ] {
            assert!(self.session.inbox.try_send(event).is_ok());
        }
    }

    /// See [`Session::data_route`].
    pub(in crate::transport) fn data_route(&self) -> Option<DataRoute> {
        self.session.data_route()
    }

    /// The stamp the session's active path writes.
    #[cfg(test)]
    pub(in crate::transport) fn quic_receipt_nanos(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.session.quic_receipt_nanos)
    }

    /// The key this session was promoted under, if any.
    #[cfg(test)]
    pub(in crate::transport) fn promoted_key(&self) -> Option<TransportPublicKey> {
        self.session.state.lock().peer_key.clone()
    }
}

impl Drop for QuicPathState {
    fn drop(&mut self) {
        self.session.end();
        self.driver.abort();
    }
}
