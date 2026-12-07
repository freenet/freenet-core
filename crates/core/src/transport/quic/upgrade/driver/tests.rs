use super::*;
use crate::transport::crypto::TransportKeypair;

fn seed(failures: u32, retry_secs: u64) -> BackoffSeed {
    BackoffSeed {
        failures,
        retry_at: Duration::from_secs(retry_secs),
    }
}

fn store(entries: usize) -> SeedStore {
    SeedStore::new(NonZeroUsize::new(entries).unwrap())
}

/// The newer session's seed stands, whichever files first. A max merge would
/// keep the old session's count and undo the clear a stable path made.
#[test]
fn an_older_session_never_replaces_a_newer_sessions_seed() {
    let key = TransportKeypair::new().public().clone();
    let mut seeds = store(4);
    seeds.file(&key, 2, seed(0, 0));
    seeds.file(&key, 1, seed(5, 3000));
    assert_eq!(seeds.seed_for(&key), seed(0, 0));
    seeds.file(&key, 3, seed(1, 60));
    assert_eq!(seeds.seed_for(&key), seed(1, 60));
    seeds.file(&key, 3, seed(2, 120));
    assert_eq!(seeds.seed_for(&key), seed(2, 120), "a session may refile");
}

/// The store never holds more than its limit, and the least recently used key
/// goes first. A key it lost reads as no backoff.
#[test]
fn the_store_is_bounded_and_evicts_the_least_recently_used() {
    let keys: Vec<_> = (0..4)
        .map(|_| TransportKeypair::new().public().clone())
        .collect();
    let mut seeds = store(2);
    seeds.file(&keys[0], 1, seed(1, 1));
    seeds.file(&keys[1], 2, seed(2, 2));
    assert_eq!(seeds.seed_for(&keys[0]), seed(1, 1), "refreshes keys[0]");
    seeds.file(&keys[2], 3, seed(3, 3));
    assert_eq!(seeds.filed.len(), 2);
    assert_eq!(seeds.seed_for(&keys[1]), BackoffSeed::default());
    assert_eq!(seeds.seed_for(&keys[0]), seed(1, 1));
    assert_eq!(seeds.seed_for(&keys[2]), seed(3, 3));
    for key in &keys {
        seeds.file(key, 9, seed(9, 9));
        assert!(seeds.filed.len() <= 2);
    }
}

// A session's step is exercised here with no driver and a clock the test moves;
// the simulation tests run the whole thing.

use crate::config::GlobalRng;
use crate::transport::quic::QuicAvailability;
use crate::transport::quic::breaker::BreakerOutcome;
use crate::transport::quic::path::QuicInbound;
use crate::transport::quic::tests::{Pair, SEED, bounded, drive, pair, pair_with};
use crate::transport::quic::upgrade::machine::{BACKOFF_MIN, OFFER_TIMEOUT};
use crate::transport::quic::upgrade::policy::QuicPolicyConfig;
use crate::transport::symmetric_message::QUIC_UPGRADE_NEGOTIATES_IN;

pub(in crate::transport) struct Harness {
    pair: Pair,
    hub: Arc<QuicUpgrades>,
    /// The peer's address and key, as the hub's node knows them.
    remote: SocketAddr,
    pub(in crate::transport) peer: TransportPublicKey,
    /// The clock of every session of the hub, in nanoseconds.
    now: Arc<AtomicU64>,
    /// What each session's paths deliver, kept open as a connection keeps it.
    inboxes: std::sync::Mutex<Vec<QuicDataInbox>>,
    /// Where the hub's paths keep their node-wide counts.
    counters: &'static crate::transport::metrics::QuicDataCounters,
    /// What each session sent on UDP from a path's queue.
    udp: Arc<RecordingUdp>,
    /// What each new session paces its data with, as a connection under a
    /// bandwidth limit passes it.
    pacer: Option<Arc<dyn SendPacer>>,
}

/// A UDP session that records the shorts it is given.
#[derive(Default)]
struct RecordingUdp {
    shorts: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl UdpShorts for RecordingUdp {
    fn send_short(
        &self,
        payload: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), crate::transport::TransportError>> + Send + '_>>
    {
        self.shorts.lock().unwrap().push(payload);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Never moved out of, so a test body that names one field captures the
/// whole value. Without it, an `async move` block naming only some fields
/// (Rust 2021 disjoint capture) drops `pair` when the block is built, and
/// `Pair`'s drop stops the socket pumps: nothing more is delivered (#6211).
impl Drop for Harness {
    fn drop(&mut self) {}
}

impl Harness {
    /// A hub whose node has the higher key, so its sessions are servers.
    pub(in crate::transport) async fn server(network: &str) -> Self {
        Self::server_with(network, "shadow", None).await
    }

    /// [`Self::server`] in this mode, with this `quic-data-percent`.
    async fn server_with(network: &str, mode: &str, data_percent: Option<&str>) -> Self {
        Self::server_with_policy(
            network,
            mode,
            data_percent,
            None,
            BreakerOutcome::NotConsulted,
            None,
        )
        .await
    }

    /// [`Self::server`] with explicit mode, `quic-data-percent`, `quic-max-paths`,
    /// breaker outcome, and optional availability override.
    async fn server_with_policy(
        network: &str,
        mode: &str,
        data_percent: Option<&str>,
        max_paths: Option<&str>,
        breaker: BreakerOutcome,
        availability_override: Option<crate::transport::quic::QuicAvailabilityWatch>,
    ) -> Self {
        let net = crate::transport::test_net::subnet();
        let (a_addr, b_addr) = (net.addr(1), net.addr(2));
        let pair = pair(network, a_addr, b_addr, None).await;
        let a_is_higher = pair.a_keys.public() > pair.b_keys.public();
        let (endpoint, local, remote, peer) = if a_is_higher {
            (&pair.a, &pair.a_keys, b_addr, pair.b_keys.public())
        } else {
            (&pair.b, &pair.b_keys, a_addr, pair.a_keys.public())
        };
        let mut config: crate::config::NetworkApiConfig = toml::from_str("").expect("defaults");
        config.transport_quic = Some(mode.to_string());
        config.quic_data_percent = data_percent.map(str::to_string);
        config.quic_max_paths = max_paths.map(str::to_string);
        let availability = availability_override.unwrap_or_else(|| {
            let avail = endpoint.availability();
            assert_eq!(avail.get(), QuicAvailability::Up);
            avail
        });
        let policy = QuicPolicy::from_config(QuicPolicyConfig::new(&config, breaker), availability);
        let mut hub = QuicUpgrades::new(
            endpoint.clone(),
            policy,
            local.public().clone(),
            PathClock::Virtual(pair.time.clone()),
            crate::transport::quic::config::QuicRateLimit::new(None, None),
            None,
        );
        let counters: &'static _ =
            Box::leak(Box::new(crate::transport::metrics::QuicDataCounters::new()));
        Arc::get_mut(&mut hub)
            .expect("the hub is not shared yet")
            .test_counters = Some(counters);
        let peer = peer.clone();
        Self {
            pair,
            hub,
            remote,
            peer,
            now: Arc::new(AtomicU64::new(0)),
            inboxes: std::sync::Mutex::new(Vec::new()),
            counters,
            udp: Arc::default(),
            pacer: None,
        }
    }

    /// How a connection joins this hub, with a driver of its own.
    /// The virtual clock the hub's paths run on (`PathClock::Virtual`).
    pub(in crate::transport) fn time(&self) -> VirtualTime {
        self.pair.time.clone()
    }

    pub(in crate::transport) fn site(&self) -> UpgradeSite {
        UpgradeSite::new(Some(&self.hub), self.remote)
    }

    fn session(&self) -> (Arc<Session>, mpsc::Receiver<SessionEvent>) {
        let (inbox, inbox_rx) = mpsc::channel(SESSION_INBOX_CAPACITY);
        let id = self.hub.next_session.fetch_add(1, Ordering::Relaxed);
        self.hub.routes.insert(self.remote, (id, inbox.clone()));
        let now = self.now.clone();
        let (data, data_inbox) = data_channels();
        self.inboxes.lock().unwrap().push(data_inbox);
        let session = Arc::new(Session {
            id,
            remote: self.remote,
            remote_version: Some(QUIC_UPGRADE_NEGOTIATES_IN),
            hub: Arc::clone(&self.hub),
            inbox,
            budget: SharedInboundBudget::new(16, 1 << 20),
            data,
            udp: self.udp.clone(),
            pacer: self.pacer.clone(),
            routed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            quic_receipt_nanos: Arc::new(AtomicU64::new(0)),
            now: Arc::new(move || Duration::from_nanos(now.load(Ordering::Relaxed))),
            state: Mutex::new(SessionState {
                machine: UpgradeMachine::new(self.hub.local_key.clone()),
                attempt: None,
                peer_key: None,
                ended: false,
                setup_started: None,
                close_record: None,
                fallback_labels: VecDeque::new(),
            }),
        });
        (session, inbox_rx)
    }

    fn set_now(&self, at: Duration) {
        self.now.store(at.as_nanos() as u64, Ordering::Relaxed);
    }

    /// `session` makes an offer and it times out, which charges it.
    fn fail_one_offer(&self, session: &Session) {
        let at = Duration::from_nanos(session.deadline_nanos().expect("a server's first offer"));
        self.set_now(at);
        let sends = session.take(Event::Tick);
        assert!(
            matches!(sends.as_slice(), [UdpSend::Offer { .. }]),
            "{sends:?}"
        );
        assert_eq!(self.hub.policy.permits().in_use(), 1);
        self.set_now(at + OFFER_TIMEOUT);
        assert!(session.take(Event::Tick).is_empty());
        assert_eq!(self.hub.policy.permits().in_use(), 0);
    }

    fn seed_of(&self, session: &Session) -> Option<BackoffSeed> {
        session.state.lock().machine.backoff_seed()
    }
}

/// A raw connection between two endpoints, with a path on each end. `ours` is
/// built as a node builds one, on the given budget and channels; `peer` is a test
/// path with no negotiation, so it sends data. For tests of what a path delivers.
pub(in crate::transport) struct DataPath {
    pub(in crate::transport) time: VirtualTime,
    _pair: Pair,
    peer: QuicPath,
    peer_inbound: QuicInbound,
    ours: Option<Arc<QuicPath>>,
    _controls: mpsc::Receiver<Bytes>,
}

impl DataPath {
    pub(in crate::transport) fn peer(&self) -> &QuicPath {
        &self.peer
    }

    pub(in crate::transport) fn peer_inbound(&mut self) -> &mut QuicInbound {
        &mut self.peer_inbound
    }

    /// The address the peer sends from.
    pub(in crate::transport) fn peer_addr(&self) -> SocketAddr {
        self._pair.a_addr
    }

    pub(in crate::transport) fn ours_handle(&self) -> Arc<QuicPath> {
        Arc::clone(self.ours.as_ref().expect("the path has not ended"))
    }

    pub(in crate::transport) fn ours(&self) -> &QuicPath {
        self.ours.as_ref().expect("the path has not ended")
    }

    /// Close the node's path and let go of it, as a session does.
    pub(in crate::transport) fn end_ours(&mut self) {
        let path = self.ours.take().expect("the path has not ended");
        path.close(QuicCloseCode::Downgrade);
    }
}

/// See the `Drop` on [`NativeServer`]: it keeps `_pair`, and with it the
/// socket pumps, alive for as long as a test body uses any field.
impl Drop for DataPath {
    fn drop(&mut self) {}
}

pub(in crate::transport) async fn data_path(
    network: &str,
    limits: QuicPathLimits,
    budget: SharedInboundBudget,
    data: QuicDataSenders,
) -> DataPath {
    data_path_to(network, limits, QuicPathLimits::DEFAULT, budget, data).await
}

/// [`data_path`] to a peer with `peer_limits`.
pub(in crate::transport) async fn data_path_to(
    network: &str,
    limits: QuicPathLimits,
    peer_limits: QuicPathLimits,
    budget: SharedInboundBudget,
    data: QuicDataSenders,
) -> DataPath {
    data_path_with(network, limits, peer_limits, budget, data, false).await
}

/// [`data_path`] on a multi-thread runtime.
pub(in crate::transport) async fn data_path_on_threads(
    network: &str,
    budget: SharedInboundBudget,
    data: QuicDataSenders,
) -> DataPath {
    let limits = QuicPathLimits::DEFAULT;
    data_path_with(network, limits, limits, budget, data, true).await
}

async fn data_path_with(
    network: &str,
    limits: QuicPathLimits,
    peer_limits: QuicPathLimits,
    budget: SharedInboundBudget,
    data: QuicDataSenders,
    on_threads: bool,
) -> DataPath {
    let (pair, client, server) = handshake(network, on_threads, None).await;
    let time = pair.time.clone();
    let (peer, peer_inbound) = QuicPath::with_limits(client, time.clone(), peer_limits);
    let (ours, controls) =
        QuicPath::with_budget(server, time.clone(), limits, budget, data, None, None);
    DataPath {
        time,
        _pair: pair,
        peer,
        peer_inbound,
        ours: Some(Arc::new(ours)),
        _controls: controls,
    }
}

/// A connection from the peer (`a`, the client) to the node (`b`).
/// `idle_timeout` replaces the clock's for both endpoints.
async fn handshake(
    network: &str,
    on_threads: bool,
    idle_timeout: Option<Duration>,
) -> (Pair, QuicConnection, QuicConnection) {
    let net = crate::transport::test_net::subnet();
    let (a_addr, b_addr) = (net.addr(1), net.addr(2));
    let settings = crate::transport::quic::config::QuicSettings {
        idle_timeout,
        ..crate::transport::quic::tests::settings()
    };
    let pair = pair_with(network, a_addr, b_addr, None, settings).await;
    let permit = pair
        .b
        .allow_peer(a_addr, pair.a_keys.public())
        .expect("allowed");
    let (a, b) = (pair.a.clone(), pair.b.clone());
    let b_key = pair.b_keys.public().clone();
    let handshake = async move {
        let (client, server) = tokio::join!(a.connect(b_addr, &b_key), async {
            b.accept().await.expect("an attempt").establish().await
        });
        (client.expect("client"), server.expect("server"))
    };
    let limit = Duration::from_secs(30);
    let (client, server) = if on_threads {
        crate::transport::quic::tests::drive_on_threads(&pair.time, limit, handshake).await
    } else {
        drive(&pair.time, limit, handshake).await
    };
    drop(permit);
    (pair, client, server)
}

/// The peer's side of a connection whose node side is left unwrapped, for a
/// node that builds its own path (a QUIC-native connection).
pub(in crate::transport) struct NativeServer {
    pub(in crate::transport) time: VirtualTime,
    _pair: Pair,
    /// The peer's path, which carries data.
    pub(in crate::transport) peer: QuicPath,
    pub(in crate::transport) peer_inbound: QuicInbound,
    /// The key the peer proved in the handshake.
    pub(in crate::transport) peer_key: TransportPublicKey,
}

/// Never moved out of, so a test body that uses one field keeps the whole
/// value. Without it, an `async move` block that names only `peer` captures
/// only that field (Rust 2021 disjoint capture), `_pair` is dropped when the
/// block is built, and its drop stops the socket pumps: nothing more is
/// delivered on the connection.
impl Drop for NativeServer {
    fn drop(&mut self) {}
}

/// A connection to the node, with the peer's path built from `peer_limits`
/// and enabled for data, and the node's connection returned unwrapped.
/// `idle_timeout` replaces the clock's (24 h on VirtualTime, which also turns
/// keepalive off, so a connection with no traffic idles out at it).
pub(in crate::transport) async fn native_server(
    network: &str,
    peer_limits: QuicPathLimits,
    idle_timeout: Option<Duration>,
) -> (NativeServer, QuicConnection) {
    let (pair, client, server) = handshake(network, false, idle_timeout).await;
    let time = pair.time.clone();
    let peer_key = pair.a_keys.public().clone();
    let (peer, peer_inbound) = QuicPath::with_limits(client, time.clone(), peer_limits);
    peer.enable_data();
    (
        NativeServer {
            time,
            _pair: pair,
            peer,
            peer_inbound,
            peer_key,
        },
        server,
    )
}

/// Set up with `prepare`, then drive its test on the virtual clock it returns, under
/// the QUIC tests' watchdog.
pub(in crate::transport) fn run_bounded<P, PF, F>(prepare: P)
where
    P: FnOnce() -> PF + Send + 'static,
    PF: Future<Output = (VirtualTime, F)>,
    F: Future<Output = ()> + Send + 'static,
{
    bounded(move || async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let (time, test) = prepare().await;
        drive(&time, Duration::from_secs(600), test).await;
    });
}

/// The promotion of a new session of a key ends the older one first, which closes
/// out its attempt and files its seed, so the new machine starts with that backoff.
/// Dropping the older session's connection may come later than this, or never.
#[test]
fn a_new_promotion_ends_the_older_session_and_takes_its_backoff() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-order").await;
        let (older, _older_rx) = h.session();
        older.promote(h.peer.clone());
        h.fail_one_offer(&older);
        let left = h.seed_of(&older).expect("promoted, so it took a seed");
        assert_eq!(left.failures, 1);
        assert!(left.retry_at > Duration::from_nanos(h.now.load(Ordering::Relaxed)));

        let (newer, _newer_rx) = h.session();
        newer.promote(h.peer.clone());
        assert!(older.state.lock().ended, "the older session is ended");
        assert_eq!(
            h.seed_of(&newer),
            Some(left),
            "the new machine has the backoff of the old one"
        );
        assert_eq!(
            newer.deadline_nanos(),
            Some(left.retry_at.as_nanos() as u64),
            "the backoff is longer than the first offer's delay"
        );
        assert!(left.retry_at >= BACKOFF_MIN.mul_f64(0.8));
    });
}

/// A session promoted after a newer one of the same key is the older of the two:
/// it ends, files nothing and leaves the newer one in place.
#[test]
fn an_older_session_promoted_late_ends_itself() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-late").await;
        let (older, _older_rx) = h.session();
        let (newer, _newer_rx) = h.session();
        newer.promote(h.peer.clone());
        h.fail_one_offer(&newer);
        let left = h.seed_of(&newer);
        older.promote(h.peer.clone());
        assert!(older.state.lock().ended);
        assert!(!newer.state.lock().ended, "the newer session is untouched");
        assert_eq!(h.seed_of(&older), None, "it took no seed");
        assert_eq!(h.seed_of(&newer), left);
        let held = h.hub.by_key.get(&h.peer).unwrap().upgrade().unwrap();
        assert_eq!(held.id, newer.id);
    });
}

/// Ending a session removes its route and key entry, and returns what its attempt
/// held. Ending one replaced at its address leaves the replacement's entries.
#[test]
fn ending_a_session_cleans_every_map_and_only_its_own_entries() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-clean").await;
        let (older, _older_rx) = h.session();
        let (newer, _newer_rx) = h.session();
        newer.promote(h.peer.clone());
        older.end();
        assert_eq!(h.hub.routes.get(&h.remote).unwrap().0, newer.id);
        assert!(h.hub.by_key.contains_key(&h.peer));

        let at = Duration::from_nanos(newer.deadline_nanos().unwrap());
        h.set_now(at);
        assert_eq!(newer.take(Event::Tick).len(), 1, "offered");
        assert_eq!(h.hub.policy.permits().in_use(), 1);
        newer.end();
        assert!(h.hub.routes.is_empty());
        assert!(h.hub.by_key.is_empty());
        assert_eq!(h.hub.policy.permits().in_use(), 0);
        assert!(newer.state.lock().attempt.is_none());
        newer.end();
        assert_eq!(newer.deadline_nanos(), None, "ended, so never a tick again");
    });
}

/// An `Offer` not yet sent is dropped when its attempt is torn down in the same
/// batch of actions, and one a newer session's `end` overtakes is seen by the check
/// the driver makes just before the send.
#[test]
fn a_torn_down_attempt_sends_no_offer() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-deferred").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        let mut state = session.state.lock();
        let sends = session.apply(
            &mut state,
            vec![
                Action::AllowPeerThenOffer {
                    attempt: 7,
                    caps: 0,
                },
                Action::TearDown {
                    attempt: 7,
                    code: QuicCloseCode::Downgrade,
                },
            ],
        );
        assert!(sends.is_empty(), "{sends:?}");
        assert!(state.attempt.is_none());
        drop(state);

        let at = Duration::from_nanos(session.deadline_nanos().unwrap());
        h.set_now(at);
        let sends = session.take(Event::Tick);
        let [UdpSend::Offer { attempt, .. }] = sends.as_slice() else {
            panic!("{sends:?}");
        };
        assert!(session.attempt_is_live(*attempt));
        session.end();
        assert!(!session.attempt_is_live(*attempt));
    });
}

/// A connection for anything but the live attempt is closed, not adopted: attempt
/// ids restart per session, so it may belong to another one.
#[test]
fn a_connection_for_no_live_attempt_is_closed() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-stale").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        let permit = h
            .pair
            .b
            .allow_peer(h.pair.a_addr, h.pair.a_keys.public())
            .unwrap();
        let (a, b) = (h.pair.a.clone(), h.pair.b.clone());
        let (b_addr, b_key) = (h.pair.b_addr, h.pair.b_keys.public().clone());
        let (client, _server) = drive(&h.pair.time, Duration::from_secs(30), async move {
            let (client, server) = tokio::join!(a.connect(b_addr, &b_key), async {
                b.accept().await.expect("an attempt").establish().await
            });
            (client.expect("client"), server.expect("server"))
        })
        .await;
        drop(permit);
        let quinn = client.inner().clone();
        assert!(quinn.close_reason().is_none());
        let sends = session.handle(SessionEvent::Connected {
            attempt: 9,
            connection: client,
        });
        assert!(sends.is_empty());
        assert!(quinn.close_reason().is_some(), "closed at once");
        assert!(session.state.lock().attempt.is_none());
    });
}

/// A dial that connects after its session ended is closed with SESSION_ENDED,
/// as the session's own end closes a path.
#[test]
fn a_connection_after_the_session_ended_closes_with_session_ended() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-late-dial").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        let permit = h
            .pair
            .b
            .allow_peer(h.pair.a_addr, h.pair.a_keys.public())
            .unwrap();
        let (a, b) = (h.pair.a.clone(), h.pair.b.clone());
        let (b_addr, b_key) = (h.pair.b_addr, h.pair.b_keys.public().clone());
        let (client, _server) = drive(&h.pair.time, Duration::from_secs(30), async move {
            let (client, server) = tokio::join!(a.connect(b_addr, &b_key), async {
                b.accept().await.expect("an attempt").establish().await
            });
            (client.expect("client"), server.expect("server"))
        })
        .await;
        drop(permit);
        session.end();
        let quinn = client.inner().clone();
        let sent_before = TRANSPORT_METRICS.quic_close_sent_to(b_addr).len();
        let sends = session.handle(SessionEvent::Connected {
            attempt: 1,
            connection: client,
        });
        assert!(sends.is_empty());
        assert!(quinn.close_reason().is_some(), "closed at once");
        assert_eq!(
            TRANSPORT_METRICS.quic_close_sent_to(b_addr)[sent_before..],
            [QuicCloseCode::SessionEnded]
        );
    });
}

/// `PeerConnection` declares its QUIC path before the inbound budget the path
/// charges, so its fields drop in that order (budget case (d)).
#[test]
fn quic_path_state_is_declared_before_the_budget() {
    let source = include_str!("../../../peer_connection.rs");
    let (_, rest) = source
        .split_once("pub struct PeerConnection<")
        .expect("the struct");
    let (body, _) = rest.split_once("\n}\n").expect("the struct's end");
    let at = |field: &str| {
        body.find(&format!("\n    {field}:"))
            .unwrap_or_else(|| panic!("no field {field}"))
    };
    assert!(at("quic_path") < at("inbound_budget"));
}

/// A routed attempt becomes a path in shadow mode: the handshake finishes in a task,
/// `Ready` goes out on it, and a data frame from the peer is refused, so nothing
/// reaches the channels and the budget is not charged.
#[test]
fn a_routed_attempt_becomes_a_shadow_path() {
    use crate::transport::quic::control::QuicControl;
    use crate::transport::quic::path::QuicInboundOutcome;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-path").await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let session_for_task = Arc::clone(&session);
        let (peer_path, mut peer_inbound, refused, charged) =
            drive(&h.pair.time, Duration::from_secs(60), async move {
                let (peer_path, peer_inbound, _inbox) = up.await;
                // Acked or stopped, it does not matter: a sent message is not
                // a delivered one.
                let _outcome = peer_path
                    .send_short_bounded(&time, Duration::from_secs(5), b"data")
                    .await;
                time.sleep(Duration::from_secs(1)).await;
                let state = session_for_task.state.lock();
                let live = state.attempt.as_ref().unwrap().path.as_ref().unwrap();
                let refused = live
                    .stats()
                    .count(QuicInboundOutcome::RefusedNotAcceptingData);
                assert_eq!(live.stats().count(QuicInboundOutcome::DeliveredShort), 0);
                let charged = session_for_task.budget.lock().stream_count();
                drop(state);
                (peer_path, peer_inbound, refused, charged)
            })
            .await;
        assert_eq!(refused, 1, "the data frame is refused, and counted");
        assert_eq!(charged, 0, "and not charged");
        let payload = peer_inbound.controls.try_recv().expect("Ready arrived");
        assert_eq!(
            peer_path.decode_control(&payload),
            Ok(QuicControl::Ready { attempt, caps: 0 }),
            "a shadow node says nothing: it never carries data"
        );
    });
}

/// Offers, routes the peer's dial through the Retry and returns the peer's path,
/// with the session's in `Confirming`. Run it under `drive`.
fn path_up(
    h: &Harness,
    session: &Arc<Session>,
    mut inbox: mpsc::Receiver<SessionEvent>,
) -> impl Future<Output = (QuicPath, QuicInbound, mpsc::Receiver<SessionEvent>)> + use<> {
    let local_is_a = h.pair.a_keys.public() > h.pair.b_keys.public();
    let (ours, theirs, our_addr, our_key) = if local_is_a {
        (&h.pair.a, &h.pair.b, h.pair.a_addr, h.pair.a_keys.public())
    } else {
        (&h.pair.b, &h.pair.a, h.pair.b_addr, h.pair.b_keys.public())
    };
    let (ours, theirs, our_key) = (ours.clone(), theirs.clone(), our_key.clone());
    let time = h.pair.time.clone();
    let hub = Arc::clone(&h.hub);
    let session = Arc::clone(session);
    async move {
        let client = tokio::spawn(async move { theirs.connect(our_addr, &our_key).await });
        hub.route(ours.accept().await.expect("an attempt"));
        loop {
            let event = inbox.recv().await.expect("the session lives");
            let retried = matches!(event, SessionEvent::Incoming(_));
            assert!(session.handle(event).is_empty());
            if retried {
                break;
            }
        }
        hub.route(ours.accept().await.expect("the attempt with its token"));
        while session
            .state
            .lock()
            .attempt
            .as_ref()
            .is_none_or(|held| held.path.is_none())
        {
            let event = inbox.recv().await.expect("the session lives");
            assert!(session.handle(event).is_empty());
        }
        let client = client.await.unwrap().expect("client handshake");
        let (peer_path, peer_inbound) = QuicPath::new(client, time.clone());
        (peer_path, peer_inbound, inbox)
    }
}

/// A promoted server session up to its first offer.
fn offered(h: &Harness, session: &Arc<Session>) -> u32 {
    session.promote(h.peer.clone());
    h.set_now(Duration::from_nanos(session.deadline_nanos().unwrap()));
    let sends = session.take(Event::Tick);
    let [UdpSend::Offer { attempt, .. }] = sends[..] else {
        panic!("{sends:?}");
    };
    attempt
}

/// The peer's `ReadyAck` reaches the session's driver.
fn ready_ack(session: &Session, attempt: u32, caps: u32) {
    use crate::transport::quic::control::QuicControl;
    let payload = Bytes::copy_from_slice(&QuicControl::ReadyAck { attempt, caps }.encode());
    let event = SessionEvent::ControlFrame { attempt, payload };
    assert!(session.handle(event).is_empty());
}

/// The driver acts on every (own bit, peer bit): what the path accepts follows
/// this node's bit from the moment the path exists, its `Ready` says so, and it
/// may send only once the peer's frame has the bit too. Mode `shadow` sets no bit
/// at any percentage. With no `quic-data-percent`, `prefer` takes the release's
/// share: 0 with no ramp start (the emergency-stop build), and with one set the
/// ramp's 5% before T0, so the bit then depends on the pair's bucket.
#[test]
fn a_path_follows_the_data_bits() {
    use crate::transport::quic::control::{QuicControl, caps};
    use crate::transport::quic::path::QuicInboundOutcome;
    use crate::transport::quic::upgrade::policy::RAMP_START_IS_SET;
    use crate::transport::quic::upgrade::slice::bucket;
    bounded(|| async move {
        // (seed, the pair's bucket under it when the row depends on it, mode,
        // quic-data-percent, peer caps, accepts, sends). Each row seeds its own
        // keys, so its bucket does not depend on the rows before it.
        for (seed, want_bucket, mode, percent, peer_caps, accepts, sends) in [
            (SEED, None, "prefer", Some("100"), caps::DATA, true, true),
            (SEED, None, "prefer", Some("100"), 0, true, false),
            (SEED, None, "prefer", Some("0"), caps::DATA, false, false),
            (SEED, None, "shadow", Some("100"), caps::DATA, false, false),
            // No quic-data-percent: the release's share. This harness's virtual
            // clock reads 1970, before any T0, and a time before T0 reads as
            // T0, so with a ramp start the share is 5%. A pair with bucket 51
            // is outside it, and one with bucket 2 is inside it. With no ramp
            // start the share is 0 and neither gets the bit.
            (SEED, Some(51), "prefer", None, caps::DATA, false, false),
            (
                4,
                Some(2),
                "prefer",
                None,
                caps::DATA,
                RAMP_START_IS_SET,
                RAMP_START_IS_SET,
            ),
        ] {
            let _seed = GlobalRng::seed_guard(seed);
            let case = format!("seed {seed:#x}, {mode} {percent:?}, peer {peer_caps}");
            let h = Harness::server_with("quic-driver-bits", mode, percent).await;
            if let Some(want) = want_bucket {
                assert_eq!(
                    bucket(h.pair.a_keys.public(), h.pair.b_keys.public()),
                    want,
                    "{case}: the seeded pair's bucket changed; pick a seed whose \
                     bucket is on the same side of 5%"
                );
            }
            let (session, inbox) = h.session();
            let attempt = offered(&h, &session);
            let up = path_up(&h, &session, inbox);
            let time = h.pair.time.clone();
            let session_for_task = Arc::clone(&session);
            let (peer_path, mut peer_inbound, delivered, refused) =
                drive(&h.pair.time, Duration::from_secs(60), async move {
                    let (peer_path, peer_inbound, inbox) = up.await;
                    let _outcome = peer_path
                        .send_short_bounded(&time, Duration::from_secs(5), b"early")
                        .await;
                    time.sleep(Duration::from_secs(1)).await;
                    let state = session_for_task.state.lock();
                    let live = state.attempt.as_ref().unwrap().path.as_ref().unwrap();
                    let refused = live
                        .stats()
                        .count(QuicInboundOutcome::RefusedNotAcceptingData);
                    let delivered = live.stats().count(QuicInboundOutcome::DeliveredShort);
                    drop(state);
                    drop(inbox);
                    (peer_path, peer_inbound, delivered, refused)
                })
                .await;
            assert_eq!(
                (delivered, refused),
                if accepts { (1, 0) } else { (0, 1) },
                "{case}: a frame before the peer's bit has arrived"
            );
            // A data-capable node (a share that is not fixed at 0) says it
            // recycles; the others say nothing.
            let data_capable = match percent {
                Some(p) => p != "0",
                None => crate::transport::quic::upgrade::policy::QUIC_DATA_RAMP_START.is_some(),
            };
            let recycles = if mode == "prefer" && data_capable {
                caps::RECYCLES
            } else {
                0
            };
            let want_caps = if accepts { caps::DATA } else { 0 } | recycles;
            let payload = peer_inbound.controls.try_recv().expect("Ready arrived");
            assert_eq!(
                peer_path.decode_control(&payload),
                Ok(QuicControl::Ready {
                    attempt,
                    caps: want_caps,
                }),
                "{case}"
            );
            let sends_data = |session: &Session| {
                let state = session.state.lock();
                let live = state.attempt.as_ref().unwrap().path.as_ref().unwrap();
                live.sends_data()
            };
            assert!(!sends_data(&session), "{case}: not before the peer's frame");
            assert!(session.data_route().is_none(), "{case}");
            ready_ack(&session, attempt, peer_caps);
            assert_eq!(sends_data(&session), sends, "{case}");
            assert_eq!(session.data_route().is_some(), sends, "{case}");
        }
    });
}

/// A path that ends stops taking sends at once, and what the session's route
/// holds goes on UDP from a worker that outlives the attempt: the attempt's tasks
/// are aborted, and nothing queued is lost. A peer's refusal takes the path off the
/// route the same way, with the path up.
#[test]
fn a_route_ends_with_its_path_and_what_it_holds_goes_on_udp() {
    use crate::transport::quic::control::caps;
    use crate::transport::quic::path::{NextStep, QuicSendError, SendFailure, SendKind, stop_code};
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server_with("quic-driver-route", "prefer", Some("100")).await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let (_peer_path, _peer_inbound, inbox) =
            drive(&h.pair.time, Duration::from_secs(60), async move {
                let up = up.await;
                time.sleep(Duration::from_secs(1)).await;
                up
            })
            .await;
        ready_ack(&session, attempt, caps::DATA);
        let route = session.data_route().expect("both bits");
        let path = Arc::downgrade(&route.path_handle());

        let refused = BoundedSend::Failed(SendFailure::Error(QuicSendError::Stopped(
            stop_code::NOT_ACCEPTING_DATA.into(),
        )));
        assert_eq!(
            route.path().settle(SendKind::Stream, &refused, false, 0),
            NextStep::SendOnUdp
        );
        assert!(
            session.data_route().is_none(),
            "a refused path takes no sends"
        );
        assert!(
            data_route_takes_no_lock(&session),
            "a refused route is off the fast path"
        );
        assert!(route.path().quinn_connection().close_reason().is_none());
        // The route still takes what a connection read a moment ago.
        for i in 0..10u8 {
            route.queue_short(vec![i]).expect("the queue has room");
        }
        session.end();
        assert!(session.data_route().is_none());
        let time = h.pair.time.clone();
        let udp = Arc::clone(&h.udp);
        drive(&h.pair.time, Duration::from_secs(60), async move {
            time.sleep(Duration::from_secs(1)).await;
            drop(inbox);
            let mut shorts = udp.shorts.lock().unwrap().clone();
            shorts.sort();
            assert_eq!(shorts, (0..10u8).map(|i| vec![i]).collect::<Vec<_>>());
        })
        .await;
        drop(route);
        let time = h.pair.time.clone();
        drive(&h.pair.time, Duration::from_secs(60), async move {
            time.sleep(Duration::from_secs(1)).await;
        })
        .await;
        assert!(
            path.upgrade().is_none(),
            "the worker ended and let the path go"
        );
    });
}

/// With the build constant at `false` the route of an upgraded path has no UDP
/// to hand what it holds to: after the path ends, what is queued is dropped and
/// counted, not sent on the session's UDP (`a_route_ends_with_its_path_and_what_it_holds_goes_on_udp`
/// is the same run with the constant true).
#[test]
fn with_no_udp_fallback_what_a_route_holds_when_its_path_ends_is_dropped() {
    use crate::transport::quic::control::caps;
    use crate::transport::quic::path::{QuicSendResult, SendKind};
    if !crate::transport::quic::breaker::run_with_no_udp_fallback(
        module_path!(),
        "with_no_udp_fallback_what_a_route_holds_when_its_path_ends_is_dropped",
    ) {
        return;
    }
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server_with("quic-driver-route-no-udp", "prefer", Some("100")).await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let (_peer_path, _peer_inbound, inbox) =
            drive(&h.pair.time, Duration::from_secs(60), async move {
                let up = up.await;
                time.sleep(Duration::from_secs(1)).await;
                up
            })
            .await;
        ready_ack(&session, attempt, caps::DATA);
        let route = session.data_route().expect("both bits");
        assert!(!route.path().udp_fallback());
        let path = route.path_handle();
        for i in 0..10u8 {
            route.queue_short(vec![i]).expect("the queue has room");
        }
        session.end();
        let time = h.pair.time.clone();
        let udp = Arc::clone(&h.udp);
        drive(&h.pair.time, Duration::from_secs(60), async move {
            time.sleep(Duration::from_secs(1)).await;
            drop(inbox);
            assert!(
                udp.shorts.lock().unwrap().is_empty(),
                "nothing goes on UDP when there is no UDP fallback"
            );
            assert_eq!(
                path.stats()
                    .send_count(SendKind::Short, QuicSendResult::Dropped),
                10,
                "each held short is counted dropped"
            );
        })
        .await;
    });
}

/// A path with both data bits counts once in `quic_enabled_data_paths` and in the
/// `quic_live_data_paths` gauge while its route lives, and a session that ends under it
/// counts by the path's age. A shadow path counts none of them.
#[test]
fn data_paths_are_counted_while_they_carry_data() {
    use crate::transport::quic::control::caps;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        for (peer_caps, carries) in [(caps::DATA, true), (0, false)] {
            let h = Harness::server_with("quic-driver-data-counts", "prefer", Some("100")).await;
            let (session, inbox) = h.session();
            let attempt = offered(&h, &session);
            let up = path_up(&h, &session, inbox);
            let time = h.pair.time.clone();
            let _up = drive(&h.pair.time, Duration::from_secs(60), async move {
                let up = up.await;
                time.sleep(Duration::from_secs(1)).await;
                up
            })
            .await;
            ready_ack(&session, attempt, peer_caps);
            let snap = h.counters.snapshot(false);
            assert_eq!(snap.data_enabled, u64::from(carries), "{peer_caps}");
            assert_eq!(snap.data_paths, u64::from(carries), "{peer_caps}");
            h.set_now(Duration::from_secs(120));
            session.end();
            let snap = h.counters.snapshot(true);
            assert_eq!(snap.data_paths, 0, "the route went with the session");
            let ended: u64 = snap.session_ended_with_data_path.iter().sum();
            assert_eq!(ended, u64::from(carries), "{peer_caps}");
            if carries {
                let lt_10m = crate::transport::metrics::QuicPathAge::Lt10M as usize;
                assert_eq!(snap.session_ended_with_data_path[lt_10m], 1);
            }
        }
    });
}

/// A path that ends counts its age in `quic_path_age_at_close_<label>`, except
/// when it was recycled for data: a recycle is no failure, and counted there it
/// would fill the short buckets through the ramp.
#[test]
fn a_recycle_for_data_is_not_counted_as_a_path_age() {
    use crate::transport::metrics::QuicPathAge;
    use crate::transport::quic::upgrade::machine::Action;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        for (code, counted) in [
            (QuicCloseCode::RecycleForData, false),
            (QuicCloseCode::Downgrade, true),
        ] {
            let h = Harness::server_with("quic-driver-recycle-age", "prefer", Some("100")).await;
            let (session, inbox) = h.session();
            let attempt = offered(&h, &session);
            let up = path_up(&h, &session, inbox);
            let time = h.pair.time.clone();
            let _up = drive(&h.pair.time, Duration::from_secs(60), async move {
                let up = up.await;
                time.sleep(Duration::from_secs(1)).await;
                up
            })
            .await;
            ready_ack(&session, attempt, 0);
            h.set_now(Duration::from_secs(40));
            let mut state = session.state.lock();
            session.apply(&mut state, vec![Action::TearDown { attempt, code }]);
            drop(state);
            let aged = TRANSPORT_METRICS
                .quic_events_of(h.remote)
                .iter()
                .filter(|event| *event == &format!("{:?}", QuicPathAge::Lt1M))
                .count();
            assert_eq!(aged, usize::from(counted), "{code:?}");
        }
    });
}

/// A path the peer refuses data on leaves the `quic_live_data_paths` gauge at the
/// refusal, and only once: a second refusal and the attempt's drop lower nothing
/// more, and a session that ends after the refusal did not end under a data path.
#[test]
fn a_refused_path_leaves_the_gauge_once_and_does_not_end_with_data() {
    use crate::transport::quic::control::caps;
    use crate::transport::quic::path::{QuicSendError, SendFailure, SendKind, stop_code};
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server_with("quic-driver-refused-gauge", "prefer", Some("100")).await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let _up = drive(&h.pair.time, Duration::from_secs(60), async move {
            let up = up.await;
            time.sleep(Duration::from_secs(1)).await;
            up
        })
        .await;
        ready_ack(&session, attempt, caps::DATA);
        // A second data path on the node, so a double decrement would show.
        h.counters.data_path_started();
        assert_eq!(h.counters.snapshot(false).data_paths, 2);
        let route = session.data_route().expect("both bits");
        let refused = BoundedSend::Failed(SendFailure::Error(QuicSendError::Stopped(
            stop_code::NOT_ACCEPTING_DATA.into(),
        )));
        route.path().settle(SendKind::Stream, &refused, false, 0);
        assert_eq!(
            h.counters.snapshot(false).data_paths,
            1,
            "lowered at the refusal"
        );
        route.path().settle(SendKind::Short, &refused, false, 0);
        assert_eq!(h.counters.snapshot(false).data_paths, 1, "and only once");
        h.set_now(Duration::from_secs(120));
        session.end();
        drop(route);
        let snap = h.counters.snapshot(true);
        assert_eq!(snap.data_paths, 1, "the drop lowered nothing more");
        assert_eq!(
            snap.session_ended_with_data_path.iter().sum::<u64>(),
            0,
            "the session ended under a refused path"
        );
    });
}

/// Whether `session.data_route()` returns while another holder has the session's
/// lock, so it took none.
fn data_route_takes_no_lock(session: &Arc<Session>) -> bool {
    let held = session.state.lock();
    let session = Arc::clone(session);
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let route = session.data_route();
        done.send(route.is_none()).ok();
    });
    let took_none = finished.recv_timeout(Duration::from_secs(2));
    drop(held);
    took_none == Ok(true)
}

/// With no route, as on a path without both data bits, a send reads one atomic
/// and never waits for the session's lock, which the driver also takes. With no
/// data ramp, a `prefer` path carries no data, so this is every connection on
/// every platform, where `prefer` is the default; with a ramp, every
/// pair outside its share.
#[test]
fn a_connection_without_a_route_takes_no_lock_to_send() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server_with("quic-driver-fast", "prefer", Some("100")).await;
        let (session, inbox) = h.session();
        assert!(data_route_takes_no_lock(&session), "before any path");
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let _up = drive(&h.pair.time, Duration::from_secs(60), async move {
            let up = up.await;
            time.sleep(Duration::from_secs(1)).await;
            up
        })
        .await;
        ready_ack(&session, attempt, 0);
        assert!(session.data_route().is_none(), "the peer set no bit");
        assert!(
            data_route_takes_no_lock(&session),
            "an active path in shadow"
        );
    });
}

/// The driver reserves a control frame's stream when it acts on the frame,
/// before the task that sends it has run (`QuicPath::control_first`): a
/// client's `ReadyAck` goes out in the step that enables its data, and a
/// reservation taken only when the task is first polled would let data sends
/// spawned in that step take the peer's stream slots first. The test runtime
/// is single-threaded, so no task runs until the test yields.
#[test]
fn a_control_send_reserves_its_stream_before_its_task_runs() {
    use crate::transport::quic::control::QuicControl;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server_with("quic-driver-control-first", "prefer", Some("100")).await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let (_peer_path, mut peer_inbound, _inbox) =
            drive(&h.pair.time, Duration::from_secs(60), async move {
                let up = up.await;
                time.sleep(Duration::from_secs(1)).await;
                up
            })
            .await;
        let path = session
            .state
            .lock()
            .attempt
            .as_ref()
            .and_then(|held| held.path.clone())
            .expect("the path is up");
        assert!(
            peer_inbound.controls.try_recv().is_ok(),
            "the Ready arrived"
        );
        assert_eq!(path.controls_reserved(), 0, "the Ready has its stream");
        session.send_control(
            &mut session.state.lock(),
            QuicControl::Ready { attempt, caps: 0 },
        );
        assert_eq!(
            path.controls_reserved(),
            1,
            "reserved before the send task ran"
        );
        let time = h.pair.time.clone();
        drive(&h.pair.time, Duration::from_secs(60), async move {
            time.sleep(Duration::from_secs(1)).await;
        })
        .await;
        assert_eq!(path.controls_reserved(), 0, "released once sent");
        assert!(
            peer_inbound.controls.try_recv().is_ok(),
            "the frame arrived"
        );
    });
}

/// `EnableData` builds one route per activation: a frame repeated by the peer
/// changes nothing, and a second call is a bug the debug build catches.
#[test]
fn data_is_enabled_once_per_activation() {
    use crate::transport::quic::control::caps;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server_with("quic-driver-once", "prefer", Some("100")).await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let _up = drive(&h.pair.time, Duration::from_secs(60), async move {
            let up = up.await;
            time.sleep(Duration::from_secs(1)).await;
            up
        })
        .await;
        ready_ack(&session, attempt, caps::DATA);
        let first = session.data_route().expect("both bits");
        ready_ack(&session, attempt, caps::DATA);
        assert!(session.data_route().expect("still").is(&first));
        // The debug assertion is the check; a release build returns at the guard.
        #[cfg(debug_assertions)]
        {
            let again = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                session.enable_data(&mut session.state.lock(), attempt)
            }));
            assert!(again.is_err(), "a second route must not be built");
        }
        #[cfg(not(debug_assertions))]
        session.enable_data(&mut session.state.lock(), attempt);
        assert!(session.data_route().expect("still").is(&first));
        // A send that timed out with nothing acknowledged for the window makes the
        // path suspect, and the route gives no path for new data.
        // The first settle reads what the setup had acknowledged.
        let now = h.pair.time.now_nanos();
        first.path().settle(
            crate::transport::quic::path::SendKind::Short,
            &BoundedSend::Sent,
            false,
            now,
        );
        let quiet = now + 11_000_000_000;
        // A timeout with the stream open: one before it opened is back-pressure
        // and does not count.
        let timed_out = BoundedSend::Failed(crate::transport::quic::path::SendFailure::TimedOut);
        first.path().settle(
            crate::transport::quic::path::SendKind::Short,
            &timed_out,
            false,
            quiet,
        );
        assert!(
            session.data_route().is_none(),
            "a suspect path takes no new data"
        );
        // A route that was never refused: its attempt's end clears the fast path.
        session.end();
        assert!(
            data_route_takes_no_lock(&session),
            "an ended attempt clears the fast path"
        );
    });
}

/// A connection's view of a session in shadow: its path is up and carries
/// control frames, and neither side set the data bit.
pub(in crate::transport) struct ShadowPath {
    pub(in crate::transport) state: QuicPathState,
    pub(in crate::transport) path: Arc<QuicPath>,
    pub(in crate::transport) time: VirtualTime,
    _keep: (Harness, QuicPath, QuicInbound, mpsc::Receiver<SessionEvent>),
}

/// [`ShadowPath`], on a network of its own.
pub(in crate::transport) async fn shadow_path(network: &str) -> ShadowPath {
    let h = Harness::server_with(network, "shadow", None).await;
    let (session, inbox) = h.session();
    let attempt = offered(&h, &session);
    let up = path_up(&h, &session, inbox);
    let time = h.pair.time.clone();
    let clock = time.clone();
    let (peer_path, peer_inbound, inbox) = drive(&time, Duration::from_secs(60), async move {
        let up = up.await;
        clock.sleep(Duration::from_secs(1)).await;
        up
    })
    .await;
    ready_ack(&session, attempt, 0);
    let path = session
        .state
        .lock()
        .attempt
        .as_ref()
        .and_then(|held| held.path.clone())
        .expect("the path is up");
    let state = QuicPathState {
        session,
        driver: tokio::spawn(std::future::pending()),
    };
    ShadowPath {
        state,
        path,
        time,
        _keep: (h, peer_path, peer_inbound, inbox),
    }
}

/// The two sides of the stamp on a real path: frames on an active path keep the
/// receipt stamp fresh with the UDP clock frozen for 31 s, past the node's 30 s
/// `HOLD_WINDOW`, so a newer claim stays held; a path still being set up writes
/// nothing; and when the peer goes silent the stamp ages, so a quiet holder is
/// still replaced. The stamp is on the session's clock, not the path's.
#[test]
fn an_active_path_keeps_the_receipt_stamp_fresh() {
    use crate::transport::quic::control::QuicControl;
    const HOLD_WINDOW: Duration = Duration::from_secs(30);
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-stamp").await;
        let (session, inbox) = h.session();
        let attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let time = h.pair.time.clone();
        let session_for_task = Arc::clone(&session);
        let now = h.now.clone();
        let frozen_udp = Arc::new(AtomicU64::new(now.load(Ordering::Relaxed)));
        let stamp = crate::transport::ReceiptStamp::new(
            frozen_udp,
            session.quic_receipt_nanos.clone(),
            Arc::new({
                let now = now.clone();
                move || now.load(Ordering::Relaxed)
            }),
        );
        // Offset from the path's clock, to catch a write made on the wrong one.
        let offset = Duration::from_secs(7_000);
        let elapse = {
            let time = time.clone();
            let now = now.clone();
            move |by: Duration| {
                let time = time.clone();
                let now = now.clone();
                async move {
                    time.sleep(by).await;
                    now.store(
                        time.now_nanos() + offset.as_nanos() as u64,
                        Ordering::Relaxed,
                    );
                }
            }
        };
        drive(&h.pair.time, Duration::from_secs(120), async move {
            let (peer_path, _peer_inbound, _inbox) = up.await;
            // A frame the machine ignores: it names another attempt.
            let hello = QuicControl::ReadyAck {
                attempt: attempt + 1,
                caps: 0,
            };
            let sent = peer_path
                .send_control_bounded(&time, Duration::from_secs(2), hello)
                .await;
            assert!(matches!(sent, BoundedSend::Sent), "{sent:?}");
            elapse(Duration::from_secs(5)).await;
            assert_eq!(
                session_for_task.quic_receipt_nanos.load(Ordering::Acquire),
                0,
                "not active yet"
            );

            ready_ack(&session_for_task, attempt, 0);
            let mut heard_for = Duration::ZERO;
            while heard_for < Duration::from_secs(31) {
                let sent = peer_path
                    .send_control_bounded(&time, Duration::from_secs(2), hello)
                    .await;
                assert!(matches!(sent, BoundedSend::Sent), "{sent:?}");
                elapse(Duration::from_secs(3)).await;
                heard_for += Duration::from_secs(3);
                assert!(
                    stamp.since_last_receipt() <= Duration::from_secs(4),
                    "after {heard_for:?}: {:?}",
                    stamp.since_last_receipt()
                );
            }
            assert!(stamp.since_last_receipt() <= HOLD_WINDOW);

            elapse(HOLD_WINDOW + Duration::from_secs(5)).await;
            assert!(
                stamp.since_last_receipt() > HOLD_WINDOW,
                "a silent peer goes quiet: {:?}",
                stamp.since_last_receipt()
            );
            drop(peer_path);
        })
        .await;
    });
}

/// A session's path charges its connection's budget, so the peer has one allowance
/// across UDP and QUIC.
#[test]
fn a_session_is_opened_on_the_connections_budget() {
    let source = include_str!("../../../peer_connection.rs");
    let (_, rest) = source
        .split_once("    pub(super) fn with_upgrade_site(")
        .expect("the function");
    let (body, _) = rest.split_once("\n    }\n").expect("its end");
    assert!(body.contains("self.inbound_budget.clone(),"), "{body}");
}

/// One `Decline` per interval, measured from the last one let through, and a clock
/// that steps back holds it back rather than opening the gate.
#[test]
fn the_decline_gate_admits_one_per_interval() {
    const INTERVAL: u64 = 45_000_000_000;
    let before = TRANSPORT_METRICS.cumulative_upgrade_decline_suppressed();
    let mut gate = DeclineGate::default();
    assert!(gate.admit(5), "the first one goes");
    assert!(!gate.admit(5), "at the same instant");
    assert!(!gate.admit(5 + INTERVAL - 1), "one nanosecond short");
    assert!(!gate.admit(0), "a clock stepping back");
    assert!(gate.admit(5 + INTERVAL), "exactly one interval later");
    assert!(!gate.admit(5 + 2 * INTERVAL - 1), "the interval restarted");
    // Other tests may only add to it.
    assert!(
        TRANSPORT_METRICS.cumulative_upgrade_decline_suppressed() - before >= 4,
        "every `false` is counted where it is decided"
    );
    assert_eq!(DECLINE_INTERVAL, Duration::from_secs(45));
    // An uncharged decline's retry comes at BACKOFF_MIN (60 s) less 20% jitter.
    assert!(DECLINE_INTERVAL < Duration::from_secs(48));
}

/// A repeat of a promotion on an ended session adds no entry: nothing would ever
/// remove it.
#[test]
fn a_promotion_of_an_ended_session_adds_no_entry() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-ended").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        session.end();
        assert!(h.hub.by_key.is_empty());
        session.promote(h.peer.clone());
        assert!(h.hub.by_key.is_empty(), "the session ended");
    });
}

/// An ended session's entry does not stand in the way of a live one, even with a
/// higher number.
#[test]
fn an_entry_of_an_ended_session_is_replaced() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-dead-entry").await;
        let (older, _older_rx) = h.session();
        let (newer, _newer_rx) = h.session();
        newer.end();
        h.hub.by_key.insert(h.peer.clone(), Arc::downgrade(&newer));
        older.promote(h.peer.clone());
        assert!(!older.state.lock().ended, "nothing live is newer");
        let held = h.hub.by_key.get(&h.peer).unwrap().upgrade().unwrap();
        assert_eq!(held.id, older.id);
    });
}

/// Three sessions of one key promoted at once: whatever the order, only the newest
/// is left live and it holds the entry. Without one step for the compare and the
/// write, two can stay live.
#[test]
fn of_three_sessions_promoted_at_once_only_the_newest_stays() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-three").await;
        for round in 0..2000 {
            let (a, _a_rx) = h.session();
            let (b, _b_rx) = h.session();
            let (c, _c_rx) = h.session();
            let barrier = std::sync::Barrier::new(3);
            std::thread::scope(|scope| {
                for session in [&a, &b, &c] {
                    let (barrier, key) = (&barrier, h.peer.clone());
                    scope.spawn(move || {
                        barrier.wait();
                        session.promote(key);
                    });
                }
            });
            assert!(a.state.lock().ended, "round {round}: the oldest");
            assert!(b.state.lock().ended, "round {round}: the middle one");
            assert!(!c.state.lock().ended, "round {round}: the newest");
            let held = h.hub.by_key.get(&h.peer).unwrap().upgrade().unwrap();
            assert_eq!(held.id, c.id, "round {round}");
            drop(held);
            c.end();
            assert!(h.hub.by_key.is_empty(), "round {round}");
        }
    });
}

/// A full inbox drops what the peer sent, and counts it, and a helper's report of a
/// path's end waits for room and arrives.
#[test]
fn a_full_inbox_drops_peer_messages_and_still_delivers_a_path_end() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-overflow").await;
        let (session, mut inbox) = h.session();
        let state = QuicPathState {
            session: Arc::clone(&session),
            driver: tokio::spawn(std::future::pending()),
        };
        let offer = UpgradeControl::Offer {
            attempt: 1,
            caps: 0,
        };
        for _ in 0..SESSION_INBOX_CAPACITY {
            state.on_upgrade(offer);
        }
        assert_eq!(h.hub.inbox_overflow.load(Ordering::Relaxed), 0);
        state.on_upgrade(offer);
        assert_eq!(h.hub.inbox_overflow.load(Ordering::Relaxed), 1);

        let helper_inbox = session.inbox.clone();
        let helper = tokio::spawn(async move {
            let event = SessionEvent::PathClosed {
                attempt: 1,
                kind: QuicErrorKind::TimedOut,
            };
            report(&helper_inbox, event).await;
        });
        tokio::task::yield_now().await;
        assert!(!helper.is_finished(), "the helper waits for room");
        assert!(matches!(inbox.recv().await, Some(SessionEvent::Upgrade(_))));
        helper
            .await
            .expect("the helper finishes once there is room");
        let mut last = None;
        for _ in 0..SESSION_INBOX_CAPACITY {
            last = inbox.recv().await;
        }
        assert!(matches!(last, Some(SessionEvent::PathClosed { .. })));
    });
}

/// The machine's decisions reach the telemetry counters through the driver, and the
/// path gauges follow the attempt: an offer is counted, an attempt is in the
/// offered-or-dialing gauge until it ends, and a timeout is counted once.
#[test]
fn offer_outcomes_and_the_path_gauge_reach_telemetry() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-telemetry").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        let events = || TRANSPORT_METRICS.quic_events_of(h.remote);
        let at = Duration::from_nanos(session.deadline_nanos().unwrap());
        h.set_now(at);
        let sends = session.take(Event::Tick);
        let [UdpSend::Offer { attempt, .. }] = sends[..] else {
            panic!("{sends:?}");
        };
        session.take(Event::OfferSent { attempt });
        assert_eq!(events(), ["\"path_attempting\"", "Offered"]);
        h.set_now(at + OFFER_TIMEOUT);
        assert!(session.take(Event::Tick).is_empty());
        assert_eq!(
            events(),
            [
                "\"path_attempting\"",
                "Offered",
                "(\"path_left\", false)",
                "NoReply"
            ]
        );
    });
}

/// A decline reaches the counters under its reason and, when the machine spared
/// the peer the penalty, as an uncharged decline; the one the node sends is counted
/// by reason.
#[test]
fn declines_are_counted_by_reason_and_penalty() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-declines").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        let events = || TRANSPORT_METRICS.quic_events_of(h.remote);
        for (reason, counted) in [
            (
                DeclineReason::Busy.wire(),
                vec!["DeclinedBusy", "DeclinedUncharged"],
            ),
            (DeclineReason::Disabled.wire(), vec!["DeclinedDisabled"]),
            (0xEE, vec!["DeclinedUnknown"]),
        ] {
            h.set_now(Duration::from_nanos(session.deadline_nanos().unwrap()));
            let sends = session.take(Event::Tick);
            let [UdpSend::Offer { attempt, .. }] = sends[..] else {
                panic!("{sends:?}");
            };
            session.take(Event::OfferSent { attempt });
            let before = events().len();
            session.handle(SessionEvent::Upgrade(UpgradeControl::Decline {
                attempt,
                reason,
            }));
            let after = events();
            let counted: Vec<_> = counted.into_iter().map(String::from).collect();
            assert_eq!(after[before], "(\"path_left\", false)", "reason {reason}");
            assert_eq!(after[before + 1..], counted[..], "reason {reason}");
        }
    });
}

/// A panic in a task the driver spawns is counted, and the same panic goes on.
#[test]
fn a_panicking_task_is_counted_and_still_panics() {
    let net = crate::transport::test_net::subnet();
    let remote: SocketAddr = net.addr(1);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let task = tokio::spawn(report_panics(remote, async { panic!("task failed") }));
        let error = task.await.expect_err("the panic goes on");
        assert!(error.is_panic());
    });
    assert_eq!(TRANSPORT_METRICS.quic_events_of(remote), ["TaskPanicked"]);
}

/// An established path is counted under both its role counters, its latency runs
/// from the offer, the gauge moves from offered-or-dialing to active, and tearing
/// the path down records its age and leaves the active gauge.
#[test]
fn an_established_path_is_counted_timed_and_aged() {
    use crate::transport::quic::upgrade::machine::{Outcome, Role};
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-established").await;
        let (session, _rx) = h.session();
        session.promote(h.peer.clone());
        h.set_now(Duration::from_secs(100));
        let mut state = session.state.lock();
        session.apply(
            &mut state,
            vec![
                Action::AllowPeerThenOffer {
                    attempt: 1,
                    caps: 0,
                },
                Action::Record(Outcome::Offered),
            ],
        );
        h.set_now(Duration::from_secs(100) + Duration::from_millis(250));
        session.apply(
            &mut state,
            vec![Action::Record(Outcome::Established(Role::Server))],
        );
        h.set_now(Duration::from_secs(100) + Duration::from_secs(90));
        session.apply(
            &mut state,
            vec![Action::TearDown {
                attempt: 1,
                code: QuicCloseCode::Downgrade,
            }],
        );
        drop(state);
        assert_eq!(
            TRANSPORT_METRICS.quic_events_of(h.remote),
            [
                "\"path_attempting\"",
                "Offered",
                "Established",
                "EstablishedAsOfferer",
                "(\"establish_ms\", 250)",
                "\"path_activated\"",
                "Lt10M",
                "(\"path_left\", true)",
            ]
        );
    });
}

/// A message dropped on a full inbox is counted as an overflow; one refused
/// because the inbox is closed (the session is ending) is not.
#[test]
fn only_a_full_inbox_counts_as_an_overflow() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-overflow-count").await;
        let (session, inbox) = h.session();
        let state = QuicPathState {
            session: Arc::clone(&session),
            driver: tokio::spawn(std::future::pending()),
        };
        let offer = UpgradeControl::Offer {
            attempt: 1,
            caps: 0,
        };
        let events = || TRANSPORT_METRICS.quic_events_of(h.remote);
        for _ in 0..SESSION_INBOX_CAPACITY {
            state.on_upgrade(offer);
        }
        assert!(events().is_empty());
        state.on_upgrade(offer);
        assert_eq!(events(), ["InboxOverflow"]);
        drop(inbox);
        state.on_upgrade(offer);
        assert_eq!(events(), ["InboxOverflow"], "a closed inbox is not counted");
    });
}

/// A connection attempt with no session, and one the session has no attempt
/// waiting for, are each counted as unrouted.
#[test]
fn unrouted_connection_attempts_are_counted() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-unrouted").await;
        let local_is_a = h.pair.a_keys.public() > h.pair.b_keys.public();
        let (ours, theirs, our_addr, our_key) = if local_is_a {
            (&h.pair.a, &h.pair.b, h.pair.a_addr, h.pair.a_keys.public())
        } else {
            (&h.pair.b, &h.pair.a, h.pair.b_addr, h.pair.b_keys.public())
        };
        let (ours, theirs, our_key) = (ours.clone(), theirs.clone(), our_key.clone());
        let remote = h.remote;
        let events = move || TRANSPORT_METRICS.quic_events_of(remote);
        // The peer is allowed, as it is when its session has just ended or
        // its attempt is not the one waiting; otherwise the endpoint refuses
        // the attempt before the router sees it.
        let _permit = ours.allow_peer(remote, &h.peer).expect("allowed");

        let hub = Arc::clone(&h.hub);
        let (o, t, k) = (ours.clone(), theirs.clone(), our_key.clone());
        drive(&h.pair.time, Duration::from_secs(60), async move {
            let dial = tokio::spawn(async move { t.connect(our_addr, &k).await });
            hub.route(o.accept().await.expect("an attempt"));
            dial.abort();
        })
        .await;
        assert_eq!(events(), ["AttemptUnrouted"], "no session for the address");

        let (session, _rx) = h.session();
        drive(&h.pair.time, Duration::from_secs(60), async move {
            let dial = tokio::spawn(async move { theirs.connect(our_addr, &our_key).await });
            let incoming = ours.accept().await.expect("an attempt");
            session.handle(SessionEvent::Incoming(Box::new(incoming)));
            dial.abort();
        })
        .await;
        assert_eq!(
            events(),
            ["AttemptUnrouted", "AttemptUnrouted"],
            "a session with no attempt waiting"
        );
    });
}

/// Each outcome that names how a setup or a session ended reaches its own
/// counter, and a decline is counted where the send passes the rate gate, not
/// where the machine decides.
#[test]
fn session_and_setup_endings_reach_their_own_counters() {
    use crate::transport::quic::upgrade::machine::Outcome;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-endings").await;
        let (session, _rx) = h.session();
        let events = || TRANSPORT_METRICS.quic_events_of(h.remote);
        let mut state = session.state.lock();
        session.apply(
            &mut state,
            vec![
                Action::Record(Outcome::SetupDowngraded),
                Action::Record(Outcome::SetupEndpointDown),
                Action::Record(Outcome::SessionEnded { was_active: false }),
                Action::Record(Outcome::SessionEnded { was_active: true }),
                Action::Record(Outcome::DeclineSent(DeclineReason::Busy)),
            ],
        );
        drop(state);
        assert_eq!(
            events(),
            [
                "SetupDowngraded",
                "SetupEndpointDown",
                "SessionEndedSetup",
                "SessionEndedActive"
            ],
            "a decline is not counted by the machine's record"
        );
        session.count_decline_sent(DeclineReason::Busy.wire());
        assert_eq!(events().last().map(String::as_str), Some("DeclineSentBusy"));
    });
}

/// A fallback, a fallback the session's end followed, and a fallback of a path
/// that carried data reach their three counter families under the same label,
/// for every cause.
#[test]
fn fallbacks_and_churned_fallbacks_reach_their_own_counters() {
    use crate::transport::metrics::QuicFallback;
    use crate::transport::quic::upgrade::machine::{FallbackCause, Outcome};
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-churn").await;
        let (session, _rx) = h.session();
        let causes = [
            (FallbackCause::Idle, QuicFallback::Idle),
            (FallbackCause::Reset, QuicFallback::Reset),
            (FallbackCause::Protocol, QuicFallback::Protocol),
            (
                FallbackCause::DowngradeReceived,
                QuicFallback::DowngradeReceived,
            ),
            (FallbackCause::EndpointDown, QuicFallback::EndpointDown),
            (
                FallbackCause::SessionEndedReceived,
                QuicFallback::SessionEndedReceived,
            ),
            (
                FallbackCause::OverBudgetReceived,
                QuicFallback::OverBudgetReceived,
            ),
        ];
        // The other two labels come from `Reset` and a recorded close
        // (`a_path_this_node_closed_falls_back_under_its_recorded_reason`).
        assert_eq!(causes.len() + 2, QuicFallback::COUNT);
        let mut state = session.state.lock();
        session.apply(
            &mut state,
            causes
                .iter()
                .flat_map(|(cause, _)| {
                    [
                        Action::Record(Outcome::Fallback(*cause)),
                        Action::Record(Outcome::ChurnedFallback(*cause)),
                        Action::Record(Outcome::CarryingFallback(*cause)),
                    ]
                })
                .collect(),
        );
        drop(state);
        let want: Vec<String> = causes
            .iter()
            .flat_map(|(_, label)| {
                [
                    format!("{label:?}"),
                    format!("(\"churned\", {label:?})"),
                    format!("(\"carrying\", {label:?})"),
                ]
            })
            .collect();
        assert_eq!(TRANSPORT_METRICS.quic_events_of(h.remote), want);
    });
}

/// What a retry test needs of a server harness.
struct RetryRig {
    ours: QuicEndpoint,
    theirs: QuicEndpoint,
    our_addr: SocketAddr,
    our_key: TransportPublicKey,
    time: VirtualTime,
}

impl RetryRig {
    fn of(h: &Harness) -> Self {
        let local_is_a = h.pair.a_keys.public() > h.pair.b_keys.public();
        let (ours, theirs, our_addr, our_key) = if local_is_a {
            (&h.pair.a, &h.pair.b, h.pair.a_addr, h.pair.a_keys.public())
        } else {
            (&h.pair.b, &h.pair.a, h.pair.b_addr, h.pair.b_keys.public())
        };
        Self {
            ours: ours.clone(),
            theirs: theirs.clone(),
            our_addr,
            our_key: our_key.clone(),
            time: h.pair.time.clone(),
        }
    }

    /// The peer dials this node, in a task.
    fn dial(&self) -> JoinHandle<Result<QuicConnection, crate::transport::quic::QuicConnectError>> {
        let (theirs, our_addr, our_key) =
            (self.theirs.clone(), self.our_addr, self.our_key.clone());
        tokio::spawn(async move { theirs.connect(our_addr, &our_key).await })
    }

    /// The next attempt the endpoint hands on, by the virtual clock.
    async fn next_attempt(&self) -> QuicIncoming {
        let ours = self.ours.clone();
        drive(&self.time, Duration::from_secs(30), async move {
            ours.accept().await.expect("an attempt")
        })
        .await
    }
}

/// A session with a live attempt waiting for a connection, as after an Offer.
fn waiting_session(h: &Harness) -> (Arc<Session>, mpsc::Receiver<SessionEvent>) {
    let (session, inbox) = h.session();
    session.promote(h.peer.clone());
    let mut state = session.state.lock();
    let sends = session.apply(
        &mut state,
        vec![Action::AllowPeerThenOffer {
            attempt: 1,
            caps: 0,
        }],
    );
    assert_eq!(sends.len(), 1, "allowed, so the Offer goes out");
    drop(state);
    (session, inbox)
}

fn slot_is_taken(session: &Session) -> bool {
    session
        .state
        .lock()
        .attempt
        .as_ref()
        .expect("the attempt is live")
        .establishing
}

fn retries(remote: SocketAddr) -> usize {
    TRANSPORT_METRICS
        .quic_events_of(remote)
        .iter()
        .filter(|event| *event == "AttemptRetried")
        .count()
}

/// The next `Connected` or `ConnectFailed` in `inbox`, by the virtual clock.
async fn attempt_result(
    time: &VirtualTime,
    mut inbox: mpsc::Receiver<SessionEvent>,
) -> SessionEvent {
    drive(time, Duration::from_secs(30), async move {
        loop {
            let event = inbox.recv().await.expect("the session lives");
            if matches!(
                event,
                SessionEvent::Connected { .. } | SessionEvent::ConnectFailed { .. }
            ) {
                return event;
            }
        }
    })
    .await
}

/// An Initial carrying the peer's address as its source, which the peer did not
/// send, is answered with a Retry and leaves the attempt open. The real dial then
/// takes the slot and connects, with one Retry of its own. Taking the first
/// Initial for the address, as before, would leave the real dial ignored until
/// the attempt's deadline.
#[test]
fn an_initial_the_peer_did_not_send_cannot_take_the_attempts_slot() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let network = "quic-driver-retry-stray";
        let h = Harness::server(network).await;
        let rig = RetryRig::of(&h);
        let (session, inbox) = waiting_session(&h);

        for sent in 1..=3 {
            let datagram = rig.theirs.initial_datagram(rig.our_addr, &rig.our_key);
            assert!(
                crate::transport::in_memory_socket::deliver_packet_to_network(
                    network,
                    rig.our_addr,
                    datagram,
                    h.remote,
                ),
                "the datagram reached the socket"
            );
            let stray = rig.next_attempt().await;
            assert!(!stray.address_validated(), "it returned no token");
            session.handle(SessionEvent::Incoming(Box::new(stray)));
            assert!(!slot_is_taken(&session), "after {sent} of them");
            assert_eq!(retries(h.remote), sent);
        }
        assert!(
            session
                .state
                .lock()
                .attempt
                .as_ref()
                .is_some_and(|held| held.allow.is_some()),
            "the attempt keeps its allow-set permit"
        );

        let dial = rig.dial();
        let first = rig.next_attempt().await;
        session.handle(SessionEvent::Incoming(Box::new(first)));
        assert!(!slot_is_taken(&session), "the dial's own first Initial");
        let second = rig.next_attempt().await;
        assert!(second.address_validated(), "it returned the token");
        session.handle(SessionEvent::Incoming(Box::new(second)));
        assert!(
            slot_is_taken(&session),
            "a validated attempt takes the slot"
        );
        assert_eq!(retries(h.remote), 4, "one Retry for the dial");

        let event = attempt_result(&rig.time, inbox).await;
        assert!(
            matches!(event, SessionEvent::Connected { attempt: 1, .. }),
            "the real dial connected"
        );
        dial.abort();
    });
}

/// An attempt the Retry gave up holds nothing of the address: with its session's
/// attempt gone, the address can be allowed again under another key, which a key
/// hold left behind would refuse.
#[test]
fn a_retried_attempt_keeps_no_hold_on_the_address() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-retry-hold").await;
        let rig = RetryRig::of(&h);
        let (session, _inbox) = waiting_session(&h);
        let dial = rig.dial();
        let first = rig.next_attempt().await;
        session.handle(SessionEvent::Incoming(Box::new(first)));
        assert_eq!(retries(h.remote), 1);
        dial.abort();

        session.state.lock().attempt = None;
        let other = TransportKeypair::new().public().clone();
        let _permit = rig
            .ours
            .allow_peer(h.remote, &other)
            .expect("no hold on the address remains");
    });
}

/// A session with no attempt waiting ignores an unvalidated attempt, as it does
/// any other: no Retry goes out for an address with nothing to connect.
#[test]
fn a_session_with_no_attempt_waiting_sends_no_retry() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-retry-no-wait").await;
        let rig = RetryRig::of(&h);
        let _permit = rig.ours.allow_peer(h.remote, &h.peer).expect("allowed");
        let (session, _inbox) = h.session();
        let dial = rig.dial();
        let first = rig.next_attempt().await;
        session.handle(SessionEvent::Incoming(Box::new(first)));
        // The client's next Initial would carry a token if a Retry had reached it.
        let again = rig.next_attempt().await;
        assert!(!again.address_validated(), "no Retry went out");
        again.ignore();
        dial.abort();
        assert_eq!(retries(h.remote), 0);
        assert_eq!(
            TRANSPORT_METRICS.quic_events_of(h.remote),
            ["AttemptUnrouted"]
        );
    });
}

/// With the first answer lost, the dial still connects well inside the connect
/// timeout, on the client's retransmission, and with one Retry. Losing the Initial
/// and losing the Retry look the same to the client.
#[test]
fn a_lost_retry_still_connects_inside_the_connect_timeout() {
    use crate::transport::quic::upgrade::machine::CONNECT_TIMEOUT;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-retry-lost").await;
        let rig = RetryRig::of(&h);
        let (session, inbox) = waiting_session(&h);
        let started = rig.time.now_nanos();
        let dial = rig.dial();

        let lost = rig.next_attempt().await;
        assert!(!lost.address_validated());
        lost.ignore();
        let resent = rig.next_attempt().await;
        assert!(
            rig.time.now_nanos() > started,
            "the second came from the client's retransmission timer"
        );
        session.handle(SessionEvent::Incoming(Box::new(resent)));
        assert_eq!(retries(h.remote), 1);
        let validated = rig.next_attempt().await;
        assert!(validated.address_validated());
        session.handle(SessionEvent::Incoming(Box::new(validated)));

        let event = attempt_result(&rig.time, inbox).await;
        assert!(matches!(event, SessionEvent::Connected { .. }));
        let took = Duration::from_nanos(rig.time.now_nanos() - started);
        assert!(
            took < CONNECT_TIMEOUT / 2,
            "took {took:?} against {CONNECT_TIMEOUT:?}"
        );
        dial.abort();
    });
}

/// A token stays valid for as long as a client can be using it.
#[test]
fn a_retry_token_outlasts_the_setup_deadlines() {
    use crate::transport::quic::config::RETRY_TOKEN_LIFETIME;
    use crate::transport::quic::upgrade::machine::CONNECT_TIMEOUT;
    assert!(RETRY_TOKEN_LIFETIME > CONNECT_TIMEOUT);
    assert!(RETRY_TOKEN_LIFETIME > OFFER_TIMEOUT);
}

/// A session opened with a pacer (a connection under a bandwidth limit) paces
/// the path of every route it builds; one opened with none paces nothing.
#[test]
fn a_data_route_is_paced_only_when_the_session_has_a_pacer() {
    use crate::transport::quic::config::QuicRateLimit;
    use crate::transport::quic::control::caps;
    use crate::transport::quic::path::pacer::LimitPacer;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        for (case, paced) in [("unpaced", false), ("paced", true)] {
            let mut h =
                Harness::server_with(&format!("quic-driver-paced-{case}"), "prefer", Some("100"))
                    .await;
            if paced {
                h.pacer = Some(Arc::new(
                    LimitPacer::new(QuicRateLimit::new(Some(100_000), None), h.pair.time.clone())
                        .expect("a limit paces"),
                ));
            }
            let (session, inbox) = h.session();
            let attempt = offered(&h, &session);
            let up = path_up(&h, &session, inbox);
            let time = h.pair.time.clone();
            let (_peer_path, _peer_inbound, _inbox) =
                drive(&h.pair.time, Duration::from_secs(60), async move {
                    let up = up.await;
                    time.sleep(Duration::from_secs(1)).await;
                    up
                })
                .await;
            ready_ack(&session, attempt, caps::DATA);
            let route = session.data_route().expect("both bits");
            assert_eq!(route.path().is_paced(), paced, "{case}");
            session.end();
        }
    });
}

/// The router hands a native attempt only to a native waiter: with none for
/// its address it is ignored, even while an upgrade session holds a route for
/// that address, and once a waiter is registered it reaches the waiter after a
/// Retry. The session's inbox never sees it.
#[test]
fn native_attempts_reach_only_native_waiters() {
    bounded(|| async {
        let h = Harness::server("driver-native-dispatch").await;
        let rig = RetryRig::of(&h);
        let (_session, mut inbox) = h.session();
        let _permit = rig
            .ours
            .allow_native_peer_for_test(h.remote, &h.peer)
            .expect("room");
        let (theirs, our_addr, our_key) = (rig.theirs.clone(), rig.our_addr, rig.our_key.clone());
        let dial =
            tokio::spawn(async move { theirs.dial_native_for_test(our_addr, &our_key).await });

        let attempt = rig.next_attempt().await;
        assert!(attempt.is_native());
        h.hub
            .dispatch(crate::transport::quic::EndpointAttempt::Allowed(attempt));
        assert_eq!(h.hub.native_waiters().len(), 0, "nothing registered");
        assert!(inbox.try_recv().is_err(), "not routed to the session");

        let mut waiter = h
            .hub
            .native_waiters()
            .register_for_test(h.remote)
            .expect("the waiter");
        // The first attempt is answered with a Retry, the second is handed.
        for _ in 0..2 {
            let attempt = rig.next_attempt().await;
            assert!(attempt.is_native());
            h.hub
                .dispatch(crate::transport::quic::EndpointAttempt::Allowed(attempt));
        }
        let (handed, _in_flight) = drive(&h.pair.time, Duration::from_secs(1), async move {
            waiter.next().await.expect("handed")
        })
        .await;
        assert_eq!(handed.source(), h.remote);
        assert!(inbox.try_recv().is_err(), "not routed to the session");
        dial.abort();
    });
}

/// The hub sets up a native connection end to end as the server (its key is
/// the higher): the peer's attempt reaches the hub's native waiter through the
/// router, and both sides finish the Hello exchange. The node gets a connection
/// whose version is the Hello's.
#[test]
fn a_native_setup_through_the_hub_gives_a_connection() {
    use crate::transport::PeerConnectionApi;
    use crate::transport::quic::native::punch::PunchBudget;
    use crate::transport::quic::native::setup::{NativePeer, connect_native};
    bounded(|| async {
        let h = Harness::server_with("driver-native-setup", "prefer", None).await;
        let rig = RetryRig::of(&h);
        // What the attempt router task does in production.
        let (ours, hub) = (rig.ours.clone(), Arc::clone(&h.hub));
        let router = tokio::spawn(async move {
            while let Some(attempt) = ours.accept().await {
                hub.dispatch(crate::transport::quic::EndpointAttempt::Allowed(attempt));
            }
        });
        let (theirs, our_addr, our_key) = (rig.theirs.clone(), rig.our_addr, rig.our_key.clone());
        let time = h.time();
        let client = tokio::spawn(async move {
            let budget = PunchBudget::default();
            let deadline = time.now() + Duration::from_secs(30);
            let peer = NativePeer {
                addr: our_addr,
                key: &our_key,
                is_gateway: false,
            };
            connect_native(&theirs, &budget, peer, 0, &time, deadline).await
        });
        let dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        let hub = Arc::clone(&h.hub);
        let server = drive(&h.pair.time, Duration::from_secs(60), async move {
            hub.setup_native(dial).await
        })
        .await;
        let mut conn = server.expect("the hub's setup gives a connection");
        assert_eq!(conn.remote_addr(), h.remote);
        assert_eq!(
            conn.native_joiner_key(),
            None,
            "regular native connection must never report a gateway joiner key"
        );
        assert_eq!(
            h.hub.permits().in_use(),
            1,
            "native connection must hold one QuicPathPermit until dropped"
        );
        // Promoting the peer's proven identity on a regular native connection
        // keeps its path permit intact and never turns it into a gateway joiner.
        conn.set_peer_identity(h.peer.clone());
        assert_eq!(conn.native_joiner_key(), None);
        assert_eq!(h.hub.permits().in_use(), 1);
        assert_eq!(
            conn.remote_version(),
            Some(
                crate::transport::connection_handler::native_version::check(
                    &crate::transport::connection_handler::native_version::OWN
                )
                .expect("this build talks to itself")
            )
        );
        let client = drive(&h.pair.time, Duration::from_secs(30), client)
            .await
            .expect("the client task");
        assert!(client.is_ok(), "{client:?}");
        assert_eq!(
            counted_setups(h.remote),
            ["(\"setup\", Established)"],
            "a peer-to-peer setup is counted as a native setup"
        );
        drop(conn);
        assert_eq!(
            h.hub.permits().in_use(),
            0,
            "dropping the native connection must release its QuicPathPermit"
        );
        router.abort();
    });
}

/// The native setups counted for `remote` (test builds keep them per remote).
fn counted_setups(remote: SocketAddr) -> Vec<String> {
    TRANSPORT_METRICS
        .quic_events_of(remote)
        .into_iter()
        .filter(|event| event.starts_with("(\"setup\""))
        .collect()
}

/// A gateway join through the hub (`NativeDial::join`): the hub's key is the
/// higher, which would make it the server of a peer-to-peer setup, yet it
/// dials as the client, and the peer, a gateway admitting joins, accepts it
/// as an unknown joiner. Without the override the hub would wait for an
/// attempt the gateway never makes.
#[test]
fn a_gateway_join_through_the_hub_dials_as_the_client() {
    use crate::transport::PeerConnectionApi;
    use crate::transport::metrics::GatewayAdmission;
    use crate::transport::quic::upgrade::driver::join_gateway;
    bounded(|| async {
        let h = Harness::server_with("driver-native-join", "prefer", None).await;
        let rig = RetryRig::of(&h);
        assert!(rig.our_key > h.peer, "premise: the hub's key is the higher");
        assert!(
            rig.theirs.attach_joiner_cap(
                crate::transport::quic::upgrade::policy::QuicPathPermits::new(64)
            )
        );
        assert!(rig.theirs.enable_gateway_admission(
            rig.time.clone(),
            crate::transport::ramp::RestartRamp::already_over()
        ));
        let (theirs, time) = (rig.theirs.clone(), h.time());
        let gateway = tokio::spawn(async move {
            match theirs.accept_attempt().await {
                Some(crate::transport::quic::EndpointAttempt::Joiner(joiner)) => {
                    join_gateway(joiner, &time).await
                }
                Some(crate::transport::quic::EndpointAttempt::Allowed(_)) | None => {
                    panic!("an admitted joiner")
                }
            }
        });
        let dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: true,
            within: Duration::from_secs(30),
            join: true,
        };
        let hub = Arc::clone(&h.hub);
        let joined = drive(&h.pair.time, Duration::from_secs(60), async move {
            hub.setup_native(dial).await
        })
        .await;
        let conn = joined.expect("the hub's join gives a connection");
        assert_eq!(conn.remote_addr(), h.remote);
        assert_eq!(
            conn.native_joiner_key(),
            None,
            "outbound gateway join must never report an inbound joiner key"
        );
        assert_eq!(h.hub.permits().in_use(), 1);
        let admitted = drive(&h.pair.time, Duration::from_secs(30), gateway)
            .await
            .expect("the gateway task");
        assert_eq!(admitted, GatewayAdmission::Joined);
        // The join is counted by the handshake driver, never as a native
        // setup: the A+ pair comparison reads those.
        assert_eq!(counted_setups(h.remote), Vec::<String>::new());
        drop(conn);
        assert_eq!(h.hub.permits().in_use(), 0);
    });
}

/// A gateway hands a completed native join to the node (#5940, phase B):
/// the connection arrives on the hand-off queue with the key the joiner
/// proved, holding the joiner's charge; promotion under that key turns the
/// charge into a path's, and dropping the connection releases it. With no
/// hand-off queue, or a full one, the join is closed and counted
/// `handoff_full`, and its charge released.
#[test]
fn a_completed_gateway_join_is_handed_to_the_node_with_its_charge() {
    use crate::transport::PeerConnectionApi;
    use crate::transport::metrics::GatewayAdmission;
    use crate::transport::quic::upgrade::driver::establish_gateway_join;
    use crate::transport::quic::upgrade::policy::QuicPathPermits;
    bounded(|| async {
        let h = Harness::server("driver-native-handoff").await;
        let rig = RetryRig::of(&h);
        let permits = QuicPathPermits::new(64);
        assert!(rig.theirs.attach_joiner_cap(permits.clone()));
        assert!(rig.theirs.enable_gateway_admission(
            rig.time.clone(),
            crate::transport::ramp::RestartRamp::already_over()
        ));
        // `rig.ours` joins `rig.theirs` natively, with a fresh punch budget
        // each time (one budget charges each destination); the gateway's half
        // of the join comes back for the test to hand off, with the joiner's
        // half, which must stay open meanwhile.
        let join = || {
            let (theirs, ours, time) = (rig.theirs.clone(), rig.ours.clone(), h.time());
            let (gateway_addr, gateway_key) = (h.remote, h.peer.clone());
            drive(&h.pair.time, Duration::from_secs(60), async move {
                // The gateway admits one attempt per source address a second.
                time.sleep(Duration::from_secs(2)).await;
                let gateway = async {
                    match theirs.accept_attempt().await {
                        Some(crate::transport::quic::EndpointAttempt::Joiner(joiner)) => {
                            establish_gateway_join(joiner, &time).await
                        }
                        Some(crate::transport::quic::EndpointAttempt::Allowed(_)) | None => {
                            panic!("an admitted joiner")
                        }
                    }
                };
                let joiner = async {
                    let budget = crate::transport::quic::native::punch::PunchBudget::default();
                    let peer = crate::transport::quic::native::setup::NativePeer {
                        addr: gateway_addr,
                        key: &gateway_key,
                        is_gateway: true,
                    };
                    let deadline = time.now() + Duration::from_secs(20);
                    crate::transport::quic::native::setup::join_native(
                        &ours, &budget, peer, 0, &time, deadline,
                    )
                    .await
                };
                let (joined, ours) = tokio::join!(gateway, joiner);
                (
                    joined.unwrap_or_else(|o| panic!("a completed join, got {o:?}")),
                    ours.expect("the joiner's side"),
                )
            })
        };

        // No hand-off queue: closed, counted, charge released.
        let (joined, _ours) = join().await;
        assert_eq!(
            permits.joiners_in_use(),
            1,
            "premise: the joiner is charged"
        );
        assert_eq!(h.hub.hand_off_join(joined), GatewayAdmission::HandoffFull);
        assert_eq!(permits.joiners_in_use(), 0);

        let (to_node, mut from_gateway) = tokio::sync::mpsc::channel(1);
        h.hub.set_join_handoff(to_node.clone());
        let (joined, _ours) = join().await;
        assert_eq!(h.hub.hand_off_join(joined), GatewayAdmission::Joined);
        let mut handed = from_gateway.try_recv().expect("handed to the node");
        assert_eq!(handed.native_joiner_key(), Some(rig.our_key.clone()));
        assert!(handed.holds_joiner_charge());
        assert_eq!((permits.joiners_in_use(), permits.in_use()), (1, 0));
        // Promotion under another key is refused and changes nothing.
        handed.set_peer_identity(TransportKeypair::new().public().clone());
        assert!(handed.holds_joiner_charge());
        handed.set_peer_identity(rig.our_key.clone());
        assert!(!handed.holds_joiner_charge());
        assert_eq!((permits.joiners_in_use(), permits.in_use()), (0, 1));
        // Told the same key again (a promotion, then a swap-in that tells it
        // again): the promoted path is kept, not dropped.
        handed.set_peer_identity(rig.our_key.clone());
        assert!(!handed.holds_joiner_charge());
        assert_eq!(
            (permits.joiners_in_use(), permits.in_use()),
            (0, 1),
            "a repeat promotion keeps the path"
        );
        drop(handed);
        assert_eq!((permits.joiners_in_use(), permits.in_use()), (0, 0));

        // A full queue: closed, counted, charge released. The queue's one
        // slot is reserved here: a second join from this source could not
        // be admitted while a first, queued, still holds its charge.
        let _slot = to_node.try_reserve().expect("the queue's one slot");
        let (joined, _ours) = join().await;
        assert_eq!(
            permits.joiners_in_use(),
            1,
            "premise: the joiner is charged"
        );
        assert_eq!(h.hub.hand_off_join(joined), GatewayAdmission::HandoffFull);
        assert_eq!(permits.joiners_in_use(), 0);
        assert!(from_gateway.try_recv().is_err(), "nothing was queued");
    });
}

/// With every setup slot taken the hub refuses at once, sending nothing and
/// releasing the path permit it acquired.
#[test]
fn a_native_setup_past_the_cap_is_refused_at_once() {
    bounded(|| async {
        let h = Harness::server_with("driver-native-full", "prefer", None).await;
        let slots = h.hub.native_setups.available_permits();
        assert_eq!(
            slots,
            crate::transport::quic::native::setup::NATIVE_SETUPS_MAX,
            "min(64, the default connection limit)"
        );
        let _all = Arc::clone(&h.hub.native_setups)
            .try_acquire_many_owned(slots as u32)
            .expect("free");
        let dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        let refused = h.hub.setup_native(dial).await;
        assert!(
            matches!(
                refused,
                Err(crate::transport::NativeSetupOutcome::SetupsFull)
            ),
            "{:?}",
            refused.err()
        );
        assert_eq!(
            h.hub.permits().in_use(),
            0,
            "permit released when native_setups is full"
        );
    });
}

/// `setup_native` is refused as `Disabled` in `shadow` mode.
#[test]
fn setup_native_is_refused_in_shadow_mode() {
    bounded(|| async {
        let h = Harness::server("driver-native-shadow-refused").await;
        let dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        let refused = h.hub.setup_native(dial).await;
        assert!(
            matches!(refused, Err(crate::transport::NativeSetupOutcome::Disabled)),
            "{:?}",
            refused.err()
        );
        assert_eq!(h.hub.permits().in_use(), 0);
        assert_eq!(counted_setups(h.remote), ["(\"setup\", Disabled)"]);
    });
}

/// `setup_native` is refused as `Disabled` when `quic-max-paths = 0`, for both
/// peer-to-peer dials (`join: false`) and gateway joins (`join: true`).
#[test]
fn setup_native_is_refused_when_max_paths_is_zero() {
    bounded(|| async {
        let h = Harness::server_with_policy(
            "driver-native-zero-paths",
            "prefer",
            None,
            Some("0"),
            BreakerOutcome::NotConsulted,
            None,
        )
        .await;
        for join in [false, true] {
            let dial = NativeDial {
                addr: h.remote,
                key: h.peer.clone(),
                is_gateway: join,
                within: Duration::from_secs(30),
                join,
            };
            let refused = h.hub.setup_native(dial).await;
            assert!(
                matches!(refused, Err(crate::transport::NativeSetupOutcome::Disabled)),
                "join={join}: {:?}",
                refused.err()
            );
        }
        assert_eq!(h.hub.permits().in_use(), 0);
        // Only the peer-to-peer dial (`join: false`) is counted as a native setup.
        assert_eq!(counted_setups(h.remote), ["(\"setup\", Disabled)"]);
    });
}

/// `setup_native` is refused as `Disabled` when the crash-loop breaker tripped
/// or the endpoint is down.
#[test]
fn setup_native_is_refused_when_breaker_tripped_or_endpoint_down() {
    bounded(|| async {
        let tripped = Harness::server_with_policy(
            "driver-native-tripped",
            "prefer",
            None,
            None,
            BreakerOutcome::Decided(crate::transport::quic::breaker::Verdict::Trip),
            None,
        )
        .await;
        let dial = NativeDial {
            addr: tripped.remote,
            key: tripped.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        let refused = tripped.hub.setup_native(dial).await;
        assert!(
            matches!(refused, Err(crate::transport::NativeSetupOutcome::Disabled)),
            "{:?}",
            refused.err()
        );
        assert_eq!(tripped.hub.permits().in_use(), 0);

        let (_tx, down_watch) =
            crate::transport::quic::QuicAvailabilityWatch::for_test(QuicAvailability::Down);
        let down = Harness::server_with_policy(
            "driver-native-down",
            "prefer",
            None,
            None,
            BreakerOutcome::NotConsulted,
            Some(down_watch),
        )
        .await;
        let dial = NativeDial {
            addr: down.remote,
            key: down.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        let refused = down.hub.setup_native(dial).await;
        assert!(
            matches!(refused, Err(crate::transport::NativeSetupOutcome::Disabled)),
            "{:?}",
            refused.err()
        );
        assert_eq!(down.hub.permits().in_use(), 0);
    });
}

/// When `QuicPathPermits` is full, `setup_native` refuses at once with
/// `PathsFull` without consuming `native_setups` slots or `punch_budget`.
#[test]
fn setup_native_is_refused_when_path_permits_are_full_without_consuming_slots_or_budget() {
    use crate::transport::quic::native::punch::PunchBudget;
    bounded(|| async {
        let h = Harness::server_with_policy(
            "driver-native-paths-full",
            "prefer",
            None,
            Some("1"),
            BreakerOutcome::NotConsulted,
            None,
        )
        .await;
        let held = h.hub.permits().try_acquire().expect("fill the single slot");
        let slots_before = h.hub.native_setups.available_permits();
        let now = h.time().now();
        // Repeat more times than any punch-budget burst to prove zero charges.
        for _ in 0..20 {
            let dial = NativeDial {
                addr: h.remote,
                key: h.peer.clone(),
                is_gateway: false,
                within: Duration::from_secs(30),
                join: false,
            };
            let refused = h.hub.setup_native(dial).await;
            assert!(
                matches!(
                    refused,
                    Err(crate::transport::NativeSetupOutcome::PathsFull)
                ),
                "{:?}",
                refused.err()
            );
        }
        assert_eq!(
            h.hub.native_setups.available_permits(),
            slots_before,
            "native_setups slots untouched"
        );
        // Also verify `admit_native` runs before `native_setups` acquisition.
        let _all_slots = Arc::clone(&h.hub.native_setups)
            .try_acquire_many_owned(slots_before as u32)
            .expect("drain setup slots");
        let dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        assert!(matches!(
            h.hub.setup_native(dial).await,
            Err(crate::transport::NativeSetupOutcome::PathsFull)
        ));
        // Prove `punch_budget` was untouched: exact same count of charges as a fresh budget.
        let fresh = PunchBudget::default();
        let mut fresh_count = 0usize;
        while fresh.charge(h.remote, 1200, now).is_ok() {
            fresh_count += 1;
        }
        assert!(
            fresh_count > 0,
            "premise: fresh punch budget admits charges"
        );
        let mut hub_count = 0usize;
        while h.hub.punch_budget.charge(h.remote, 1200, now).is_ok() {
            hub_count += 1;
        }
        assert_eq!(
            hub_count, fresh_count,
            "PathsFull refusal must not touch punch_budget"
        );
        drop(held);
        assert_eq!(h.hub.permits().in_use(), 0);
    });
}

/// A native setup that fails after acquiring its `QuicPathPermit` (synchronous
/// `UnusableKey`/`TooLate` or an in-flight async `TimedOut`) holds the permit
/// while running and releases it immediately on failure.
#[test]
fn failed_native_setup_releases_its_path_permit() {
    bounded(|| async {
        let h = Harness::server_with_policy(
            "driver-native-fail-release",
            "prefer",
            None,
            Some("1"),
            BreakerOutcome::NotConsulted,
            None,
        )
        .await;
        // 1. Self-key -> UnusableKey, permit released.
        let self_dial = NativeDial {
            addr: h.remote,
            key: h.hub.local_key.clone(),
            is_gateway: false,
            within: Duration::from_secs(30),
            join: false,
        };
        assert!(matches!(
            h.hub.setup_native(self_dial).await,
            Err(crate::transport::NativeSetupOutcome::UnusableKey)
        ));
        assert_eq!(h.hub.permits().in_use(), 0);

        // 2. Zero remaining window -> TooLate, permit released.
        let late_dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: false,
            within: Duration::ZERO,
            join: false,
        };
        assert!(matches!(
            h.hub.setup_native(late_dial).await,
            Err(crate::transport::NativeSetupOutcome::TooLate)
        ));
        assert_eq!(h.hub.permits().in_use(), 0);

        // 3. In-flight async setup that times out: holds 1 permit while
        // awaiting and releases it when it ends in `TimedOut`.
        let timeout_dial = NativeDial {
            addr: h.remote,
            key: h.peer.clone(),
            is_gateway: false,
            within: Duration::from_secs(15),
            join: false,
        };
        let hub = Arc::clone(&h.hub);
        let mut setup_fut = Box::pin(async move { hub.setup_native(timeout_dial).await });
        assert!(
            futures::poll!(&mut setup_fut).is_pending(),
            "premise: setup awaits the peer"
        );
        assert_eq!(
            h.hub.permits().in_use(),
            1,
            "permit must be held while setup is in flight"
        );
        let timed_out = drive(&h.pair.time, Duration::from_secs(30), setup_fut).await;
        assert!(
            matches!(
                timed_out,
                Err(crate::transport::NativeSetupOutcome::TimedOut)
            ),
            "{:?}",
            timed_out.err()
        );
        assert_eq!(
            h.hub.permits().in_use(),
            0,
            "permit released when async setup times out"
        );

        // The single slot is still acquirable after all failures.
        let permit = h.hub.permits().try_acquire().expect("slot is free");
        drop(permit);
    });
}

/// Each setup error has the label its cause names.
#[test]
fn native_setup_errors_have_their_labels() {
    use crate::transport::NativeSetupOutcome as O;
    use crate::transport::quic::native::exchange::HelloFailure;
    use crate::transport::quic::native::punch::PunchRefusal;
    use crate::transport::quic::native::setup::NativeSetupError as E;
    use crate::transport::quic::{QuicAllowError, QuicConnectError};
    let cases = [
        (E::TooLate, O::TooLate),
        (
            E::OverBudget(PunchRefusal::Destination),
            O::OverBudgetDestination,
        ),
        (E::OverBudget(PunchRefusal::Node), O::OverBudgetNode),
        (E::OverBudget(PunchRefusal::Table), O::OverBudgetTable),
        (E::AlreadyWaiting, O::AlreadyWaiting),
        (E::Allow(QuicAllowError::AllowSetFull), O::AllowSetFull),
        (E::Allow(QuicAllowError::KeyConflict), O::KeyConflict),
        (E::Connect(QuicConnectError::AllowSetFull), O::AllowSetFull),
        (E::TimedOut, O::TimedOut),
        (E::Hello(HelloFailure::TimedOut), O::HelloLost),
        (
            E::Hello(HelloFailure::ConnectionLost("gone".into())),
            O::HelloLost,
        ),
        (E::Hello(HelloFailure::PeerRefusedHello), O::HelloRefused),
        (E::Hello(HelloFailure::RejectedVersion), O::HelloVersion),
        (
            E::Hello(HelloFailure::Incompatible("old".into())),
            O::HelloVersion,
        ),
    ];
    for (error, label) in cases {
        assert_eq!(super::native::outcome_of(&error), label, "{error}");
    }
}

/// A path this node closed is counted by the reason it recorded, not as a
/// reset: quinn reports such an end as `LocallyClosed`, which reads as a lost
/// connection. Every recorded reason has a label, and no other cause is
/// relabelled. The count site is one function for every way the machine
/// learns of the end (the path's close, a control send failing on it).
#[test]
fn fallback_label_counts_a_local_close_by_its_recorded_reason() {
    use crate::transport::boundary::QuicPathEnd as E;
    use crate::transport::quic::upgrade::machine::FallbackCause as F;
    assert_eq!(fallback_label(F::Reset, None), QuicFallback::Reset);
    for end in [E::Stalled, E::NotAcknowledging] {
        assert_eq!(
            fallback_label(F::Reset, Some(end)),
            QuicFallback::LivenessClosed
        );
    }
    for end in [
        E::SendAborts,
        E::PeerOverBudget,
        E::RefusedData,
        E::PeerRefusedData,
        E::ReceiveTaskPanicked,
        E::ClosedLocally,
    ] {
        assert_eq!(
            fallback_label(F::Reset, Some(end)),
            QuicFallback::LocallyClosed,
            "{end:?}"
        );
    }
    // No close of this node's.
    for end in [E::ClosedByPeer, E::Lost] {
        assert_eq!(fallback_label(F::Reset, Some(end)), QuicFallback::Reset);
    }
    // Another cause says the path ended another way first.
    for (cause, label) in [
        (F::Idle, QuicFallback::Idle),
        (F::Protocol, QuicFallback::Protocol),
        (F::DowngradeReceived, QuicFallback::DowngradeReceived),
        (F::EndpointDown, QuicFallback::EndpointDown),
        (F::SessionEndedReceived, QuicFallback::SessionEndedReceived),
        (F::OverBudgetReceived, QuicFallback::OverBudgetReceived),
    ] {
        assert_eq!(fallback_label(cause, Some(E::NotAcknowledging)), label);
        assert_eq!(fallback_label(cause, None), label);
    }
}

/// End to end through the driver: a carrying path this node closes for a
/// liveness rule falls back as `liveness_tx`, one it closes for another
/// recorded reason as `closed_tx`, and one closed with no recorded reason
/// still as `reset`, each in the carried count too.
#[test]
fn a_path_this_node_closed_falls_back_under_its_recorded_reason() {
    use crate::transport::boundary::QuicPathEnd;
    use crate::transport::quic::control::caps;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        for (cause, label) in [
            (
                Some(QuicPathEnd::NotAcknowledging),
                QuicFallback::LivenessClosed,
            ),
            (Some(QuicPathEnd::Stalled), QuicFallback::LivenessClosed),
            (Some(QuicPathEnd::SendAborts), QuicFallback::LocallyClosed),
            (None, QuicFallback::Reset),
            // The peer closes: no record on this side (`peer_path` below).
            (Some(QuicPathEnd::ClosedByPeer), QuicFallback::Reset),
        ] {
            let h = Harness::server_with("quic-driver-local-close", "prefer", Some("100")).await;
            let (session, inbox) = h.session();
            let attempt = offered(&h, &session);
            let up = path_up(&h, &session, inbox);
            let time = h.pair.time.clone();
            let (peer_path, _peer_inbound, mut inbox) =
                drive(&h.pair.time, Duration::from_secs(60), async move {
                    let up = up.await;
                    time.sleep(Duration::from_secs(1)).await;
                    up
                })
                .await;
            ready_ack(&session, attempt, caps::DATA);
            let route = session.data_route().expect("both bits");
            match cause {
                // The peer closes with a code this node has no name for: read
                // as a lost connection, with nothing recorded here.
                Some(QuicPathEnd::ClosedByPeer) => {
                    peer_path.quinn_connection().close(0xdead_u32.into(), b"")
                }
                Some(cause) => {
                    route
                        .path()
                        .close_for(QuicCloseCode::PeerNotAcknowledging, cause);
                }
                None => route
                    .path()
                    .quinn_connection()
                    .close(QuicCloseCode::Downgrade.code().into(), b""),
            }
            drop(route);
            let session_for_drive = Arc::clone(&session);
            drive(&h.pair.time, Duration::from_secs(60), async move {
                loop {
                    let event = inbox.recv().await.expect("the session lives");
                    let closed = matches!(event, SessionEvent::PathClosed { .. });
                    session_for_drive.handle(event);
                    if closed {
                        break;
                    }
                }
            })
            .await;
            let events = TRANSPORT_METRICS.quic_events_of(h.remote);
            assert!(
                events.contains(&format!("{label:?}")),
                "{cause:?}: {events:?}"
            );
            assert!(
                events.contains(&format!("{:?}", ("carrying", label))),
                "{cause:?}: {events:?}"
            );
            if label != QuicFallback::Reset {
                assert!(
                    !events.contains(&format!("{:?}", QuicFallback::Reset)),
                    "{cause:?}: {events:?}"
                );
            }
        }
    });
}

/// A churned fallback, counted when the UDP session ends, keeps the label its
/// fallback was counted under, though a newer path's close record has replaced
/// the one that labelled it; and only fallbacks within the machine's window
/// are matched.
#[test]
fn a_churned_fallback_keeps_the_label_its_fallback_had() {
    use crate::transport::boundary::QuicPathEnd;
    use crate::transport::quic::CloseRecord;
    use crate::transport::quic::upgrade::machine::{FallbackCause, Outcome};
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-churn-label").await;
        let (session, _rx) = h.session();
        let reset = || vec![Action::Record(Outcome::Fallback(FallbackCause::Reset))];
        let mut state = session.state.lock();
        // A liveness fallback outside the window by the session's end.
        state.close_record = Some(CloseRecord::of(QuicPathEnd::NotAcknowledging));
        session.apply(&mut state, reset());
        // One with a different cause, then a liveness one within the window.
        h.set_now(Duration::from_secs(200));
        state.close_record = Some(CloseRecord::default());
        session.apply(&mut state, reset());
        state.close_record = Some(CloseRecord::of(QuicPathEnd::NotAcknowledging));
        h.set_now(Duration::from_secs(250));
        session.apply(&mut state, reset());
        // A newer path with no close recorded.
        state.close_record = Some(CloseRecord::default());
        h.set_now(Duration::from_secs(310));
        session.apply(
            &mut state,
            vec![
                Action::Record(Outcome::ChurnedFallback(FallbackCause::Reset)),
                Action::Record(Outcome::ChurnedFallback(FallbackCause::Reset)),
            ],
        );
        drop(state);
        let churned: Vec<_> = TRANSPORT_METRICS
            .quic_events_of(h.remote)
            .into_iter()
            .filter(|e| e.contains("churned"))
            .collect();
        assert_eq!(
            churned,
            [
                format!("{:?}", ("churned", QuicFallback::Reset)),
                format!("{:?}", ("churned", QuicFallback::LivenessClosed)),
            ]
        );
    });
}

/// The body of `quic::tests::attempts_queued_before_a_driver_panic_are_dropped`,
/// which runs it in a child process because it panics inside quinn (#6184):
/// an attempt queued for the attempt router before a panic in quinn's
/// endpoint driver is dropped, not answered. With no session for its address
/// the router would `ignore` it, which unwraps the poisoned endpoint lock and
/// panics the monitored router.
pub(in crate::transport) async fn route_attempts_queued_before_a_driver_panic() {
    use crate::node::background_task_monitor::BackgroundTaskMonitor;
    let h = Harness::server("driver-panic-queued-attempt").await;
    let rig = RetryRig::of(&h);
    let _permit = rig.ours.allow_peer(h.remote, &h.peer).expect("room");
    let _dial = rig.dial();
    let attempt = rig.next_attempt().await;
    let (attempts, queued) = mpsc::channel(4);
    attempts
        .try_send(crate::transport::quic::EndpointAttempt::Allowed(attempt))
        .unwrap_or_else(|_| panic!("queued"));
    rig.ours.faults().panic_receive_in_quinn();
    let mut availability = rig.ours.availability();
    let state = drive(&rig.time, Duration::from_secs(1), async move {
        availability.not_up().await
    })
    .await;
    assert_eq!(state, QuicAvailability::Down);
    let monitor = BackgroundTaskMonitor::new();
    let registrar = monitor.late_registrar();
    h.hub
        .spawn_attempt_router_with(&mut |name, handle| registrar.register(name, handle), queued);
    let failed = tokio::spawn(monitor.wait_for_any_exit());
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(attempts.capacity(), 4, "the router took the queued attempt");
    assert!(
        !failed.is_finished(),
        "the router panicked on the queued attempt"
    );
    failed.abort();
}

/// After a server-side upgrade `Session` builds its QUIC path (`build_path`),
/// it drops `Attempt::allow` (`QuicPeerPermit`) while the established
/// `QuicConnection` keeps `KeyHold` and its source permit. On an admitting
/// gateway, a native rejoin from the same peer address then falls through to
/// `EndpointAttempt::Joiner` instead of being routed to `Session::on_incoming`
/// and ignored as `AttemptUnrouted`.
#[test]
fn a_live_server_upgrade_session_drops_its_peer_permit_and_admits_native_rejoins() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let h = Harness::server("quic-driver-rejoin-over-live-upgrade").await;
        let rig = RetryRig::of(&h);
        assert!(rig.ours.enable_gateway_admission(
            rig.time.clone(),
            crate::transport::ramp::RestartRamp::already_over(),
        ));
        let (session, inbox) = h.session();
        let _attempt = offered(&h, &session);
        let up = path_up(&h, &session, inbox);
        let (ours, theirs, our_addr, our_key, time) = (
            rig.ours.clone(),
            rig.theirs.clone(),
            rig.our_addr,
            rig.our_key.clone(),
            rig.time.clone(),
        );
        let remote = h.remote;
        let session_for_task = Arc::clone(&session);
        let rejoin_peer = drive(&rig.time, Duration::from_secs(60), async move {
            let (_peer_path, _peer_inbound, _inbox) = up.await;
            {
                let state = session_for_task.state.lock();
                let held = state.attempt.as_ref().expect("live upgrade attempt");
                assert!(held.path.is_some(), "upgrade path installed");
                assert!(
                    held.allow.is_none(),
                    "handshake-time QuicPeerPermit dropped once path is built"
                );
            }

            // The live connection still holds `KeyHold`, so another key is refused.
            let other_key = TransportKeypair::new().public().clone();
            assert!(matches!(
                ours.allow_peer(remote, &other_key),
                Err(crate::transport::quic::QuicAllowError::KeyConflict)
            ));

            // A native rejoin from the same peer address must be admitted as a
            // gateway joiner rather than routed to the live upgrade session.
            let t = theirs.clone();
            let o = ours.clone();
            let k = our_key.clone();
            let (client, server) = tokio::join!(
                time.timeout(Duration::from_secs(10), async move {
                    t.dial_native_for_test(our_addr, &k).await
                }),
                time.timeout(Duration::from_secs(10), async move {
                    match o.accept_attempt().await {
                        Some(crate::transport::quic::EndpointAttempt::Joiner(joiner)) => {
                            joiner.establish().await
                        }
                        Some(crate::transport::quic::EndpointAttempt::Allowed(_)) | None => {
                            panic!("expected Joiner over live server upgrade session")
                        }
                    }
                })
            );
            let _client = client
                .expect("native rejoin client did not time out")
                .expect("native rejoin client connected");
            let (server, _charge) = server
                .expect("native rejoin server did not time out")
                .expect("native rejoin server established");
            server.peer_key().clone()
        })
        .await;
        assert_eq!(
            rejoin_peer,
            crate::transport::quic::identity::PeerKey::of(&h.peer).unwrap()
        );
    });
}
