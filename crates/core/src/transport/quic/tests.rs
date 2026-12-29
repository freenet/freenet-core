//! Tests for the QUIC endpoint.
//!
//! Most run two endpoints over `SimulationSocket` on one `VirtualTime`, with
//! `GlobalRng` seeded, on the test's single-threaded runtime: quinn's clock,
//! timers, connection IDs and keys are then all under the test's control.
//! Each endpoint authenticates with a `TransportKeypair` drawn from the
//! seeded `GlobalRng`, as a node does with its own (`identity`); tests where
//! a peer presents a key of its own use `test_tls`.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::config::{
    self, ALPN, INCOMING_BUFFER_BYTES, INCOMING_BUFFER_TOTAL_BYTES, KEEPALIVE_INTERVAL,
    MAX_INCOMING, MAX_UDP_PAYLOAD,
};
use super::identity::{PeerKey, PinnedClientKey, PinnedServerKey, QuicIdentity};
use super::test_tls::TestIdentity;
use super::*;
use crate::config::GlobalRng;
use crate::simulation::{RealTime, VirtualTime};
use crate::transport::Socket;
use crate::transport::crypto::{TransportKeypair, TransportPublicKey};
use crate::transport::demux::{DemuxSocket, classify};
use crate::transport::egress_cap::EgressCap;
use crate::transport::in_memory_socket::{
    SimulationSocket, register_address_network, register_network_time_source,
    unregister_network_time_source,
};
use crate::transport::metrics::DemuxClass;
use crate::transport::packet_data::MAX_RECV_PACKET_SIZE;

pub(in crate::transport) const SEED: u64 = 0x0059_40C2;

/// One datagram as a test socket saw it leave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::transport::quic) struct Sent {
    pub(in crate::transport::quic) at_ns: u64,
    pub(in crate::transport::quic) from: SocketAddr,
    pub(in crate::transport::quic) to: SocketAddr,
    pub(in crate::transport::quic) bytes: Vec<u8>,
}

/// A socket that records every datagram sent through it, with the time on
/// `time`, and otherwise passes everything to `inner`.
struct Recording<S> {
    inner: S,
    addr: SocketAddr,
    time: VirtualTime,
    log: Arc<Mutex<Vec<Sent>>>,
    /// While set, a datagram sent through this socket is lost on the way:
    /// the send reports success and nothing is delivered or logged.
    muted: Arc<std::sync::atomic::AtomicBool>,
    /// When non-zero, every this-many-th datagram sent through this socket
    /// is lost the same way (a fixed loss rate, the same on every run).
    lose_every: Arc<std::sync::atomic::AtomicU64>,
    sends: std::sync::atomic::AtomicU64,
}

impl<S: Socket> Recording<S> {
    /// Whether this datagram is lost: muted, or the next one of every
    /// `lose_every`.
    fn is_muted(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        if self.muted.load(SeqCst) {
            return true;
        }
        let every = self.lose_every.load(SeqCst);
        every > 0 && self.sends.fetch_add(1, SeqCst) % every == every - 1
    }

    fn note(&self, buf: &[u8], to: SocketAddr) {
        self.log.lock().unwrap().push(Sent {
            at_ns: self.time.now_nanos(),
            from: self.addr,
            to,
            bytes: buf.to_vec(),
        });
    }
}

impl<S: Socket> Socket for Recording<S> {
    async fn bind(_addr: SocketAddr) -> std::io::Result<Self> {
        unreachable!("built by wrapping a bound socket")
    }

    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        self.inner.recv_from(buf).await
    }

    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        if self.is_muted() {
            return Ok(buf.len());
        }
        let sent = self.inner.send_to(buf, target).await?;
        self.note(buf, target);
        Ok(sent)
    }

    fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        if self.is_muted() {
            return Ok(buf.len());
        }
        let sent = self.inner.send_to_blocking(buf, target)?;
        self.note(buf, target);
        Ok(sent)
    }

    fn try_send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        if self.is_muted() {
            return Ok(buf.len());
        }
        let sent = self.inner.try_send_to(buf, target)?;
        self.note(buf, target);
        Ok(sent)
    }
}

type SimDemux = DemuxSocket<Recording<SimulationSocket>>;

/// The listener's part, for a socket with no listener: read it, so its
/// QUIC ingress queue is filled.
fn pump<S: Socket>(socket: Arc<DemuxSocket<S>>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_RECV_PACKET_SIZE];
        while socket.recv_classified(&mut buf).await.is_ok() {}
    })
}

/// Run `fut` on the test runtime, letting every task run until nothing is
/// ready and then moving `time` to its next wakeup. Fails if virtual time
/// passes `limit` first.
pub(in crate::transport::quic) async fn drive<F>(
    time: &VirtualTime,
    limit: Duration,
    fut: F,
) -> F::Output
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let task = tokio::spawn(fut);
    let limit_ns = time.now_nanos() + limit.as_nanos() as u64;
    loop {
        // Enough turns for every runnable task to run until it waits.
        for _ in 0..64 {
            if task.is_finished() {
                return task.await.expect("the driven future panicked");
            }
            tokio::task::yield_now().await;
        }
        if task.is_finished() {
            return task.await.expect("the driven future panicked");
        }
        assert!(
            time.advance_to_next_wakeup().is_some(),
            "nothing is runnable and no timer is armed at {} ns: the transfer is stuck",
            time.now_nanos()
        );
        assert!(
            time.now_nanos() <= limit_ns,
            "virtual time passed {limit:?} before the future finished"
        );
    }
}

/// [`drive`] on a multi-thread runtime. The clock moves to the next wakeup
/// only when the runtime is idle ([`idle_workers`]): every worker parked
/// and nothing in the global queue, the same on two readings a real-time
/// millisecond apart (a worker that ran in between changes its park count).
/// Moving it while a worker is still busy (a handshake's crypto in a debug
/// build, say) fires that work's timers before it has had a chance to run,
/// up to quinn's idle timeout (#6220). A stuck test is caught by the
/// caller's real-time limit.
///
/// Must run on the thread that called `block_on`, not on a worker: its own
/// worker would never read as parked.
///
/// Limits: idleness is read from the workers only. Work elsewhere is
/// invisible to it: `spawn_blocking` and `block_in_place` threads, a
/// `std::thread` that wakes tasks, real I/O or real-time timers. So is a
/// worker preempted between parking and taking a task another thread just
/// queued for it, for as long as the global queue is not read. A caller with
/// any of those can still have the clock advanced over busy work; the QUIC
/// tests here use none (in-memory sockets on virtual time).
///
/// A run that cannot go on prints why once, so a caller's real-time watchdog
/// failure shows it: the runtime never read as idle for
/// [`DRIVE_DIAGNOSTIC_CHECKS`] checks in a row (busy work it cannot see the
/// end of, or a task that never parks), or it was idle with no wakeup left
/// to advance to for as many (a lost wakeup, or a task waiting on something
/// no timer will bring).
pub(in crate::transport) async fn drive_on_threads<F>(
    time: &VirtualTime,
    limit: Duration,
    fut: F,
) -> F::Output
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    assert_ne!(
        std::thread::current().name(),
        Some("tokio-rt-worker"),
        "drive_on_threads runs on the block_on thread, not on a worker"
    );
    let task = tokio::spawn(fut);
    let limit_ns = time.now_nanos() + limit.as_nanos() as u64;
    // Checks in a row that found the runtime busy, and that found it idle
    // with nothing to advance to.
    let (mut busy, mut stuck) = (0u32, 0u32);
    loop {
        for _ in 0..64 {
            if task.is_finished() {
                return task.await.expect("the driven future panicked");
            }
            tokio::task::yield_now().await;
        }
        let before = idle_workers();
        // Blocks only this thread (not a worker), and sets no runtime timer
        // that would wake the worker holding the time driver and change its
        // park count.
        std::thread::sleep(Duration::from_millis(1));
        if task.is_finished() {
            return task.await.expect("the driven future panicked");
        }
        if before.is_none() || before != idle_workers() {
            busy += 1;
            if busy == DRIVE_DIAGNOSTIC_CHECKS {
                eprintln!(
                    "drive_on_threads: the runtime has not been idle for {busy} checks in a row \
                     at {} ns: work it cannot see the end of, or a task that never parks",
                    time.now_nanos()
                );
            }
            continue;
        }
        busy = 0;
        if time.advance_to_next_wakeup().is_none() {
            stuck += 1;
            if stuck == DRIVE_DIAGNOSTIC_CHECKS {
                eprintln!(
                    "drive_on_threads: the runtime is idle and no wakeup is left to advance to \
                     at {} ns: a lost wakeup, or a task waiting on something no timer brings",
                    time.now_nanos()
                );
            }
            continue;
        }
        stuck = 0;
        assert!(
            time.now_nanos() <= limit_ns,
            "virtual time passed {limit:?} before the future finished, advancing only while \
             the runtime was idle"
        );
    }
}

/// Checks in a row of one kind after which [`drive_on_threads`] prints why
/// it cannot go on: about a second or more of real time.
const DRIVE_DIAGNOSTIC_CHECKS: u32 = 1000;

/// Each worker's park count if the runtime is idle (every worker parked,
/// none queued globally), else `None`. Two equal readings mean no worker
/// ran between them.
fn idle_workers() -> Option<Vec<u64>> {
    let metrics = tokio::runtime::Handle::current().metrics();
    if metrics.global_queue_depth() > 0 {
        return None;
    }
    let counts: Vec<u64> = (0..metrics.num_workers())
        .map(|worker| metrics.worker_park_unpark_count(worker))
        .collect();
    // Odd while the worker is parked.
    counts.iter().all(|count| count % 2 == 1).then_some(counts)
}

/// How long, in real time, a QUIC test's main future may go without being
/// polled before the test is failed ([`bounded`]).
const WATCHDOG: Duration = Duration::from_secs(120);

/// How long a QUIC test may run in all, in real time, however busy its main
/// future is. Only a test that loops without finishing should get here: it is
/// far above what the slowest one needs on a machine with many times more work
/// than cores. It serves plain `cargo test`: in CI, nextest ends any test
/// sooner (`slow-timeout` in `.config/nextest.toml`), without this message.
const WATCHDOG_TOTAL: Duration = Duration::from_secs(20 * 60);

/// Run an async test on its own thread and current-thread runtime, failing
/// it if its main future is not polled for [`WATCHDOG`]. A quinn driver that
/// spins (a poller that says writable while every send is refused) never
/// yields, so a test on the test's own runtime would hang `cargo test` forever
/// instead of failing; the spinning thread is left behind and dies with the
/// test process.
///
/// The limit is on time without progress, not on the whole run, because a
/// busy machine makes an honest test arbitrarily slow. The runtime has one
/// thread, so a task that never yields stops the main future's polls, while
/// [`drive`] yields to the runtime many times per step of the virtual clock and
/// so keeps them coming at any speed. A test that spins but does yield is
/// polled all the while; [`WATCHDOG_TOTAL`] ends that one.
pub(in crate::transport::quic) fn bounded<F, Fut>(test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    bounded_within(WATCHDOG, WATCHDOG_TOTAL, test)
}

/// [`bounded`] with its two limits: `stall` without a poll of the main future,
/// and `total` for the whole run.
fn bounded_within<F, Fut>(stall: Duration, total: Duration, test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc::RecvTimeoutError;

    // Time is counted in waits of `step`, each at least that long, rather than
    // read from a clock: neither limit can fire early, and a pause of the whole
    // process counts as one step.
    const STALL_STEPS: u32 = 20;
    let step = stall / STALL_STEPS;

    let (done, finished) = std::sync::mpsc::channel();
    let polls = Arc::new(AtomicU64::new(0));
    let counter = polls.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut test = Box::pin(test());
            // Counted here and not by a task of the watchdog's own, which would
            // change the order the test's tasks run in.
            runtime.block_on(std::future::poll_fn(move |cx| {
                counter.fetch_add(1, Ordering::Relaxed);
                test.as_mut().poll(cx)
            }))
        }));
        // The receiver is gone only if the watchdog already failed the test.
        done.send(outcome).ok();
    });

    let (mut seen, mut quiet, mut waited) = (0, 0, Duration::ZERO);
    loop {
        match finished.recv_timeout(step) {
            Ok(Ok(())) => return,
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            Err(RecvTimeoutError::Disconnected) => {
                panic!("the test's thread ended without reporting an outcome")
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
        waited += step;
        let now = polls.load(Ordering::Relaxed);
        quiet = if now == seen { quiet + 1 } else { 0 };
        seen = now;
        assert!(
            quiet < STALL_STEPS,
            "the test's main future was not polled for {stall:?} ({seen} polls in all, \
             {waited:?} into the test): a QUIC driver or the test is spinning without \
             yielding, or the test waits for something that never comes"
        );
        assert!(
            waited < total,
            "the test did not finish within {total:?} ({seen} polls of its main future in \
             all, none in the last {:?}): it loops without getting anywhere, or this \
             machine is extremely slow",
            quiet * step
        );
    }
}

/// The message [`bounded_within`] fails `test` with.
fn watchdog_failure<F, Fut>(stall: Duration, total: Duration, test: F) -> String
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        bounded_within(stall, total, test)
    }))
    .expect_err("the watchdog fails the test");
    match failure.downcast::<String>() {
        Ok(message) => *message,
        Err(other) => (*other.downcast::<&str>().expect("a text panic")).to_string(),
    }
}

/// A test that takes several times the stall limit but keeps being polled is
/// slow, not stuck: a machine at load 100 made honest matrix tests look like a
/// spinning driver.
#[test]
fn the_watchdog_lets_a_slow_test_that_progresses_finish() {
    let stall = Duration::from_secs(2);
    bounded_within(stall, 60 * stall, || async {
        for _ in 0..600 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
}

/// A task that never yields keeps the main future from being polled, though it
/// is ready to run all the while, and the failure says so.
#[test]
fn the_watchdog_fails_a_test_whose_driver_spins_without_yielding() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let message = watchdog_failure(
        Duration::from_millis(500),
        Duration::from_secs(60),
        || async move {
            let spinning = stopped.clone();
            tokio::spawn(async move {
                while !spinning.load(Ordering::Relaxed) {
                    std::thread::yield_now();
                }
            });
            while !stopped.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        },
    );
    // Lets the thread left behind end instead of using a core until the test
    // process does.
    stop.store(true, Ordering::Relaxed);
    // Not the count itself: on a busy machine the test's thread may not have
    // started within the limit.
    assert!(message.contains("was not polled for 500ms"), "{message}");
    assert!(message.contains("polls in all"), "{message}");
    assert!(message.contains("spinning without yielding"), "{message}");
}

/// A test that yields for ever is polled all the while, so only the limit on
/// the whole run ends it, and the failure does not blame a stalled driver. The
/// stall limit is the shorter one, so it would come first if polls stopped.
#[test]
fn the_watchdog_ends_a_test_that_yields_for_ever() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let message = watchdog_failure(
        Duration::from_secs(2),
        Duration::from_secs(4),
        || async move {
            while !stopped.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        },
    );
    stop.store(true, Ordering::Relaxed);
    assert!(message.contains("did not finish within 4s"), "{message}");
    assert!(message.contains("loops without getting"), "{message}");
}

/// A failed assertion in the test reaches the caller as it was raised.
#[test]
fn the_watchdog_passes_on_a_panic_in_the_test() {
    let message = watchdog_failure(WATCHDOG, WATCHDOG_TOTAL, || async {
        tokio::task::yield_now().await;
        panic!("raised by the test");
    });
    assert_eq!(message, "raised by the test");
}

/// The value of field `name` in a `{:?}` rendering, matched exactly: the
/// name must follow `{ ` or `, `, so `receive_window` does not match
/// `stream_receive_window`, and the value runs to the next `,` or `}` at
/// its own nesting level, so `1` does not match `100`.
fn debug_field(debug: &str, name: &str) -> String {
    for prefix in ["{ ", ", "] {
        let pattern = format!("{prefix}{name}: ");
        if let Some(at) = debug.find(&pattern) {
            let mut depth = 0i32;
            let rest = &debug[at + pattern.len()..];
            for (i, c) in rest.char_indices() {
                match c {
                    '(' | '[' | '{' => depth += 1,
                    ')' | ']' => depth -= 1,
                    '}' if depth == 0 => return rest[..i].trim().to_string(),
                    '}' => depth -= 1,
                    ',' if depth == 0 => return rest[..i].trim().to_string(),
                    _ => {}
                }
            }
        }
    }
    panic!("no field {name:?} in {debug}");
}

/// The window test endpoints start with, and keep: test paths have no budget
/// meter. 2 MiB, so a 1 MiB stream fits.
pub(super) const TEST_WINDOW: u64 = 2 * 1024 * 1024;

/// Settings with windows of [`TEST_WINDOW`].
pub(in crate::transport::quic) fn settings() -> QuicSettings {
    QuicSettings {
        memory_limit: 1024 * 1024 * 1024,
        idle_timeout: None,
        initial_window: Some(TEST_WINDOW),
        rate_limit: Default::default(),
        hello_version: None,
        link_quality: None,
        floor_gate_percent: 0,
    }
}

/// A native Hello version this build accepts that is not
/// `native_version::OWN`: this build's version with its patch one higher (the
/// floor is kept), with what `native_version::check` decodes it as. A Hello
/// site that sends OWN instead of the endpoint's `hello_version` is then
/// visible in what the peer decodes.
pub(in crate::transport::quic) fn other_hello_version() -> ([u8; 8], (u8, u8, u16)) {
    use crate::transport::connection_handler::native_version;
    let own = native_version::check(&native_version::OWN).expect("own version");
    let version = (own.0, own.1, own.2 + 1);
    let mut bytes = native_version::OWN;
    bytes[3..5].copy_from_slice(&version.2.to_be_bytes());
    assert_ne!(bytes, native_version::OWN);
    assert_eq!(
        native_version::check(&bytes),
        Ok(version),
        "premise: a version this build accepts"
    );
    (bytes, version)
}

/// [`settings`] whose native Hello carries `version`.
pub(in crate::transport::quic) fn settings_with_hello(version: [u8; 8]) -> QuicSettings {
    QuicSettings {
        hello_version: Some(version),
        link_quality: None,
        ..settings()
    }
}

/// Two endpoints, `a` (client) and `b` (server), on one simulated network.
pub(in crate::transport::quic) struct Pair {
    pub(super) time: VirtualTime,
    network: String,
    pub(super) a: QuicEndpoint,
    pub(super) b: QuicEndpoint,
    pub(super) a_addr: SocketAddr,
    pub(super) b_addr: SocketAddr,
    pub(super) a_keys: TransportKeypair,
    pub(super) b_keys: TransportKeypair,
    a_socket: Arc<SimDemux>,
    b_socket: Arc<SimDemux>,
    log: Arc<Mutex<Vec<Sent>>>,
    /// Loses every datagram `b` sends while set.
    pub(super) b_muted: Arc<std::sync::atomic::AtomicBool>,
    /// Loses every this-many-th datagram `a` sends while non-zero.
    pub(super) a_lose_every: Arc<std::sync::atomic::AtomicU64>,
    pumps: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        for pump in &self.pumps {
            pump.abort();
        }
        unregister_network_time_source(&self.network);
    }
}

/// Build a pair on addresses `a_addr` and `b_addr` (unique per test, since
/// the simulated network registry is keyed by address), with an egress cap
/// of `a_cap` bytes per second on `a`'s socket, on the same `VirtualTime`
/// as the endpoints. `b` accepts connections from `a`.
pub(in crate::transport::quic) async fn pair(
    network: &str,
    a_addr: SocketAddr,
    b_addr: SocketAddr,
    a_cap: Option<u64>,
) -> Pair {
    pair_with(network, a_addr, b_addr, a_cap, settings()).await
}

/// [`pair`] with both endpoints built from `settings`.
pub(in crate::transport::quic) async fn pair_with(
    network: &str,
    a_addr: SocketAddr,
    b_addr: SocketAddr,
    a_cap: Option<u64>,
    settings: QuicSettings,
) -> Pair {
    let time = VirtualTime::new();
    register_network_time_source(network, time.clone());
    register_address_network(a_addr, network);
    register_address_network(b_addr, network);
    let log = Arc::new(Mutex::new(Vec::new()));
    let b_muted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let a_lose_every = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let bind = |addr: SocketAddr,
                cap: Option<EgressCap>,
                muted: Arc<std::sync::atomic::AtomicBool>,
                lose_every: Arc<std::sync::atomic::AtomicU64>| {
        let time = time.clone();
        let log = log.clone();
        async move {
            let inner = SimulationSocket::bind(addr).await.expect("sim bind");
            Arc::new(DemuxSocket::wrap(
                Recording {
                    inner,
                    addr,
                    time,
                    log,
                    muted,
                    lose_every,
                    sends: Default::default(),
                },
                cap,
            ))
        }
    };
    let a_socket = bind(
        a_addr,
        a_cap.map(|rate| EgressCap::new(rate, time.clone())),
        Arc::default(),
        a_lose_every.clone(),
    )
    .await;
    let b_socket = bind(b_addr, None, b_muted.clone(), Arc::default()).await;
    let a_keys = TransportKeypair::new();
    let b_keys = TransportKeypair::new();
    let a = QuicEndpoint::bind(a_socket.clone(), a_addr, time.clone(), &settings, &a_keys)
        .expect("endpoint a");
    let b = QuicEndpoint::bind(b_socket.clone(), b_addr, time.clone(), &settings, &b_keys)
        .expect("endpoint b");
    let pumps = vec![pump(a_socket.clone()), pump(b_socket.clone())];
    Pair {
        time,
        network: network.to_string(),
        a,
        b,
        a_addr,
        b_addr,
        a_keys,
        b_keys,
        a_socket,
        b_socket,
        log,
        b_muted,
        a_lose_every,
        pumps,
    }
}

impl Pair {
    /// Send `bytes` from `a`'s socket to `b`'s, as a forger on the path would.
    pub(in crate::transport::quic) async fn inject_from_a(&self, bytes: &[u8]) {
        self.a_socket
            .send_to(bytes, self.b_addr)
            .await
            .expect("inject");
    }

    fn a_key(&self) -> TransportPublicKey {
        self.a_keys.public().clone()
    }

    fn b_key(&self) -> TransportPublicKey {
        self.b_keys.public().clone()
    }

    /// Connect `a` to `b`, send `payload` on one unidirectional stream from
    /// `a`, and return what `b` read and both connections.
    async fn transfer(
        &self,
        payload: Vec<u8>,
        limit: Duration,
    ) -> (Vec<u8>, QuicConnection, QuicConnection) {
        let permit = self
            .b
            .allow_peer(self.a_addr, self.a_keys.public())
            .expect("allow-set has room");
        let a = self.a.clone();
        let b = self.b.clone();
        let (b_addr, b_key) = (self.b_addr, self.b_key());
        let result = drive(&self.time, limit, async move {
            let (client, server) = tokio::join!(a.connect(b_addr, &b_key), async {
                b.accept()
                    .await
                    .expect("an incoming attempt")
                    .establish()
                    .await
            });
            let client = client.expect("client handshake");
            let server = server.expect("server accepted");
            let mut send = client.inner().open_uni().await.expect("open stream");
            let (_, received) = tokio::join!(
                async {
                    send.write_all(&payload).await.expect("write");
                    send.finish().expect("finish");
                },
                async {
                    let mut recv = server.inner().accept_uni().await.expect("accept stream");
                    recv.read_to_end(4 * 1024 * 1024).await.expect("read")
                }
            );
            (received, client, server)
        })
        .await;
        drop(permit);
        result
    }

    pub(in crate::transport::quic) fn sent(&self) -> Vec<Sent> {
        self.log.lock().unwrap().clone()
    }

    /// A third endpoint on the pair's network and clock, uncapped, at
    /// `addr`, with its keys. Its pump stops with the pair.
    pub(in crate::transport::quic) async fn third(
        &mut self,
        addr: SocketAddr,
    ) -> (QuicEndpoint, TransportKeypair) {
        register_address_network(addr, &self.network);
        let inner = SimulationSocket::bind(addr).await.expect("sim bind");
        let socket = Arc::new(DemuxSocket::wrap(
            Recording {
                inner,
                addr,
                time: self.time.clone(),
                log: self.log.clone(),
                muted: Arc::default(),
                lose_every: Arc::default(),
                sends: Default::default(),
            },
            None,
        ));
        let keys = TransportKeypair::new();
        let endpoint =
            QuicEndpoint::bind(socket.clone(), addr, self.time.clone(), &settings(), &keys)
                .expect("third endpoint");
        self.pumps.push(pump(socket));
        (endpoint, keys)
    }
}

/// The raw public key the holder of `key` presents (its SPKI DER).
fn spki_of(key: &TransportPublicKey) -> Vec<u8> {
    PeerKey::of(key).expect("a usable key").spki().to_vec()
}

pub(super) fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

pub(super) const MIB: usize = 1024 * 1024;

/// The versions `Cargo.lock` locks for the package `name`. Line endings are
/// normalised, so a checkout with CRLF endings reads the same.
pub(super) fn locked_versions(name: &str) -> Vec<String> {
    let lock = include_str!("../../../../../Cargo.lock").replace("\r\n", "\n");
    let header = format!("[[package]]\nname = \"{name}\"\nversion = \"");
    lock.match_indices(&header)
        .map(|(at, _)| {
            let rest = &lock[at + header.len()..];
            rest[..rest.find('"').expect("closing quote")].to_owned()
        })
        .collect()
}

/// Two endpoints on the simulated network complete a TLS 1.3 handshake
/// with Ed25519 raw public keys and move 1 MiB on a unidirectional stream,
/// on virtual time. Each side sees the other's key, the fixed ALPN, and no
/// server name (SNI is off). Every datagram either side sent is QUIC-class
/// with the fixed bit set (greasing is off) and at most 1200 bytes.
#[test]
fn handshake_and_one_mib_stream_on_virtual_time() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-handshake", net.addr(1), net.addr(2), None).await;
        let data = payload(MIB);
        let (received, client, server) = pair.transfer(data.clone(), Duration::from_secs(60)).await;
        assert_eq!(received.len(), data.len());
        assert!(received == data, "the stream arrived intact");

        let peer_key = |conn: &QuicConnection| -> Vec<u8> {
            let certs = conn
                .inner()
                .peer_identity()
                .expect("a raw public key was presented")
                .downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>()
                .expect("rustls identity");
            certs[0].to_vec()
        };
        assert_eq!(
            peer_key(&server),
            spki_of(pair.a_keys.public()),
            "server saw a's key"
        );
        assert_eq!(
            peer_key(&client),
            spki_of(pair.b_keys.public()),
            "client saw b's key"
        );
        let handshake = server
            .inner()
            .handshake_data()
            .expect("handshake data")
            .downcast::<quinn::crypto::rustls::HandshakeData>()
            .expect("rustls handshake data");
        assert_eq!(handshake.protocol.as_deref(), Some(ALPN));
        assert_eq!(handshake.server_name, None, "SNI is off");
        for conn in [&client, &server] {
            let controller = conn
                .inner()
                .congestion_state()
                .into_any()
                .downcast::<super::recycle::CappedCubic>()
                .expect("the acknowledgement-counting controller");
            let gate = controller.gate().expect("Cubic behind the loss gate");
            assert!(
                gate.wraps::<quinn::congestion::Cubic>(),
                "Cubic congestion control"
            );
        }

        let sent = pair.sent();
        assert!(
            sent.len() > MIB / usize::from(MAX_UDP_PAYLOAD),
            "the transfer was recorded"
        );
        for datagram in &sent {
            assert!(
                datagram.bytes.len() <= usize::from(MAX_UDP_PAYLOAD),
                "a {} byte datagram",
                datagram.bytes.len()
            );
            assert_eq!(classify(&datagram.bytes), DemuxClass::Quic);
            assert_ne!(
                datagram.bytes[0] & 0x40,
                0,
                "fixed bit cleared (greasing on?) in {:#04x}",
                datagram.bytes[0]
            );
        }
    })
}

/// The congestion controller a connection runs, by its telemetry name.
fn controller_of(conn: &QuicConnection) -> &'static str {
    conn.inner()
        .congestion_state()
        .into_any()
        .downcast::<super::recycle::CappedCubic>()
        .expect("the acknowledgement-counting controller")
        .controller_name()
}

/// [`settings`] with `quic-floor-gate-percent` at `percent`.
fn floor_settings(percent: u8) -> QuicSettings {
    QuicSettings {
        floor_gate_percent: percent,
        ..settings()
    }
}

/// `quic-floor-gate-percent` chooses the controller on both ends of an
/// upgrade connection: at 100 the client's `connect` and the server's
/// accept both run FloorGate, at 0 both run the loss gate.
#[test]
fn the_floor_gate_percent_chooses_the_controller_on_connect_and_accept() {
    bounded(|| async move {
        for (percent, name) in [(100u8, "cubic_floor"), (0, "cubic_gate")] {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair_with(
                &format!("quic-floor-choice-{percent}"),
                net.addr(1),
                net.addr(2),
                None,
                floor_settings(percent),
            )
            .await;
            let (received, client, server) = pair
                .transfer(payload(64 * 1024), Duration::from_secs(60))
                .await;
            assert_eq!(received.len(), 64 * 1024);
            assert_eq!(controller_of(&client), name, "connect at {percent}%");
            assert_eq!(controller_of(&server), name, "accept at {percent}%");
            // At 0 the pool is empty, so a connection that was selected all
            // the same would also run the loss gate: no refusal says none was.
            assert_eq!(pair.a.floor.slots.refused(), 0, "a at {percent}%");
            assert_eq!(pair.b.floor.slots.refused(), 0, "b at {percent}%");
        }
    })
}

/// The same on a native connection: the dialler's native transport and the
/// native waiter's accept follow the percent.
#[test]
fn the_floor_gate_percent_chooses_the_controller_on_a_native_connection() {
    bounded(|| async move {
        for (percent, name) in [(100u8, "cubic_floor"), (0, "cubic_gate")] {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair_with(
                &format!("quic-floor-native-{percent}"),
                net.addr(1),
                net.addr(2),
                None,
                floor_settings(percent),
            )
            .await;
            let _permit = pair
                .b
                .allow_native_peer_for_test(pair.a_addr, pair.a_keys.public())
                .expect("room");
            let (a, b, b_addr, b_key) = (
                pair.a.clone(),
                pair.b.clone(),
                pair.b_addr,
                pair.b_keys.public().clone(),
            );
            let (client, server) = drive(&pair.time, Duration::from_secs(60), async move {
                tokio::join!(a.dial_native_for_test(b_addr, &b_key), async {
                    let attempt = b.accept().await.expect("an attempt");
                    assert!(attempt.is_native());
                    attempt.establish().await
                })
            })
            .await;
            let (client, server) = (client.expect("client"), server.expect("server"));
            assert_eq!(controller_of(&client), name, "native dial at {percent}%");
            assert_eq!(controller_of(&server), name, "native accept at {percent}%");
            assert_eq!(pair.a.floor.slots.refused(), 0, "a at {percent}%");
            assert_eq!(pair.b.floor.slots.refused(), 0, "b at {percent}%");
            // The native dial takes the native FloorGate transport (its own
            // initial RTT), not the upgrade one, when selected.
            let core: &EndpointCore = &pair.a;
            let chosen = core.transport_for(pair.b_addr, &core.native_transport, true);
            let expected = if percent == 100 {
                &core.floor.native_transport
            } else {
                &core.native_transport
            };
            assert!(
                Arc::ptr_eq(&chosen, expected),
                "native transport at {percent}%"
            );
            let upgrade = core.transport_for(pair.b_addr, &core.transport, false);
            assert!(!Arc::ptr_eq(&upgrade, &chosen), "upgrade and native differ");
        }
    })
}

/// A gateway's admitted joiner runs the controller the gateway's percent
/// chooses: the joiner's server config is cloned from the admission config
/// and must take the FloorGate transport when selected.
#[test]
fn the_floor_gate_percent_chooses_the_controller_of_a_gateway_joiner() {
    bounded(|| async move {
        for (percent, name) in [(100u8, "cubic_floor"), (0, "cubic_gate")] {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair_with(
                &format!("quic-floor-joiner-{percent}"),
                net.addr(1),
                net.addr(2),
                None,
                floor_settings(percent),
            )
            .await;
            assert!(enable_admission(&pair.b, pair.time.clone()));
            let (dialled, joined) = native_dial_to_gateway(
                &pair.time,
                &pair.a,
                &pair.b,
                pair.b_addr,
                pair.b_keys.public(),
                Duration::from_secs(30),
            )
            .await;
            let _client = dialled.expect("the client connects");
            let server = joined
                .expect("an admitted joiner")
                .expect("the handshake proves a key");
            assert_eq!(controller_of(&server), name, "joiner at {percent}%");
            assert_eq!(pair.b.floor.slots.refused(), 0, "gateway at {percent}%");
        }
    })
}

/// A selected connection that finds the node's FloorGate pool empty runs
/// the loss gate, and the refusal is counted; the other end, with its own
/// pool, still runs FloorGate.
#[test]
fn a_selected_connection_with_no_free_slot_runs_the_loss_gate() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair_with(
            "quic-floor-pool-empty",
            net.addr(1),
            net.addr(2),
            None,
            floor_settings(100),
        )
        .await;
        let pool = pair.a.floor.slots.clone();
        assert_eq!(
            pool.capacity(),
            config::quic_floor_slots(settings().memory_limit, 100)
        );
        let held: Vec<_> = std::iter::from_fn(|| pool.try_take()).collect();
        assert_eq!(held.len(), pool.capacity());
        let refused = pool.refused();
        let (_, client, server) = pair.transfer(payload(1024), Duration::from_secs(60)).await;
        assert_eq!(controller_of(&client), "cubic_gate");
        assert_eq!(pool.refused(), refused + 1);
        assert_eq!(controller_of(&server), "cubic_floor");
        let b_pool = pair.b.floor.slots.clone();
        assert_eq!(b_pool.in_use(), 1, "the server's FloorGate holds a slot");
        drop(held);
        assert_eq!(pool.in_use(), 0, "the held slots came back");
        // The server's slot comes back once the connection has ended.
        drop((client, server));
        slots_settle(&pair.time, pool, b_pool, (0, 0)).await;
    })
}

/// Drive `time` until the two pools hold `want` slots, failing if that takes
/// more than two minutes of virtual time (a slot that never comes back).
async fn slots_settle(
    time: &VirtualTime,
    a: Arc<super::recycle::floor_gate::FloorSlots>,
    b: Arc<super::recycle::floor_gate::FloorSlots>,
    want: (usize, usize),
) {
    let clock = time.clone();
    drive(time, Duration::from_secs(120), async move {
        while (a.in_use(), b.in_use()) != want {
            clock.sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
}

/// A FloorGate's slot comes back when its connection ends, on both sides:
/// with one free slot per side, three connections in a row each run
/// FloorGate, which they can only if the one before gave its slot back
/// after both ends closed and dropped every handle. Then nothing is held.
#[test]
fn floor_gate_slots_come_back_when_connections_end() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair_with(
            "quic-floor-slot-release",
            net.addr(1),
            net.addr(2),
            None,
            floor_settings(100),
        )
        .await;
        let (pa, pb) = (pair.a.floor.slots.clone(), pair.b.floor.slots.clone());
        let (ca, cb) = (pa.capacity(), pb.capacity());
        assert!(ca >= 1 && cb >= 1, "premise: a pool on both sides");
        let held_a: Vec<_> = std::iter::from_fn(|| pa.try_take()).take(ca - 1).collect();
        let held_b: Vec<_> = std::iter::from_fn(|| pb.try_take()).take(cb - 1).collect();
        for round in 0..3 {
            let (received, client, server) = pair
                .transfer(payload(64 * 1024), Duration::from_secs(60))
                .await;
            assert_eq!(received.len(), 64 * 1024);
            assert_eq!(
                controller_of(&client),
                "cubic_floor",
                "client, round {round}"
            );
            assert_eq!(
                controller_of(&server),
                "cubic_floor",
                "server, round {round}"
            );
            assert_eq!((pa.in_use(), pb.in_use()), (ca, cb), "round {round}");
            drop((client, server));
            slots_settle(&pair.time, pa.clone(), pb.clone(), (ca - 1, cb - 1)).await;
        }
        assert_eq!((pa.refused(), pb.refused()), (0, 0));
        drop((held_a, held_b));
        assert_eq!((pa.in_use(), pb.in_use()), (0, 0));
    })
}

/// A handshake that fails (the client expects another key than the server
/// holds) gives back the slots both sides took for it: the next connection,
/// with one free slot per side, still runs FloorGate on both.
#[test]
fn a_failed_handshake_gives_its_floor_gate_slots_back() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair_with(
            "quic-floor-slot-failed",
            net.addr(1),
            net.addr(2),
            None,
            floor_settings(100),
        )
        .await;
        let (pa, pb) = (pair.a.floor.slots.clone(), pair.b.floor.slots.clone());
        let (ca, cb) = (pa.capacity(), pb.capacity());
        let held_a: Vec<_> = std::iter::from_fn(|| pa.try_take()).take(ca - 1).collect();
        let held_b: Vec<_> = std::iter::from_fn(|| pb.try_take()).take(cb - 1).collect();
        let permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).expect("room");
        let someone_else = TransportKeypair::new().public().clone();
        let (a, b, b_addr) = (pair.a.clone(), pair.b.clone(), pair.b_addr);
        let (pa2, pb2) = (pa.clone(), pb.clone());
        let (client, server, taken) = drive(&pair.time, Duration::from_secs(60), async move {
            let (client, server) = tokio::join!(a.connect(b_addr, &someone_else), async {
                b.accept().await.expect("an attempt").establish().await
            });
            (client, server, (pa2.in_use(), pb2.in_use()))
        })
        .await;
        assert!(client.is_err() && server.is_err(), "the handshake failed");
        assert_eq!(
            taken,
            (ca, cb),
            "premise: the attempt took a slot each side"
        );
        drop((client, server, permit));
        slots_settle(&pair.time, pa.clone(), pb.clone(), (ca - 1, cb - 1)).await;
        let (_, client, server) = pair.transfer(payload(1024), Duration::from_secs(60)).await;
        assert_eq!(controller_of(&client), "cubic_floor");
        assert_eq!(controller_of(&server), "cubic_floor");
        assert_eq!((pa.refused(), pb.refused()), (0, 0));
        drop((client, server, held_a, held_b));
        slots_settle(&pair.time, pa, pb, (0, 0)).await;
    })
}

/// At 50% the choice is made per connection from this node's key and the
/// REMOTE address, on every path that builds a connection: an upgrade
/// connect and accept, and a native dial and accept. Pairs are picked so
/// that, on each side, the remote address selects differently from this
/// side's own address, and so both outcomes appear on each side: passing
/// the wrong address, or not choosing per connection, turns this red.
#[test]
fn at_fifty_percent_each_connection_follows_its_own_selection() {
    use super::recycle::floor_selected;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let name = |selected: bool| {
            if selected {
                "cubic_floor"
            } else {
                "cubic_gate"
            }
        };
        // (native, the client's selection): each wanted once.
        let mut wanted = vec![(false, true), (false, false), (true, true), (true, false)];
        let mut tries = 0;
        while !wanted.is_empty() {
            tries += 1;
            assert!(tries <= 400, "no pair found for {wanted:?}");
            let net = crate::transport::test_net::subnet();
            let pair = pair_with(
                &format!("quic-floor-fifty-{tries}"),
                net.addr(1),
                net.addr(2),
                None,
                floor_settings(50),
            )
            .await;
            let (a_key, b_key) = (pair.a_keys.public().clone(), pair.b_keys.public().clone());
            let a_sel = floor_selected(&a_key, pair.b_addr, 50);
            let b_sel = floor_selected(&b_key, pair.a_addr, 50);
            let discriminating = a_sel != floor_selected(&a_key, pair.a_addr, 50)
                && b_sel != floor_selected(&b_key, pair.b_addr, 50)
                && a_sel != b_sel;
            let Some(at) = wanted
                .iter()
                .position(|(_, client)| discriminating && *client == a_sel)
            else {
                continue;
            };
            let (native, _) = wanted.remove(at);
            let (client, server) = if native {
                let _permit = pair
                    .b
                    .allow_native_peer_for_test(pair.a_addr, pair.a_keys.public())
                    .expect("room");
                let (a, b, b_addr) = (pair.a.clone(), pair.b.clone(), pair.b_addr);
                let (client, server) = drive(&pair.time, Duration::from_secs(60), async move {
                    tokio::join!(a.dial_native_for_test(b_addr, &b_key), async {
                        let attempt = b.accept().await.expect("an attempt");
                        assert!(attempt.is_native());
                        attempt.establish().await
                    })
                })
                .await;
                (client.expect("client"), server.expect("server"))
            } else {
                let (_, client, server) =
                    pair.transfer(payload(1024), Duration::from_secs(60)).await;
                (client, server)
            };
            assert_eq!(
                controller_of(&client),
                name(a_sel),
                "client, native {native}"
            );
            assert_eq!(
                controller_of(&server),
                name(b_sel),
                "server, native {native}"
            );
        }
    })
}

/// A real FloorGate connection's decisions reach the path report and the
/// transfer figures: with every 25th datagram the client sends lost, a
/// transfer at 100% gives FloorGate loss events to decide, the node's
/// `floor_*` counts receive exactly the change since the report was built
/// (once, however often it reports), and the figures a transfer reads
/// (`FiguresSource`, `path/transfer.rs`) carry the same counts and `p0`
/// reading. `p0` itself stays 0 here: the simulated link is too fast for
/// FloorGate to judge a round (no empty or busy round is counted, also not
/// after a 4 MiB lossless transfer), so its rise is covered by the
/// estimator tests in `recycle/floor_gate/tests.rs`, not this one. At the
/// end both ends and the report are dropped and both slot pools must return
/// to empty.
#[test]
fn a_lossy_floor_gate_transfer_reports_its_decisions() {
    use super::path::transfer::FiguresSource;
    use super::recycle::floor_gate::FLOOR_COUNTS;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair_with(
            "quic-floor-report",
            net.addr(1),
            net.addr(2),
            None,
            floor_settings(100),
        )
        .await;
        let (client, server) = connected(&pair).await;
        assert_eq!(controller_of(&client), "cubic_floor");
        let counts = client
            .inner()
            .congestion_state()
            .into_any()
            .downcast::<super::recycle::CappedCubic>()
            .expect("the capped controller")
            .floor_counts()
            .expect("FloorGate's counts");
        let at_start = counts.read();
        let node: &'static crate::transport::metrics::QuicDataCounters =
            Box::leak(Box::new(crate::transport::metrics::QuicDataCounters::new()));
        let mut report = super::recycle::PathReport::new(
            client.inner().clone(),
            node,
            0,
            None,
            super::recycle::Carrying {
                now: Arc::default(),
                at_end: Arc::default(),
            },
        );
        pair.a_lose_every
            .store(25, std::sync::atomic::Ordering::SeqCst);
        let (raw_client, raw_server) = (client.inner().clone(), server.inner().clone());
        let data = payload(2 * MIB);
        let received = drive(&pair.time, Duration::from_secs(300), async move {
            let mut send = raw_client.open_uni().await.expect("open");
            let (_, received) = tokio::join!(
                async {
                    send.write_all(&data).await.expect("write");
                    send.finish().expect("finish");
                },
                async {
                    let mut recv = raw_server.accept_uni().await.expect("accept");
                    recv.read_to_end(4 * MIB).await.expect("read")
                }
            );
            received
        })
        .await;
        pair.a_lose_every
            .store(0, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(received.len(), 2 * MIB);
        assert!(
            client.inner().stats().path.lost_packets > 0,
            "premise: loss"
        );
        let now = counts.read();
        let delta: [u64; FLOOR_COUNTS] = std::array::from_fn(|i| now[i] - at_start[i]);
        assert!(
            delta[..4].iter().sum::<u64>() > 0,
            "FloorGate decided loss events: {delta:?}"
        );
        report.report(Some(1));
        report.report(Some(2));
        assert_eq!(
            node.snapshot(false).floor_loss,
            delta.to_vec(),
            "the node counts the change, once"
        );
        let figures = FiguresSource::of(&client).figures().expect("figures");
        assert_eq!(figures.controller, "cubic_floor");
        assert_eq!(figures.floor, Some((counts.read(), counts.p0_ppm())));
        drop(report);
        // Nothing the transfer path or the report held may keep a slot: with
        // the report gone and both ends dropped, both pools are empty.
        drop((figures, client, server));
        slots_settle(
            &pair.time,
            pair.a.floor.slots.clone(),
            pair.b.floor.slots.clone(),
            (0, 0),
        )
        .await;
    })
}

/// A peer stays on the demux allow-set exactly as long as its QUIC
/// connection: on both sides it is allowed while the connection is open and
/// removed once the connection has ended, here by the client dropping its
/// handle (which closes the connection) and the server seeing the close.
#[test]
fn a_peer_leaves_the_allow_set_when_its_connection_ends() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-allow-lifecycle", net.addr(1), net.addr(2), None).await;
        let (received, client, server) =
            pair.transfer(payload(1000), Duration::from_secs(60)).await;
        assert_eq!(received.len(), 1000);
        // `transfer` dropped its own permit; only the connections hold the
        // addresses now.
        assert!(
            pair.a_socket.is_quic_source_allowed(pair.b_addr),
            "client side"
        );
        assert!(
            pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "server side"
        );

        drop(client);
        let server_conn = server.inner().clone();
        drive(&pair.time, Duration::from_secs(60), async move {
            server_conn.closed().await;
        })
        .await;
        // Let the watchers run after the close they waited for.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(
            !pair.a_socket.is_quic_source_allowed(pair.b_addr),
            "client side released"
        );
        assert!(
            !pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "server side released"
        );
        drop(server);
    })
}

/// The handshake fails when the client offers another ALPN protocol, on
/// both sides, and neither side keeps the other on its allow-set.
#[test]
fn a_client_with_another_alpn_is_refused() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-alpn", net.addr(1), net.addr(2), None).await;
        let _permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).expect("room");
        let b_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let mut tls = config::rustls_client_config(
            pair.a.identity.certified_key(),
            Arc::new(PinnedServerKey::new(&b_peer)),
        )
        .unwrap();
        tls.alpn_protocols = vec![b"something-else".to_vec()];
        let client_config = pair.a.client_config(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(Arc::new(tls)).unwrap(),
        ));
        let a = pair.a.clone();
        let b = pair.b.clone();
        let b_addr = pair.b_addr;
        let (client, server) = drive(&pair.time, Duration::from_secs(60), async move {
            tokio::join!(
                async {
                    a.connect_with(b_addr, client_config, b_peer)
                        .await
                        .map(|_| ())
                },
                async {
                    b.accept()
                        .await
                        .expect("an attempt")
                        .establish()
                        .await
                        .map(|_| ())
                }
            )
        })
        .await;
        assert!(
            matches!(client, Err(QuicConnectError::Connection(_))),
            "{client:?}"
        );
        assert!(server.is_err(), "the server's handshake failed too");
        // Neither failed handshake leaves its peer on the allow-set.
        drop(_permit);
        assert!(
            !pair.a_socket.is_quic_source_allowed(pair.b_addr),
            "client side"
        );
        assert!(
            !pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "server side"
        );
    })
}

/// What one handshake attempt ended with, on each side.
type Outcome = (
    Result<QuicConnection, QuicConnectError>,
    Result<QuicConnection, quinn::ConnectionError>,
);

/// How the server side of [`attempt`] answers the attempt.
enum ServerTls {
    /// As the node does: TLS pinned to the key the source was allowed with.
    Pinned,
    /// With this rustls configuration instead (an impostor's).
    Custom(Box<rustls::ServerConfig>),
    /// With this QUIC TLS configuration, which may serve several attempts.
    Shared(Arc<quinn::crypto::rustls::QuicServerConfig>),
}

/// `client` connects to `server` at `server_addr` with `client_config`,
/// and `server` accepts the attempt, answering it as `server_tls` says. The
/// caller has allowed the client's address on `server`.
async fn attempt(
    time: &VirtualTime,
    client: &QuicEndpoint,
    server: &QuicEndpoint,
    server_addr: SocketAddr,
    (client_config, expected_server): (quinn::ClientConfig, PeerKey),
    server_tls: ServerTls,
) -> Outcome {
    let (client, server) = (client.clone(), server.clone());
    drive(time, Duration::from_secs(60), async move {
        tokio::join!(
            client.connect_with(server_addr, client_config, expected_server),
            async {
                let incoming = server.accept().await.expect("an incoming attempt");
                match server_tls {
                    ServerTls::Pinned => incoming.establish().await,
                    ServerTls::Custom(_) | ServerTls::Shared(_) => {
                        let mut config = (*server.server).clone();
                        config.crypto = match server_tls {
                            ServerTls::Custom(tls) => Arc::new(
                                quinn::crypto::rustls::QuicServerConfig::try_from(Arc::new(*tls))
                                    .unwrap(),
                            ),
                            ServerTls::Shared(tls) => tls,
                            ServerTls::Pinned => unreachable!("matched above"),
                        };
                        let peer_stats =
                            crate::transport::TRANSPORT_METRICS.track_peer(incoming.source());
                        let connection =
                            super::socket::with_poller_holds(&incoming.cap_holds, || {
                                incoming.incoming.accept_with(Arc::new(config))
                            })?
                            .await?;
                        Ok(QuicConnection::new(
                            connection,
                            incoming.permit,
                            Some(incoming.hold),
                            incoming.peer,
                            incoming.health,
                            incoming.cap_holds,
                            peer_stats,
                        ))
                    }
                }
            }
        )
    })
    .await
}

/// The client configuration `endpoint` builds for a server expected to hold
/// `server_key`, as `connect` does.
fn pinned_client_config(
    endpoint: &QuicEndpoint,
    server_key: &TransportPublicKey,
) -> (quinn::ClientConfig, PeerKey) {
    let peer = PeerKey::of(server_key).unwrap();
    let tls = endpoint.identity.client_tls(&peer).unwrap();
    (endpoint.client_config(Arc::new(tls)), peer)
}

/// A client configuration that presents `key` (any raw public key and
/// signer) and expects the server to hold `server_key`.
fn client_config_presenting(
    endpoint: &QuicEndpoint,
    key: Arc<rustls::sign::CertifiedKey>,
    server_key: &TransportPublicKey,
) -> (quinn::ClientConfig, PeerKey) {
    let peer = PeerKey::of(server_key).unwrap();
    let tls = config::tls_client_config(
        key,
        Arc::new(PinnedServerKey::new(&peer)),
        config::Alpn::Upgrade,
    )
    .unwrap();
    (endpoint.client_config(Arc::new(tls)), peer)
}

/// A server configuration that presents `key` and expects the client to
/// hold `client_key`.
fn server_tls_presenting(
    key: Arc<rustls::sign::CertifiedKey>,
    client_key: &TransportPublicKey,
) -> rustls::ServerConfig {
    config::rustls_server_config(
        key,
        Arc::new(PinnedClientKey::new(&PeerKey::of(client_key).unwrap())),
    )
    .unwrap()
}

/// A raw public key of `claimed` signed by `signer`'s secret: an impostor
/// claiming another node's key without holding it.
fn claimed_key(
    claimed: &TransportPublicKey,
    signer: &TransportKeypair,
) -> Arc<rustls::sign::CertifiedKey> {
    Arc::new(rustls::sign::CertifiedKey::new(
        vec![rustls::pki_types::CertificateDer::from(spki_of(claimed))],
        Arc::new(super::identity::XeddsaSigningKey::new(signer).unwrap()),
    ))
}

/// TLS alert `access_denied`: the presented key is not the expected one
/// (rustls's `ApplicationVerificationFailure`).
const ACCESS_DENIED: u8 = 49;
/// TLS alert `decrypt_error`: the CertificateVerify signature does not
/// verify under the expected key (rustls's `BadSignature`).
const DECRYPT_ERROR: u8 = 51;

/// The TLS alert a connection error carries (QUIC crypto error 0x100 +
/// alert), from either side: raised locally, or received in the peer's
/// CONNECTION_CLOSE.
fn tls_alert(error: &quinn::ConnectionError) -> Option<u8> {
    let code = match error {
        quinn::ConnectionError::TransportError(e) => e.code,
        quinn::ConnectionError::ConnectionClosed(close) => close.error_code,
        quinn::ConnectionError::VersionMismatch
        | quinn::ConnectionError::ApplicationClosed(_)
        | quinn::ConnectionError::Reset
        | quinn::ConnectionError::TimedOut
        | quinn::ConnectionError::LocallyClosed
        | quinn::ConnectionError::CidsExhausted => return None,
    };
    let code = u64::from(code);
    (0x100..0x200)
        .contains(&code)
        .then_some((code - 0x100) as u8)
}

/// The handshake was refused, with TLS alert `alert` on BOTH sides, so a
/// refusal test cannot pass for an unrelated failure (a timeout, a version
/// mismatch, another alert). The client's side fails outright when it
/// refused the server; when the SERVER refused the client, TLS 1.3 lets the
/// client finish its side first (it sends its Finished without waiting for
/// a verdict on its key), so `connect` may return a connection, which the
/// server's CONNECTION_CLOSE then ends before any stream: the test drives
/// it until it closes and reads the alert from that close.
/// `client_refused_server` says which side refused.
async fn assert_refused(
    time: &VirtualTime,
    outcome: Outcome,
    client_refused_server: bool,
    alert: u8,
    what: &str,
) {
    let (client, server) = outcome;
    match &server {
        Err(error) => assert_eq!(
            tls_alert(error),
            Some(alert),
            "{what}: the server side failed with {error:?}"
        ),
        Ok(_) => panic!("{what}: the server side completed: {server:?}"),
    }
    let client_error = match client {
        Err(QuicConnectError::Connection(error)) => error,
        Ok(_) if client_refused_server => {
            panic!("{what}: the client accepted the server's key")
        }
        Err(other) => panic!("{what}: the client failed before the handshake: {other:?}"),
        Ok(connection) => {
            let inner = connection.inner().clone();
            drive(time, Duration::from_secs(60), async move {
                inner.closed().await
            })
            .await
        }
    };
    assert_eq!(
        tls_alert(&client_error),
        Some(alert),
        "{what}: the client side ended by {client_error:?}"
    );
}

/// With the keys each side expects, the handshake completes in both
/// directions over one pair of endpoints, and each side sees the other's
/// converted transport key. Every refusal test below uses the same setup,
/// so they fail because of the key and not the setup.
#[test]
fn handshakes_with_the_expected_keys_succeed_both_ways() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-ok", net.addr(1), net.addr(2), None).await;
        for (client, server, client_keys, server_keys, server_addr, client_addr) in [
            (
                &pair.a,
                &pair.b,
                &pair.a_keys,
                &pair.b_keys,
                pair.b_addr,
                pair.a_addr,
            ),
            (
                &pair.b,
                &pair.a,
                &pair.b_keys,
                &pair.a_keys,
                pair.a_addr,
                pair.b_addr,
            ),
        ] {
            let _permit = server
                .allow_peer(client_addr, client_keys.public())
                .unwrap();
            let (client_conn, server_conn) = attempt(
                &pair.time,
                client,
                server,
                server_addr,
                pinned_client_config(client, server_keys.public()),
                ServerTls::Pinned,
            )
            .await;
            let (client_conn, server_conn) = (client_conn.unwrap(), server_conn.unwrap());
            assert_eq!(
                client_conn.peer_key(),
                &PeerKey::of(server_keys.public()).unwrap()
            );
            assert_eq!(
                server_conn.peer_key(),
                &PeerKey::of(client_keys.public()).unwrap()
            );
            assert_eq!(server_conn.peer_key().transport_key(), client_keys.public());
            let presented = |conn: &QuicConnection| {
                conn.inner()
                    .peer_identity()
                    .unwrap()
                    .downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>()
                    .unwrap()[0]
                    .to_vec()
            };
            assert_eq!(presented(&client_conn), spki_of(server_keys.public()));
            assert_eq!(presented(&server_conn), spki_of(client_keys.public()));
        }
    })
}

/// A client that expects another key than the server holds refuses the
/// server, and the server's side fails too.
#[test]
fn a_server_without_the_expected_key_is_refused() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-wrong-server", net.addr(1), net.addr(2), None).await;
        let _permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let someone_else = TransportKeypair::new();
        let outcome = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            pinned_client_config(&pair.a, someone_else.public()),
            ServerTls::Pinned,
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            true,
            ACCESS_DENIED,
            "wrong expected server key",
        )
        .await;
        // `connect`, the node's path, refuses it the same way.
        let (a, b, b_addr) = (pair.a.clone(), pair.b.clone(), pair.b_addr);
        let key = someone_else.public().clone();
        let outcome = drive(&pair.time, Duration::from_secs(60), async move {
            tokio::join!(a.connect(b_addr, &key), async {
                b.accept().await.expect("an attempt").establish().await
            })
        })
        .await;
        assert_refused(
            &pair.time,
            outcome,
            true,
            ACCESS_DENIED,
            "connect with a wrong expected server key",
        )
        .await;
    })
}

/// A server that was told to expect another key than the client holds
/// refuses the client.
#[test]
fn a_client_without_the_expected_key_is_refused() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-wrong-client", net.addr(1), net.addr(2), None).await;
        let someone_else = TransportKeypair::new();
        let _permit = pair
            .b
            .allow_peer(pair.a_addr, someone_else.public())
            .unwrap();
        let outcome = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            pinned_client_config(&pair.a, pair.b_keys.public()),
            ServerTls::Pinned,
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            false,
            ACCESS_DENIED,
            "wrong client key",
        )
        .await;
    })
}

/// A plain Ed25519 raw public key (one not converted from any transport
/// key, signed by ring's own Ed25519) is refused on either side.
#[test]
fn a_foreign_ed25519_key_is_refused_on_either_side() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-foreign", net.addr(1), net.addr(2), None).await;
        let _permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let foreign = TestIdentity::generate();
        let outcome = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            pinned_client_config(&pair.a, pair.b_keys.public()),
            ServerTls::Custom(Box::new(server_tls_presenting(
                foreign.key.clone(),
                pair.a_keys.public(),
            ))),
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            true,
            ACCESS_DENIED,
            "server with a foreign key",
        )
        .await;
        let outcome = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            client_config_presenting(&pair.a, foreign.key.clone(), pair.b_keys.public()),
            ServerTls::Pinned,
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            false,
            ACCESS_DENIED,
            "client with a foreign key",
        )
        .await;
    })
}

/// A man in the middle M, with its own transport key, between a and b,
/// cannot complete either leg. Toward a (which expects b's key) it fails
/// presenting its own key, and presenting b's key it cannot sign as b.
/// Toward b (which expects a's key from the address M uses) it fails
/// presenting its own key, and presenting a's key it cannot sign as a.
#[test]
fn a_man_in_the_middle_with_its_own_key_fails_both_legs() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-mitm", net.addr(1), net.addr(2), None).await;
        let m_addr: SocketAddr = net.addr(3);
        register_address_network(m_addr, &pair.network);
        let m_socket = Arc::new(DemuxSocket::wrap(
            SimulationSocket::bind(m_addr).await.unwrap(),
            None,
        ));
        let _m_pump = pump(m_socket.clone());
        let m_keys = TransportKeypair::new();
        let m =
            QuicEndpoint::bind(m_socket, m_addr, pair.time.clone(), &settings(), &m_keys).unwrap();

        // Leg to a: a dials M believing it is b.
        let _permit = m.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let outcome = attempt(
            &pair.time,
            &pair.a,
            &m,
            m_addr,
            pinned_client_config(&pair.a, pair.b_keys.public()),
            ServerTls::Pinned,
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            true,
            ACCESS_DENIED,
            "M toward a with its own key",
        )
        .await;
        let outcome = attempt(
            &pair.time,
            &pair.a,
            &m,
            m_addr,
            pinned_client_config(&pair.a, pair.b_keys.public()),
            ServerTls::Custom(Box::new(server_tls_presenting(
                claimed_key(pair.b_keys.public(), &m_keys),
                pair.a_keys.public(),
            ))),
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            true,
            DECRYPT_ERROR,
            "M toward a claiming b's key",
        )
        .await;

        // Leg to b: b expects a's key from M's address.
        let _permit = pair.b.allow_peer(m_addr, &pair.a_key()).unwrap();
        let outcome = attempt(
            &pair.time,
            &m,
            &pair.b,
            pair.b_addr,
            pinned_client_config(&m, pair.b_keys.public()),
            ServerTls::Pinned,
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            false,
            ACCESS_DENIED,
            "M toward b with its own key",
        )
        .await;
        let outcome = attempt(
            &pair.time,
            &m,
            &pair.b,
            pair.b_addr,
            client_config_presenting(
                &m,
                claimed_key(pair.a_keys.public(), &m_keys),
                pair.b_keys.public(),
            ),
            ServerTls::Pinned,
        )
        .await;
        assert_refused(
            &pair.time,
            outcome,
            false,
            DECRYPT_ERROR,
            "M toward b claiming a's key",
        )
        .await;
    })
}

/// An address stays bound to the key an attempt or connection from it was
/// authenticated against, even after the permit that allowed it is gone:
/// while the attempt, then the connection, is alive, allowing the address
/// for another key is a `KeyConflict`, and a new attempt from it reaches
/// the endpoint and is ignored by `accept` (no permit). Once the connection has closed the address takes
/// a new key.
#[test]
fn a_live_attempt_or_connection_keeps_its_address_bound_to_its_key() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-hold", net.addr(1), net.addr(2), None).await;
        let other = TransportKeypair::new();
        let permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let (a, b, b_addr, b_key) = (pair.a.clone(), pair.b.clone(), pair.b_addr, pair.b_key());
        let client = tokio::spawn(async move { a.connect(b_addr, &b_key).await });
        let incoming = drive(&pair.time, Duration::from_secs(60), async move {
            b.accept().await.expect("an attempt")
        })
        .await;
        assert_eq!(incoming.peer, PeerKey::of(pair.a_keys.public()).unwrap());

        // The attempt holds the binding after the permit is gone.
        drop(permit);
        assert!(matches!(
            pair.b.allow_peer(pair.a_addr, other.public()),
            Err(QuicAllowError::KeyConflict)
        ));
        assert!(
            pair.b.expected_clients.get(pair.a_addr).is_none(),
            "no permit"
        );

        // So does the connection it becomes.
        let server = drive(&pair.time, Duration::from_secs(60), async move {
            incoming.establish().await
        })
        .await
        .expect("handshake");
        let client = client.await.unwrap().expect("client handshake");
        assert_eq!(server.peer_key().transport_key(), pair.a_keys.public());
        assert!(matches!(
            pair.b.allow_peer(pair.a_addr, other.public()),
            Err(QuicAllowError::KeyConflict)
        ));
        // A second attempt from the address, while only the connection
        // holds its key (no permit), reaches b's queue and is ignored by
        // accept(), not accepted under the held key.
        let forwarded_before = pair
            .b_socket
            .quic_outcome_count(crate::transport::metrics::QuicIngressOutcome::Forwarded);
        let (a2, b_addr2, b_key2) = (pair.a.clone(), pair.b_addr, pair.b_key());
        let second = tokio::spawn(async move { a2.connect(b_addr2, &b_key2).await.map(|_| ()) });
        let (b2, time) = (pair.b.clone(), pair.time.clone());
        let accepted = drive(&pair.time, Duration::from_secs(60), async move {
            tokio::select! {
                incoming = b2.accept() => incoming.map(|_| ()),
                _ = time.sleep(Duration::from_secs(5)) => None,
            }
        })
        .await;
        assert!(
            pair.b_socket
                .quic_outcome_count(crate::transport::metrics::QuicIngressOutcome::Forwarded)
                > forwarded_before,
            "the second Initial reached b's ingress queue"
        );
        assert!(
            accepted.is_none(),
            "an attempt from an address with no permit is ignored"
        );
        second.abort();

        // The same key may be allowed again meanwhile.
        drop(pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap());

        // Closed: the binding goes, and another key may take the address.
        drop(client);
        let server_conn = server.inner().clone();
        drive(&pair.time, Duration::from_secs(60), async move {
            server_conn.closed().await;
        })
        .await;
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        let _moved = pair
            .b
            .allow_peer(pair.a_addr, other.public())
            .expect("the address takes a new key once nothing uses the old one");
        drop(server);
    })
}

/// `allow_peer` keeps one key per address: a second permit for the same
/// key is fine, another key is refused while the first is held, and the
/// address takes a new key once every permit is gone.
#[test]
fn an_allowed_address_keeps_its_key_until_released() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-permits", net.addr(1), net.addr(2), None).await;
        let other = TransportKeypair::new();
        let first = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let second = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        assert!(matches!(
            pair.b.allow_peer(pair.a_addr, other.public()),
            Err(QuicAllowError::KeyConflict)
        ));
        // The refused call left the address allowed with a's key.
        assert_eq!(
            pair.b.expected_clients.get(pair.a_addr),
            Some(PeerKey::of(pair.a_keys.public()).unwrap())
        );
        drop(first);
        assert!(pair.b_socket.is_quic_source_allowed(pair.a_addr));
        assert!(pair.b.expected_clients.get(pair.a_addr).is_some());
        drop(second);
        assert!(!pair.b_socket.is_quic_source_allowed(pair.a_addr));
        assert!(pair.b.expected_clients.get(pair.a_addr).is_none());
        let _third = pair.b.allow_peer(pair.a_addr, other.public()).unwrap();
        assert_eq!(
            pair.b.expected_clients.get(pair.a_addr),
            Some(PeerKey::of(other.public()).unwrap())
        );
    })
}

/// The same seed gives the same event-level trace: the same datagrams, in
/// the same order, at the same virtual times, between the same endpoints,
/// of the same lengths and header forms. The BYTES differ between runs:
/// rustls draws its key exchange and handshake randoms from ring's OS RNG,
/// which `GlobalRng` does not reach, so ciphertexts (and the
/// header-protected bits of the first byte) are not repeatable. The key
/// material (reset key, token key, CID MAC key) is from the OS too, so the
/// MAC half of every connection ID differs between runs; the trace does not
/// include bytes, so it compares only what stays deterministic.
#[test]
fn the_same_seed_gives_the_same_event_trace() {
    bounded(|| async move {
        async fn run() -> Vec<(u64, bool, usize, bool)> {
            // Let tasks left over from an earlier run (connection drivers
            // closing) finish before seeding, so they cannot draw from this
            // run's seeded RNG.
            for _ in 0..1_000 {
                tokio::task::yield_now().await;
            }
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let (a_addr, b_addr) = (net.addr(1), net.addr(2));
            let pair = pair(&format!("quic-determinism-{a_addr}"), a_addr, b_addr, None).await;
            let (received, _client, _server) = pair
                .transfer(payload(256 * 1024), Duration::from_secs(60))
                .await;
            assert_eq!(received.len(), 256 * 1024);
            pair.sent()
                .into_iter()
                .map(|d| {
                    (
                        d.at_ns,
                        d.from == a_addr,
                        d.bytes.len(),
                        // The header form bit is not header-protected.
                        d.bytes[0] & 0x80 != 0,
                    )
                })
                .collect()
        }
        let first = run().await;
        let second = run().await;
        assert!(first.len() > 100, "a real transfer was traced");
        assert_eq!(first, second, "the event trace must repeat under one seed");
    })
}

/// A bulk QUIC transfer through a socket with an egress cap stays within the
/// cap's bound: over every interval ending at a send, the bytes sent are at
/// most `burst + rate * interval` (every datagram the endpoint sends is
/// admitted by the cap; nothing is charged unpaced, so nothing is forgiven).
/// Without the cap the same transfer breaks that bound, so the check is not
/// one any transfer passes.
#[test]
fn a_bulk_transfer_under_the_egress_cap_stays_within_its_bound() {
    bounded(|| async move {
        const RATE: u64 = 2_000_000;
        let check = |sent: &[Sent], from: SocketAddr, burst: u64| -> Result<(), String> {
            let sends: Vec<(u64, u64)> = sent
                .iter()
                .filter(|d| d.from == from)
                .map(|d| (d.at_ns, d.bytes.len() as u64))
                .collect();
            for end in 0..sends.len() {
                let mut bytes = 0u64;
                for start in (0..=end).rev() {
                    bytes += sends[start].1;
                    let interval_ns = sends[end].0 - sends[start].0;
                    let allowed =
                        burst + (RATE as u128 * interval_ns as u128 / 1_000_000_000) as u64;
                    if bytes > allowed {
                        return Err(format!(
                            "{bytes} bytes in {interval_ns} ns (sends {start}..={end}), allowed {allowed}"
                        ));
                    }
                }
            }
            Ok(())
        };
        let burst = EgressCap::new(RATE, VirtualTime::new()).burst_bytes();

        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let capped = pair("quic-cap", net.addr(1), net.addr(2), Some(RATE)).await;
        let (received, _c, _s) = capped
            .transfer(payload(MIB), Duration::from_secs(120))
            .await;
        assert_eq!(received.len(), MIB);
        let sent = capped.sent();
        check(&sent, capped.a_addr, burst).expect("the capped transfer stays within the bound");
        let stats = capped.a_socket.egress_cap().expect("a cap").stats();
        let a_bytes: u64 = sent
            .iter()
            .filter(|d| d.from == capped.a_addr)
            .map(|d| d.bytes.len() as u64)
            .sum();
        assert_eq!(stats.bytes, a_bytes, "every byte sent was charged, once");
        assert_eq!(
            stats.packets[crate::transport::metrics::EgressDecision::Unpaced as usize],
            0,
            "nothing went around the cap's admission"
        );
        let elapsed_ns = sent.last().unwrap().at_ns - sent.first().unwrap().at_ns;
        assert!(
            elapsed_ns as u128 * RATE as u128 / 1_000_000_000 >= (MIB as u128 * 9 / 10),
            "1 MiB took {elapsed_ns} ns at {RATE} B/s"
        );
        drop(capped);
        let net2 = crate::transport::test_net::subnet();

        let uncapped = pair("quic-nocap", net2.addr(1), net2.addr(2), None).await;
        let (received, _c, _s) = uncapped
            .transfer(payload(MIB), Duration::from_secs(120))
            .await;
        assert_eq!(received.len(), MIB);
        assert!(
            check(&uncapped.sent(), uncapped.a_addr, burst).is_err(),
            "without the cap the same transfer must exceed the bound, or the check proves nothing"
        );
    })
}

/// A dual-stack endpoint (`[::]`) completes handshakes with an IPv4 peer in
/// both directions, over real UDP sockets on loopback: it receives the
/// peer's datagrams from a plain IPv4 address and sends to it on an IPv6
/// socket.
#[test]
fn a_dual_stack_endpoint_talks_to_an_ipv4_peer() {
    bounded(|| async move {
        use crate::transport::UdpTransportSocket;
        let _seed = GlobalRng::seed_guard(SEED);
        // Skip, saying so, where the host cannot do dual-stack: no IPv6, or
        // IPv6 sockets forced to v6-only.
        let dual_stack_available = std::net::UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))
            .and_then(|v6| {
                let port = v6.local_addr()?.port();
                let v4 = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
                v4.send_to(b"probe", (Ipv4Addr::LOCALHOST, port))?;
                v6.set_read_timeout(Some(Duration::from_secs(2)))?;
                let mut buf = [0u8; 8];
                v6.recv_from(&mut buf).map(|_| ())
            })
            .is_ok();
        if !dual_stack_available {
            // REQUIRE_DUAL_STACK=1 turns this skip into a failure on a host
            // known to have dual-stack IPv6. Nothing sets it in CI today, so
            // there the skip is only the printed line below.
            assert!(
                std::env::var("REQUIRE_DUAL_STACK").as_deref() != Ok("1"),
                "REQUIRE_DUAL_STACK=1 but this host has no dual-stack IPv6: \
                 a_dual_stack_endpoint_talks_to_an_ipv4_peer cannot run"
            );
            // stdout as well as stderr, so the skip shows in captured output.
            println!(
                "SKIPPED a_dual_stack_endpoint_talks_to_an_ipv4_peer: no dual-stack IPv6 here \
                 (set REQUIRE_DUAL_STACK=1 to make this a failure)"
            );
            eprintln!(
                "SKIPPED a_dual_stack_endpoint_talks_to_an_ipv4_peer: no dual-stack IPv6 here"
            );
            return;
        }
        // Bind each socket on the address it serves, retrying on a port another
        // process took between the reservation and the bind.
        async fn bind_free(ip: IpAddr) -> (u16, Arc<DemuxSocket<UdpTransportSocket>>) {
            for _ in 0..20 {
                let port = crate::test_utils::reserve_local_port().unwrap();
                crate::test_utils::release_local_port(port);
                if let Ok(socket) =
                    DemuxSocket::<UdpTransportSocket>::bind(SocketAddr::new(ip, port)).await
                {
                    return (port, Arc::new(socket));
                }
            }
            panic!("no free port on {ip} after 20 tries");
        }
        let (v6_port, v6_socket) = bind_free(IpAddr::V6(Ipv6Addr::UNSPECIFIED)).await;
        let (v4_port, v4_socket) = bind_free(IpAddr::V4(Ipv4Addr::LOCALHOST)).await;
        let v6_bind = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), v6_port);
        let v4_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), v4_port);
        let _pumps = [pump(v6_socket.clone()), pump(v4_socket.clone())];
        let time = RealTime::new();
        let dual_keys = TransportKeypair::new();
        let v4_keys = TransportKeypair::new();
        let dual =
            QuicEndpoint::bind(v6_socket, v6_bind, time.clone(), &settings(), &dual_keys).unwrap();
        let v4 = QuicEndpoint::bind(v4_socket, v4_bind, time, &settings(), &v4_keys).unwrap();
        let dual_at = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), v6_port);
        async fn within<F: std::future::Future>(
            f: F,
        ) -> Result<F::Output, tokio::time::error::Elapsed> {
            tokio::time::timeout(Duration::from_secs(20), f).await
        }

        // The IPv4 peer connects to the dual-stack endpoint.
        let _permit = dual.allow_peer(v4_bind, v4_keys.public()).unwrap();
        let (client, server) = within(async {
            tokio::join!(v4.connect(dual_at, dual_keys.public()), async {
                dual.accept().await.expect("an attempt").establish().await
            })
        })
        .await
        .expect("handshake within 20 s");
        let client = client.expect("v4 -> dual handshake");
        let server = server.expect("dual accepted");
        assert_eq!(
            server.inner().remote_address(),
            SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), v4_port),
            "quinn sees an IPv4 peer of an IPv6 socket in mapped form"
        );
        drop((client, server));

        // The dual-stack endpoint connects to the IPv4 peer.
        let _permit = v4.allow_peer(dual_at, dual_keys.public()).unwrap();
        let (client, server) = within(async {
            tokio::join!(dual.connect(v4_bind, v4_keys.public()), async {
                v4.accept().await.expect("an attempt").establish().await
            })
        })
        .await
        .expect("handshake within 20 s");
        client.expect("dual -> v4 handshake");
        server.expect("v4 accepted");
    })
}

/// A short-header datagram for a connection the endpoint does not know gets
/// no reply when its connection ID was not made with the endpoint's key,
/// so a prober learns nothing; quinn's own generators would answer it with
/// a stateless reset.
#[test]
fn connection_ids_validate_only_with_the_key_that_made_them() {
    use super::cid::{CID_LEN, MacConnectionIdGenerator};
    use quinn::ConnectionIdGenerator;
    let _seed = GlobalRng::seed_guard(SEED);
    let key = MacConnectionIdGenerator::new_key().unwrap();
    let mut generator = MacConnectionIdGenerator::new(key);
    let other = MacConnectionIdGenerator::new(MacConnectionIdGenerator::new_key().unwrap());
    assert_eq!(generator.cid_len(), CID_LEN);
    assert_eq!(generator.cid_lifetime(), None);
    for _ in 0..100 {
        let cid = generator.generate_cid();
        assert_eq!(cid.len(), CID_LEN);
        assert!(generator.validate(&cid).is_ok(), "its own ID");
        assert!(
            MacConnectionIdGenerator::new(key).validate(&cid).is_ok(),
            "another generator with the same key (as quinn uses per connection)"
        );
        assert!(other.validate(&cid).is_err(), "a different key");
        let mut forged = cid.to_vec();
        forged[CID_LEN - 1] ^= 1;
        assert!(
            generator
                .validate(&quinn::ConnectionId::new(&forged))
                .is_err(),
            "one flipped MAC bit"
        );
    }
    assert!(
        generator
            .validate(&quinn::ConnectionId::new(&[0u8; 8]))
            .is_err(),
        "a wrong length"
    );
}

/// Every endpoint setting pinned in `config::endpoint_config` that quinn's
/// `Debug` shows. (The connection-ID generator is pinned by behaviour in
/// `a_short_header_packet_with_a_forged_id_gets_no_reply`.)
#[test]
fn endpoint_config_pins_every_value() {
    let _seed = GlobalRng::seed_guard(SEED);
    let config = config::endpoint_config().unwrap();
    let debug = format!("{config:?}");
    assert_eq!(
        config.get_max_udp_payload_size(),
        u64::from(MAX_UDP_PAYLOAD)
    );
    for (field, expected) in [
        ("max_udp_payload_size", "1200"),
        ("grease_quic_bit", "false"),
        ("supported_versions", "[1]"),
    ] {
        assert_eq!(debug_field(&debug, field), expected, "{field} in {debug}");
    }
    assert!(
        debug_field(&debug, "rng_seed").starts_with("Some(["),
        "{debug}"
    );
    // quinn's RNG seed follows GlobalRng: the same seed, the same quinn seed.
    let again = format!("{:?}", {
        let _seed = GlobalRng::seed_guard(SEED);
        config::endpoint_config().unwrap()
    });
    assert_eq!(debug, again, "the rng seed follows GlobalRng");
}

/// The transport fields `config::transport_config` pins, with the value
/// each must render as, for a window of `window` bytes.
fn pinned_transport_fields(window: u64) -> Vec<(&'static str, String)> {
    vec![
        // Literals, not the constants, so a change to a limit fails here.
        ("max_concurrent_bidi_streams", "0".into()),
        // Until a path takes data (see INITIAL_UNI_STREAMS); a data path
        // raises it to MAX_UNI_STREAMS, which is set from field data.
        ("max_concurrent_uni_streams", "4".into()),
        // Every stream may use the largest window a data path grows to.
        ("stream_receive_window", "8388608".into()),
        ("receive_window", window.to_string()),
        ("send_window", window.to_string()),
        ("send_fairness", "true".into()),
        ("packet_threshold", "3".into()),
        ("time_threshold", "1.125".into()),
        ("initial_rtt", "333ms".into()),
        ("initial_mtu", MAX_UDP_PAYLOAD.to_string()),
        ("min_mtu", MAX_UDP_PAYLOAD.to_string()),
        ("mtu_discovery_config", "None".into()),
        ("pad_to_mtu", "false".into()),
        ("ack_frequency_config", "None".into()),
        ("persistent_congestion_threshold", "3".into()),
        ("crypto_buffer_size", "16384".into()),
        ("allow_spin", "false".into()),
        ("datagram_receive_buffer_size", "None".into()),
        ("datagram_send_buffer_size", "0".into()),
        ("enable_segmentation_offload", "false".into()),
    ]
}

/// Every transport setting pinned in `config::transport_config`, for the
/// real clock (keepalive on, 120 s idle) and the virtual one (no keepalive,
/// its long idle timeout). Cubic is checked on a live connection in the
/// handshake test; quinn's `Debug` omits the congestion controller.
#[test]
fn transport_config_pins_every_value() {
    let window = settings().window_bytes();
    assert_eq!(window, TEST_WINDOW, "the settings' initial window");
    let real = format!(
        "{:?}",
        config::transport_config(&settings(), &RealTime::new())
    );
    let virt = format!(
        "{:?}",
        config::transport_config(&settings(), &VirtualTime::new())
    );
    for (field, expected) in pinned_transport_fields(window) {
        assert_eq!(debug_field(&real, field), expected, "{field} in {real}");
        assert_eq!(debug_field(&virt, field), expected, "{field} in {virt}");
    }
    assert_eq!(
        debug_field(&real, "keep_alive_interval"),
        format!("Some({KEEPALIVE_INTERVAL:?})")
    );
    assert_eq!(debug_field(&real, "max_idle_timeout"), "Some(120000)");
    assert_eq!(debug_field(&virt, "keep_alive_interval"), "None");
    let virt_idle_ms = VirtualTime::new().connection_idle_timeout().as_millis();
    assert_eq!(
        debug_field(&virt, "max_idle_timeout"),
        format!("Some({virt_idle_ms})")
    );
    // A simulation's short idle timeout replaces the clock's, on either clock.
    let short = QuicSettings {
        idle_timeout: Some(Duration::from_secs(7)),
        initial_window: None,
        ..settings()
    };
    for shown in [
        format!(
            "{:?}",
            config::transport_config(&short, &VirtualTime::new())
        ),
        format!("{:?}", config::transport_config(&short, &RealTime::new())),
    ] {
        assert_eq!(debug_field(&shown, "max_idle_timeout"), "Some(7000)");
    }
}

/// Every client setting `config::client_config` pins that quinn's `Debug`
/// shows: the transport settings and QUIC version 1. The token store and
/// the initial destination CID provider are not shown (see the config
/// module doc).
#[test]
fn client_config_pins_every_value() {
    let _seed = GlobalRng::seed_guard(SEED);
    let keys = TransportKeypair::new();
    let identity = QuicIdentity::new(&keys).unwrap();
    let crypto = Arc::new(
        identity
            .client_tls(&PeerKey::of(TransportKeypair::new().public()).unwrap())
            .unwrap(),
    );
    let client = config::client_config(
        crypto,
        Arc::new(config::transport_config(&settings(), &VirtualTime::new())),
    );
    let debug = format!("{client:?}");
    assert_eq!(debug_field(&debug, "version"), "1", "{debug}");
    let transport = debug_field(&debug, "transport");
    for (field, expected) in pinned_transport_fields(settings().window_bytes()) {
        assert_eq!(
            debug_field(&transport, field),
            expected,
            "{field} in {transport}"
        );
    }
}

/// Every server setting pinned in `config::server_config`.
#[test]
fn server_config_pins_every_value() {
    let _seed = GlobalRng::seed_guard(SEED);
    let keys = TransportKeypair::new();
    let identity = QuicIdentity::new(&keys).unwrap();
    let crypto = Arc::new(
        identity
            .server_tls(&PeerKey::of(TransportKeypair::new().public()).unwrap())
            .unwrap(),
    );
    let server = config::server_config(
        crypto,
        Arc::new(config::transport_config(&settings(), &VirtualTime::new())),
        config::system_clock(VirtualTime::new()),
    )
    .unwrap();
    let debug = format!("{server:?}");
    for (field, expected) in [
        ("migration", "false".to_string()),
        ("retry_token_lifetime", "15s".into()),
        ("max_incoming", MAX_INCOMING.to_string()),
        ("incoming_buffer_size", INCOMING_BUFFER_BYTES.to_string()),
        (
            "incoming_buffer_size_total",
            INCOMING_BUFFER_TOTAL_BYTES.to_string(),
        ),
        ("preferred_address_v4", "None".into()),
        ("preferred_address_v6", "None".into()),
    ] {
        assert_eq!(debug_field(&debug, field), expected, "{field} in {debug}");
    }
    let tokens = debug_field(&debug, "validation_token");
    assert_eq!(
        debug_field(&tokens, "sent"),
        "0",
        "no validation tokens: {tokens}"
    );
    let transport = debug_field(&debug, "transport");
    for (field, expected) in pinned_transport_fields(settings().window_bytes()) {
        assert_eq!(
            debug_field(&transport, field),
            expected,
            "{field} in {transport}"
        );
    }
}

/// The TLS settings both sides pin: TLS 1.3 only with the ring provider,
/// the fixed ALPN, no SNI, no resumption, no early data, no tickets, no
/// certificate compression.
#[test]
fn tls_configs_pin_every_value() {
    let _seed = GlobalRng::seed_guard(SEED);
    let identity = QuicIdentity::new(&TransportKeypair::new()).unwrap();
    let peer = PeerKey::of(TransportKeypair::new().public()).unwrap();
    let server = config::rustls_server_config(
        identity.certified_key(),
        Arc::new(PinnedClientKey::new(&peer)),
    )
    .unwrap();
    let client = config::rustls_client_config(
        identity.certified_key(),
        Arc::new(PinnedServerKey::new(&peer)),
    )
    .unwrap();
    // TLS 1.3 only: QUIC carries nothing else (RFC 9001 section 4.2),
    // rustls's QUIC mode refuses other versions, and the builders are given
    // only TLS13. The provider is ring's.
    let ring = format!(
        "{:?}",
        rustls::crypto::ring::default_provider().cipher_suites
    );
    assert_eq!(
        format!("{:?}", server.crypto_provider().cipher_suites),
        ring
    );
    assert_eq!(
        format!("{:?}", client.crypto_provider().cipher_suites),
        ring
    );
    // Key exchange groups, in preference order: the hybrid post-quantum
    // X25519MLKEM768 (0x11EC) first, then ring's classical groups, so a peer
    // on an older release (ring's list only) still negotiates X25519.
    let offered = [
        rustls::NamedGroup::X25519MLKEM768,
        rustls::NamedGroup::X25519,
        rustls::NamedGroup::secp256r1,
        rustls::NamedGroup::secp384r1,
    ];
    for provider in [server.crypto_provider(), client.crypto_provider()] {
        let groups: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(groups, offered);
    }
    assert_eq!(server.alpn_protocols, vec![ALPN.to_vec()]);
    assert_eq!(server.max_early_data_size, 0);
    assert_eq!(server.send_tls13_tickets, 0);
    assert!(!server.session_storage.can_cache(), "no session storage");
    assert!(server.cert_compressors.is_empty());
    assert!(server.cert_decompressors.is_empty());
    assert_eq!(client.alpn_protocols, vec![ALPN.to_vec()]);
    assert!(!client.enable_sni);
    assert!(!client.enable_early_data);
    assert_eq!(
        format!("{:?}", client.resumption),
        format!("{:?}", rustls::client::Resumption::disabled())
    );
    assert!(client.cert_compressors.is_empty());
    assert!(client.cert_decompressors.is_empty());
    // quinn accepts both (TLS 1.3 with its initial suite).
    assert!(identity.server_tls(&peer).is_ok());
    assert!(identity.client_tls(&peer).is_ok());
    assert!(identity.refusing_server_tls().is_ok());
}

/// A rustls client configuration like [`config::rustls_client_config`] but
/// over `provider` (an older release's, or one restricted to some groups).
fn rustls_client_config_over(
    provider: rustls::crypto::CryptoProvider,
    key: Arc<rustls::sign::CertifiedKey>,
    server: &PeerKey,
) -> rustls::ClientConfig {
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(PinnedServerKey::new(server)))
        .with_client_cert_resolver(Arc::new(
            rustls::client::AlwaysResolvesClientRawPublicKeys::new(key),
        ));
    config.alpn_protocols = vec![ALPN.to_vec()];
    config.enable_sni = false;
    config.resumption = rustls::client::Resumption::disabled();
    config
}

/// A rustls server configuration like [`config::rustls_server_config`] but
/// over `provider`.
fn rustls_server_config_over(
    provider: rustls::crypto::CryptoProvider,
    key: Arc<rustls::sign::CertifiedKey>,
    client: &PeerKey,
) -> rustls::ServerConfig {
    let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_client_cert_verifier(Arc::new(PinnedClientKey::new(client)))
        .with_cert_resolver(Arc::new(
            rustls::server::AlwaysResolvesServerRawPublicKeys::new(key),
        ));
    config.alpn_protocols = vec![ALPN.to_vec()];
    config.send_tls13_tickets = 0;
    config
}

/// The provider of a release before the hybrid group: ring's groups only.
fn classical_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// A provider offering only X25519MLKEM768, so a completed handshake proves
/// the hybrid group was negotiated.
fn hybrid_only_provider() -> rustls::crypto::CryptoProvider {
    let mut provider = rustls::crypto::ring::default_provider();
    provider.kx_groups = vec![super::hybrid_kx::X25519MLKEM768];
    provider
}

/// Run a TLS 1.3 handshake between `client` and `server` in memory and
/// return the group each side negotiated and the client's handshake kind
/// (a HelloRetryRequest shows as `FullWithHelloRetryRequest`).
fn tls_handshake(
    client: rustls::ClientConfig,
    server: rustls::ServerConfig,
) -> (
    rustls::NamedGroup,
    rustls::NamedGroup,
    rustls::HandshakeKind,
) {
    tls_handshake_result(client, server).expect("the handshake completes")
}

/// [`tls_handshake`], returning the first error either side reports.
fn tls_handshake_result(
    client: rustls::ClientConfig,
    server: rustls::ServerConfig,
) -> Result<
    (
        rustls::NamedGroup,
        rustls::NamedGroup,
        rustls::HandshakeKind,
    ),
    rustls::Error,
> {
    let mut client = rustls::ClientConnection::new(
        Arc::new(client),
        rustls::pki_types::ServerName::try_from("peer").unwrap(),
    )
    .unwrap();
    let mut server = rustls::ServerConnection::new(Arc::new(server)).unwrap();
    for _ in 0..10 {
        let mut flight = Vec::new();
        while client.wants_write() {
            client.write_tls(&mut flight).unwrap();
        }
        server.read_tls(&mut &flight[..]).unwrap();
        server.process_new_packets()?;
        let mut flight = Vec::new();
        while server.wants_write() {
            server.write_tls(&mut flight).unwrap();
        }
        client.read_tls(&mut &flight[..]).unwrap();
        client.process_new_packets()?;
        if !client.is_handshaking() && !server.is_handshaking() {
            return Ok((
                client.negotiated_key_exchange_group().unwrap().name(),
                server.negotiated_key_exchange_group().unwrap().name(),
                client.handshake_kind().unwrap(),
            ));
        }
    }
    panic!("the handshake did not complete");
}

/// X25519MLKEM768 with one byte of the key share it sends flipped, at
/// `client` in a client's share or at `server` in a server's (`None`: sent
/// as made, the control).
#[derive(Debug)]
struct CorruptShare {
    client: Option<usize>,
    server: Option<usize>,
}

impl rustls::crypto::SupportedKxGroup for CorruptShare {
    fn start(&self) -> Result<Box<dyn rustls::crypto::ActiveKeyExchange>, rustls::Error> {
        let inner = super::hybrid_kx::X25519MLKEM768.start()?;
        let mut share = inner.pub_key().to_vec();
        if let Some(at) = self.client {
            share[at] ^= 1;
        }
        Ok(Box::new(CorruptClientShare { inner, share }))
    }

    fn start_and_complete(
        &self,
        client_share: &[u8],
    ) -> Result<rustls::crypto::CompletedKeyExchange, rustls::Error> {
        let mut completed = super::hybrid_kx::X25519MLKEM768.start_and_complete(client_share)?;
        if let Some(at) = self.server {
            completed.pub_key[at] ^= 1;
        }
        Ok(completed)
    }

    fn ffdhe_group(&self) -> Option<rustls::ffdhe_groups::FfdheGroup<'static>> {
        None
    }

    fn name(&self) -> rustls::NamedGroup {
        super::hybrid_kx::X25519MLKEM768.name()
    }

    fn usable_for_version(&self, version: rustls::ProtocolVersion) -> bool {
        super::hybrid_kx::X25519MLKEM768.usable_for_version(version)
    }
}

/// Our client key exchange, sending `share` instead of its own.
struct CorruptClientShare {
    inner: Box<dyn rustls::crypto::ActiveKeyExchange>,
    share: Vec<u8>,
}

impl rustls::crypto::ActiveKeyExchange for CorruptClientShare {
    fn complete(
        self: Box<Self>,
        peer: &[u8],
    ) -> Result<rustls::crypto::SharedSecret, rustls::Error> {
        self.inner.complete(peer)
    }

    fn pub_key(&self) -> &[u8] {
        &self.share
    }

    fn ffdhe_group(&self) -> Option<rustls::ffdhe_groups::FfdheGroup<'static>> {
        None
    }

    fn group(&self) -> rustls::NamedGroup {
        self.inner.group()
    }
}

/// A key share corrupted in transit, in either half and from either side,
/// fails the handshake: the two sides derive different secrets (ML-KEM's
/// implicit rejection gives the decapsulator a pseudorandom one, X25519 a
/// different point's), so neither can read the other's encrypted flight. The
/// same wrapper sending its share unchanged completes, so the failure is the
/// corruption's.
#[test]
fn a_corrupted_hybrid_key_share_fails_the_handshake() {
    use super::hybrid_kx::{CLIENT_SHARE_LEN, SERVER_SHARE_LEN};
    static CONTROL: CorruptShare = CorruptShare {
        client: None,
        server: None,
    };
    static CLIENT_MLKEM: CorruptShare = CorruptShare {
        client: Some(0),
        server: None,
    };
    static CLIENT_X25519: CorruptShare = CorruptShare {
        client: Some(CLIENT_SHARE_LEN - 1),
        server: None,
    };
    static SERVER_MLKEM: CorruptShare = CorruptShare {
        client: None,
        server: Some(0),
    };
    static SERVER_X25519: CorruptShare = CorruptShare {
        client: None,
        server: Some(SERVER_SHARE_LEN - 1),
    };
    let _seed = GlobalRng::seed_guard(SEED);
    let (a, b) = (TransportKeypair::new(), TransportKeypair::new());
    let (a_id, b_id) = (
        QuicIdentity::new(&a).unwrap(),
        QuicIdentity::new(&b).unwrap(),
    );
    let (a_key, b_key) = (
        PeerKey::of(a.public()).unwrap(),
        PeerKey::of(b.public()).unwrap(),
    );
    let over = |group: &'static CorruptShare| {
        let mut provider = rustls::crypto::ring::default_provider();
        provider.kx_groups = vec![group];
        provider
    };
    let handshake = |group: &'static CorruptShare| {
        tls_handshake_result(
            rustls_client_config_over(over(group), a_id.certified_key(), &b_key),
            rustls_server_config_over(over(group), b_id.certified_key(), &a_key),
        )
    };
    assert_eq!(
        handshake(&CONTROL).expect("the control completes"),
        (
            rustls::NamedGroup::X25519MLKEM768,
            rustls::NamedGroup::X25519MLKEM768,
            rustls::HandshakeKind::Full
        )
    );
    for (name, group) in [
        ("client ML-KEM", &CLIENT_MLKEM),
        ("client X25519", &CLIENT_X25519),
        ("server ML-KEM", &SERVER_MLKEM),
        ("server X25519", &SERVER_X25519),
    ] {
        let result = handshake(group);
        assert!(result.is_err(), "{name}: {result:?}");
    }
}

/// Two current nodes negotiate the hybrid post-quantum group, in one round
/// trip, with the configurations the node builds.
#[test]
fn two_current_nodes_negotiate_x25519mlkem768() {
    let _seed = GlobalRng::seed_guard(SEED);
    let (a, b) = (TransportKeypair::new(), TransportKeypair::new());
    let (a_id, b_id) = (
        QuicIdentity::new(&a).unwrap(),
        QuicIdentity::new(&b).unwrap(),
    );
    let (a_key, b_key) = (
        PeerKey::of(a.public()).unwrap(),
        PeerKey::of(b.public()).unwrap(),
    );
    let client =
        config::rustls_client_config(a_id.certified_key(), Arc::new(PinnedServerKey::new(&b_key)))
            .unwrap();
    let server =
        config::rustls_server_config(b_id.certified_key(), Arc::new(PinnedClientKey::new(&a_key)))
            .unwrap();
    assert_eq!(
        tls_handshake(client, server),
        (
            rustls::NamedGroup::X25519MLKEM768,
            rustls::NamedGroup::X25519MLKEM768,
            rustls::HandshakeKind::Full
        )
    );
}

/// A peer on a release before the hybrid group (ring's groups only) still
/// negotiates X25519 with a current node, either way round and with no
/// HelloRetryRequest: as a client it sends an X25519 share, and as a server
/// it picks the X25519 share a current client sends beside the hybrid one.
#[test]
fn a_peer_offering_only_classical_groups_negotiates_x25519() {
    let _seed = GlobalRng::seed_guard(SEED);
    let (a, b) = (TransportKeypair::new(), TransportKeypair::new());
    let (a_id, b_id) = (
        QuicIdentity::new(&a).unwrap(),
        QuicIdentity::new(&b).unwrap(),
    );
    let (a_key, b_key) = (
        PeerKey::of(a.public()).unwrap(),
        PeerKey::of(b.public()).unwrap(),
    );
    let expected = (
        rustls::NamedGroup::X25519,
        rustls::NamedGroup::X25519,
        rustls::HandshakeKind::Full,
    );
    // An older client, a current server.
    let client = rustls_client_config_over(classical_provider(), a_id.certified_key(), &b_key);
    let server =
        config::rustls_server_config(b_id.certified_key(), Arc::new(PinnedClientKey::new(&a_key)))
            .unwrap();
    assert_eq!(tls_handshake(client, server), expected, "older client");
    // A current client, an older server.
    let client =
        config::rustls_client_config(a_id.certified_key(), Arc::new(PinnedServerKey::new(&b_key)))
            .unwrap();
    let server = rustls_server_config_over(classical_provider(), b_id.certified_key(), &a_key);
    assert_eq!(tls_handshake(client, server), expected, "older server");
}

/// Over QUIC on the simulated network: a node's client connects to a server
/// that offers ONLY X25519MLKEM768, so the handshake completing proves the
/// hybrid group was used end to end. Its ClientHello (about 1.5 KB with the
/// 1216-byte hybrid share and the 32-byte X25519 share) no longer fits one
/// 1200-byte Initial datagram, so this also shows a ClientHello spanning
/// several Initials completes over the node's own socket path.
#[test]
fn a_quic_handshake_with_only_the_hybrid_group_completes() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-hybrid-kx", net.addr(1), net.addr(2), None).await;
        let _permit = pair
            .b
            .allow_peer(pair.a_addr, pair.a_keys.public())
            .unwrap();
        let server_tls = rustls_server_config_over(
            hybrid_only_provider(),
            pair.b.identity.certified_key(),
            &PeerKey::of(pair.a_keys.public()).unwrap(),
        );
        let (client_conn, server_conn) = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            pinned_client_config(&pair.a, pair.b_keys.public()),
            ServerTls::Custom(Box::new(server_tls)),
        )
        .await;
        client_conn.unwrap();
        server_conn.unwrap();
        // The client's datagrams before the server's first reply carry its
        // ClientHello: two Initial packets, each padded to exactly 1200 bytes.
        let first_flight = client_first_flight(&pair.log.lock().unwrap(), pair.a_addr, pair.b_addr);
        assert_eq!(
            first_flight,
            [1200, 1200],
            "the hybrid ClientHello's Initials"
        );
    })
}

/// The size of each datagram `client` sent before `server` first replied,
/// asserting each starts with a long-header QUIC v1 Initial packet (first
/// byte 0b1100_xxxx: long header, fixed bit, type Initial). The first byte
/// cannot show whether another packet is coalesced after that Initial; a
/// count of two means two Initials here only because, before the server's
/// first reply, the client holds Initial keys and nothing else, so it has no
/// other packet to coalesce.
fn client_first_flight(log: &[Sent], client: SocketAddr, server: SocketAddr) -> Vec<usize> {
    let first_reply = log
        .iter()
        .position(|sent| sent.from == server)
        .expect("the server replied");
    log[..first_reply]
        .iter()
        .filter(|sent| sent.from == client)
        .map(|sent| {
            assert_eq!(
                sent.bytes[0] & 0xF0,
                0xC0,
                "an Initial: {:#04x}",
                sent.bytes[0]
            );
            assert_eq!(&sent.bytes[1..5], &[0, 0, 0, 1], "QUIC version 1");
            sent.bytes.len()
        })
        .collect()
}

/// Over QUIC on the simulated network: a client offering only ring's
/// classical groups (a release before the hybrid group) still connects to a
/// node's own server.
#[test]
fn a_quic_peer_offering_only_classical_groups_still_connects() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-classical-kx", net.addr(1), net.addr(2), None).await;
        let _permit = pair
            .b
            .allow_peer(pair.a_addr, pair.a_keys.public())
            .unwrap();
        let server_key = PeerKey::of(pair.b_keys.public()).unwrap();
        let tls = rustls_client_config_over(
            classical_provider(),
            pair.a.identity.certified_key(),
            &server_key,
        );
        let tls = quinn::crypto::rustls::QuicClientConfig::try_from(Arc::new(tls)).unwrap();
        let client_config = pair.a.client_config(Arc::new(tls));
        let (client_conn, server_conn) = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            (client_config, server_key),
            ServerTls::Pinned,
        )
        .await;
        client_conn.unwrap();
        server_conn.unwrap();
        // Without the hybrid share the ClientHello fits one Initial: the
        // control for the two the hybrid one takes.
        let first_flight = client_first_flight(&pair.log.lock().unwrap(), pair.a_addr, pair.b_addr);
        assert_eq!(first_flight, [1200], "the classical ClientHello's Initial");
    })
}

/// Over QUIC on the simulated network: a node's own client connects to a
/// server offering only ring's classical groups (a release before the hybrid
/// group). The client still sends its two-Initial hybrid ClientHello, and the
/// server picks the X25519 share beside the hybrid one.
#[test]
fn a_quic_client_connects_to_a_server_offering_only_classical_groups() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-classical-server", net.addr(1), net.addr(2), None).await;
        let _permit = pair
            .b
            .allow_peer(pair.a_addr, pair.a_keys.public())
            .unwrap();
        let server_tls = rustls_server_config_over(
            classical_provider(),
            pair.b.identity.certified_key(),
            &PeerKey::of(pair.a_keys.public()).unwrap(),
        );
        let (client_conn, server_conn) = attempt(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            pinned_client_config(&pair.a, pair.b_keys.public()),
            ServerTls::Custom(Box::new(server_tls)),
        )
        .await;
        client_conn.unwrap();
        server_conn.unwrap();
        let first_flight = client_first_flight(&pair.log.lock().unwrap(), pair.a_addr, pair.b_addr);
        assert_eq!(
            first_flight,
            [1200, 1200],
            "the hybrid ClientHello's Initials"
        );
    })
}

/// A connection starts at the floor window for the node's memory (128 KiB, or
/// 64 KiB under 2 GiB) unless the settings name one; a data path's windows then
/// move within the buffer budget (`budget`).
#[test]
fn the_initial_window_is_the_floor_for_the_memory() {
    const GIB: usize = 1024 * 1024 * 1024;
    let at = |memory_limit, initial_window| {
        QuicSettings {
            memory_limit,
            idle_timeout: None,
            initial_window,
            rate_limit: Default::default(),
            hello_version: None,
            link_quality: None,
            floor_gate_percent: 0,
        }
        .window_bytes()
    };
    assert_eq!(at(GIB, None), 64 * 1024, "under 2 GiB");
    assert_eq!(at(2 * GIB, None), 128 * 1024);
    assert_eq!(
        at(64 * GIB, None),
        128 * 1024,
        "the floor, whatever the memory"
    );
    assert_eq!(at(GIB, Some(300_000)), 300_000, "named in the settings");
    let start = |initial_window| {
        QuicSettings {
            memory_limit: 2 * GIB,
            idle_timeout: None,
            initial_window,
            rate_limit: Default::default(),
            hello_version: None,
            link_quality: None,
            floor_gate_percent: 0,
        }
        .initial_receive_window()
    };
    assert_eq!(
        start(None),
        16 * 1024,
        "a connection starts below the floor"
    );
    assert_eq!(start(Some(300_000)), 300_000, "named in the settings");
}

/// The connection receive window and the send window are the initial window,
/// the stream receive window is the largest window a data path grows to, and
/// none is above `MAX_INBOUND_STREAM_BYTES_PER_CONNECTION` (read from the
/// constant, not copied), at every memory limit; the transport configuration
/// quinn is given carries exactly those values. The cap does not bind with
/// today's 8 MiB largest window, so this guards only a future change of the
/// window constants.
#[test]
fn windows_never_exceed_the_reassembly_allowance() {
    use crate::transport::peer_connection::streaming::MAX_INBOUND_STREAM_BYTES_PER_CONNECTION as CAP;
    const MIB: usize = 1024 * 1024;
    let limits = [0, MIB, 256 * MIB, 1024 * MIB, 64 * 1024 * MIB, usize::MAX];
    for &memory_limit in &limits {
        for initial_window in [None, Some(u64::MAX)] {
            let settings = QuicSettings {
                memory_limit,
                idle_timeout: None,
                initial_window,
                rate_limit: Default::default(),
                hello_version: None,
                link_quality: None,
                floor_gate_percent: 0,
            };
            let window = settings.window_bytes();
            assert!(window <= CAP, "{memory_limit} B: window {window} > {CAP}");
            let debug = format!(
                "{:?}",
                config::transport_config(&settings, &VirtualTime::new())
            );
            let field = |name: &str| debug_field(&debug, name).parse::<u64>().unwrap();
            let (stream, connection, send) = (
                field("stream_receive_window"),
                field("receive_window"),
                field("send_window"),
            );
            assert_eq!(
                (connection, send),
                (settings.initial_receive_window(), window)
            );
            assert!(connection <= window);
            assert_eq!(stream, config::stream_window());
            assert!(stream <= CAP && connection <= CAP && send <= CAP);
        }
    }
}

/// `transport-quic` values: unset is the platform default, `off` is off,
/// `shadow` and `prefer` (any case) are themselves, and anything else is off,
/// never an error, so a value a later release adds cannot stop this binary from
/// starting.
#[test]
fn transport_quic_values_and_unknown_ones() {
    assert_eq!(QuicMode::from_config_value(None), QuicMode::default_mode());
    assert_eq!(QuicMode::from_config_value(Some("off")), QuicMode::Off);
    assert_eq!(
        QuicMode::from_config_value(Some("prefer")),
        QuicMode::Prefer
    );
    assert_eq!(
        QuicMode::from_config_value(Some(" PREFER ")),
        QuicMode::Prefer
    );
    assert_eq!(
        QuicMode::from_config_value(Some("shadow")),
        QuicMode::Shadow
    );
    assert_eq!(
        QuicMode::from_config_value(Some(" Shadow ")),
        QuicMode::Shadow
    );
    assert_eq!(QuicMode::from_config_value(Some("force")), QuicMode::Off);
    assert_eq!(QuicMode::from_config_value(Some("")), QuicMode::Off);
    assert_eq!(QuicMode::default(), QuicMode::default_mode());
    // Prefer on every platform, not only the three that ship binaries.
    assert_eq!(QuicMode::from_config_value(None), QuicMode::Prefer);
}

/// The default is `prefer` on every platform, not only the three that ship
/// binaries. A test, not a const assertion, so the emergency-stop release
/// (docs/RELEASING.md) can change this test alongside `default_mode` without
/// a compile error. It runs on the host only, so a `cfg` that brought `off`
/// back for another platform is not seen by it on a Linux host.
#[test]
fn the_default_mode_is_prefer() {
    assert_eq!(QuicMode::default_mode(), QuicMode::Prefer);
    assert_eq!(QuicMode::from_config_value(None), QuicMode::Prefer);
    assert!(QuicMode::default_mode().builds_endpoint());
}

/// The socket sends one datagram per transmit and receives one per call.
#[test]
fn the_socket_never_batches() {
    // Checked on the trait methods quinn reads; a value above 1 would let
    // quinn hand the cap a GSO batch larger than its burst.
    let check = |socket: &dyn quinn::AsyncUdpSocket| {
        assert_eq!(socket.max_transmit_segments(), 1);
        assert_eq!(socket.max_receive_segments(), 1);
        assert!(socket.may_fragment(), "so quinn never runs MTU discovery");
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let network = "quic-segments";
        let net = crate::transport::test_net::subnet();
        let addr: SocketAddr = net.addr(1);
        register_network_time_source(network, VirtualTime::new());
        register_address_network(addr, network);
        let demux = Arc::new(DemuxSocket::wrap(
            SimulationSocket::bind(addr).await.unwrap(),
            None,
        ));
        let ingress = demux.enable_quic_ingress().unwrap();
        let socket = super::socket::QuicSocket::new(
            demux,
            ingress,
            addr,
            super::liveness::EndpointHealth::new(addr),
        );
        check(&socket);
        unregister_network_time_source(network);
    });
}

/// The timer quinn arms follows the time source: it fires at its deadline
/// on virtual time, a later `reset` moves it without arming another sleep,
/// and an earlier one re-arms it.
#[test]
fn the_runtime_timer_follows_virtual_time() {
    use quinn::Runtime;
    use std::task::{Context, Poll};
    let time = VirtualTime::new();
    let runtime = super::runtime::QuicRuntime::new(
        time.clone(),
        super::liveness::EndpointHealth::new("127.0.0.1:1".parse().unwrap()),
    );
    let start = runtime.now();
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut timer = runtime.timer_at(start + Duration::from_millis(10));
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Pending);
    let armed = time.pending_wakeup_count();
    timer.as_mut().reset(start + Duration::from_millis(30));
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(
        time.pending_wakeup_count(),
        armed,
        "a later deadline keeps the armed sleep"
    );
    time.advance(Duration::from_millis(10));
    assert_eq!(
        timer.as_mut().poll(&mut cx),
        Poll::Pending,
        "not yet at 30 ms"
    );
    time.advance(Duration::from_millis(20));
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(
        runtime.now() - start,
        Duration::from_millis(30),
        "quinn's clock is the time source"
    );
    timer
        .as_mut()
        .reset(runtime.now() + Duration::from_millis(50));
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Pending);
    timer
        .as_mut()
        .reset(runtime.now() + Duration::from_millis(5));
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Pending);
    time.advance(Duration::from_millis(5));
    assert_eq!(
        timer.as_mut().poll(&mut cx),
        Poll::Ready(()),
        "an earlier deadline re-armed the timer"
    );
}

/// With `transport-quic` off the transport builds no endpoint, so a
/// QUIC-class datagram to its port finds no ingress; with it on the ingress
/// exists and its allow-set is empty, so the same datagram from a stranger
/// is dropped as not allowed. Either way nothing answers it.
#[test]
fn the_transport_builds_an_endpoint_only_with_the_key_on() {
    bounded(|| async move {
        use crate::transport::UdpTransportSocket;
        use crate::transport::connection_handler::{UdpTransportConfig, open_udp_transport};
        use crate::transport::metrics::{QuicIngressOutcome, TRANSPORT_METRICS};
        for quic in [None, Some(settings())] {
            let port = crate::test_utils::reserve_local_port().unwrap();
            crate::test_utils::release_local_port(port);
            let _transport = open_udp_transport::<UdpTransportSocket>(
                crate::transport::TransportKeypair::new(),
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                port,
                false,
                UdpTransportConfig {
                    quic: quic.clone(),
                    ..UdpTransportConfig::default()
                },
            )
            .await
            .unwrap();
            let prober = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            prober.set_nonblocking(true).unwrap();
            let from = prober.local_addr().unwrap();
            TRANSPORT_METRICS.watch_quic_ingress(from);
            // A QUIC Initial-shaped datagram (long header, version 1), padded.
            let mut initial = vec![0xC0, 0, 0, 0, 1, 8];
            initial.resize(1200, 0);
            prober
                .send_to(&initial, (Ipv4Addr::LOCALHOST, port))
                .unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while TRANSPORT_METRICS.quic_ingress_from(from).is_empty() {
                assert!(tokio::time::Instant::now() < deadline, "datagram not seen");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let expected = if quic.is_some() {
                QuicIngressOutcome::NotAllowed
            } else {
                QuicIngressOutcome::NoIngress
            };
            assert_eq!(TRANSPORT_METRICS.quic_ingress_from(from), vec![expected]);
            // Give a reply time to arrive, with the runtime free to run the
            // listener (and the endpoint, when there is one).
            tokio::time::sleep(Duration::from_millis(300)).await;
            let mut buf = [0u8; 2048];
            assert_eq!(
                prober
                    .recv_from(&mut buf)
                    .map_err(|e| e.kind())
                    .unwrap_err(),
                std::io::ErrorKind::WouldBlock,
                "nothing answered the prober (quic = {})",
                quic.is_some()
            );
        }
    })
}

/// What [`ScriptedSocket::try_send_to`] does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SendMode {
    Send,
    WouldBlock,
    Fail,
}

/// An inner socket for the adapter's own paths: sends follow `mode`, and
/// receives return the scripted datagrams, then wait.
struct ScriptedSocket {
    mode: Mutex<SendMode>,
    sent: Mutex<Vec<(Vec<u8>, SocketAddr)>>,
    inbox: Mutex<std::collections::VecDeque<(Vec<u8>, SocketAddr)>>,
}

impl ScriptedSocket {
    fn new(mode: SendMode, inbox: Vec<(Vec<u8>, SocketAddr)>) -> Self {
        Self {
            mode: Mutex::new(mode),
            sent: Mutex::new(Vec::new()),
            inbox: Mutex::new(inbox.into()),
        }
    }
}

impl Socket for ScriptedSocket {
    async fn bind(_addr: SocketAddr) -> std::io::Result<Self> {
        unreachable!()
    }

    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        let next = self.inbox.lock().unwrap().pop_front();
        match next {
            Some((bytes, from)) => {
                buf[..bytes.len()].copy_from_slice(&bytes);
                Ok((bytes.len(), from))
            }
            None => std::future::pending().await,
        }
    }

    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        self.try_send_to(buf, target)
    }

    fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        self.try_send_to(buf, target)
    }

    fn try_send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        match *self.mode.lock().unwrap() {
            SendMode::Send => {
                self.sent.lock().unwrap().push((buf.to_vec(), target));
                Ok(buf.len())
            }
            SendMode::WouldBlock => Err(std::io::ErrorKind::WouldBlock.into()),
            SendMode::Fail => Err(std::io::ErrorKind::PermissionDenied.into()),
        }
    }
}

/// An adapter over a [`ScriptedSocket`], with an optional cap on `time`.
fn scripted(
    local: SocketAddr,
    mode: SendMode,
    inbox: Vec<(Vec<u8>, SocketAddr)>,
    cap: Option<(u64, &VirtualTime)>,
) -> (
    Arc<super::socket::QuicSocket<ScriptedSocket>>,
    Arc<DemuxSocket<ScriptedSocket>>,
) {
    let demux = Arc::new(DemuxSocket::wrap(
        ScriptedSocket::new(mode, inbox),
        cap.map(|(rate, time)| EgressCap::new(rate, time.clone())),
    ));
    let ingress = demux.enable_quic_ingress().unwrap();
    (
        Arc::new(super::socket::QuicSocket::new(
            demux.clone(),
            ingress,
            local,
            super::liveness::EndpointHealth::new(local),
        )),
        demux,
    )
}

fn transmit(contents: &[u8], destination: SocketAddr) -> quinn::udp::Transmit<'_> {
    quinn::udp::Transmit {
        destination,
        ecn: None,
        contents,
        segment_size: None,
        src_ip: None,
    }
}

/// A sent datagram is charged to the cap exactly once, as an admitted
/// (not unpaced) send, and an IPv4-mapped destination reaches the socket in
/// plain form.
#[test]
fn a_sent_datagram_is_charged_once() {
    use crate::transport::metrics::EgressDecision;
    use quinn::AsyncUdpSocket;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((1_000_000, &time)));
    let target_v4: SocketAddr = net.addr(2);
    let mapped = SocketAddr::new(net.ip(2).to_ipv6_mapped().into(), 5000);
    socket.try_send(&transmit(&[0xC0; 1000], mapped)).unwrap();
    let stats = demux.egress_cap().unwrap().stats();
    assert_eq!(stats.bytes, 1000);
    assert_eq!(stats.packets[EgressDecision::Immediate as usize], 1);
    assert_eq!(stats.packets[EgressDecision::Unpaced as usize], 0);
    assert_eq!(
        *demux.inner_for_test().sent.lock().unwrap(),
        vec![(vec![0xC0; 1000], target_v4)]
    );
}

/// `with_poller_holds` puts back the slot it found, after a panic in its
/// closure and after a nested call, so no later poller takes a stale record
/// and an outer call keeps its own.
#[test]
fn with_poller_holds_puts_the_slot_back() {
    use super::socket::{CapHolds, next_poller_holds, with_poller_holds};
    let outer = Arc::new(CapHolds::new(None));
    let inner = Arc::new(CapHolds::new(None));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        with_poller_holds(&outer, || panic!("test: a connect that panics"))
    }));
    assert!(panicked.is_err());
    assert!(next_poller_holds().is_none(), "cleared after a panic");
    with_poller_holds(&outer, || {
        with_poller_holds(&inner, || {
            assert!(Arc::ptr_eq(&next_poller_holds().unwrap(), &inner));
        });
        assert!(
            Arc::ptr_eq(&next_poller_holds().expect("the outer record"), &outer),
            "the nested call put the outer record back"
        );
    });
    assert!(next_poller_holds().is_none());
}

/// GRO stays off: quinn copies a GRO batch into one allocation and splits
/// it (`quinn/src/endpoint.rs`), so with GRO a 1-byte STREAM chunk could keep
/// a whole batch (up to about 64 KiB) alive; the inbound reader's memory
/// accounting assumes one datagram per allocation.
#[test]
fn the_quic_socket_receives_one_datagram_per_allocation() {
    use quinn::AsyncUdpSocket;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let (socket, _demux) = scripted(local, SendMode::Send, Vec::new(), Some((1_000_000, &time)));
    assert_eq!(socket.max_receive_segments(), 1);
}

/// A poller built outside `with_poller_holds` (quinn 0.11.12 builds one only
/// on a rebind, which needs migration, which is off) is counted on its own
/// socket's template record, where a test can see it, and one built inside
/// is not. The count is per socket, so a test asserting 0 for its endpoints
/// is not moved by another test's pollers in the same process.
#[test]
fn a_poller_built_without_a_record_is_counted_on_its_socket() {
    use quinn::AsyncUdpSocket;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let (socket, _demux) = scripted(local, SendMode::Send, Vec::new(), Some((1_000_000, &time)));
    let (other, _other_demux) = scripted(
        net.addr(2),
        SendMode::Send,
        Vec::new(),
        Some((1_000_000, &time)),
    );
    let holds = Arc::new(socket.cap_holds().like());
    let _inside = super::socket::with_poller_holds(&holds, || socket.clone().create_io_poller());
    assert_eq!(socket.cap_holds().fallback_pollers(), 0);
    let _outside = socket.clone().create_io_poller();
    assert_eq!(socket.cap_holds().fallback_pollers(), 1, "counted");
    assert_eq!(
        other.cap_holds().fallback_pollers(),
        0,
        "another socket's count is its own"
    );
}

/// #5940 step M6, holds per connection since #6128: a poller's hold is
/// counted in its own connection's record only (`socket::with_poller_holds`),
/// so another connection's watch, stall count and send gaps never see it.
/// And a connection that ends while the egress cap holds its transmit leaves
/// its poller held, because quinn keeps the poller until the connection's
/// last handle goes and never polls it again. Such a hold stops counting
/// once it has gone `cap_hold_validity` of the cap's rate with no new hold
/// event, and a watch on that record then runs and closes as usual.
#[test]
fn a_hold_left_by_an_ended_connection_stops_pausing_the_ack_watch() {
    use super::recycle::{ACK_WATCH_TICK, ACK_WATCH_WINDOW, AckSample, AckWatch};
    use quinn::AsyncUdpSocket;
    use std::task::Context;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let rate = 1_000_000;
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((rate, &time)));
    let cap = demux.egress_cap().unwrap();
    cap.charge_unpaced(cap.burst_bytes() as usize);
    let holds = Arc::new(socket.cap_holds().like());
    let other = Arc::new(socket.cap_holds().like());
    // The connection's poller waits for the cap, then the connection ends
    // and nothing polls the poller again, but a handle keeps it.
    let mut poller = super::socket::with_poller_holds(&holds, || socket.clone().create_io_poller());
    let _other_poller =
        super::socket::with_poller_holds(&other, || socket.clone().create_io_poller());
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(poller.as_mut().poll_writable(&mut cx).is_pending());
    let held = holds.read();
    assert!(held.held_now);
    assert_eq!(held.validity, super::socket::cap_hold_validity(rate));
    let elsewhere = other.read();
    assert!(
        !elsewhere.held_now && elsewhere.holds == 0,
        "another connection's record sees no hold"
    );
    assert_eq!(
        socket.cap_holds().read().holds,
        0,
        "the template is never counted"
    );

    // A watch on that record: a send every tick, the peer sending every tick
    // and acknowledging nothing.
    let record = Arc::default();
    let tick = ACK_WATCH_TICK.as_secs();
    let sample = |t: u64| AckSample::synthetic(&record, 5, 5, 0, 10 + t, 100 + t, holds.read());
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), false);
    let closed = (1..=200u64)
        .find(|t| watch.observe(t * tick * 1_000_000_000, sample(*t)))
        .map(|t| Duration::from_secs(t * tick));
    let closed = closed.expect("the watch resumed and closed");
    // First seen held at tick 1; stale once more than the validity after it,
    // then a window from the next sample.
    assert!(
        closed > held.validity + ACK_WATCH_WINDOW,
        "closed at {closed:?}, validity {:?}",
        held.validity
    );
    assert!(
        closed <= held.validity + ACK_WATCH_WINDOW + 3 * ACK_WATCH_TICK,
        "closed at {closed:?}, validity {:?}",
        held.validity
    );
    drop(poller);
    assert!(
        !holds.read().held_now,
        "dropping the poller releases its hold"
    );
}

/// Disabling the egress cap live while a `QuicPoller` is held wakes the poller,
/// clears its `AdmissionWaiter`, releases the recorded hold, and admits writes
/// immediately; re-enabling the cap later works cleanly with the cleared waiter.
#[test]
fn disabling_cap_while_quic_poller_is_held_wakes_and_releases_hold() {
    use quinn::AsyncUdpSocket;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake};

    struct FlagWaker(AtomicBool);
    impl Wake for FlagWaker {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    // 10 KB/s: refilling one 1 200-byte datagram takes 120 ms, well past the
    // 25 ms advance below so the wakeup MUST come from `set_rate(0)`, not timer expiry.
    let rate = 10_000;
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((rate, &time)));
    let cap = demux.egress_cap_handle().expect("cap handle").clone();
    cap.charge_unpaced(cap.burst_bytes() as usize);

    let holds = Arc::new(socket.cap_holds().like());
    let mut poller = super::socket::with_poller_holds(&holds, || socket.clone().create_io_poller());

    let flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = std::task::Waker::from(flag.clone());
    let mut cx = Context::from_waker(&waker);

    assert!(poller.as_mut().poll_writable(&mut cx).is_pending());
    let held_before = holds.read();
    assert!(held_before.held_now, "poller must be recorded as held");
    assert!(
        held_before.validity > Duration::ZERO,
        "enabled cap must report non-zero hold validity"
    );
    assert!(!flag.0.load(Ordering::Acquire));

    time.advance(Duration::from_millis(25));
    assert!(
        !flag.0.load(Ordering::Acquire),
        "25 ms is well below the 120 ms refill timer, so poller must still be asleep"
    );
    cap.set_rate(0);
    assert!(
        flag.0.load(Ordering::Acquire),
        "disabling the cap must wake the held QuicPoller"
    );
    assert!(demux.egress_cap().is_none());

    assert!(
        poller.as_mut().poll_writable(&mut cx).is_ready(),
        "disabled cap must admit QuicPoller immediately"
    );
    let released = holds.read();
    assert!(!released.held_now, "hold must be cleared on disable");
    assert_eq!(released.validity, Duration::ZERO);
    assert_eq!(holds.held_time(), Duration::from_millis(25));

    // Re-enabling the cap after waiter.clear() must enforce pacing again.
    cap.set_rate(rate);
    cap.charge_unpaced(cap.burst_bytes() as usize);
    assert!(
        poller.as_mut().poll_writable(&mut cx).is_pending(),
        "re-enabled drained cap must hold the poller cleanly"
    );
    let held_after = holds.read();
    assert!(held_after.held_now);
    assert!(held_after.validity > Duration::ZERO);
}

/// Recycle guard 2 per connection: while the egress cap holds one
/// connection's transmit, another connection's acknowledgement watch, reading
/// its own record, is not paused, and closes a peer that sends and
/// acknowledges nothing within the window, as it would on an uncapped node.
/// With one node-wide record, as before, it saw the hold and never closed.
#[test]
fn a_held_connection_does_not_pause_another_connections_ack_watch() {
    use super::recycle::{ACK_WATCH_TICK, ACK_WATCH_WINDOW, AckSample, AckWatch};
    use quinn::AsyncUdpSocket;
    use std::task::Context;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let rate = 1_000_000;
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((rate, &time)));
    let cap = demux.egress_cap().unwrap();
    cap.charge_unpaced(cap.burst_bytes() as usize);
    let held = Arc::new(socket.cap_holds().like());
    let other = Arc::new(socket.cap_holds().like());
    let mut held_poller =
        super::socket::with_poller_holds(&held, || socket.clone().create_io_poller());
    let _other_poller =
        super::socket::with_poller_holds(&other, || socket.clone().create_io_poller());
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let record = Arc::default();
    let tick = ACK_WATCH_TICK.as_secs();
    let sample_other =
        |t: u64| AckSample::synthetic(&record, 5, 5, 0, 10 + t, 100 + t, other.read());
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample_other(0), false);
    let closed = (1..=50u64).find(|t| {
        // The held connection's poller is polled every tick and still waits.
        assert!(held_poller.as_mut().poll_writable(&mut cx).is_pending());
        assert!(held.read().held_now, "premise: the cap holds a transmit");
        watch.observe(t * tick * 1_000_000_000, sample_other(*t))
    });
    let closed = Duration::from_secs(closed.expect("the other watch closed") * tick);
    assert!(
        closed <= ACK_WATCH_WINDOW + 2 * ACK_WATCH_TICK,
        "closed at {closed:?}"
    );
}

/// #5940 step M6: `socket::cap_hold_validity`, without its margin, bounds
/// the longest wait the real cap gives a QUIC transmit before its poller is
/// polled again: with the cap at its deepest debt (`DEBT_LIMIT`) and 500
/// more waiters queued than it holds wakers for (`MAX_ADMISSION_WAKERS`),
/// the last waiter's timer is no later than that.
#[test]
fn cap_hold_validity_bounds_the_longest_admission_wait() {
    use super::socket::{CAP_HOLD_VALIDITY_MARGIN, cap_hold_validity};
    use crate::transport::egress_cap::{AdmissionWaiter, DEBT_LIMIT, MAX_ADMISSION_WAKERS};
    use std::task::Context;
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    for rate in [10_000u64, 1_000_000, 100_000_000] {
        let time = VirtualTime::new();
        let cap = EgressCap::new(rate, time.clone());
        // Past the debt limit: the rest is forgiven.
        let deepest = cap.burst_bytes() + 2 * rate * DEBT_LIMIT.as_secs();
        cap.charge_unpaced(deepest as usize);
        // More than the queue holds wakers for: the queue keeps every place,
        // and the stagger counts at most `MAX_ADMISSION_WAKERS` ahead.
        let mut waiters: Vec<AdmissionWaiter> = (0..MAX_ADMISSION_WAKERS + 500)
            .map(|_| AdmissionWaiter::default())
            .collect();
        for waiter in &mut waiters {
            assert!(
                cap.poll_admit(usize::from(MAX_UDP_PAYLOAD), waiter, &mut cx)
                    .is_pending()
            );
        }
        let last = waiters
            .last()
            .and_then(AdmissionWaiter::wake_at_ns)
            .expect("the last waiter has a timer");
        let wait = Duration::from_nanos(last - time.now_nanos());
        let bound = cap_hold_validity(rate) / CAP_HOLD_VALIDITY_MARGIN;
        assert!(wait > DEBT_LIMIT, "premise: the cap is in debt ({wait:?})");
        assert!(
            wait <= bound,
            "rate {rate}: waited {wait:?}, bound {bound:?}"
        );
    }
}

/// With the cap short of the datagram the send is `WouldBlock`, nothing is
/// sent and nothing is charged; quinn then waits in `poll_writable`, which is
/// `Pending` until the cap has a full datagram and `Ready` once it does.
#[test]
fn a_cap_short_of_the_datagram_is_would_block() {
    use quinn::AsyncUdpSocket;
    use std::task::Context;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((1_000_000, &time)));
    let cap = demux.egress_cap().unwrap();
    cap.charge_unpaced(cap.burst_bytes() as usize);
    let level = cap.level_bytes();
    let target: SocketAddr = net.addr(2);
    let err = socket
        .try_send(&transmit(&[0xC0; 1200], target))
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
    assert!(demux.inner_for_test().sent.lock().unwrap().is_empty());
    assert_eq!(cap.level_bytes(), level, "nothing was charged");
    assert_eq!(socket.send_refused(), 1, "a cap refusal is counted");

    let mut poller = super::socket::with_poller_holds(&Arc::new(socket.cap_holds().like()), || {
        socket.clone().create_io_poller()
    });
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(poller.as_mut().poll_writable(&mut cx).is_pending());
    time.advance(Duration::from_micros(1_200));
    assert!(poller.as_mut().poll_writable(&mut cx).is_ready());
    socket.try_send(&transmit(&[0xC0; 1200], target)).unwrap();
}

/// When the socket's own buffer is full the send is `WouldBlock` and the
/// cap gets back everything it was charged for the attempt.
#[test]
fn a_full_socket_buffer_is_would_block_and_returns_the_take() {
    use quinn::AsyncUdpSocket;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let (socket, demux) = scripted(
        local,
        SendMode::WouldBlock,
        Vec::new(),
        Some((1_000_000, &time)),
    );
    let cap = demux.egress_cap().unwrap();
    let level = cap.level_bytes();
    let err = socket
        .try_send(&transmit(&[0xC0; 1200], net.addr(2)))
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
    assert_eq!(cap.level_bytes(), level, "the take came back");
    assert_eq!(cap.stats().bytes, 0);
    assert_eq!(socket.send_refused(), 1, "a full buffer is counted");
}

/// A send that fails with any other error is reported to quinn as sent
/// (quinn's connection driver would stop the connection on it), counted,
/// and not charged; with no cap the same holds.
#[test]
fn a_failed_send_is_counted_and_swallowed() {
    use quinn::AsyncUdpSocket;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let target: SocketAddr = net.addr(2);
    for cap in [Some((1_000_000, &time)), None] {
        let local: SocketAddr = net.addr(1);
        let (socket, demux) = scripted(local, SendMode::Fail, Vec::new(), cap);
        socket.try_send(&transmit(&[0xC0; 900], target)).unwrap();
        socket.try_send(&transmit(&[0xC0; 900], target)).unwrap();
        assert_eq!(socket.send_errors(), 2);
        if let Some(cap) = demux.egress_cap() {
            assert_eq!(cap.stats().bytes, 0, "a failed send is not charged");
            assert_eq!(cap.level_bytes(), cap.burst_bytes() as i64);
        }
    }
}

/// Received datagrams reach quinn with their source; on an IPv6 socket an
/// IPv4 source is given in `::ffff:` form (the form quinn connects to there),
/// on an IPv4 socket it is unchanged.
#[tokio::test]
async fn received_ipv4_sources_are_mapped_on_an_ipv6_socket() {
    use quinn::AsyncUdpSocket;
    use std::io::IoSliceMut;
    use std::task::{Context, Poll};
    let net = crate::transport::test_net::subnet();
    let from: SocketAddr = net.addr(2);
    let datagram = vec![0xC1, 7, 7, 7];
    let any_v6: SocketAddr = "[::]:5000".parse().unwrap();
    for local in [any_v6, net.addr(1)] {
        let (socket, demux) = scripted(local, SendMode::Send, vec![(datagram.clone(), from)], None);
        let _permit = demux.allow_quic_source(from).unwrap();
        let mut buf = vec![0u8; MAX_RECV_PACKET_SIZE];
        demux.recv_classified(&mut buf).await.unwrap();

        let mut storage = vec![0u8; 2048];
        let mut bufs = [IoSliceMut::new(&mut storage)];
        let mut meta = [quinn::udp::RecvMeta::default()];
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let Poll::Ready(Ok(1)) = socket.poll_recv(&mut cx, &mut bufs, &mut meta) else {
            panic!("one datagram is ready");
        };
        let expected = if local.is_ipv6() {
            SocketAddr::new(net.ip(2).to_ipv6_mapped().into(), 5000)
        } else {
            from
        };
        assert_eq!(meta[0].addr, expected);
        assert_eq!(
            (meta[0].len, meta[0].stride),
            (datagram.len(), datagram.len())
        );
        assert_eq!(&storage[..datagram.len()], datagram.as_slice());
        let mut bufs = [IoSliceMut::new(&mut storage)];
        assert!(
            socket.poll_recv(&mut cx, &mut bufs, &mut meta).is_pending(),
            "nothing else queued, and no error"
        );
    }
}

/// What a raw socket on the simulated network receives within `wait` of
/// virtual time, driving `time` meanwhile.
async fn received_within(time: &VirtualTime, socket: &SimulationSocket, wait: Duration) -> usize {
    use futures::FutureExt;
    let deadline = time.now_nanos() + wait.as_nanos() as u64;
    let mut buf = [0u8; 2048];
    let mut count = 0;
    while time.now_nanos() < deadline {
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        while let Some(Ok(_)) = socket.recv_from(&mut buf).now_or_never() {
            count += 1;
        }
        time.advance(Duration::from_millis(5));
    }
    count
}

/// The endpoint really uses the keyed connection-ID generator. A
/// short-header packet, from an allowed source, for an unknown connection
/// whose ID carries a valid MAC under the endpoint's key gets a stateless
/// reset (quinn treats the ID as one of its own); the same packet with one
/// MAC bit flipped gets no reply. Any other generator (quinn's default
/// hashed one, or none installed) fails one of the two.
#[test]
fn a_short_header_packet_with_a_forged_id_gets_no_reply() {
    use quinn::ConnectionIdGenerator;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let key = super::cid::MacConnectionIdGenerator::new_key().unwrap();
        let mut valid = super::cid::MacConnectionIdGenerator::new(key)
            .generate_cid()
            .to_vec();
        for forged in [false, true] {
            let network = format!("quic-forged-cid-{forged}");
            let time = VirtualTime::new();
            register_network_time_source(&network, time.clone());
            let net = crate::transport::test_net::subnet();
            let (endpoint_addr, prober_addr) = (net.addr(1), net.addr(2));
            register_address_network(endpoint_addr, &network);
            register_address_network(prober_addr, &network);
            let socket = Arc::new(DemuxSocket::wrap(
                SimulationSocket::bind(endpoint_addr).await.unwrap(),
                None,
            ));
            let prober = SimulationSocket::bind(prober_addr).await.unwrap();
            let _pump = pump(socket.clone());
            let endpoint = QuicEndpoint::bind_with(
                socket,
                endpoint_addr,
                time.clone(),
                &settings(),
                &TransportKeypair::new(),
                config::endpoint_config_with_cid_key(key).unwrap(),
            )
            .unwrap();
            let _permit = endpoint
                .allow_peer(prober_addr, TransportKeypair::new().public())
                .unwrap();
            if forged {
                let last = valid.len() - 1;
                valid[last] ^= 1;
            }
            // Short header (fixed bit set), the destination ID, and enough
            // payload for a reset.
            let mut packet = vec![0x41];
            packet.extend_from_slice(&valid);
            packet.resize(100, 0x5A);
            Socket::send_to(&prober, &packet, endpoint_addr)
                .await
                .unwrap();
            let replies = received_within(&time, &prober, Duration::from_millis(200)).await;
            if forged {
                assert_eq!(replies, 0, "a forged ID gets no reply");
            } else {
                assert!(replies > 0, "a valid but unknown ID gets a stateless reset");
            }
            unregister_network_time_source(&network);
        }
    });
}

/// A peer leaves the allow-set when its connection ends by idle timeout:
/// once `b` hears nothing more (its socket is no longer read), both sides
/// time out and release their permits.
#[test]
fn an_idle_timeout_releases_the_allow_set() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-idle", net.addr(1), net.addr(2), None).await;
        let (_, client, server) = pair.transfer(payload(1000), Duration::from_secs(60)).await;
        pair.pumps[1].abort();
        let (c, s) = (client.inner().clone(), server.inner().clone());
        let idle = VirtualTime::new().connection_idle_timeout();
        drive(&pair.time, idle * 3, async move {
            let (c, s) = tokio::join!(c.closed(), s.closed());
            assert!(matches!(c, quinn::ConnectionError::TimedOut), "{c:?}");
            assert!(matches!(s, quinn::ConnectionError::TimedOut), "{s:?}");
        })
        .await;
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(
            !pair.a_socket.is_quic_source_allowed(pair.b_addr),
            "client side"
        );
        assert!(
            !pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "server side"
        );
    });
}

/// Closing an endpoint while connected closes its connections and releases
/// their permits on both sides.
#[test]
fn closing_an_endpoint_releases_the_allow_set() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-endpoint-close", net.addr(1), net.addr(2), None).await;
        let (_, client, server) = pair.transfer(payload(1000), Duration::from_secs(60)).await;
        pair.a
            .endpoint
            .close(error::close_code::NODE_DROPPED_PEER.into(), b"test");
        let s = server.inner().clone();
        drive(&pair.time, Duration::from_secs(60), async move {
            s.closed().await;
        })
        .await;
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(
            !pair.a_socket.is_quic_source_allowed(pair.b_addr),
            "client side"
        );
        assert!(
            !pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "server side"
        );
        drop((client, server));
    });
}

/// `connect` with the allow-set full fails at once and leaves the set as
/// it was.
#[test]
fn connect_with_a_full_allow_set_fails_and_leaks_nothing() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-allow-full", net.addr(1), net.addr(2), None).await;
        let max = crate::transport::demux::QUIC_ALLOWED_SOURCES_MAX;
        // Allow-set entries only: never bound, sent to, or read from a log.
        let filler = |i: usize| SocketAddr::from(([10, 251, (i >> 8) as u8, i as u8], 1)); // test_net: exempt (allow-set filler)
        let fillers: Vec<_> = (0..max)
            .map(|i| pair.a_socket.allow_quic_source(filler(i)).expect("room"))
            .collect();
        let result = pair.a.connect(pair.b_addr, &pair.b_key()).await;
        assert!(
            matches!(result, Err(QuicConnectError::AllowSetFull)),
            "{result:?}"
        );
        assert!(!pair.a_socket.is_quic_source_allowed(pair.b_addr));
        drop(fillers);
        assert!(
            pair.a_socket.allow_quic_source(pair.b_addr).is_some(),
            "the refused attempt held no place"
        );
    });
}

/// A connection attempt whose source left the allow-set after its first
/// datagram was queued is ignored by `accept`, not resurrected: `accept`
/// takes a permit only for an address that is still allowed. The test first
/// checks the Initial really was queued, so it cannot pass because the demux
/// dropped the datagram. (The concurrent race `allow_existing_quic_source`
/// closes, a permit dropped between a check and a grant, is covered by the
/// demux unit test `quic_allow_set_bound_holds_under_concurrent_callers`.)
#[test]
fn accept_ignores_an_attempt_whose_source_was_released() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-accept-released", net.addr(1), net.addr(2), None).await;
        let permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let a = pair.a.clone();
        let (b_addr, b_key) = (pair.b_addr, pair.b_key());
        let connecting = tokio::spawn(async move { a.connect(b_addr, &b_key).await.map(|_| ()) });
        // The client's Initial reaches b's queue, then the expectation ends.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(
            pair.b_socket
                .quic_outcome_count(crate::transport::metrics::QuicIngressOutcome::Forwarded)
                > 0,
            "the client's Initial reached b's ingress queue before the permit was dropped"
        );
        drop(permit);
        let b = pair.b.clone();
        let time = pair.time.clone();
        let accepted = drive(&pair.time, Duration::from_secs(60), async move {
            tokio::select! {
                incoming = b.accept() => incoming.map(|_| ()),
                _ = time.sleep(Duration::from_secs(5)) => None,
            }
        })
        .await;
        assert!(
            accepted.is_none(),
            "the released source's attempt was ignored"
        );
        assert!(
            !pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "not brought back"
        );
        connecting.abort();
    });
}

/// Building a second endpoint on a socket whose QUIC ingress is already
/// enabled fails with `AlreadyExists`; `bind_or_warn`, which the transport
/// uses, turns that into no endpoint, so a node with `prefer` still starts.
#[test]
fn a_failed_bind_leaves_the_node_running_without_quic() {
    bounded(|| async move {
        let network = "quic-bind-twice";
        let net = crate::transport::test_net::subnet();
        let addr: SocketAddr = net.addr(1);
        let time = VirtualTime::new();
        register_network_time_source(network, time.clone());
        register_address_network(addr, network);
        let socket = Arc::new(DemuxSocket::wrap(
            SimulationSocket::bind(addr).await.unwrap(),
            None,
        ));
        let keys = TransportKeypair::new();
        let _first =
            QuicEndpoint::bind(socket.clone(), addr, time.clone(), &settings(), &keys).unwrap();
        let err =
            QuicEndpoint::bind(socket.clone(), addr, time.clone(), &settings(), &keys).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(QuicEndpoint::bind_or_warn(socket, addr, time, &settings(), &keys).is_none());
        unregister_network_time_source(network);
    });
}

/// The egress cap wakes `poll_admit` waiters per datagram of the QUIC
/// endpoint's size; the two constants must agree.
#[test]
fn the_cap_wakes_waiters_per_quic_datagram() {
    assert_eq!(
        crate::transport::egress_cap::WAKE_DATAGRAM_BYTES,
        usize::from(MAX_UDP_PAYLOAD)
    );
}

/// Each close code reaches the peer as that code, and the peer maps it to
/// the kind its handling depends on: `Downgrade` (and the recycle codes and
/// `ControlRefused`, which also ask the peer to fall back to UDP) and
/// `IdentityMismatch` are refusals, `NodeDroppedPeer` (also what dropping a connection sends) is a
/// lost connection. Either side can close. Each close is counted once, by
/// code; a second close of an ended connection sends and counts nothing.
#[test]
fn close_codes_reach_the_peer() {
    bounded(|| async move {
        use crate::transport::metrics::{QuicCloseCode, TRANSPORT_METRICS};
        use crate::transport::{QuicErrorKind, QuicRefusal};
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-close-codes", net.addr(1), net.addr(2), None).await;
        let expected = |code: QuicCloseCode| match code {
            QuicCloseCode::NodeDroppedPeer => QuicErrorKind::ConnectionLost,
            QuicCloseCode::Downgrade
            | QuicCloseCode::SendAbortLimit
            | QuicCloseCode::PeerNotAcknowledging
            | QuicCloseCode::ControlRefused => QuicErrorKind::Refused {
                reason: QuicRefusal::Downgrade,
            },
            QuicCloseCode::IdentityMismatch => QuicErrorKind::Refused {
                reason: QuicRefusal::IdentityMismatch,
            },
            QuicCloseCode::SessionEnded => QuicErrorKind::Refused {
                reason: QuicRefusal::SessionEnded,
            },
            QuicCloseCode::RecycleForData => QuicErrorKind::Refused {
                reason: QuicRefusal::RecycleForData,
            },
            QuicCloseCode::OverBudget => QuicErrorKind::Refused {
                reason: QuicRefusal::OverBudget,
            },
            QuicCloseCode::VersionIncompatible => QuicErrorKind::Refused {
                reason: QuicRefusal::VersionIncompatible,
            },
            QuicCloseCode::HelloRefused => QuicErrorKind::Refused {
                reason: QuicRefusal::HelloRefused,
            },
        };
        let mut sent_by_a = Vec::new();
        let mut sent_by_b = Vec::new();
        for code in QuicCloseCode::ALL {
            for a_closes in [true, false] {
                let (_, client, server) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let (closer, peer) = if a_closes {
                    sent_by_a.push(code);
                    (client, server)
                } else {
                    sent_by_b.push(code);
                    (server, client)
                };
                closer.close(code);
                // Closing again sends and counts nothing.
                closer.close(QuicCloseCode::Downgrade);
                let seen = peer.inner().clone();
                let error = drive(&pair.time, Duration::from_secs(60), async move {
                    seen.closed().await
                })
                .await;
                let quinn::ConnectionError::ApplicationClosed(close) = &error else {
                    panic!("{code:?}: the peer saw {error:?}");
                };
                assert_eq!(
                    close.error_code.into_inner(),
                    u64::from(code.code()),
                    "{code:?}"
                );
                assert_eq!(QuicErrorKind::from(error), expected(code), "{code:?}");
                // Dropping both ends after the close counts nothing more.
                drop((closer, peer));
            }
        }
        // The side that did not close counts the raw code it received, once
        // per connection (`quic_close_received_*`). The closer's own watcher
        // sees a local close and counts nothing.
        let time = pair.time.clone();
        drive(&pair.time, Duration::from_secs(5), async move {
            time.sleep(Duration::from_secs(1)).await
        })
        .await;
        let received = |remote| -> Vec<String> {
            TRANSPORT_METRICS
                .quic_events_of(remote)
                .into_iter()
                .filter(|event| event.starts_with("(\"close_received\""))
                .collect()
        };
        let want = |codes: &[QuicCloseCode]| -> Vec<String> {
            codes
                .iter()
                .map(|code| format!("(\"close_received\", Some({code:?}), {})", code.code()))
                .collect()
        };
        assert_eq!(received(pair.a_addr), want(&sent_by_a));
        assert_eq!(received(pair.b_addr), want(&sent_by_b));
        assert_eq!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr), sent_by_a);
        assert_eq!(TRANSPORT_METRICS.quic_close_sent_to(pair.a_addr), sent_by_b);

        // Dropping an open connection closes it with NodeDroppedPeer.
        let (_, client, server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        drop(client);
        let seen = server.inner().clone();
        let error = drive(&pair.time, Duration::from_secs(60), async move {
            seen.closed().await
        })
        .await;
        let quinn::ConnectionError::ApplicationClosed(close) = &error else {
            panic!("the peer saw {error:?}");
        };
        assert_eq!(
            close.error_code.into_inner(),
            u64::from(error::close_code::NODE_DROPPED_PEER)
        );
        sent_by_a.push(QuicCloseCode::NodeDroppedPeer);
        assert_eq!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr), sent_by_a);
        drop(server);
        assert_eq!(
            TRANSPORT_METRICS.quic_close_sent_to(pair.a_addr),
            sent_by_b,
            "the peer's handle, dropped after the close, sent nothing"
        );
    });
}

/// A close with a reason of the caller's own reaches the peer with that
/// reason, and counts once by its code like any close.
#[test]
fn a_close_with_a_reason_carries_it_to_the_peer() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-close-reason", net.addr(1), net.addr(2), None).await;
        let (_, client, server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        let version = [0, 2, 0, 160, 0, 2, 0, 150];
        assert!(
            client
                .closer()
                .close_with_reason(QuicCloseCode::VersionIncompatible, &version)
        );
        assert!(
            !client.closer().close(QuicCloseCode::Downgrade),
            "closed once"
        );
        let seen = server.inner().clone();
        let error = drive(&pair.time, Duration::from_secs(60), async move {
            seen.closed().await
        })
        .await;
        let quinn::ConnectionError::ApplicationClosed(close) = &error else {
            panic!("the peer saw {error:?}");
        };
        assert_eq!(
            close.error_code.into_inner(),
            u64::from(error::close_code::VERSION_INCOMPATIBLE)
        );
        assert_eq!(&close.reason[..], &version[..]);
        assert_eq!(
            TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr),
            vec![QuicCloseCode::VersionIncompatible]
        );
    });
}

/// When the endpoint driver dies while the node holds the endpoint (here a
/// receive error, as from a socket that fails for good), the endpoint's
/// availability turns `Down` and the death is counted once. Nothing stops:
/// the accept loop parks instead of ending (its monitor does not fire), and
/// the socket keeps passing UDP-transport datagrams. Its connections end
/// and new ones fail as `EndpointDown`.
#[test]
fn endpoint_death_turns_quic_off_without_stopping_the_node() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::QuicErrorKind;
        use crate::transport::metrics::TRANSPORT_METRICS;
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-endpoint-death", net.addr(1), net.addr(2), None).await;
        let (_, client, _server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        let mut availability = pair.a.availability();
        assert_eq!(availability.get(), QuicAvailability::Up);

        let monitor = BackgroundTaskMonitor::new();
        let (attempts, _attempts_rx) = tokio::sync::mpsc::channel(4);
        assert!(
            pair.a
                .spawn_accept_loop(&monitor.late_registrar(), attempts)
        );
        let monitor_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let wait = {
            let fired = monitor_fired.clone();
            let wait = monitor.wait_for_any_exit();
            tokio::spawn(async move {
                let _ = wait.await;
                fired.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };

        pair.a.fail_driver();
        let seen = drive(&pair.time, Duration::from_secs(60), async move {
            availability.not_up().await
        })
        .await;
        assert_eq!(seen, QuicAvailability::Down);
        assert_eq!(pair.a.availability().get(), QuicAvailability::Down);
        assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 1);

        // The endpoint's connection ends, and with the availability Down it
        // is blamed on this endpoint, not on the peer, whichever error quinn
        // reports (a local INTERNAL_ERROR, or LocallyClosed once the
        // connection's driver closed it; which one depends on scheduling,
        // so only the attributed kind is asserted). A new one cannot start.
        let c = client.inner().clone();
        let ended = drive(&pair.time, Duration::from_secs(60), async move {
            c.closed().await
        })
        .await;
        assert_eq!(pair.a.availability().get(), QuicAvailability::Down);
        assert_eq!(
            pair.a.error_kind(ended.clone()),
            QuicErrorKind::EndpointDown,
            "{ended:?}"
        );
        assert!(ended_by_endpoint_down(&ended), "{ended:?}");
        // The watcher's close on Down is not counted as a close sent.
        assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
        let refused = pair
            .a
            .connect(pair.b_addr, &pair.b_key())
            .await
            .expect_err("the endpoint is down");
        assert_eq!(QuicErrorKind::from(refused), QuicErrorKind::EndpointDown);

        // Let everything run a while: the accept loop has seen `None` and
        // parked, so the monitor never fires.
        let time = pair.time.clone();
        drive(&pair.time, Duration::from_secs(60), async move {
            time.sleep(Duration::from_secs(30)).await;
        })
        .await;
        assert!(
            !monitor_fired.load(std::sync::atomic::Ordering::SeqCst),
            "the accept loop's end would stop the node"
        );
        assert!(!wait.is_finished());

        // The UDP side of the socket still works: a legacy-class datagram
        // sent to `a` is read as one (by this test, in the listener's
        // place).
        pair.pumps[0].abort();
        pair.b_socket
            .send_to(&[0x01, 0, 0, 0], pair.a_addr)
            .await
            .unwrap();
        let socket = pair.a_socket.clone();
        let (len, from) = drive(&pair.time, Duration::from_secs(10), async move {
            let mut buf = vec![0u8; MAX_RECV_PACKET_SIZE];
            loop {
                match socket.recv_classified(&mut buf).await.unwrap() {
                    crate::transport::SocketRead::Datagram(len, from) => break (len, from),
                    crate::transport::SocketRead::Diverted => {}
                }
            }
        })
        .await;
        assert_eq!((len, from), (4, pair.b_addr));

        // Dropping every handle afterwards counts nothing more.
        drop(client);
        drop(pair);
        assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(net.addr(1)), 1);
        wait.abort();
    });
}

/// Dropping the last handle is not a death, even with the accept loop
/// running: the loop does not keep the endpoint owned, so it stops and
/// drops its handle, quinn's driver ends, the socket is let go, the
/// availability becomes `Released` and nothing is counted. Waiting on a
/// final availability returns that value at once, every time, so a loop
/// around `not_up` cannot spin on a stale `Up`.
#[test]
fn dropping_the_endpoint_is_not_a_death() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::metrics::TRANSPORT_METRICS;
        let network = "quic-endpoint-drop";
        let net = crate::transport::test_net::subnet();
        let addr: SocketAddr = net.addr(1);
        let time = VirtualTime::new();
        register_network_time_source(network, time.clone());
        register_address_network(addr, network);
        let socket = Arc::new(DemuxSocket::wrap(
            SimulationSocket::bind(addr).await.unwrap(),
            None,
        ));
        let endpoint = QuicEndpoint::bind(
            socket.clone(),
            addr,
            time.clone(),
            &settings(),
            &TransportKeypair::new(),
        )
        .unwrap();
        let monitor = BackgroundTaskMonitor::new();
        let (attempts, mut attempts_rx) = tokio::sync::mpsc::channel(4);
        assert!(endpoint.spawn_accept_loop(&monitor.late_registrar(), attempts));
        let (second, _second_rx) = tokio::sync::mpsc::channel(4);
        assert!(
            !endpoint.spawn_accept_loop(&monitor.late_registrar(), second),
            "one accept loop per endpoint"
        );
        let mut availability = endpoint.availability();
        let clone = endpoint.clone();
        drop(endpoint);
        assert_eq!(availability.get(), QuicAvailability::Up, "a handle is left");
        assert!(
            Arc::strong_count(&socket) > 1,
            "the endpoint holds the socket"
        );
        drop(clone);
        let socket_in = socket.clone();
        let seen = drive(&time, Duration::from_secs(10), async move {
            let seen = availability.not_up().await;
            // The loop let go of its handle, so quinn's driver ends and
            // drops the endpoint's socket (this task holds one more).
            while Arc::strong_count(&socket_in) > 2 {
                tokio::task::yield_now().await;
            }
            for _ in 0..3 {
                assert_eq!(availability.not_up().await, seen, "final and immediate");
            }
            seen
        })
        .await;
        assert_eq!(seen, QuicAvailability::Released);
        assert!(
            attempts_rx.recv().await.is_none(),
            "the stopped loop dropped its sender"
        );
        assert_eq!(Arc::strong_count(&socket), 1, "the socket was let go");
        assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(addr), 0);
        let mut disabled = QuicAvailabilityWatch::disabled();
        for _ in 0..3 {
            assert_eq!(disabled.not_up().await, QuicAvailability::Disabled);
        }
        drop(monitor);
        unregister_network_time_source(network);
    });
}

/// An attempt that finds the accept queue full is ignored and counted.
#[test]
fn a_full_accept_queue_ignores_and_counts_the_attempt() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-accept-full", net.addr(1), net.addr(2), None).await;
        let _permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let monitor = BackgroundTaskMonitor::new();
        // Room for one attempt, never taken.
        let (attempts, _attempts_rx) = tokio::sync::mpsc::channel(1);
        assert!(
            pair.b
                .spawn_accept_loop(&monitor.late_registrar(), attempts)
        );
        let clients: Vec<_> = (0..2)
            .map(|_| {
                let (a, b_addr, b_key) = (pair.a.clone(), pair.b_addr, pair.b_key());
                tokio::spawn(async move { a.connect(b_addr, &b_key).await.map(|_| ()) })
            })
            .collect();
        let b = pair.b.clone();
        drive(&pair.time, Duration::from_secs(10), async move {
            while b.accept_queue_full() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(pair.b.accept_queue_full(), 1);
        for client in clients {
            client.abort();
        }
    });
}

/// With `transport-quic` off the transport builds no endpoint and reports
/// `Disabled`; with it on, `Up`. When that endpoint's driver dies, the
/// transport reports `Down` and its listener keeps running: endpoint death
/// never reaches `ListenerExit`, which would exit the node. On simulation
/// sockets (no real port, no port reuse). The endpoint inside the
/// transport runs on the network's `VirtualTime`, but nothing here waits on
/// time: the injected failure wakes the driver at once.
#[test]
fn the_transport_reports_quic_availability() {
    bounded(|| async move {
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        use crate::transport::metrics::TRANSPORT_METRICS;
        let network = "quic-transport-availability";
        let time = VirtualTime::new();
        register_network_time_source(network, time.clone());
        let net = crate::transport::test_net::subnet();
        for (port, quic) in [(5000, None), (5001, Some(settings()))] {
            let local = net.addr_port(1, port);
            register_address_network(local, network);
            let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
                crate::transport::TransportKeypair::new(),
                local.ip(),
                port,
                false,
                UdpTransportConfig {
                    quic: quic.clone(),
                    ..UdpTransportConfig::default()
                },
            )
            .await
            .unwrap();
            let mut availability = outbound.quic_availability();
            let Some(endpoint) = outbound.quic_endpoint() else {
                assert!(quic.is_none(), "an endpoint is built with the key on");
                assert_eq!(availability.get(), QuicAvailability::Disabled);
                assert_eq!(availability.not_up().await, QuicAvailability::Disabled);
                listener.abort();
                continue;
            };
            assert!(quic.is_some(), "no endpoint is built with the key off");
            assert_eq!(availability.get(), QuicAvailability::Up);
            endpoint.fail_driver();
            // A bound only: the wake is immediate.
            let seen = tokio::time::timeout(Duration::from_secs(30), availability.not_up())
                .await
                .expect("the driver's death is reported");
            assert_eq!(seen, QuicAvailability::Down);
            assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(local), 1);
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            assert!(!listener.is_finished(), "the listener keeps running");
            listener.abort();
        }
        for port in [5000, 5001] {
            crate::transport::in_memory_socket::unregister_address_network(
                &net.addr_port(1, port),
                network,
            );
        }
        unregister_network_time_source(network);
    })
}

/// #6272: a node that does not exit for its supervisor, with endpoint
/// rebuilding on, builds a new endpoint on its socket after the first dies,
/// and the node reads `Up` again. A supervised node never rebuilds: its
/// endpoint's death stays `Down` and still ends its listener with
/// `QuicEndpointDown`. With rebuilding off (`ENDPOINT_REBUILD`, the shipped
/// value) nothing changes: no rebuild task, and `Down` stays. On simulation
/// sockets, with the clock moved by hand past many backoff waits.
#[test]
fn only_an_unsupervised_node_with_rebuilding_on_rebuilds_its_endpoint() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::ListenerExit;
        use crate::transport::connection_handler::{
            UdpTransportConfig, bind_udp_listener, gateway_quic_restart, listener_liveness,
        };
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Case {
            Unsupervised,
            Supervised,
            Off,
        }
        let network = "quic-endpoint-rebuild";
        let time = VirtualTime::new();
        let _clock = Registration::time_source(network, time.clone());
        let trace = crate::transport::in_memory_socket::quic_upgrade_trace(network);
        let net = crate::transport::test_net::subnet();
        for (port, case) in [
            (5000, Case::Unsupervised),
            (5001, Case::Supervised),
            (5002, Case::Off),
        ] {
            let local = net.addr_port(1, port);
            let _registered = Registration::address(local, network);
            if case != Case::Off {
                trace.rebuild_endpoint(local);
            }
            if case == Case::Supervised {
                trace.supervise(local);
            }
            let monitor = BackgroundTaskMonitor::new();
            let registrar = monitor.late_registrar();
            let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
                crate::transport::TransportKeypair::new(),
                local.ip(),
                port,
                false,
                UdpTransportConfig {
                    quic: Some(settings()),
                    task_registrar: Some(registrar.clone()),
                    ..UdpTransportConfig::default()
                },
            )
            .await
            .unwrap();
            let rebuilds = case == Case::Unsupervised;
            // A rebuilding node's monitor watches the rebuild loop, which
            // owns the accept loop; every other node's watches the accept
            // loop itself.
            let expected: &[&str] = if rebuilds {
                &["quic_endpoint_rebuild"]
            } else {
                &["quic_accept_loop"]
            };
            assert_eq!(registrar.registered(), expected, "{case:?}");
            let first = outbound.quic_endpoint().expect("an endpoint").clone();
            let mut availability = outbound.quic_availability();
            assert_eq!(availability.get(), QuicAvailability::Up);
            first.fail_driver();
            let seen = tokio::time::timeout(Duration::from_secs(30), availability.not_up())
                .await
                .expect("the driver's death is reported");
            assert_eq!(seen, QuicAvailability::Down, "{case:?}");
            // Ten minutes in 100 ms steps: past the first rebuild (1 s ±20%)
            // and, had it failed, many later ones.
            let mut up_after = None;
            for step in 1..=6_000u64 {
                time.advance(Duration::from_millis(100));
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                if up_after.is_none() && availability.get() == QuicAvailability::Up {
                    up_after = Some(Duration::from_millis(100 * step));
                }
            }
            let current = outbound.current_quic_endpoint().expect("the listener runs");
            if rebuilds {
                let up_after = up_after.unwrap_or_else(|| panic!("{case:?}: never Up again"));
                assert!(
                    up_after >= Duration::from_millis(800)
                        && up_after <= Duration::from_millis(1_300),
                    "the first rebuild follows the first wait: {up_after:?}"
                );
                assert_eq!(availability.get(), QuicAvailability::Up, "and stays up");
                assert!(!current.same_endpoint(&first), "a new endpoint");
                assert_eq!(current.availability().get(), QuicAvailability::Up);
                assert_eq!(
                    trace.matching(local, "rebuilt the endpoint at ").len(),
                    1,
                    "{:#?}",
                    trace.records()
                );
            } else {
                assert_eq!(up_after, None, "{case:?}: no rebuild");
                assert_eq!(availability.get(), QuicAvailability::Down, "{case:?}");
                assert!(current.same_endpoint(&first), "{case:?}: the dead endpoint");
                assert!(trace.matching(local, "rebuilt the endpoint").is_empty());
            }
            if case == Case::Supervised {
                // The watch the supervised node's listener exits on
                // (`open_udp_transport`), recording the exit.
                let restart = gateway_quic_restart(
                    true,
                    true,
                    false,
                    outbound.quic_availability(),
                    None,
                    std::time::SystemTime::now(),
                );
                let exit = tokio::time::timeout(
                    Duration::from_secs(30),
                    listener_liveness(listener, restart, |_| true),
                )
                .await
                .expect("the listener exits");
                assert!(matches!(exit, ListenerExit::QuicEndpointDown), "{exit:?}");
            } else {
                assert!(
                    !listener.is_finished(),
                    "{case:?}: the listener keeps running"
                );
                listener.abort();
            }
        }
        crate::transport::in_memory_socket::clear_quic_endpoint_clocks(network);
    })
}

/// Bind a rebuilding listener (rebuild on through the trace) with upgrades,
/// on `network`/`port`; the handler, the listener task, the monitor and the
/// trace.
async fn rebuilding_listener(
    network: &'static str,
    port: u16,
    time: &VirtualTime,
) -> (
    crate::transport::connection_handler::OutboundConnectionHandler<DemuxSocket<SimulationSocket>>,
    tokio::task::JoinHandle<crate::transport::TransportError>,
    crate::node::background_task_monitor::BackgroundTaskMonitor,
    Registration,
    Registration,
) {
    use crate::node::background_task_monitor::BackgroundTaskMonitor;
    use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
    use crate::transport::quic::breaker::BreakerOutcome;
    use crate::transport::quic::upgrade::policy::QuicPolicyConfig;
    let clock = Registration::time_source(network, time.clone());
    let trace = crate::transport::in_memory_socket::quic_upgrade_trace(network);
    let net = crate::transport::test_net::subnet();
    let local = net.addr_port(1, port);
    let registered = Registration::address(local, network);
    trace.rebuild_endpoint(local);
    let monitor = BackgroundTaskMonitor::new();
    let mut config: crate::config::NetworkApiConfig = toml::from_str("").expect("default config");
    config.transport_quic = Some("shadow".to_string());
    let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
        crate::transport::TransportKeypair::new(),
        local.ip(),
        port,
        false,
        UdpTransportConfig {
            quic: Some(settings()),
            quic_policy: Some(QuicPolicyConfig::new(&config, BreakerOutcome::NotConsulted)),
            task_registrar: Some(monitor.late_registrar()),
            ..UdpTransportConfig::default()
        },
    )
    .await
    .unwrap();
    (outbound, listener, monitor, clock, registered)
}

/// Move the clock in 100 ms steps until the node's view reads `Up`; panics
/// after ten virtual minutes.
async fn advance_until_up(time: &VirtualTime, availability: QuicAvailabilityWatch) {
    for _ in 0..6_000u64 {
        time.advance(Duration::from_millis(100));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        if availability.get() == QuicAvailability::Up {
            return;
        }
    }
    panic!("the endpoint was not rebuilt");
}

/// Two consecutive rebuilds carry the node's path permits over: a permit
/// taken before the first death is still held, and counted, on the endpoint
/// the second rebuild built, whose cap is the same one.
#[test]
fn consecutive_rebuilds_keep_one_path_permit_cap() {
    bounded(|| async move {
        let time = VirtualTime::new();
        let (outbound, listener, _monitor, _clock, _registered) =
            rebuilding_listener("quic-rebuild-permits", 5010, &time).await;
        let permits = outbound.current_quic_permits().expect("upgrades");
        let limit = permits.limit();
        let held = permits.try_acquire().expect("a permit");
        let mut availability = outbound.quic_availability();
        let mut previous = outbound.current_quic_endpoint().expect("an endpoint");
        for round in 1..=2 {
            previous.fail_driver();
            tokio::time::timeout(Duration::from_secs(30), availability.not_up())
                .await
                .expect("the death is reported");
            advance_until_up(&time, availability.clone()).await;
            let current = outbound.current_quic_endpoint().expect("an endpoint");
            assert!(
                !current.same_endpoint(&previous),
                "round {round}: a new endpoint"
            );
            let now = outbound.current_quic_permits().expect("upgrades");
            assert_eq!(now.limit(), limit, "round {round}");
            assert_eq!(now.in_use(), 1, "round {round}: the permit carried over");
            previous = current;
        }
        drop(held);
        let now = outbound.current_quic_permits().expect("upgrades");
        assert_eq!(now.in_use(), 0, "released through the shared count");
        listener.abort();
    })
}

/// A real panic in quinn's endpoint driver (the lock poisoned, as in #6184)
/// on a node that rebuilds: the node's monitor does not see the node fail
/// (the rebuild loop owns the accept loop and router), and a new endpoint is
/// built. A task that panics on the poisoned lock just before `Down` is the
/// loop's unit test (`a_task_ending_as_the_endpoint_dies_is_the_death`) and
/// the accept loop's own parking.
#[test]
fn a_quinn_driver_panic_on_a_rebuilding_node_is_rebuilt_from() {
    in_child(
        "a_quinn_driver_panic_on_a_rebuilding_node_is_rebuilt_from",
        || {
            bounded(|| async move {
                let _seed = GlobalRng::seed_guard(SEED);
                let time = VirtualTime::new();
                let (outbound, listener, monitor, _clock, _registered) =
                    rebuilding_listener("quic-rebuild-panic", 5011, &time).await;
                let first = outbound.current_quic_endpoint().expect("an endpoint");
                let mut availability = outbound.quic_availability();
                first.faults().panic_receive_in_quinn();
                let seen = tokio::time::timeout(Duration::from_secs(30), availability.not_up())
                    .await
                    .expect("the panic is reported");
                assert_eq!(seen, QuicAvailability::Down);
                advance_until_up(&time, availability.clone()).await;
                let current = outbound.current_quic_endpoint().expect("an endpoint");
                assert!(!current.same_endpoint(&first), "a new endpoint");
                assert_eq!(current.availability().get(), QuicAvailability::Up);
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), monitor.wait_for_any_exit())
                        .await
                        .is_err(),
                    "the node's monitor saw no failure"
                );
                assert!(!listener.is_finished());
                listener.abort();
            });
        },
    );
}

/// When the node opens the transport with an endpoint, the endpoint's
/// accept loop is started and registered through the node's late
/// registrar, so the monitor, already waiting by then, watches it. Without
/// a registrar (tools and tests) no loop is started, and without an
/// endpoint (QUIC off) there is no loop to start. On simulation sockets.
#[test]
fn the_transport_starts_the_accept_loop_through_the_late_registrar() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        let network = "quic-transport-accept-loop";
        let _clock = Registration::time_source(network, VirtualTime::new());
        for (port, quic, with_registrar) in [
            (5000, Some(settings()), true),
            (5001, Some(settings()), false),
            (5002, None, true),
        ] {
            let net = crate::transport::test_net::subnet();
            let local = net.addr_port(1, port);
            let _registered = Registration::address(local, network);
            let monitor = BackgroundTaskMonitor::new();
            // The node's order: the monitor waits before the transport opens.
            let registrar = monitor.late_registrar();
            let wait = tokio::spawn(monitor.wait_for_any_exit());
            let has_endpoint = quic.is_some();
            let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
                crate::transport::TransportKeypair::new(),
                local.ip(),
                port,
                false,
                UdpTransportConfig {
                    quic,
                    task_registrar: with_registrar.then(|| registrar.clone()),
                    ..UdpTransportConfig::default()
                },
            )
            .await
            .unwrap();
            let expected: &[&str] = if with_registrar && has_endpoint {
                &["quic_accept_loop"]
            } else {
                &[]
            };
            assert_eq!(registrar.registered(), expected, "port {port}");
            assert_eq!(
                crate::transport::in_memory_socket::quic_accept_loop_started(network, local),
                !expected.is_empty(),
                "port {port}"
            );
            match outbound.quic_endpoint() {
                Some(endpoint) => {
                    let (attempts, _attempts_rx) = tokio::sync::mpsc::channel(1);
                    assert_eq!(
                        endpoint.spawn_accept_loop(
                            &BackgroundTaskMonitor::new().late_registrar(),
                            attempts
                        ),
                        !with_registrar,
                        "with a registrar the transport already started the endpoint's one loop"
                    );
                }
                None => assert!(!has_endpoint, "an endpoint is built with QUIC on"),
            }
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            assert!(
                !wait.is_finished(),
                "the running loop does not end the wait"
            );
            wait.abort();
            listener.abort();
        }
        crate::transport::in_memory_socket::clear_quic_endpoint_clocks(network);
    })
}

/// A simulation registration (an address's network, or a network's
/// clock) undone on drop, so a failing assertion leaves none behind for the
/// next test in the process.
enum Registration {
    Address(SocketAddr, String),
    TimeSource(&'static str),
}

impl Registration {
    fn address(addr: SocketAddr, network: &str) -> Self {
        register_address_network(addr, network);
        Self::Address(addr, network.to_string())
    }

    fn time_source(network: &'static str, time: VirtualTime) -> Self {
        register_network_time_source(network, time);
        Self::TimeSource(network)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        match self {
            Self::Address(addr, network) => {
                crate::transport::in_memory_socket::unregister_address_network(addr, network)
            }
            Self::TimeSource(network) => unregister_network_time_source(network),
        }
    }
}

/// The clock the transport's endpoint runs on: `RealTime` on a real socket
/// (production) and on a socket whose network has no `VirtualTime`, the
/// network's `VirtualTime` in a simulation.
#[test]
fn the_transport_endpoint_runs_on_virtual_time_only_in_simulation() {
    bounded(|| async move {
        use crate::transport::UdpTransportSocket;
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        use crate::transport::in_memory_socket::InMemorySocket;
        let config = || UdpTransportConfig {
            quic: Some(settings()),
            ..UdpTransportConfig::default()
        };
        let real_clock = std::any::type_name::<RealTime>();
        let virtual_clock = std::any::type_name::<VirtualTime>();

        // Production: a real UDP socket.
        let port = crate::test_utils::reserve_local_port().unwrap();
        crate::test_utils::release_local_port(port);
        let (outbound, _inbound, listener) = bind_udp_listener::<UdpTransportSocket>(
            crate::transport::TransportKeypair::new(),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            port,
            false,
            config(),
        )
        .await
        .unwrap();
        let endpoint = outbound.quic_endpoint().expect("an endpoint");
        assert_eq!(
            endpoint.clock_type(),
            real_clock,
            "production runs on RealTime"
        );
        listener.abort();

        // An in-memory socket whose network has no VirtualTime.
        let network = "quic-clock-no-virtual-time";
        let net = crate::transport::test_net::subnet();
        let local = net.addr(1);
        let _registered = Registration::address(local, network);
        let (outbound, _inbound, listener) = bind_udp_listener::<InMemorySocket>(
            crate::transport::TransportKeypair::new(),
            local.ip(),
            local.port(),
            false,
            config(),
        )
        .await
        .unwrap();
        let endpoint = outbound.quic_endpoint().expect("an endpoint");
        assert_eq!(endpoint.clock_type(), real_clock);
        listener.abort();

        // A simulation: the network registered a VirtualTime.
        let network = "quic-clock-simulation";
        let time = VirtualTime::new();
        let _clock = Registration::time_source(network, time.clone());
        let local = net.addr(2);
        let _registered = Registration::address(local, network);
        let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
            crate::transport::TransportKeypair::new(),
            local.ip(),
            local.port(),
            false,
            config(),
        )
        .await
        .unwrap();
        let endpoint = outbound.quic_endpoint().expect("an endpoint");
        assert_eq!(
            endpoint.clock_type(),
            virtual_clock,
            "a simulation runs on VirtualTime"
        );
        listener.abort();
    })
}

/// The clock of a simulated node's egress cap. With `transport-quic` the cap
/// runs on the network's `VirtualTime`, the clock of the node's endpoint, so
/// the node binds and advancing the simulated clock moves the cap's. Without
/// QUIC the cap keeps `RealTime`, which a simulated clock does not move. QUIC
/// with `total-bandwidth-limit = 0` builds no cap.
#[test]
fn a_simulated_node_with_quic_runs_its_egress_cap_on_virtual_time() {
    bounded(|| async move {
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        use crate::transport::global_bandwidth::GlobalBandwidthManager;
        use crate::transport::in_memory_socket::egress_cap_reading;
        const RATE: usize = 1_000_000;
        let network = "quic-sim-egress-cap";
        let time = VirtualTime::new();
        let _clock = Registration::time_source(network, time.clone());
        let cap = |limit| Some(Arc::new(GlobalBandwidthManager::new(limit, None)));
        for (port, quic, global_bandwidth, expected) in [
            (5000, Some(settings()), cap(RATE), Some(true)),
            (5001, Some(settings()), None, None),
            (5002, None, cap(RATE), Some(false)),
            (5003, Some(settings()), cap(0), None),
        ] {
            let net = crate::transport::test_net::subnet();
            let local = net.addr_port(1, port);
            let _registered = Registration::address(local, network);
            let (_, _, listener) = bind_udp_listener::<SimulationSocket>(
                crate::transport::TransportKeypair::new(),
                local.ip(),
                port,
                false,
                UdpTransportConfig {
                    quic,
                    global_bandwidth,
                    ..UdpTransportConfig::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("port {port}: {error}"));
            let before = egress_cap_reading(network, local)
                .unwrap_or_else(|| panic!("port {port}: no socket"));
            match expected {
                None => assert!(before.is_none(), "port {port}: no cap is built"),
                Some(on_virtual_time) => {
                    let before = before.unwrap_or_else(|| panic!("port {port}: no cap"));
                    assert_eq!(before.rate_bytes_per_sec, RATE as u64);
                    time.advance(Duration::from_secs(100));
                    let after = egress_cap_reading(network, local).unwrap().unwrap();
                    let moved = after.now_nanos.saturating_sub(before.now_nanos);
                    if on_virtual_time {
                        assert_eq!(
                            after.now_nanos,
                            time.now_nanos(),
                            "port {port}: the cap reads the simulated clock"
                        );
                        assert_eq!(moved, 100_000_000_000, "port {port}");
                    } else {
                        assert!(
                            moved < 50_000_000_000,
                            "port {port}: a cap without QUIC stays on RealTime"
                        );
                    }
                }
            }
            listener.abort();
        }
    })
}

/// Closers racing on one connection (the receive supervisor and the
/// path's owner on two threads) record exactly one close. The guard is
/// also checked deterministically: a closer that finds a close already in
/// progress sends and counts nothing, so the connection stays open.
#[test]
fn concurrent_closers_close_and_count_once() {
    bounded(|| async move {
        use crate::transport::metrics::{QuicCloseCode, TRANSPORT_METRICS};
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-close-once", net.addr(1), net.addr(2), None).await;

        // Deterministic: a close already in progress wins.
        let (_, client, _server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        let closer = client.closer();
        closer.mark_closing();
        assert!(!client.closer().close(QuicCloseCode::Downgrade));
        assert!(
            client.inner().close_reason().is_none(),
            "the second closer did not close"
        );
        assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
        drop((client, _server));
        assert!(
            TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty(),
            "dropping the handle is a closer too"
        );

        // Racing: many threads, released at once.
        let (_, client, _server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        let threads = 8;
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let closed: usize = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|i| {
                    let closer = client.closer();
                    let barrier = barrier.clone();
                    scope.spawn(move || {
                        barrier.wait();
                        let code = if i % 2 == 0 {
                            QuicCloseCode::Downgrade
                        } else {
                            QuicCloseCode::NodeDroppedPeer
                        };
                        usize::from(closer.close(code))
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(closed, 1, "exactly one closer closed");
        assert_eq!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).len(), 1);
        drop((client, _server));
        assert_eq!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).len(), 1);
    });
}

/// Whether `error` is one of the two ways a connection ends locally when its
/// endpoint goes down: the watcher's local close, or quinn's own
/// INTERNAL_ERROR when the endpoint driver was dropped. Any other error (a
/// peer's close, a crypto or protocol error, an idle timeout) is not.
fn ended_by_endpoint_down(error: &quinn::ConnectionError) -> bool {
    match error {
        quinn::ConnectionError::LocallyClosed => true,
        quinn::ConnectionError::TransportError(e) => {
            e.code == quinn::TransportErrorCode::INTERNAL_ERROR
        }
        quinn::ConnectionError::VersionMismatch
        | quinn::ConnectionError::ConnectionClosed(_)
        | quinn::ConnectionError::ApplicationClosed(_)
        | quinn::ConnectionError::Reset
        | quinn::ConnectionError::TimedOut
        | quinn::ConnectionError::CidsExhausted => false,
    }
}

/// Set in the child process [`in_child`] starts.
const PANIC_CHILD_ENV: &str = "FREENET_QUIC_PANIC_CHILD";

/// Run `body` in a child process: the test binary re-run on the one test
/// named `name` (under `transport::quic::tests`). A panic that is not
/// contained aborts the process, and that must fail one test, not take
/// every test running beside it down.
fn in_child(name: &str, body: impl FnOnce()) {
    if std::env::var_os(PANIC_CHILD_ENV).is_some() {
        body();
        return;
    }
    let (test, output) = run_child(name);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "the child running {test} failed ({}).\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    // libtest exits 0 when its filter matches nothing: a rename must fail.
    assert!(
        stdout.contains("1 passed"),
        "the child did not run {test}; was it renamed?\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

/// Re-run the test binary on the one test `name`, with [`PANIC_CHILD_ENV`].
fn run_child(name: &str) -> (String, std::process::Output) {
    // The running image: after a concurrent rebuild replaces the test
    // binary, Linux current_exe() reports "<path> (deleted)" (#5185).
    let exe = if cfg!(target_os = "linux") {
        std::path::PathBuf::from("/proc/self/exe")
    } else {
        std::env::current_exe().expect("test binary path")
    };
    let test = format!("transport::quic::tests::{name}");
    let mut command = std::process::Command::new(exe);
    // Core dumps off in the child: one that aborts (the pinned test does, by
    // design) must not leave a core file on the host.
    #[cfg(unix)]
    // SAFETY: setrlimit(2) is async-signal-safe, and the struct it reads is
    // owned by the closure.
    unsafe {
        use std::os::unix::process::CommandExt;
        command.pre_exec(|| {
            let none = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::setrlimit(libc::RLIMIT_CORE, &none) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command
        .args(["--exact", "--test-threads=1", "--nocapture", &test])
        .env(PANIC_CHILD_ENV, "1")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("re-run the test binary");
    // Read the pipes on threads, so a child writing more than a pipe holds
    // cannot block on them while this waits for it.
    let read = |pipe: Option<Box<dyn std::io::Read + Send>>| {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            if let Some(mut pipe) = pipe {
                std::io::Read::read_to_end(&mut pipe, &mut bytes).ok();
            }
            bytes
        })
    };
    let stdout = read(
        child
            .stdout
            .take()
            .map(|p| Box::new(p) as Box<dyn std::io::Read + Send>),
    );
    let stderr = read(
        child
            .stderr
            .take()
            .map(|p| Box::new(p) as Box<dyn std::io::Read + Send>),
    );
    // A hang guard on the wall clock; the tests inside run on virtual time
    // under `bounded`'s own watchdog, so only a wedged child gets here. It
    // counts poll intervals rather than reading a clock (the rule lint bans
    // `std::time::Instant` here); each interval sleeps at least `POLL`, so
    // the guard fires no earlier than `CHILD_LIMIT`, after the child's own
    // watchdog.
    const POLL: Duration = Duration::from_millis(20);
    const CHILD_LIMIT: Duration = WATCHDOG_TOTAL.saturating_add(WATCHDOG);
    let max_polls = CHILD_LIMIT.as_millis() / POLL.as_millis();
    let mut polls = 0u128;
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for the child") {
            break status;
        }
        polls += 1;
        if polls > max_polls {
            child.kill().ok();
            child.wait().ok();
            panic!("the child running {test} did not finish within {CHILD_LIMIT:?}");
        }
        std::thread::sleep(POLL);
    };
    let output = std::process::Output {
        status,
        stdout: stdout.join().expect("stdout reader"),
        stderr: stderr.join().expect("stderr reader"),
    };
    (test, output)
}

/// A panic in the socket adapter's receive, which quinn's ENDPOINT driver
/// calls while holding the endpoint state lock. The adapter catches it
/// before it unwinds into quinn (where it would poison the lock, and the
/// process would abort in `EndpointDriver::drop`). In a child process, so an
/// abort fails this test:
/// - the process keeps running, and the socket still passes UDP-transport
///   datagrams;
/// - the endpoint is `Down`, counted once as down and once as a panic;
/// - a send on an existing path and a new connect fail as `EndpointDown`,
///   within a bounded (virtual) time;
/// - the accept loop parks without firing its monitor;
/// - dropping every handle afterwards counts nothing more.
#[test]
fn a_panic_in_the_socket_adapter_turns_quic_off_and_the_node_keeps_running() {
    in_child(
        "a_panic_in_the_socket_adapter_turns_quic_off_and_the_node_keeps_running",
        || {
            bounded(|| async move {
                use super::path::QuicPath;
                use crate::node::background_task_monitor::BackgroundTaskMonitor;
                use crate::transport::QuicErrorKind;
                use crate::transport::metrics::TRANSPORT_METRICS;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-adapter-receive", net.addr(1), net.addr(2), None).await;
                let (_, client, _server) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let client_conn = client.inner().clone();
                let (path, _inbound) = QuicPath::new(client, pair.time.clone());
                // The upgrade policy reads the real endpoint's availability.
                let policy = {
                    use super::breaker::BreakerOutcome;
                    use super::upgrade::policy::QuicPolicy;
                    let mut config: crate::config::NetworkApiConfig =
                        toml::from_str("").expect("default network config");
                    config.transport_quic = Some("shadow".to_string());
                    config.quic_max_paths = Some("4".to_string());
                    QuicPolicy::new(&config, BreakerOutcome::NotConsulted, pair.a.availability())
                };
                assert!(policy.allowed());

                let monitor = BackgroundTaskMonitor::new();
                let (attempts, _attempts_rx) = tokio::sync::mpsc::channel(4);
                assert!(
                    pair.a
                        .spawn_accept_loop(&monitor.late_registrar(), attempts)
                );
                let monitor_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let wait = {
                    let fired = monitor_fired.clone();
                    let wait = monitor.wait_for_any_exit();
                    tokio::spawn(async move {
                        let _ = wait.await;
                        fired.store(true, std::sync::atomic::Ordering::SeqCst);
                    })
                };

                pair.a.faults().panic_receive();
                let mut availability = pair.a.availability();
                let seen = drive(&pair.time, Duration::from_secs(1), async move {
                    availability.not_up().await
                })
                .await;
                assert_eq!(seen, QuicAvailability::Down);
                assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 1);
                assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(pair.a_addr), 1);
                // The node stops upgrading sessions to QUIC.
                assert_eq!(
                    policy.disabled_by(),
                    Some(super::upgrade::policy::DisabledBy::Endpoint(
                        QuicAvailability::Down
                    ))
                );
                assert!(!policy.allowed());

                // Callers see an error, never a hang.
                let path = Arc::new(path);
                let p = path.clone();
                let sent = drive(&pair.time, Duration::from_secs(1), async move {
                    p.send_short(b"after").await
                })
                .await
                .expect_err("the endpoint is down");
                assert_eq!(pair.a.error_kind(sent), QuicErrorKind::EndpointDown);
                // Ended locally: by the watcher's close, or by quinn when the
                // endpoint driver was dropped (which runs first depends on
                // scheduling). Neither is a close sent, so none is counted.
                let reason = client_conn.close_reason();
                assert!(
                    reason.as_ref().is_some_and(ended_by_endpoint_down),
                    "{reason:?}"
                );
                assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
                let refused = pair
                    .a
                    .connect(pair.b_addr, &pair.b_key())
                    .await
                    .expect_err("the endpoint is down");
                assert!(
                    matches!(
                        refused,
                        QuicConnectError::Connect(quinn::ConnectError::EndpointStopping)
                    ),
                    "{refused:?}"
                );
                assert_eq!(QuicErrorKind::from(refused), QuicErrorKind::EndpointDown);

                // The accept loop parked, so its monitor never fires.
                let time = pair.time.clone();
                drive(&pair.time, Duration::from_secs(60), async move {
                    time.sleep(Duration::from_secs(30)).await;
                })
                .await;
                assert!(
                    !monitor_fired.load(std::sync::atomic::Ordering::SeqCst),
                    "the accept loop's end would stop the node"
                );

                // The UDP side of the socket still works.
                pair.pumps[0].abort();
                pair.b_socket
                    .send_to(&[0x01, 0, 0, 0], pair.a_addr)
                    .await
                    .unwrap();
                let socket = pair.a_socket.clone();
                let (len, from) = drive(&pair.time, Duration::from_secs(10), async move {
                    let mut buf = vec![0u8; MAX_RECV_PACKET_SIZE];
                    loop {
                        match socket.recv_classified(&mut buf).await.unwrap() {
                            crate::transport::SocketRead::Datagram(len, from) => {
                                break (len, from);
                            }
                            crate::transport::SocketRead::Diverted => {}
                        }
                    }
                })
                .await;
                assert_eq!((len, from), (4, pair.b_addr));

                let a_addr = pair.a_addr;
                drop(path);
                drop(pair);
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(a_addr), 1);
                assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(a_addr), 1);
                wait.abort();
            });
        },
    );
}

/// Which adapter call a connection-driver fault panics in.
#[derive(Clone, Copy)]
enum ConnectionFault {
    Send,
    WriteReadiness,
}

/// A fault in the socket adapter that panics on EVERY call of one kind a
/// quinn CONNECTION driver makes (holding that connection's state lock):
/// caught, the endpoint goes `Down`, and the panic is counted once. The
/// adapter returns an I/O error, which ends the driver, so the fault is hit
/// once. For write readiness the sends also return `WouldBlock`, the case
/// where `Ready(Ok)` would loop: quinn then retries the transmit at once,
/// polls write readiness again, and spins inside one poll while holding the
/// connection's lock (the hook stops panicking after
/// `WRITABLE_PANIC_LIMIT`, so the loop ends and the count shows it).
/// Bounded by a count of adapter calls, not by the wall clock. The
/// path's send fails as `EndpointDown` (the connection's watcher closes it
/// on `Down`, which fails a call waiting on a driver that has ended).
fn connection_driver_fault_is_caught_once(network: &'static str, fault: ConnectionFault) {
    bounded(move || async move {
        use super::path::QuicPath;
        use crate::transport::QuicErrorKind;
        use crate::transport::metrics::TRANSPORT_METRICS;
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair(network, net.addr(1), net.addr(2), None).await;
        let (_, client, _server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        let client_conn = client.inner().clone();
        let (path, _inbound) = QuicPath::new(client, pair.time.clone());
        let hits = || match fault {
            ConnectionFault::Send => pair.a.faults().send_panics(),
            ConnectionFault::WriteReadiness => pair.a.faults().writable_panics(),
        };
        match fault {
            ConnectionFault::Send => pair.a.faults().panic_every_send(),
            ConnectionFault::WriteReadiness => {
                pair.a.faults().block_every_send();
                pair.a.faults().panic_every_writable();
            }
        }
        let path = Arc::new(path);
        let p = path.clone();
        let sent = drive(&pair.time, Duration::from_secs(1), async move {
            p.send_short(b"boom").await
        })
        .await
        .expect_err("the endpoint is down");
        assert_eq!(pair.a.availability().get(), QuicAvailability::Down);
        assert_eq!(pair.a.error_kind(sent), QuicErrorKind::EndpointDown);
        // The connection's driver ended with the error, without closing the
        // connection, so only the watcher's local close ended it; that close
        // is not counted as sent.
        assert_eq!(
            client_conn.close_reason(),
            Some(quinn::ConnectionError::LocallyClosed)
        );
        assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());

        // More sends and 30 s of timers (retransmits, keepalives): the
        // driver that hit the fault has ended, so the fault is not hit
        // again.
        let (p, time) = (path.clone(), pair.time.clone());
        drive(&pair.time, Duration::from_secs(60), async move {
            for _ in 0..8 {
                p.send_short(b"again").await.ok();
            }
            time.sleep(Duration::from_secs(30)).await;
        })
        .await;
        assert_eq!(hits(), 1, "the adapter was called again after the panic");
        assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(pair.a_addr), 1);
        assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 1);

        // quinn's endpoint driver ended: the adapter woke it and its receive
        // returned the error, so quinn reports the endpoint gone (its accept
        // returns None at once, which it does only after the driver is
        // dropped).
        let a = pair.a.clone();
        let accepted = drive(&pair.time, Duration::from_secs(1), async move {
            a.accept().await.is_some()
        })
        .await;
        assert!(!accepted, "quinn's endpoint driver is still running");
        drop(path);
        drop(pair);
    });
}

#[test]
fn a_persistent_panic_in_write_readiness_is_caught_once_and_does_not_loop() {
    in_child(
        "a_persistent_panic_in_write_readiness_is_caught_once_and_does_not_loop",
        || {
            connection_driver_fault_is_caught_once(
                "quic-panic-writable",
                ConnectionFault::WriteReadiness,
            );
        },
    );
}

#[test]
fn a_persistent_panic_in_socket_send_is_caught_once_and_does_not_loop() {
    in_child(
        "a_persistent_panic_in_socket_send_is_caught_once_and_does_not_loop",
        || {
            connection_driver_fault_is_caught_once("quic-panic-send", ConnectionFault::Send);
        },
    );
}

/// How a supervised node's transport listener (`listener_liveness`, watching
/// `endpoint` as a supervised gateway or peer does) ends for the endpoint's
/// current state, the death recorded in the breaker marker: the node's
/// fatal-listener path exits the process on `QuicEndpointDown`.
async fn supervised_listener_exit(endpoint: &QuicEndpoint) -> crate::transport::ListenerExit {
    use crate::transport::connection_handler::{GatewayQuicRestartWatch, listener_liveness};
    let listen_task = tokio::spawn(std::future::pending::<crate::transport::TransportError>());
    tokio::time::timeout(
        Duration::from_secs(5),
        listener_liveness(
            listen_task,
            Some(GatewayQuicRestartWatch {
                endpoint: Some(endpoint.availability()),
                restore_after: None,
            }),
            |_| true,
        ),
    )
    .await
    .expect("the death ends the listener")
}

/// CONTAINED since quinn#2987 (the `freenet-quinn` fork): a panic that
/// unwinds through quinn's ENDPOINT driver (as one in quinn's own code
/// would) no longer aborts the process (#6184). quinn spawns the driver
/// inside its own `async` block, and the unwind out of that block drops the
/// driver during the unwind; `EndpointDriver::drop` and `EndpointRef::drop`
/// used to unwrap the lock the panic poisoned and abort. They now tolerate
/// it, so the panic reaches `watch_endpoint_driver`, which reports the
/// endpoint Down. The child process would abort (and so fail) without the
/// fix, and would sit `Up` with nothing driving the endpoint without the
/// catch in `watch_endpoint_driver`.
#[test]
fn a_panic_unwinding_through_the_endpoint_driver_is_contained() {
    in_child(
        "a_panic_unwinding_through_the_endpoint_driver_is_contained",
        || {
            bounded(|| async move {
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-in-quinn", net.addr(1), net.addr(2), None).await;
                pair.a.faults().panic_receive_in_quinn();
                let mut availability = pair.a.availability();
                let state = drive(&pair.time, Duration::from_secs(1), async move {
                    availability.not_up().await
                })
                .await;
                assert_eq!(state, QuicAvailability::Down);
                assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 1);
                // The panic was quinn's, not the socket adapter's.
                assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(pair.a_addr), 0);
                let exit = supervised_listener_exit(&pair.a).await;
                assert!(
                    matches!(exit, crate::transport::ListenerExit::QuicEndpointDown),
                    "{exit:?}"
                );
                // The endpoint's state lock is poisoned: a connect is refused
                // before it reaches quinn.
                pair.a
                    .connect(pair.b_addr, &pair.b_key())
                    .await
                    .expect_err("the endpoint is down");
            });
        },
    );
}

/// After a panic in quinn's endpoint driver the monitored accept loop
/// stops (parks) instead of polling quinn's `accept`, which unwraps the
/// poisoned lock and would panic the loop, a node failure that would race the
/// supervised `QuicEndpointDown` exit. `EndpointDriver::drop` wakes the
/// loop's pending `accept` during the unwind, so when the loop next runs both
/// its branches are ready; the loop's `select` must take the availability
/// first. tokio's unbiased `select` picks a branch at random, so several
/// endpoints are tried: an unbiased loop survives all eight with odds 1 in
/// 256.
#[test]
fn the_accept_loop_stops_without_polling_quinn_after_a_driver_panic() {
    in_child(
        "the_accept_loop_stops_without_polling_quinn_after_a_driver_panic",
        || {
            bounded(|| async move {
                use crate::node::background_task_monitor::BackgroundTaskMonitor;
                let _seed = GlobalRng::seed_guard(SEED);
                for round in 0..8 {
                    let net = crate::transport::test_net::subnet();
                    let pair = pair("quic-panic-accept-loop", net.addr(1), net.addr(2), None).await;
                    let monitor = BackgroundTaskMonitor::new();
                    let (attempts, _attempts_rx) = tokio::sync::mpsc::channel(4);
                    assert!(
                        pair.a
                            .spawn_accept_loop(&monitor.late_registrar(), attempts)
                    );
                    let wait = tokio::spawn(monitor.wait_for_any_exit());
                    // Let the loop reach quinn's `accept` and park on it.
                    for _ in 0..16 {
                        tokio::task::yield_now().await;
                    }
                    pair.a.faults().panic_receive_in_quinn();
                    let mut availability = pair.a.availability();
                    let state = drive(&pair.time, Duration::from_secs(1), async move {
                        availability.not_up().await
                    })
                    .await;
                    assert_eq!(state, QuicAvailability::Down, "round {round}");
                    for _ in 0..16 {
                        tokio::task::yield_now().await;
                    }
                    assert!(
                        !wait.is_finished(),
                        "round {round}: the accept loop ended (panicked on quinn's poisoned lock)"
                    );
                    wait.abort();
                }
            });
        },
    );
}

/// #6184 backstop: a monitored task that a quinn driver panic kills (here
/// the accept call quinn's poisoned endpoint lock panics, as the accept
/// loop's would on another worker in the moment before the watcher reports
/// Down) is recognised by `driver_death_restart`, which records the death
/// once, so the node exits with the listener's `QuicEndpointDown` code
/// (`p2p_impl`'s monitor arm, pinned there), which the post-update rollback
/// does not count (pinned in `rollback`).
#[test]
fn a_task_a_driver_panic_kills_exits_as_the_endpoint_death() {
    in_child(
        "a_task_a_driver_panic_kills_exits_as_the_endpoint_death",
        || {
            bounded(|| async move {
                use crate::config::GlobalExecutor;
                use crate::node::background_task_monitor::BackgroundTaskMonitor;
                use crate::transport::quic::liveness::{
                    driver_death_restart, exit_for_endpoint_death,
                };
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-monitored-task", net.addr(1), net.addr(2), None).await;
                // A supervised node: its listener exits for an endpoint death.
                exit_for_endpoint_death();
                pair.a.faults().panic_receive_in_quinn();
                let mut availability = pair.a.availability();
                let state = drive(&pair.time, Duration::from_secs(1), async move {
                    availability.not_up().await
                })
                .await;
                assert_eq!(state, QuicAvailability::Down);
                let monitor = BackgroundTaskMonitor::new();
                let a = pair.a.clone();
                monitor.late_registrar().register(
                    "poisoned_accept",
                    GlobalExecutor::spawn(async move {
                        let _ = a.accept().await;
                        std::future::pending::<()>().await;
                    }),
                );
                let failed = drive(
                    &pair.time,
                    Duration::from_secs(1),
                    monitor.wait_for_any_exit(),
                )
                .await;
                assert!(failed.to_string().contains("panic"), "{failed:#}");
                let records = std::sync::atomic::AtomicU32::new(0);
                let restart = driver_death_restart(|_| {
                    records.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    true
                })
                .await;
                assert!(restart, "the failure exits as the endpoint death");
                assert_eq!(records.into_inner(), 1, "the death is recorded");
            });
        },
    );
}

/// A failed monitored task that no driver panic explains keeps its own exit:
/// `driver_death_restart` waits for a driver panic's report and, with none,
/// records nothing.
#[test]
fn a_task_failure_with_no_driver_panic_keeps_its_exit() {
    in_child("a_task_failure_with_no_driver_panic_keeps_its_exit", || {
        bounded(|| async move {
            use crate::transport::quic::liveness::{driver_death_restart, exit_for_endpoint_death};
            exit_for_endpoint_death();
            let restart = driver_death_restart(|_| panic!("nothing to record")).await;
            assert!(!restart);
        });
    });
}

/// A panic that unwinds through one of quinn's CONNECTION drivers (as one
/// in quinn's own code would) is an endpoint death: caught by
/// `watch_connection_driver`, the endpoint turns Down, which on a supervised
/// node exits for a restart (`QuicEndpointDown`). Without the catch the tokio
/// task would swallow the panic and the endpoint would stay `Up` with one
/// connection wedged on a poisoned lock. The poisoned connection is not
/// touched again here: a later call on it panics in its caller, by design
/// (see `liveness`).
#[test]
fn a_panic_in_a_quinn_connection_driver_drives_the_endpoint_down() {
    in_child(
        "a_panic_in_a_quinn_connection_driver_drives_the_endpoint_down",
        || {
            bounded(|| async move {
                use super::path::QuicPath;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair(
                    "quic-panic-connection-driver",
                    net.addr(1),
                    net.addr(2),
                    None,
                )
                .await;
                let (_, client, _server) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let (path, _inbound) = QuicPath::new(client, pair.time.clone());
                pair.a.faults().panic_next_writable_in_quinn();
                let send = tokio::spawn(async move {
                    path.send_short(b"boom").await.ok();
                    drop(path);
                });
                let mut availability = pair.a.availability();
                let state = drive(&pair.time, Duration::from_secs(5), async move {
                    availability.not_up().await
                })
                .await;
                assert_eq!(state, QuicAvailability::Down);
                assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 1);
                assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(pair.a_addr), 0);
                let exit = supervised_listener_exit(&pair.a).await;
                assert!(
                    matches!(exit, crate::transport::ListenerExit::QuicEndpointDown),
                    "{exit:?}"
                );
                send.abort();
            });
        },
    );
}

/// #6184: a send still writing when its connection's driver panics does not
/// abort the process. The panic poisons the connection's state lock with the
/// send blocked on flow control; at the send's deadline `bounded_send` polls
/// it once more, `SendStream::poll_write` unwraps the poisoned lock and
/// panics, and the unwind drops the unfinished `Outgoing`. Its Drop used to
/// reset the stream, which unwraps the same lock: a second panic during the
/// unwind, which aborts. The child dies with SIGABRT without the skip in
/// `Outgoing::drop`. The send's own panic is allowed (see `liveness`), and
/// required: it is what makes the drop run during an unwind. The panic is
/// reported before the deadline, so this pins the guard's
/// `quinn_may_be_poisoned` half; its `panicking()` half covers a poll that
/// beats the report on another worker, which no deterministic test reaches.
#[test]
fn a_send_in_flight_on_a_poisoned_connection_does_not_abort() {
    in_child(
        "a_send_in_flight_on_a_poisoned_connection_does_not_abort",
        || {
            bounded(|| async move {
                use super::path::QuicPath;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-send-in-flight", net.addr(1), net.addr(2), None).await;
                let (_, client, server) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let (path, _inbound) = QuicPath::new(client, pair.time.clone());
                // Larger than the peer's stream window (at most 8 MiB), which
                // nobody reads: the write blocks on flow control.
                let time = pair.time.clone();
                let send = tokio::spawn(async move {
                    let sent = path
                        .send_stream_bounded(
                            &time,
                            Duration::from_secs(120),
                            crate::transport::StreamId::next(),
                            None,
                            bytes::Bytes::from(vec![7u8; 32 << 20]),
                            None,
                        )
                        .await;
                    drop(path);
                    sent
                });
                let time = pair.time.clone();
                drive(&pair.time, Duration::from_secs(10), async move {
                    time.sleep(Duration::from_secs(2)).await;
                })
                .await;
                if send.is_finished() {
                    panic!("the send was not blocked: {:?}", send.await);
                }
                pair.a.faults().panic_next_writable_in_quinn();
                // An empty stream from the peer makes this side's connection
                // driver transmit (its acknowledgement) at once, while the
                // send is blocked.
                let peer = server.inner().clone();
                let poke = tokio::spawn(async move {
                    let mut stream = peer.open_uni().await.ok()?;
                    stream.finish().ok()
                });
                let mut availability = pair.a.availability();
                let state = drive(&pair.time, Duration::from_secs(1), async move {
                    availability.not_up().await
                })
                .await;
                assert_eq!(state, QuicAvailability::Down);
                if send.is_finished() {
                    panic!("the send ended before its deadline: {:?}", send.await);
                }
                // Past the send's deadline: it is polled on the poisoned lock.
                let time = pair.time.clone();
                drive(&pair.time, Duration::from_secs(300), async move {
                    time.sleep(Duration::from_secs(200)).await;
                })
                .await;
                assert!(send.is_finished(), "the send outlived its deadline");
                let ended = send.await;
                assert!(
                    ended.as_ref().is_err_and(|ended| ended.is_panic()),
                    "the send did not reach the poisoned lock: {ended:?}"
                );
                poke.abort();
                drop(server);
            });
        },
    );
}

/// #6184: a close made during an unwind on a connection whose state lock a
/// quinn panic poisoned, before the connection's watcher closed it, does not
/// abort: `QuicCloser::close_inner` moves the close to a task, where its
/// panic on the lock ends only that task. In the node this is a session's
/// `EndOnExit::drop` (or `QuicPathState::drop`) tearing down its path while
/// the session's task unwinds. A second closer on the connection stands in
/// for the path's, so the watcher's close does not take the close first.
/// Without the deferral the child dies with SIGABRT.
#[test]
fn a_close_during_an_unwind_on_a_poisoned_connection_does_not_abort() {
    in_child(
        "a_close_during_an_unwind_on_a_poisoned_connection_does_not_abort",
        || {
            bounded(|| async move {
                struct CloseOnDrop(QuicCloser);
                impl Drop for CloseOnDrop {
                    fn drop(&mut self) {
                        self.0.close(QuicCloseCode::Downgrade);
                    }
                }
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-close-unwind", net.addr(1), net.addr(2), None).await;
                let (_, client, server) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let closer = QuicCloser::new(client.inner().clone(), pair.a.owner.health.clone());
                pair.a.faults().panic_next_writable_in_quinn();
                // An empty stream from the peer makes this side's connection
                // driver transmit (its acknowledgement) at once.
                let peer = server.inner().clone();
                let poke = tokio::spawn(async move {
                    let mut stream = peer.open_uni().await.ok()?;
                    stream.finish().ok()
                });
                let mut availability = pair.a.availability();
                let state = drive(&pair.time, Duration::from_secs(1), async move {
                    availability.not_up().await
                })
                .await;
                assert_eq!(state, QuicAvailability::Down);
                let unwound = tokio::spawn(async move {
                    let _close = CloseOnDrop(closer);
                    panic!("a panic unrelated to quinn, unwinding through the close");
                });
                assert!(unwound.await.is_err_and(|unwound| unwound.is_panic()));
                // The deferred close runs, and panics on the lock in its task.
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                poke.abort();
                drop((client, server));
            });
        },
    );
}

/// #6184: attempts queued for the attempt router before a quinn driver
/// panic are dropped once the endpoint is not Up, never answered on its
/// poisoned lock (body in `upgrade::driver::tests`).
#[test]
fn attempts_queued_before_a_driver_panic_are_dropped() {
    in_child("attempts_queued_before_a_driver_panic_are_dropped", || {
        bounded(|| async move {
            let _seed = GlobalRng::seed_guard(SEED);
            super::upgrade::driver::tests::route_attempts_queued_before_a_driver_panic().await;
        });
    });
}

/// End to end, after a real socket-adapter panic in a connection driver: a
/// connect made as soon as the endpoint reads Down (before the test lets
/// virtual time pass) fails as `EndpointDown` and puts nothing on the wire.
/// `connect`'s own Down check refuses it; on this current-thread runtime
/// quinn would refuse it too, since its woken endpoint driver has already
/// ended. The window where only the check refuses (Down, quinn's endpoint
/// driver not yet run) is pinned by
/// `after_down_nothing_reaches_the_wire_before_quinn_notices`.
#[test]
fn connect_right_after_an_adapter_panic_is_refused() {
    in_child("connect_right_after_an_adapter_panic_is_refused", || {
        bounded(|| async move {
            use super::path::QuicPath;
            use crate::transport::QuicErrorKind;
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair("quic-panic-connect-guard", net.addr(1), net.addr(2), None).await;
            let (_, client, _server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
            let (path, _inbound) = QuicPath::new(client, pair.time.clone());
            // One panic, in the existing connection's driver.
            pair.a.faults().panic_next_writable();
            let send = tokio::spawn(async move { path.send_short(b"boom").await });
            while pair.a.availability().get() != QuicAvailability::Down {
                tokio::task::yield_now().await;
            }
            let sent_before = pair.sent().iter().filter(|d| d.from == pair.a_addr).count();
            let refused = pair
                .a
                .connect(pair.b_addr, &pair.b_key())
                .await
                .expect_err("the endpoint is down");
            assert!(
                matches!(
                    refused,
                    QuicConnectError::Connect(quinn::ConnectError::EndpointStopping)
                ),
                "{refused:?}"
            );
            assert_eq!(pair.a.error_kind(refused), QuicErrorKind::EndpointDown);
            let time = pair.time.clone();
            drive(&pair.time, Duration::from_secs(10), async move {
                time.sleep(Duration::from_secs(5)).await;
            })
            .await;
            let sent_after = pair.sent().iter().filter(|d| d.from == pair.a_addr).count();
            assert_eq!(
                sent_after, sent_before,
                "the refused connect sent a datagram"
            );
            send.abort();
        });
    });
}

/// A socket-adapter panic during the CLIENT's handshake ends the new
/// connection's driver without ending the connection; connect must still
/// return `EndpointDown` (bounded, on virtual time) and release the
/// allow-set permit it held for the server.
#[test]
fn a_panic_during_connect_ends_the_handshake_and_releases_its_permit() {
    in_child(
        "a_panic_during_connect_ends_the_handshake_and_releases_its_permit",
        || {
            bounded(|| async move {
                use crate::transport::QuicErrorKind;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-connect", net.addr(1), net.addr(2), None).await;
                let _permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
                pair.a.faults().panic_every_writable();
                let (a, b_addr, b_key) = (pair.a.clone(), pair.b_addr, pair.b_key());
                let refused = drive(&pair.time, Duration::from_secs(5), async move {
                    a.connect(b_addr, &b_key).await.map(|_| ())
                })
                .await
                .expect_err("the endpoint went down during the handshake");
                assert_eq!(pair.a.availability().get(), QuicAvailability::Down);
                assert!(
                    matches!(
                        refused,
                        QuicConnectError::Connection(quinn::ConnectionError::LocallyClosed)
                    ),
                    "{refused:?}"
                );
                assert_eq!(pair.a.error_kind(refused), QuicErrorKind::EndpointDown);
                assert!(
                    pair.a_socket
                        .allow_existing_quic_source(pair.b_addr)
                        .is_none(),
                    "the handshake's permit for the server was not released"
                );
            });
        },
    );
}

/// A socket-adapter panic during the SERVER's handshake: establish must
/// return an error that reads as `EndpointDown` (bounded, on virtual time)
/// and release the attempt's permit.
#[test]
fn a_panic_during_establish_ends_the_handshake_and_releases_its_permit() {
    in_child(
        "a_panic_during_establish_ends_the_handshake_and_releases_its_permit",
        || {
            bounded(|| async move {
                use crate::transport::QuicErrorKind;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-establish", net.addr(1), net.addr(2), None).await;
                let permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
                let (a, b_addr, b_key) = (pair.a.clone(), pair.b_addr, pair.b_key());
                let client =
                    tokio::spawn(async move { a.connect(b_addr, &b_key).await.map(|_| ()) });
                let b = pair.b.clone();
                let incoming = drive(&pair.time, Duration::from_secs(5), async move {
                    b.accept().await.expect("an incoming attempt")
                })
                .await;
                // Only the attempt's own permit keeps the client allowed now.
                drop(permit);
                pair.b.faults().panic_every_writable();
                let failed = drive(&pair.time, Duration::from_secs(5), async move {
                    incoming.establish().await.map(|_| ())
                })
                .await
                .expect_err("the endpoint went down during the handshake");
                assert_eq!(pair.b.availability().get(), QuicAvailability::Down);
                assert_eq!(failed, quinn::ConnectionError::LocallyClosed);
                assert_eq!(pair.b.error_kind(failed), QuicErrorKind::EndpointDown);
                assert!(
                    pair.b_socket
                        .allow_existing_quic_source(pair.a_addr)
                        .is_none(),
                    "the attempt's permit was not released"
                );
                client.abort();
            });
        },
    );
}

/// Two live connections from `a`; a lasting send fault panics in the first
/// one's driver. Every connection of the endpoint ends (each caller gets an
/// error), the fault is hit once and counted once per endpoint, nothing is
/// counted as a close sent, and nothing more leaves `a`: the other
/// connection's peer is NOT sent a CONNECTION_CLOSE (it learns of the end
/// from its own idle timeout; see the `socket` module docs).
#[test]
fn an_adapter_panic_ends_every_connection_and_counts_once() {
    in_child(
        "an_adapter_panic_ends_every_connection_and_counts_once",
        || {
            bounded(|| async move {
                use super::path::QuicPath;
                use crate::transport::QuicErrorKind;
                use crate::transport::metrics::TRANSPORT_METRICS;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-two-connections", net.addr(1), net.addr(2), None).await;
                let (_, client1, server1) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let (_, client2, server2) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let other = client2.inner().clone();
                pair.a.faults().panic_every_send();
                let (path, _inbound) = QuicPath::new(client1, pair.time.clone());
                let sent = drive(&pair.time, Duration::from_secs(1), async move {
                    path.send_short(b"boom").await
                })
                .await
                .expect_err("the endpoint is down");
                assert_eq!(pair.a.error_kind(sent), QuicErrorKind::EndpointDown);
                let sent_at_down = pair.sent().iter().filter(|d| d.from == pair.a_addr).count();

                // The other connection ends too, locally, and a call on it fails.
                let o = other.clone();
                let error = drive(&pair.time, Duration::from_secs(1), async move {
                    o.open_uni().await.map(|_| ())
                })
                .await
                .expect_err("the endpoint is down");
                assert!(ended_by_endpoint_down(&error), "{error:?}");
                assert_eq!(
                    pair.a.error_kind(error.clone()),
                    QuicErrorKind::EndpointDown
                );
                let reason = other.close_reason();
                assert!(
                    reason.as_ref().is_some_and(ended_by_endpoint_down),
                    "{reason:?}"
                );

                // 30 s of timers: nothing more leaves `a`, the fault is not hit
                // again, and the peers have not been told. Their idle timeout
                // (the time source's, as `settings()` sets none) is longer, so an
                // open connection here means no close arrived.
                assert!(pair.time.connection_idle_timeout() > Duration::from_secs(30));
                let time = pair.time.clone();
                drive(&pair.time, Duration::from_secs(60), async move {
                    time.sleep(Duration::from_secs(30)).await;
                })
                .await;
                assert_eq!(
                    pair.sent().iter().filter(|d| d.from == pair.a_addr).count(),
                    sent_at_down,
                    "a datagram left the endpoint after its adapter panicked"
                );
                assert_eq!(pair.a.faults().send_panics(), 1);
                assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(pair.a_addr), 1);
                assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 1);
                assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
                assert!(server1.inner().close_reason().is_none());
                assert!(server2.inner().close_reason().is_none());
                drop((client2, server1, server2));
            });
        },
    );
}

/// The window after the endpoint went Down and before quinn's endpoint
/// driver has run again to end (on a multi-thread runtime other tasks run
/// in it). Reproduced deterministically by reporting a panic straight to
/// the endpoint's health, which does not wake quinn's endpoint driver, so
/// quinn still accepts connects and its connection drivers still transmit.
/// Even so nothing reaches the wire: the connection's close is refused at
/// the adapter without running the adapter's code (the injected faults are
/// not hit), and a connect is refused by `connect`'s own check, as
/// `EndpointDown`.
#[test]
fn after_down_nothing_reaches_the_wire_before_quinn_notices() {
    in_child(
        "after_down_nothing_reaches_the_wire_before_quinn_notices",
        || {
            bounded(|| async move {
                use crate::transport::QuicErrorKind;
                use crate::transport::metrics::TRANSPORT_METRICS;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-window", net.addr(1), net.addr(2), None).await;
                let (_, client, _server) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let conn = client.inner().clone();
                let sent_before = pair.sent().iter().filter(|d| d.from == pair.a_addr).count();
                pair.a.faults().panic_every_writable();
                pair.a.faults().panic_every_send();
                pair.a
                    .owner
                    .health
                    .adapter_panicked("test", &"reported by the test");
                assert_eq!(pair.a.availability().get(), QuicAvailability::Down);

                // The watcher closes the connection; its driver then tries
                // to transmit the close.
                let c = conn.clone();
                drive(&pair.time, Duration::from_secs(1), async move {
                    c.closed().await
                })
                .await;
                assert_eq!(
                    conn.close_reason(),
                    Some(quinn::ConnectionError::LocallyClosed)
                );
                let refused = pair
                    .a
                    .connect(pair.b_addr, &pair.b_key())
                    .await
                    .expect_err("the endpoint is down");
                assert!(
                    matches!(
                        refused,
                        QuicConnectError::Connect(quinn::ConnectError::EndpointStopping)
                    ),
                    "{refused:?}"
                );
                assert_eq!(pair.a.error_kind(refused), QuicErrorKind::EndpointDown);
                let time = pair.time.clone();
                drive(&pair.time, Duration::from_secs(10), async move {
                    time.sleep(Duration::from_secs(5)).await;
                })
                .await;
                assert_eq!(pair.a.faults().writable_panics(), 0);
                assert_eq!(pair.a.faults().send_panics(), 0);
                assert_eq!(
                    pair.sent().iter().filter(|d| d.from == pair.a_addr).count(),
                    sent_before,
                    "a datagram left the endpoint after it went Down"
                );
                assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
                drop(client);
            });
        },
    );
}

/// Which adapter call a mid-handshake fault panics in.
#[derive(Clone, Copy)]
enum HandshakeFault {
    Send,
    Receive,
}

/// A socket-adapter panic in a send, or in the endpoint's receive, during
/// the CLIENT's handshake (the write-readiness case is
/// `a_panic_during_connect_ends_the_handshake_and_releases_its_permit`):
/// connect returns an error that reads as `EndpointDown`, within a bounded
/// (virtual) time, and releases its allow-set permit. A send panic ends the
/// connection's driver (quinn's implicit close ends the handshake); a
/// receive panic ends the endpoint driver, whose drop ends the connection.
/// The server never answers, so only the fault can end the handshake
/// within the limit.
fn handshake_fault_ends_connect(network: &'static str, fault: HandshakeFault) {
    bounded(move || async move {
        use crate::transport::QuicErrorKind;
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair(network, net.addr(1), net.addr(2), None).await;
        if let HandshakeFault::Send = fault {
            pair.a.faults().panic_every_send();
        }
        let (a, b_addr, b_key) = (pair.a.clone(), pair.b_addr, pair.b_key());
        let connect = tokio::spawn(async move { a.connect(b_addr, &b_key).await.map(|_| ()) });
        if let HandshakeFault::Receive = fault {
            // Once the Initial is out, the handshake is in flight.
            while !pair.sent().iter().any(|d| d.from == pair.a_addr) {
                tokio::task::yield_now().await;
            }
            assert!(!connect.is_finished());
            pair.a.faults().panic_receive();
        }
        let refused = drive(&pair.time, Duration::from_secs(1), async move {
            connect.await.expect("connect task")
        })
        .await
        .expect_err("the endpoint went down during the handshake");
        assert_eq!(pair.a.availability().get(), QuicAvailability::Down);
        // A send panic ends this connection's driver, and quinn's implicit
        // close ends the handshake; a receive panic ends the endpoint driver,
        // whose drop ends this one with INTERNAL_ERROR.
        match (&refused, fault) {
            (
                QuicConnectError::Connection(quinn::ConnectionError::LocallyClosed),
                HandshakeFault::Send,
            ) => {}
            (QuicConnectError::Connection(error), HandshakeFault::Receive)
                if ended_by_endpoint_down(error) => {}
            _ => panic!("unexpected error: {refused:?}"),
        }
        assert_eq!(pair.a.error_kind(refused), QuicErrorKind::EndpointDown);
        match fault {
            HandshakeFault::Send => assert_eq!(pair.a.faults().send_panics(), 1),
            HandshakeFault::Receive => {}
        }
        assert!(
            pair.a_socket
                .allow_existing_quic_source(pair.b_addr)
                .is_none(),
            "the handshake's permit for the server was not released"
        );
    });
}

#[test]
fn a_send_panic_during_connect_ends_the_handshake() {
    in_child("a_send_panic_during_connect_ends_the_handshake", || {
        handshake_fault_ends_connect("quic-panic-connect-send", HandshakeFault::Send);
    });
}

#[test]
fn a_receive_panic_during_connect_ends_the_handshake() {
    in_child("a_receive_panic_during_connect_ends_the_handshake", || {
        handshake_fault_ends_connect("quic-panic-connect-recv", HandshakeFault::Receive);
    });
}

/// A build that aborts on panic refuses the endpoint through the bind path
/// itself (`bind_checked`, which `bind` calls with [`UNWINDS`]):
/// `Unsupported`, nothing enabled on the socket (a later bind on it
/// succeeds), and `bind_or_warn`'s path returns `None`, so the node runs
/// with QUIC off. No CI build sets `panic = "abort"`, so the constant itself
/// is only checked to be `true` here.
#[test]
fn an_aborting_build_refuses_the_endpoint() {
    const { assert!(UNWINDS, "the tests run unwinding") };
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let network = "quic-abort-build";
        let net = crate::transport::test_net::subnet();
        let addr: SocketAddr = net.addr(1);
        let time = VirtualTime::new();
        register_network_time_source(network, time.clone());
        register_address_network(addr, network);
        let socket = Arc::new(DemuxSocket::wrap(
            SimulationSocket::bind(addr).await.unwrap(),
            None,
        ));
        let keys = TransportKeypair::new();
        let Err(refused) = QuicEndpoint::bind_checked(
            false,
            socket.clone(),
            addr,
            time.clone(),
            &settings(),
            &keys,
        ) else {
            panic!("an aborting build refuses the endpoint");
        };
        assert_eq!(refused.kind(), std::io::ErrorKind::Unsupported);
        assert!(
            QuicEndpoint::bind_or_warn_checked(
                false,
                socket.clone(),
                addr,
                time.clone(),
                &settings(),
                &keys
            )
            .is_none()
        );
        // Nothing was enabled on the socket: an unwinding bind still works.
        let endpoint = QuicEndpoint::bind(socket, addr, time, &settings(), &keys)
            .expect("the refused binds left the socket as it was");
        drop(endpoint);
        unregister_network_time_source(network);
    });
}

/// Once the endpoint's health records an adapter panic, the adapter refuses
/// every call before its own code runs: a send (the path quinn's endpoint
/// driver takes, with no write-readiness poll, for a stateless reset,
/// version negotiation, Retry or a close of a refused attempt), a
/// write-readiness poll and a receive. The injected faults are not hit, and
/// nothing reaches the socket.
#[test]
fn the_adapter_refuses_sends_after_a_panic_without_running() {
    // In a child: it records global metrics and logs at ERROR.
    in_child(
        "the_adapter_refuses_sends_after_a_panic_without_running",
        adapter_refuses_sends_after_a_panic,
    );
}

fn adapter_refuses_sends_after_a_panic() {
    use quinn::AsyncUdpSocket;
    use std::task::{Context, Poll};
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let health = super::liveness::EndpointHealth::new(local);
    let demux = Arc::new(DemuxSocket::wrap(
        ScriptedSocket::new(SendMode::Send, Vec::new()),
        None,
    ));
    let ingress = demux.enable_quic_ingress().unwrap();
    let socket = Arc::new(super::socket::QuicSocket::new(
        demux.clone(),
        ingress,
        local,
        health.clone(),
    ));
    let faults = socket.faults();
    faults.panic_every_send();
    faults.panic_every_writable();
    health.adapter_panicked("test", &"reported by the test");

    let to: SocketAddr = net.addr(2);
    let error = socket
        .try_send(&transmit(&[0xC0; 100], to))
        .expect_err("the adapter caught a panic");
    assert!(error.to_string().contains("adapter panicked"), "{error}");
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut poller = super::socket::with_poller_holds(&Arc::new(socket.cap_holds().like()), || {
        socket.clone().create_io_poller()
    });
    assert!(matches!(
        poller.as_mut().poll_writable(&mut cx),
        Poll::Ready(Err(_))
    ));
    let mut buf = [0u8; 1500];
    let mut bufs = [std::io::IoSliceMut::new(&mut buf)];
    let mut meta = [quinn::udp::RecvMeta::default()];
    assert!(matches!(
        socket.poll_recv(&mut cx, &mut bufs, &mut meta),
        Poll::Ready(Err(_))
    ));
    assert_eq!(faults.send_panics(), 0);
    assert_eq!(faults.writable_panics(), 0);
    assert!(demux.inner_for_test().sent.lock().unwrap().is_empty());
}

/// A socket-adapter panic after the node released the endpoint (its
/// connections may outlive the endpoint handle). The availability stays
/// `Released` and no death is counted, but every send of the endpoint now
/// fails, which ends connection drivers without closing their connections;
/// each watcher therefore closes its connection when the panic is
/// reported, so a call on either connection fails instead of waiting
/// forever, and no close is counted. The release is the health's own
/// (`EndpointHealth::release`, what dropping the last handle runs), so the
/// endpoint driver stays up while the test holds the endpoint.
#[test]
fn an_adapter_panic_after_release_closes_its_connections() {
    in_child(
        "an_adapter_panic_after_release_closes_its_connections",
        || {
            bounded(|| async move {
                use super::path::QuicPath;
                use crate::transport::metrics::TRANSPORT_METRICS;
                let _seed = GlobalRng::seed_guard(SEED);
                let net = crate::transport::test_net::subnet();
                let pair = pair("quic-panic-after-release", net.addr(1), net.addr(2), None).await;
                let (_, client1, _server1) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let (_, client2, _server2) =
                    pair.transfer(payload(100), Duration::from_secs(60)).await;
                let (first, other) = (client1.inner().clone(), client2.inner().clone());
                pair.a.owner.health.release();
                assert_eq!(pair.a.availability().get(), QuicAvailability::Released);

                pair.a.faults().panic_every_send();
                let (path, _inbound) = QuicPath::new(client1, pair.time.clone());
                drive(&pair.time, Duration::from_secs(1), async move {
                    path.send_short(b"boom").await
                })
                .await
                .expect_err("the connection was closed");
                let o = other.clone();
                let error = drive(&pair.time, Duration::from_secs(1), async move {
                    o.open_uni().await.map(|_| ())
                })
                .await
                .expect_err("the connection was closed");
                // This connection's driver was healthy, so quinn ends it with
                // INTERNAL_ERROR when the endpoint driver (woken by the panic) is
                // dropped; that is what this run shows, before its watcher gets to it.
                assert!(ended_by_endpoint_down(&error), "{error:?}");
                // The panicking connection's driver ended with the error and nothing
                // else can close it (the path holds a handle, so quinn's implicit close
                // does not run): only the watcher can, so LocallyClosed here is the
                // watcher's close, and without it the send above waits forever.
                assert_eq!(
                    first.close_reason(),
                    Some(quinn::ConnectionError::LocallyClosed)
                );
                assert_eq!(pair.a.availability().get(), QuicAvailability::Released);
                assert_eq!(pair.a.faults().send_panics(), 1);
                assert_eq!(TRANSPORT_METRICS.quic_adapter_panicked_at(pair.a_addr), 1);
                assert_eq!(TRANSPORT_METRICS.quic_endpoint_down_at(pair.a_addr), 0);
                assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
                drop(client2);
            });
        },
    );
}

/// The other side of `an_adapter_panic_after_release_closes_its_connections`:
/// a release with NO adapter panic closes nothing. The node may keep using
/// connections after dropping its endpoint handle, so 30 s on (virtual
/// time), with keepalive and timers running, the connection is open on both
/// sides, still carries a stream, and no close was counted. A panic on a
/// different endpoint does not reach it either.
#[test]
fn a_release_without_a_panic_closes_nothing() {
    bounded(|| async move {
        use crate::transport::metrics::TRANSPORT_METRICS;
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-release-no-panic", net.addr(1), net.addr(2), None).await;
        let elsewhere = super::liveness::EndpointHealth::new(net.addr(3));
        let (_, client, server) = pair.transfer(payload(100), Duration::from_secs(60)).await;
        pair.a.owner.health.release();
        assert_eq!(pair.a.availability().get(), QuicAvailability::Released);
        elsewhere.adapter_panicked("test", &"another endpoint");

        let time = pair.time.clone();
        drive(&pair.time, Duration::from_secs(60), async move {
            time.sleep(Duration::from_secs(30)).await;
        })
        .await;
        assert!(client.inner().close_reason().is_none());
        assert!(server.inner().close_reason().is_none());

        let (c, s) = (client.inner().clone(), server.inner().clone());
        let received = drive(&pair.time, Duration::from_secs(10), async move {
            let mut send = c.open_uni().await.expect("open a stream after the release");
            let (_, received) = tokio::join!(
                async {
                    send.write_all(b"still here").await.expect("write");
                    send.finish().expect("finish");
                },
                async {
                    let mut recv = s.accept_uni().await.expect("accept the stream");
                    recv.read_to_end(1024).await.expect("read")
                }
            );
            received
        })
        .await;
        assert_eq!(received, b"still here");
        assert!(TRANSPORT_METRICS.quic_close_sent_to(pair.b_addr).is_empty());
        drop((client, server));
    });
}

/// A Retry token comes back validated up to its lifetime, on the endpoint's clock,
/// and past it the attempt is refused with a close and does not reach `accept`.
#[test]
fn a_retry_token_is_honoured_for_its_lifetime_on_the_endpoint_clock() {
    use bytes::BytesMut;
    use quinn_proto::{DatagramEvent, Endpoint};
    let _seed = GlobalRng::seed_guard(SEED);
    let time = VirtualTime::new();
    let client_keys = TransportKeypair::new();
    let server_keys = TransportKeypair::new();
    let server_tls = QuicIdentity::new(&server_keys)
        .unwrap()
        .server_tls(&PeerKey::of(client_keys.public()).unwrap())
        .unwrap();
    let client_tls = QuicIdentity::new(&client_keys)
        .unwrap()
        .client_tls(&PeerKey::of(server_keys.public()).unwrap())
        .unwrap();
    let transport = Arc::new(config::transport_config(&settings(), &time));
    let server_config = config::server_config(
        Arc::new(server_tls),
        transport.clone(),
        config::system_clock(time.clone()),
    )
    .unwrap();
    let endpoint_config = || Arc::new(config::endpoint_config().unwrap());
    let mut server = Endpoint::new(endpoint_config(), Some(Arc::new(server_config)), true, None);
    let mut client = Endpoint::new(endpoint_config(), None, true, None);
    let net = crate::transport::test_net::subnet();
    let client_addr: SocketAddr = net.addr(1);
    let server_addr: SocketAddr = net.addr(2);
    let now = tokio::time::Instant::now().into_std();

    let (_, mut connection) = client
        .connect(
            now,
            config::client_config(Arc::new(client_tls), transport),
            server_addr,
            config::SERVER_NAME,
        )
        .unwrap();
    let mut first = Vec::new();
    let sent = connection.poll_transmit(now, 1, &mut first).unwrap();
    first.truncate(sent.size);
    let mut scratch = Vec::new();
    let Some(DatagramEvent::NewConnection(incoming)) = server.handle(
        now,
        client_addr,
        None,
        None,
        BytesMut::from(&first[..]),
        &mut scratch,
    ) else {
        panic!("the first Initial is a new attempt");
    };
    assert!(!incoming.remote_address_validated());
    let mut retry = Vec::new();
    let sent = server.retry(incoming, &mut retry).unwrap();
    retry.truncate(sent.size);
    let Some(DatagramEvent::ConnectionEvent(_, event)) = client.handle(
        now,
        server_addr,
        None,
        None,
        BytesMut::from(&retry[..]),
        &mut scratch,
    ) else {
        panic!("the Retry reaches the client's connection");
    };
    connection.handle_event(event);
    let mut with_token = Vec::new();
    let sent = connection.poll_transmit(now, 1, &mut with_token).unwrap();
    with_token.truncate(sent.size);

    let mut arrive = |server: &mut Endpoint| {
        server.handle(
            now,
            client_addr,
            None,
            None,
            BytesMut::from(&with_token[..]),
            &mut scratch,
        )
    };
    time.advance(config::RETRY_TOKEN_LIFETIME);
    let Some(DatagramEvent::NewConnection(validated)) = arrive(&mut server) else {
        panic!("the token holds for its whole lifetime");
    };
    assert!(validated.remote_address_validated());
    assert!(!validated.may_retry());
    server.ignore(validated);

    time.advance(Duration::from_millis(1));
    assert!(
        matches!(arrive(&mut server), Some(DatagramEvent::Response(_))),
        "past its lifetime the token is answered with a close"
    );
}

/// The QUIC poller hands its admission to the transmit that follows it on the
/// same thread, as quinn 0.11.12 calls them (`poll_writable`, then `try_send`,
/// back to back): that transmit's take uses exactly that admission, and other
/// senders' admissions, made before the poll and between the poll and the
/// send, stay outstanding. A send on another thread (quinn's endpoint
/// `respond`, which never polls) finds no handoff and uses no admission. Pins
/// the call order this relies on: a quinn bump must keep it.
#[test]
fn a_poller_hands_its_admission_to_the_transmit_that_follows() {
    use crate::transport::egress_cap::AdmissionWaiter;
    use quinn::AsyncUdpSocket;
    use std::task::Context;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let target: SocketAddr = net.addr(2);
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((1_000_000, &time)));
    let cap = demux.egress_cap().unwrap();
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut before = AdmissionWaiter::default();
    assert!(cap.poll_admit(1200, &mut before, &mut cx).is_ready());
    let mut poller = socket.clone().create_io_poller();
    assert!(poller.as_mut().poll_writable(&mut cx).is_ready());
    let mut between = AdmissionWaiter::default();
    assert!(cap.poll_admit(1200, &mut between, &mut cx).is_ready());
    let (before_id, between_id) = (before.admission().unwrap(), between.admission().unwrap());

    // quinn's endpoint response, on another thread: no handoff there.
    std::thread::scope(|scope| {
        scope
            .spawn(|| socket.try_send(&transmit(&[0xC0; 1200], target)))
            .join()
            .unwrap()
            .expect("the bucket has room for a response beside three admissions");
    });
    assert_eq!(
        cap.admissions_outstanding(),
        3,
        "the response used no admission"
    );

    socket.try_send(&transmit(&[0xC0; 1200], target)).unwrap();
    assert_eq!(
        cap.admissions_outstanding(),
        2,
        "the transmit used one admission"
    );
    assert!(
        cap.admission_outstanding(before_id),
        "not the older sender's"
    );
    assert!(cap.admission_outstanding(between_id), "nor the newer one's");
}

/// A handoff whose transmit never reached the cap (the send returned first)
/// goes to no other transmit: the poller's next poll clears it, and a send
/// with no poll then uses no admission.
#[test]
fn an_unused_handoff_goes_to_no_other_transmit() {
    use quinn::AsyncUdpSocket;
    use std::task::Context;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let local: SocketAddr = net.addr(1);
    let target: SocketAddr = net.addr(2);
    let (socket, demux) = scripted(local, SendMode::Send, Vec::new(), Some((1_000_000, &time)));
    let cap = demux.egress_cap().unwrap();
    // Room for one datagram and a bit.
    cap.charge_unpaced(cap.burst_bytes() as usize - 1300);
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut admitted = socket.clone().create_io_poller();
    assert!(admitted.as_mut().poll_writable(&mut cx).is_ready());
    // Another connection polls on this thread before any send: refused, as
    // the datagram is owed.
    let mut other = socket.clone().create_io_poller();
    assert!(other.as_mut().poll_writable(&mut cx).is_pending());
    let err = socket
        .try_send(&transmit(&[0xC0; 1200], target))
        .unwrap_err();
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::WouldBlock,
        "a send with no handoff must leave the admitted connection's datagram"
    );
    assert_eq!(cap.admissions_outstanding(), 1);
}

/// A handoff names its cap: a transmit on another node's socket on the same
/// thread (a simulation runs many nodes on one) uses none of that node's
/// admissions, even one with the same number.
#[test]
fn a_handoff_is_used_only_by_its_own_cap() {
    use crate::transport::egress_cap::AdmissionWaiter;
    use quinn::AsyncUdpSocket;
    use std::task::Context;
    let time = VirtualTime::new();
    let net = crate::transport::test_net::subnet();
    let target: SocketAddr = net.addr(3);
    let (x, _x_demux) = scripted(
        net.addr(1),
        SendMode::Send,
        Vec::new(),
        Some((1_000_000, &time)),
    );
    let (y, y_demux) = scripted(
        net.addr(2),
        SendMode::Send,
        Vec::new(),
        Some((1_000_000, &time)),
    );
    let y_cap = y_demux.egress_cap().unwrap();
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut x_poller = x.clone().create_io_poller();
    assert!(x_poller.as_mut().poll_writable(&mut cx).is_ready());
    // The first admission on each cap: the same number.
    let mut y_waiter = AdmissionWaiter::default();
    assert!(y_cap.poll_admit(1200, &mut y_waiter, &mut cx).is_ready());
    let y_id = y_waiter.admission().unwrap();
    y.try_send(&transmit(&[0xC0; 1200], target)).unwrap();
    assert!(
        y_cap.admission_outstanding(y_id),
        "Y's send must not use X's handoff as Y's admission"
    );
}

/// Connect `a` to `b` on `pair` and return both connections.
async fn connected(pair: &Pair) -> (QuicConnection, QuicConnection) {
    let permit = pair
        .b
        .allow_peer(pair.a_addr, pair.a_keys.public())
        .expect("allow-set has room");
    let (a, b) = (pair.a.clone(), pair.b.clone());
    let (b_addr, b_key) = (pair.b_addr, pair.b_key());
    let result = drive(&pair.time, Duration::from_secs(30), async move {
        let (client, server) = tokio::join!(a.connect(b_addr, &b_key), async {
            b.accept()
                .await
                .expect("an incoming attempt")
                .establish()
                .await
        });
        (
            client.expect("client handshake"),
            server.expect("server accepted"),
        )
    })
    .await;
    drop(permit);
    result
}

/// A path's final report must not regrow the per-peer entry of a peer whose
/// connection is gone, and the tick report must count what the connection's
/// streams read, once (#6301). Private metrics, so no other test is in them.
#[test]
fn a_path_report_counts_stream_reads_per_peer_on_ticks_and_cumulative_on_drop() {
    use crate::transport::metrics::TransportMetrics;
    use crate::transport::quic::path::inbound::ConnRanges;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let rig = pair("quic-wire-report", net.addr(1), net.addr(2), None).await;
        let (_client, server) = connected(&rig).await;
        let wire: &'static TransportMetrics = Box::leak(Box::new(TransportMetrics::new()));
        let node: &'static crate::transport::metrics::QuicDataCounters =
            Box::leak(Box::new(crate::transport::metrics::QuicDataCounters::new()));
        let ranges = Arc::new(ConnRanges::new(1000, 64));
        let mut report = super::recycle::PathReport::new(
            server.inner().clone(),
            node,
            0,
            None,
            super::recycle::Carrying {
                now: Arc::default(),
                at_end: Arc::default(),
            },
        )
        .with_wire(wire)
        .with_read(ranges.clone());
        ranges.note_read(1000);
        report.report(Some(1));
        assert_eq!(wire.cumulative_bytes_received(), 1000);
        assert_eq!(wire.peer_bytes(rig.a_addr), Some((0, 1000)));
        report.report(Some(2));
        assert_eq!(wire.cumulative_bytes_received(), 1000, "counted once");
        ranges.note_read(500);
        drop(report);
        assert_eq!(
            wire.cumulative_bytes_received(),
            1500,
            "the final report counts"
        );
        assert_eq!(
            wire.peer_bytes(rig.a_addr),
            Some((0, 1000)),
            "the final report leaves the per-peer table alone"
        );
        assert_eq!(wire.cumulative_bytes_sent(), 0, "sent is the socket's");
    })
}

/// Regression for #6304: a timed `PathReport::report(Some(now))` tick firing
/// after `quinn::Connection::close()` must update only cumulative bytes and
/// must not recreate the peer's entry in `per_peer_stats` (tested against a
/// private `TransportMetrics` so no global closed fence masks the check).
#[test]
fn a_path_report_tick_on_closed_connection_skips_per_peer_table() {
    use crate::transport::metrics::{QuicCloseCode, TransportMetrics};
    use crate::transport::quic::path::inbound::ConnRanges;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let rig = pair("quic-closed-path-report", net.addr(1), net.addr(2), None).await;
        let (_client, server) = connected(&rig).await;
        let wire: &'static TransportMetrics = Box::leak(Box::new(TransportMetrics::new()));
        let node: &'static crate::transport::metrics::QuicDataCounters =
            Box::leak(Box::new(crate::transport::metrics::QuicDataCounters::new()));
        let ranges = Arc::new(ConnRanges::new(2000, 64));
        let mut report = super::recycle::PathReport::new(
            server.inner().clone(),
            node,
            0,
            None,
            super::recycle::Carrying {
                now: Arc::default(),
                at_end: Arc::default(),
            },
        )
        .with_wire(wire)
        .with_read(ranges.clone());

        ranges.note_read(1000);
        report.report(Some(1));
        assert_eq!(wire.peer_bytes(rig.a_addr), Some((0, 1000)));

        // Close the connection and remove the peer entry, then simulate a
        // racing timed tick with newly read bytes.
        server.close(QuicCloseCode::NodeDroppedPeer);
        wire.remove_peer(rig.a_addr);
        ranges.note_read(500);
        report.report(Some(2));
        assert_eq!(
            wire.cumulative_bytes_received(),
            1500,
            "cumulative counter still counts post-close delta"
        );
        assert_eq!(
            wire.peer_bytes(rig.a_addr),
            None,
            "timed PathReport tick on a closed connection must not recreate per-peer entry"
        );
    })
}

/// Regression test for #6304: tearing down a QUIC connection must remove its
/// per-peer entry from `TRANSPORT_METRICS` on both server and client sides,
/// prevent late post-teardown sends/reports (simulated explicitly here since
/// `test_net`'s in-memory socket does not meter `record_packet_sent`) from
/// recreating it, and let a reconnected QUIC session start fresh.
#[test]
fn closed_quic_connection_leaves_no_per_peer_entry_and_reconnect_starts_fresh() {
    use crate::transport::TRANSPORT_METRICS;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let rig = pair("quic-teardown-stats", net.addr(1), net.addr(2), None).await;
        let (client, server) = connected(&rig).await;
        let a_addr = rig.a_addr;
        let b_addr = rig.b_addr;

        TRANSPORT_METRICS.record_packet_sent(a_addr, 500);
        TRANSPORT_METRICS.record_quic_received(Some(a_addr), 700);
        TRANSPORT_METRICS.record_packet_sent(b_addr, 300);
        TRANSPORT_METRICS.record_quic_received(Some(b_addr), 400);
        assert_eq!(TRANSPORT_METRICS.peer_bytes(a_addr), Some((500, 700)));
        assert_eq!(TRANSPORT_METRICS.peer_bytes(b_addr), Some((300, 400)));

        // Close and drop both ends, then step the virtual clock and yield so
        // quinn's driver tasks flush async CONNECTION_CLOSE transmits.
        drop(server);
        drop(client);
        for _ in 0..10 {
            rig.time.advance(Duration::from_millis(50));
            tokio::task::yield_now().await;
        }
        assert_eq!(
            TRANSPORT_METRICS.peer_bytes(a_addr),
            None,
            "dropping server QUIC connection must remove its per-peer stats entry"
        );
        assert_eq!(
            TRANSPORT_METRICS.peer_bytes(b_addr),
            None,
            "dropping client QUIC connection must remove its per-peer stats entry"
        );

        // Simulate late async CONNECTION_CLOSE / in-flight updates after drop.
        TRANSPORT_METRICS.record_packet_sent(a_addr, 48);
        TRANSPORT_METRICS.record_quic_received(Some(a_addr), 120);
        TRANSPORT_METRICS.record_packet_sent(b_addr, 48);
        assert_eq!(
            TRANSPORT_METRICS.peer_bytes(a_addr),
            None,
            "late post-teardown QUIC updates must not recreate the removed server-side entry"
        );
        assert_eq!(
            TRANSPORT_METRICS.peer_bytes(b_addr),
            None,
            "late post-teardown QUIC updates must not recreate the removed client-side entry"
        );

        // Reconnect to the same peer starts fresh on both sides.
        let (_client2, _server2) = connected(&rig).await;
        assert_eq!(TRANSPORT_METRICS.peer_bytes(a_addr), None);
        assert_eq!(TRANSPORT_METRICS.peer_bytes(b_addr), None);
        TRANSPORT_METRICS.record_packet_sent(a_addr, 64);
        TRANSPORT_METRICS.record_packet_sent(b_addr, 96);
        assert_eq!(
            TRANSPORT_METRICS.peer_bytes(a_addr),
            Some((64, 0)),
            "reconnected QUIC peer must start fresh"
        );
        assert_eq!(
            TRANSPORT_METRICS.peer_bytes(b_addr),
            Some((96, 0)),
            "reconnected QUIC client peer must start fresh"
        );
    })
}

/// DATA_BLOCKED and STREAM_DATA_BLOCKED frames this side sent.
fn blocked_frames(connection: &QuicConnection) -> u64 {
    let tx = connection.inner().stats().frame_tx;
    tx.data_blocked + tx.stream_data_blocked
}

/// The credit rule (`recycle::CreditWatch`) depends on quinn sending a
/// DATA_BLOCKED or STREAM_DATA_BLOCKED frame when a write is blocked by the
/// peer's flow-control limit, and none when it is held by this side's own
/// send window. Pinned on a real connection, so a quinn version that changes
/// either fails here instead of silently disabling the rule.
#[test]
fn quinn_reports_a_write_blocked_by_the_peers_credit_and_only_that() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        // Held by the peer's credit: the receiver reads nothing, and this
        // side's send window is far above the peer's credit.
        let net = crate::transport::test_net::subnet();
        let credit = pair("quic-blocked-credit", net.addr(1), net.addr(2), None).await;
        let (client, server) = connected(&credit).await;
        client.inner().set_send_window(8 * MIB as u64);
        let (raw, time) = (client.inner().clone(), credit.time.clone());
        let blocked = drive(&credit.time, Duration::from_secs(30), async move {
            let mut send = raw.open_uni().await.expect("open");
            let writer = tokio::spawn(async move {
                // Twice the peer's whole credit (`TEST_WINDOW`).
                send.write_all(&payload(2 * TEST_WINDOW as usize))
                    .await
                    .ok();
                send
            });
            let _recv = server.inner().accept_uni().await.expect("accept");
            time.sleep(Duration::from_secs(5)).await;
            writer.abort();
            blocked_frames(&client)
        })
        .await;
        assert!(blocked > 0, "a write held by the peer's credit is reported");

        // Held by this side's send window only: the receiver reads at once
        // and its window is far above this side's send window.
        let net = crate::transport::test_net::subnet();
        let own = pair("quic-blocked-own", net.addr(1), net.addr(2), None).await;
        let (client, server) = connected(&own).await;
        server
            .inner()
            .set_receive_window(quinn::VarInt::from_u32(8 * MIB as u32));
        client.inner().set_send_window(8 * 1024);
        let raw = client.inner().clone();
        let (written, read) = drive(&own.time, Duration::from_secs(120), async move {
            let mut send = raw.open_uni().await.expect("open");
            tokio::join!(
                async {
                    send.write_all(&payload(MIB)).await.expect("write");
                    send.finish().expect("finish");
                    blocked_frames(&client)
                },
                async {
                    let mut recv = server.inner().accept_uni().await.expect("accept");
                    recv.read_to_end(2 * MIB).await.expect("read").len()
                }
            )
        })
        .await;
        assert_eq!(read, MIB, "premise: the whole stream arrived");
        assert_eq!(
            written, 0,
            "a write held by this side's send window is not reported"
        );
    })
}

/// A sample of `connection` as the acknowledgement watch takes it, with
/// `writers` as the path's sends still writing.
fn ack_sample(
    connection: &QuicConnection,
    writers: &super::recycle::Writers,
) -> super::recycle::AckSample {
    super::recycle::AckSample::of(connection.inner(), &connection.cap_holds(), writers)
        .expect("a CappedCubic controller")
}

/// Feed an acknowledgement watch a sample of `connection` every
/// `ACK_WATCH_TICK` on `time` for `ticks` ticks; why and after how many
/// ticks it said close, if it did.
async fn watch_for(
    connection: &QuicConnection,
    writers: &super::recycle::Writers,
    time: &VirtualTime,
    ticks: u32,
) -> Option<(u32, super::recycle::Stall)> {
    use super::recycle::{ACK_WATCH_TICK, ACK_WATCH_WINDOW, AckWatch};
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, ack_sample(connection, writers), false);
    for tick in 1..=ticks {
        time.sleep(ACK_WATCH_TICK).await;
        if watch.observe(time.now_nanos(), ack_sample(connection, writers)) {
            return Some((tick, watch.stall().expect("a reason")));
        }
    }
    None
}

/// The credit rule (`recycle::CreditWatch`) on real connections. A peer that
/// acknowledges everything but returns no credit is closed as credit-starved
/// within a window of the block. One that returns credit far below the floor
/// rate (it reads 4 KiB every 200 ms, 20 KiB/s) is closed too, though later:
/// quinn returns a slow reader's credit in large steps, about one every 13 s
/// here, and a window holding a step is at the floor rate, so the close comes
/// in the first window between two steps. A sender held back by its congestion window (100 ms round trips
/// and 20% loss) while also blocked by the peer's credit, because it buffered
/// more than the credit, is not, although its acknowledged rate is under the
/// floor rate too: quinn reports its batches as not application-limited.
#[test]
fn the_credit_rule_on_real_connections() {
    bounded(|| async move {
        use super::recycle::{FLOOR_RATE_BYTES_PER_SEC, Stall, Writers};
        let _seed = GlobalRng::seed_guard(SEED);
        // A credit-starved sender on its own pair, watched from before its
        // first write (as a path's watch runs from the path's start: quinn
        // sends one blocked frame per limit, which the watch must see).
        // `read_every` is how often the peer reads 4 KiB, if it reads.
        let starved = |name: &'static str, read_every: Option<Duration>| async move {
            let net = crate::transport::test_net::subnet();
            let pair = pair(name, net.addr(1), net.addr(2), None).await;
            let (client, server) = connected(&pair).await;
            client.inner().set_send_window(8 * MIB as u64);
            let (raw, time) = (client.inner().clone(), pair.time.clone());
            let writers = Arc::new(Writers::default());
            let writing = writers.start();
            let result = drive(&pair.time, Duration::from_secs(300), async move {
                let writer = tokio::spawn(async move {
                    let mut send = raw.open_uni().await.expect("open");
                    send.write_all(&payload(4 * TEST_WINDOW as usize))
                        .await
                        .ok();
                    send
                });
                let reader = tokio::spawn({
                    let time = time.clone();
                    async move {
                        let mut recv = server.inner().accept_uni().await.expect("accept");
                        let Some(every) = read_every else {
                            return std::future::pending::<()>().await;
                        };
                        loop {
                            recv.read_chunk(4096, false).await.ok();
                            time.sleep(every).await;
                        }
                    }
                });
                let result = watch_for(&client, &writers, &time, 30).await;
                assert!(blocked_frames(&client) > 0, "premise: blocked by credit");
                reader.abort();
                writer.abort();
                result
            })
            .await;
            drop(writing);
            result
        };
        let none = starved("quic-credit-none", None).await;
        assert!(
            matches!(none, Some((tick, Stall::CreditStarved)) if tick <= 6),
            "a peer returning no credit is credit-starved within a window: {none:?}"
        );
        let slow = starved("quic-credit-slow", Some(Duration::from_millis(200))).await;
        assert!(
            matches!(slow, Some((tick, Stall::CreditStarved)) if tick <= 20),
            "a peer returning credit at 20 KiB/s is credit-starved: {slow:?}"
        );

        let network = "quic-cwnd-held";
        let net = crate::transport::test_net::subnet();
        let cwnd = pair(network, net.addr(1), net.addr(2), None).await;
        let (client, server) = connected(&cwnd).await;
        client.inner().set_send_window(8 * MIB as u64);
        let count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        crate::transport::in_memory_socket::set_packet_delivery_callback(
            network,
            Some(Arc::new(move |_, _, _, _| {
                let n = count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if n % 7 == 6 {
                    crate::transport::in_memory_socket::PacketDeliveryDecision::Drop
                } else {
                    crate::transport::in_memory_socket::PacketDeliveryDecision::DelayedDelivery(
                        Duration::from_millis(200),
                    )
                }
            })),
        );
        let (raw, time) = (client.inner().clone(), cwnd.time.clone());
        let writers = Arc::new(Writers::default());
        let writing = writers.start();
        let (held, blocked, acked, congestion_limited) =
            drive(&cwnd.time, Duration::from_secs(300), async move {
                let mut send = raw.open_uni().await.expect("open");
                let writer = tokio::spawn(async move {
                    // More than the peer's credit, so quinn buffers up to it
                    // and blocks on it while the congestion window drains it.
                    send.write_all(&payload(4 * TEST_WINDOW as usize))
                        .await
                        .ok();
                    send
                });
                let reader = tokio::spawn(async move {
                    let mut recv = server.inner().accept_uni().await.expect("accept");
                    while let Ok(Some(_)) = recv.read_chunk(64 * 1024, false).await {}
                });
                let before = ack_sample(&client, &writers);
                let held = watch_for(&client, &writers, &time, 15).await;
                let after = ack_sample(&client, &writers);
                reader.abort();
                writer.abort();
                (
                    held,
                    blocked_frames(&client),
                    after.acked_bytes() - before.acked_bytes(),
                    after.congestion_limited_batches() - before.congestion_limited_batches(),
                )
            })
            .await;
        drop(writing);
        crate::transport::in_memory_socket::set_packet_delivery_callback(network, None);
        assert!(blocked > 0, "premise: blocked by the peer's credit too");
        assert!(
            congestion_limited > 0,
            "premise: held by the congestion window"
        );
        assert!(
            acked < FLOOR_RATE_BYTES_PER_SEC * 30,
            "premise: under the floor rate, {acked} B in 30 s"
        );
        assert_eq!(
            held, None,
            "a congestion-limited sender is not credit-starved"
        );
    })
}

/// The credit rule's congestion test (`recycle::CreditWatch`) rests on
/// quinn's application-limited flag on each batch of acknowledgements: a
/// sender whose data its congestion window holds back reports batches that
/// are not application-limited, and one blocked by the peer's credit reports
/// application-limited batches between the peer's credit steps. A step larger
/// than the congestion window holds data back for a moment, so some batches
/// of a credit-blocked sender are not (2 of 5 when measured); those intervals
/// are not counted, and the rest are. Pinned on real connections as a
/// fraction of the batches, so a quinn version that changes the flag fails
/// here.
#[test]
fn quinn_reports_application_limited_batches_as_the_credit_rule_needs() {
    bounded(|| async move {
        use super::recycle::Writers;
        let _seed = GlobalRng::seed_guard(SEED);
        let writers = Arc::new(Writers::default());
        let net = crate::transport::test_net::subnet();
        let credit = pair("quic-app-limited-credit", net.addr(1), net.addr(2), None).await;
        let (client, server) = connected(&credit).await;
        client.inner().set_send_window(8 * MIB as u64);
        let (raw, time) = (client.inner().clone(), credit.time.clone());
        let (before, after) = drive(&credit.time, Duration::from_secs(120), async move {
            let writer = tokio::spawn(async move {
                let mut send = raw.open_uni().await.expect("open");
                send.write_all(&payload(2 * TEST_WINDOW as usize))
                    .await
                    .ok();
                send
            });
            let mut recv = server.inner().accept_uni().await.expect("accept");
            time.sleep(Duration::from_secs(5)).await;
            assert!(blocked_frames(&client) > 0, "premise: blocked by credit");
            let before = ack_sample(&client, &writers);
            for _ in 0..100 {
                recv.read_chunk(4096, false).await.ok();
                time.sleep(Duration::from_millis(200)).await;
            }
            let after = ack_sample(&client, &writers);
            writer.abort();
            (before, after)
        })
        .await;
        let batches = after.batches() - before.batches();
        let held = after.congestion_limited_batches() - before.congestion_limited_batches();
        assert!(batches > 0, "premise: acknowledgements came while blocked");
        assert!(
            2 * held <= batches,
            "credit-blocked: {held} of {batches} batches not application-limited"
        );

        let network = "quic-app-limited-cwnd";
        let net = crate::transport::test_net::subnet();
        let cwnd = pair(network, net.addr(1), net.addr(2), None).await;
        let (client, server) = connected(&cwnd).await;
        client.inner().set_send_window(8 * MIB as u64);
        crate::transport::in_memory_socket::set_packet_delivery_callback(
            network,
            Some(Arc::new(|_, _, _, _| {
                crate::transport::in_memory_socket::PacketDeliveryDecision::DelayedDelivery(
                    Duration::from_millis(50),
                )
            })),
        );
        let raw = client.inner().clone();
        let writers = Arc::new(Writers::default());
        let (before, after, blocked) = drive(&cwnd.time, Duration::from_secs(120), async move {
            let before = ack_sample(&client, &writers);
            let mut send = raw.open_uni().await.expect("open");
            tokio::join!(
                async {
                    send.write_all(&payload(MIB)).await.expect("write");
                    send.finish().expect("finish");
                },
                async {
                    let mut recv = server.inner().accept_uni().await.expect("accept");
                    recv.read_to_end(2 * MIB).await.expect("read");
                }
            );
            (
                before,
                ack_sample(&client, &writers),
                blocked_frames(&client),
            )
        })
        .await;
        crate::transport::in_memory_socket::set_packet_delivery_callback(network, None);
        let batches = after.batches() - before.batches();
        let held = after.congestion_limited_batches() - before.congestion_limited_batches();
        assert_eq!(blocked, 0, "premise: never blocked by credit");
        assert!(
            2 * held > batches,
            "cwnd-held: only {held} of {batches} batches not application-limited"
        );
    })
}

/// A bind reports `up` when it built the endpoint, and otherwise why not: an
/// aborting build is refused before the socket is touched, so its failure is
/// the abort, and any other failure is the bind.
#[test]
fn a_bind_reports_up_or_why_it_failed() {
    use crate::transport::metrics::QuicEndpointState;
    assert_eq!(super::bound_state(true, true), QuicEndpointState::Up);
    assert_eq!(super::bound_state(false, true), QuicEndpointState::Up);
    assert_eq!(super::bound_state(true, false), QuicEndpointState::OffBind);
    assert_eq!(
        super::bound_state(false, false),
        QuicEndpointState::OffAbort
    );
}

/// The bind records its outcome as the endpoint state, in code (not a
/// comment) inside `bind_or_warn_checked`, for every result: `up` on a node
/// with a healthy endpoint is the figure this state exists to measure. A
/// source pin, because a test on the process-global metrics would race other
/// tests' endpoints under `cargo test`.
#[test]
fn the_bind_records_its_endpoint_state() {
    let source = include_str!("../quic.rs");
    let signature = "    fn bind_or_warn_checked<";
    assert_eq!(
        source.matches(signature).count(),
        1,
        "one bind_or_warn_checked"
    );
    let start = source.find(signature).expect("found above");
    // The tests are a separate file (`quic/tests.rs`), so the one match is
    // the production function, not text in a test.
    let end = start
        + source[start..]
            .find("\n    }\n")
            .expect("the function ends");
    let flat: String = source[start..end]
        .lines()
        .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
        .collect::<String>()
        .split_whitespace()
        .collect();
    let record = flat
        .find("TRANSPORT_METRICS.set_quic_endpoint_state(bound_state(unwinds,result.is_ok()));")
        .expect("the bind records its state");
    let branch = flat
        .find("matchresult{")
        .expect("the bind matches its result");
    assert!(
        record < branch,
        "recorded before the result is used, for both arms"
    );
}

/// A real QUIC handshake under `server_tls_proven`: two clients with
/// different keys connect through ONE server configuration, each is
/// accepted, the key read from each connection (`proven_client_key`) is that
/// client's own, and the ALPN agreed is the native one. A verifier that kept
/// the first client's key would refuse the second.
#[test]
fn a_proven_server_config_accepts_each_client_by_its_own_key() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-identity-proven", net.addr(1), net.addr(2), None).await;
        // The attempt reaches `accept` only from an allowed address; the key
        // it is allowed with is not used by this server configuration.
        let _permit = pair.b.allow_peer(pair.a_addr, &pair.a_key()).unwrap();
        let shared = Arc::new(pair.b.identity.server_tls_proven().unwrap());
        let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let second_keys = TransportKeypair::new();
        let second = Arc::new(QuicIdentity::new(&second_keys).unwrap());
        let clients = [
            (&pair.a.identity, pair.a_keys.public()),
            (&second, second_keys.public()),
        ];
        for (identity, expected) in clients {
            let tls = identity
                .client_tls_for(&server_peer, config::Alpn::Native)
                .unwrap();
            let (client, server) = attempt(
                &pair.time,
                &pair.a,
                &pair.b,
                pair.b_addr,
                (pair.a.client_config(Arc::new(tls)), server_peer.clone()),
                ServerTls::Shared(shared.clone()),
            )
            .await;
            let client = client.expect("the client connects");
            let server = server.expect("the server accepts");
            let proven = super::identity::proven_client_key(server.inner())
                .expect("the connection carries the proven key");
            assert_eq!(proven.transport_key(), expected);
            let protocol = server
                .inner()
                .handshake_data()
                .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
                .and_then(|data| data.protocol);
            assert_eq!(protocol.as_deref(), Some(config::NATIVE_ALPN));
            client.inner().close(0u32.into(), b"");
            server.inner().close(0u32.into(), b"");
        }
    })
}

/// Turn gateway admission on for `endpoint` with room for 64 paths' worth of
/// joiners, as the hub does with the node's path permits.
fn enable_admission(endpoint: &QuicEndpoint, time: VirtualTime) -> bool {
    endpoint.attach_joiner_cap(super::upgrade::policy::QuicPathPermits::new(64));
    endpoint.enable_gateway_admission(time, crate::transport::ramp::RestartRamp::already_over())
}

/// What a client's native dial to `server` gave, and what `server`'s
/// accept loop made of the attempts it read, for the admission tests.
async fn native_dial_to_gateway(
    time: &VirtualTime,
    client: &QuicEndpoint,
    server: &QuicEndpoint,
    server_addr: SocketAddr,
    server_key: &TransportPublicKey,
    limit: Duration,
) -> (
    Result<QuicConnection, QuicConnectError>,
    Option<Result<QuicConnection, super::JoinerError>>,
) {
    let server_peer = PeerKey::of(server_key).unwrap();
    let tls = client
        .identity
        .client_tls_for(&server_peer, config::Alpn::Native)
        .unwrap();
    let client_config = client.client_config(Arc::new(tls));
    let (client, server) = (client.clone(), server.clone());
    drive(time, limit, async move {
        let accept = async {
            match server.accept_attempt().await {
                Some(super::EndpointAttempt::Joiner(joiner)) => Some(
                    joiner
                        .establish()
                        .await
                        .map(|(connection, _charge)| connection),
                ),
                Some(super::EndpointAttempt::Allowed(_)) => {
                    panic!("the client was never allowed")
                }
                None => None,
            }
        };
        let dial = client.connect_with(server_addr, client_config, server_peer);
        tokio::join!(dial, accept)
    })
    .await
}

/// With gateway admission on, a client the gateway was never told about
/// joins natively: its first Initial is answered with a Retry, the second is
/// admitted, and the handshake proves the client's own transport key, which
/// becomes the connection's peer key. The client's address is on the
/// allow-set for the connection's life.
#[test]
fn a_gateway_with_admission_accepts_a_native_join_from_an_unknown_source() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-join", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        assert!(
            !enable_admission(&pair.b, pair.time.clone()),
            "once per endpoint"
        );
        let (dialled, joined) = native_dial_to_gateway(
            &pair.time,
            &pair.a,
            &pair.b,
            pair.b_addr,
            pair.b_keys.public(),
            Duration::from_secs(30),
        )
        .await;
        let client = dialled.expect("the client connects");
        let server = joined
            .expect("an admitted joiner")
            .expect("the handshake proves a key");
        assert_eq!(server.peer_key().transport_key(), pair.a_keys.public());
        // The gateway's first answer was a Retry (long header, type 3), and it
        // sent exactly one: the token-bearing second Initial was admitted.
        let from_gateway: Vec<Vec<u8>> = pair
            .sent()
            .into_iter()
            .filter(|sent| sent.from == pair.b_addr && sent.to == pair.a_addr)
            .map(|sent| sent.bytes)
            .collect();
        let is_retry = |bytes: &[u8]| bytes[0] & 0x80 != 0 && (bytes[0] & 0x30) >> 4 == 3;
        assert!(is_retry(&from_gateway[0]), "the first answer is a Retry");
        assert_eq!(from_gateway.iter().filter(|b| is_retry(b)).count(), 1);
        let protocol = server
            .inner()
            .handshake_data()
            .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
            .and_then(|data| data.protocol);
        assert_eq!(
            protocol.as_deref(),
            Some(config::NATIVE_ALPN),
            "native only"
        );
        assert!(
            pair.b_socket.is_quic_source_allowed(pair.a_addr),
            "the joiner's address is on the allow-set while it is connected"
        );
        assert_eq!(
            pair.b.admission.get().expect("enabled").decisions.tracked(),
            1,
            "a join whose handshake started keeps its admission"
        );
        drop(server);
        drop(client);
    })
}

/// Without admission, the same dial reaches nothing: the attempt from a
/// source nobody named is never handed to the accept loop as a joiner, and
/// the demux drops it.
#[test]
fn without_admission_a_native_dial_from_an_unknown_source_gets_nothing() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-off", net.addr(1), net.addr(2), None).await;
        let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let tls = pair
            .a
            .identity
            .client_tls_for(&server_peer, config::Alpn::Native)
            .unwrap();
        let client_config = pair.a.client_config(Arc::new(tls));
        let (a, b_addr, time) = (pair.a.clone(), pair.b_addr, pair.time.clone());
        let dialled = drive(&pair.time, Duration::from_secs(60), async move {
            time.timeout(Duration::from_secs(10), async move {
                a.connect_with(b_addr, client_config, server_peer).await
            })
            .await
        })
        .await;
        assert!(
            !matches!(dialled, Some(Ok(_))),
            "nothing answers within 10 s"
        );
        assert!(
            pair.b_socket
                .quic_outcome_count(crate::transport::metrics::QuicIngressOutcome::NotAllowed)
                > 0,
            "the Initials were dropped as not allowed"
        );
        assert_eq!(
            pair.b_socket
                .quic_outcome_count(crate::transport::metrics::QuicIngressOutcome::Forwarded),
            0,
            "and none reached the endpoint"
        );
    })
}

/// A second validated attempt from the same address within a second is
/// ignored. Driven through the accept path directly: two clients on one
/// address are not possible on the simulated network, so this checks the
/// decision the accept loop applies, on the endpoint's own admission.
#[test]
fn a_gateways_admission_decides_on_the_endpoints_clock() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-clock", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        use super::admission::tests::{DecideKept, Verdict};
        let admission = &pair.b.admission.get().expect("enabled").decisions;
        let from = pair.a_addr;
        assert_eq!(admission.decide_kept(from, true), Verdict::Admit);
        assert_eq!(admission.decide_kept(from, true), Verdict::ThrottledAddress);
        pair.time.advance(Duration::from_secs(1));
        assert_eq!(
            admission.decide_kept(from, true),
            Verdict::Admit,
            "a second on the endpoint's virtual clock"
        );
    })
}

/// The endpoint spends the restart ramp it is given, not one of its own, and
/// a ramp refusal is `ThrottledRamp`.
#[test]
fn the_endpoint_spends_the_restart_ramp_it_was_given() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-ramp", net.addr(1), net.addr(2), None).await;
        let ramp_time = pair.time.clone();
        let start = ramp_time.now_nanos();
        let ramp = crate::transport::ramp::RestartRamp::with_clock(move || {
            ramp_time.now_nanos().saturating_sub(start)
        });
        pair.b
            .attach_joiner_cap(super::upgrade::policy::QuicPathPermits::new(64));
        assert!(
            pair.b
                .enable_gateway_admission(pair.time.clone(), ramp.clone())
        );
        use super::admission::tests::{DecideKept, Verdict};
        let admission = &pair.b.admission.get().expect("enabled").decisions;
        let net_addr = |port: u16| SocketAddr::from(([192, 0, 2, 7], port));
        for port in 1..=5 {
            assert_eq!(admission.decide_kept(net_addr(port), true), Verdict::Admit);
        }
        assert_eq!(
            admission.decide_kept(net_addr(6), true),
            Verdict::ThrottledRamp,
            "the window's five slots are spent"
        );
        assert!(ramp.try_admit().is_err(), "they were spent on this ramp");
        pair.time.advance(Duration::from_secs(1));
        assert_eq!(admission.decide_kept(net_addr(7), true), Verdict::Admit);
    })
}

/// A joiner refused because the node's connection cap is full gives its ramp
/// slot back: the load it was counted for never happened.
#[test]
fn a_joiner_refused_for_a_full_cap_gives_its_ramp_slot_back() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-cap-ramp", net.addr(1), net.addr(2), None).await;
        // A clock that never moves, so the ramp's window cannot reset, and no
        // joiner cap attached, so every admitted joiner is refused for it.
        let ramp = crate::transport::ramp::RestartRamp::with_clock(|| 0);
        assert!(
            pair.b
                .enable_gateway_admission(pair.time.clone(), ramp.clone())
        );
        let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let tls = pair
            .a
            .identity
            .client_tls_for(&server_peer, config::Alpn::Native)
            .unwrap();
        let client_config = pair.a.client_config(Arc::new(tls));
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        drive(&pair.time, Duration::from_secs(60), async move {
            let dial = time.timeout(Duration::from_secs(10), async move {
                a.connect_with(b_addr, client_config, server_peer).await
            });
            let accept = time.timeout(
                Duration::from_secs(10),
                async move { b.accept_attempt().await },
            );
            tokio::join!(dial, accept)
        })
        .await;
        use crate::transport::metrics::{GATEWAY_ADMISSION_ON_THIS_THREAD, GatewayAdmission};
        let outcomes = GATEWAY_ADMISSION_ON_THIS_THREAD.with(|count| count.get());
        // The client redials while it waits, so there may be several
        // attempts; each took a slot, was refused for the cap, and gave the
        // slot back.
        let admitted = outcomes[GatewayAdmission::Admitted as usize];
        assert!(admitted >= 1, "a slot was taken: an attempt was admitted");
        assert_eq!(outcomes[GatewayAdmission::JoinerCapFull as usize], admitted);
        assert_eq!(
            outcomes[GatewayAdmission::Refunded as usize],
            admitted,
            "and each gave it back when the cap refused it"
        );
        assert!(
            pair.b.admission.get().expect("enabled").decisions.tracked() == 0,
            "no admission was kept"
        );
        for _ in 0..5 {
            ramp.try_admit().expect("every slot is free again");
        }
        assert!(ramp.try_admit().is_err());
    })
}

/// A gateway's first endpoint and the one the node rebuilds after it dies
/// spend the same native restart ramp: not a new one, which would restart it.
#[test]
fn a_rebuilt_endpoint_keeps_the_native_restart_ramp() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        use crate::transport::quic::breaker::BreakerOutcome;
        use crate::transport::quic::upgrade::policy::QuicPolicyConfig;
        let network = "quic-rebuild-ramp";
        let time = VirtualTime::new();
        let _clock = Registration::time_source(network, time.clone());
        let trace = crate::transport::in_memory_socket::quic_upgrade_trace(network);
        let net = crate::transport::test_net::subnet();
        let local = net.addr_port(1, 5020);
        let _registered = Registration::address(local, network);
        trace.rebuild_endpoint(local);
        crate::transport::in_memory_socket::force_gateway_native_admission(network, local);
        let monitor = BackgroundTaskMonitor::new();
        let mut config: crate::config::NetworkApiConfig =
            toml::from_str("").expect("default config");
        config.transport_quic = Some("prefer".to_string());
        let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
            crate::transport::TransportKeypair::new(),
            local.ip(),
            5020,
            true,
            UdpTransportConfig {
                quic: Some(settings()),
                quic_policy: Some(QuicPolicyConfig::new(&config, BreakerOutcome::NotConsulted)),
                task_registrar: Some(monitor.late_registrar()),
                ..UdpTransportConfig::default()
            },
        )
        .await
        .unwrap();
        let ramp_of = |endpoint: &QuicEndpoint| {
            endpoint
                .admission
                .get()
                .expect("a gateway admits native joins")
                .decisions
                .ramp()
                .clone()
        };
        let first = outbound.current_quic_endpoint().expect("an endpoint");
        let mut availability = outbound.quic_availability();
        first.fail_driver();
        tokio::time::timeout(Duration::from_secs(30), availability.not_up())
            .await
            .expect("the death is reported");
        advance_until_up(&time, availability.clone()).await;
        let rebuilt = outbound.current_quic_endpoint().expect("an endpoint");
        assert!(!rebuilt.same_endpoint(&first), "a new endpoint");
        assert!(
            Arc::ptr_eq(&ramp_of(&first), &ramp_of(&rebuilt)),
            "the rebuilt endpoint keeps the ramp"
        );
        listener.abort();
        crate::transport::in_memory_socket::clear_quic_endpoint_clocks(network);
    })
}

/// The gateway's whole join as the test-only `driver::join_gateway` runs it:
/// handshake and Hello exchange within the window, then a close at the hook
/// counted as `joined` (production hands the connection to the node instead). A client that never
/// sends its Hello ends as `hello_failed` once the window is over.
#[test]
fn an_admitted_join_exchanges_hellos_and_is_closed_at_the_hook() {
    use super::upgrade::driver::join_gateway;
    use crate::transport::metrics::GatewayAdmission;
    for client_sends_hello in [true, false] {
        bounded(move || async move {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair("quic-admission-hello", net.addr(1), net.addr(2), None).await;
            assert!(enable_admission(&pair.b, pair.time.clone()));
            let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
            let tls = pair
                .a
                .identity
                .client_tls_for(&server_peer, config::Alpn::Native)
                .unwrap();
            let client_config = pair.a.client_config(Arc::new(tls));
            let (a, b, b_addr, time) = (
                pair.a.clone(),
                pair.b.clone(),
                pair.b_addr,
                pair.time.clone(),
            );
            let (client, joined) = drive(&pair.time, Duration::from_secs(60), async move {
                let client = async {
                    let connection = a
                        .connect_with(b_addr, client_config, server_peer)
                        .await
                        .expect("the client connects");
                    if client_sends_hello {
                        let own = super::native::setup::own_hello(
                            b_addr,
                            0,
                            crate::transport::connection_handler::native_version::OWN,
                        );
                        let hello = super::native::exchange::exchange(
                            &connection,
                            &own,
                            true,
                            &time,
                            Duration::from_secs(8),
                        )
                        .await;
                        assert!(hello.is_ok(), "{hello:?}");
                    }
                    connection
                };
                let server = async {
                    match b.accept_attempt().await {
                        Some(super::EndpointAttempt::Joiner(joiner)) => {
                            join_gateway(joiner, &time).await
                        }
                        Some(super::EndpointAttempt::Allowed(_)) | None => {
                            panic!("an admitted joiner")
                        }
                    }
                };
                tokio::join!(client, server)
            })
            .await;
            if client_sends_hello {
                assert_eq!(joined, GatewayAdmission::Joined);
                let closed = drive(&pair.time, Duration::from_secs(10), async move {
                    client.inner().closed().await
                })
                .await;
                assert!(
                    matches!(&closed, quinn::ConnectionError::ApplicationClosed(close)
                        if close.error_code == QuicCloseCode::NodeDroppedPeer.code().into()),
                    "{closed:?}"
                );
            } else {
                assert_eq!(joined, GatewayAdmission::HelloFailed);
            }
        })
    }
}

/// The gateway keeps the connection open until its Hello is acknowledged: a
/// close stops retransmission, so with the gateway's first transmissions lost
/// (everything it sends is dropped for a while after the handshake) a join
/// that closed as soon as the exchange returned would leave the client with
/// no Hello while counting `joined`. Here the client gets its Hello, by
/// retransmission, and the join still counts as `joined`.
#[test]
fn a_gateway_hello_lost_at_first_is_retransmitted_before_the_join_closes() {
    use super::upgrade::driver::join_gateway;
    use crate::transport::metrics::GatewayAdmission;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-hello-lost", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let tls = pair
            .a
            .identity
            .client_tls_for(&server_peer, config::Alpn::Native)
            .unwrap();
        let client_config = pair.a.client_config(Arc::new(tls));
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        let muted = pair.b_muted.clone();
        let (hello, joined) = drive(&pair.time, Duration::from_secs(60), async move {
            let client = async {
                let connection = a
                    .connect_with(b_addr, client_config, server_peer)
                    .await
                    .expect("the client connects");
                // The gateway's Hello is sent after the handshake finishes,
                // which needs this side's last flight: mute from here.
                muted.store(true, std::sync::atomic::Ordering::SeqCst);
                let heal = async {
                    time.sleep(Duration::from_millis(500)).await;
                    muted.store(false, std::sync::atomic::Ordering::SeqCst);
                };
                let own = super::native::setup::own_hello(
                    b_addr,
                    0,
                    crate::transport::connection_handler::native_version::OWN,
                );
                let (hello, ()) = tokio::join!(
                    super::native::exchange::exchange(
                        &connection,
                        &own,
                        true,
                        &time,
                        Duration::from_secs(8),
                    ),
                    heal
                );
                hello
            };
            let server = async {
                match b.accept_attempt().await {
                    Some(super::EndpointAttempt::Joiner(joiner)) => {
                        join_gateway(joiner, &time).await
                    }
                    Some(super::EndpointAttempt::Allowed(_)) | None => {
                        panic!("an admitted joiner")
                    }
                }
            };
            tokio::join!(client, server)
        })
        .await;
        assert!(hello.is_ok(), "the client's exchange: {hello:?}");
        assert_eq!(joined, GatewayAdmission::Joined);
    })
}

/// An admission whose attempt cannot be accepted is given back: with the
/// gateway's allow-set full, the client's validated attempt is admitted and
/// then dropped, and the record is empty again (the address and the node's
/// rate are as before), so the client gets nothing and costs nothing.
#[test]
fn an_admission_refused_by_a_full_allow_set_is_given_back() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-allow-full", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let max = crate::transport::demux::QUIC_ALLOWED_SOURCES_MAX;
        // Allow-set entries only: never bound, sent to, or read from a log.
        let filler = |i: usize| SocketAddr::from(([10, 252, (i >> 8) as u8, i as u8], 1)); // test_net: exempt (allow-set filler)
        let fillers: Vec<_> = (0..max)
            .map(|i| pair.b_socket.allow_quic_source(filler(i)).expect("room"))
            .collect();
        let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let tls = pair
            .a
            .identity
            .client_tls_for(&server_peer, config::Alpn::Native)
            .unwrap();
        let client_config = pair.a.client_config(Arc::new(tls));
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        let decided = drive(&pair.time, Duration::from_secs(60), async move {
            let dial = time.timeout(Duration::from_secs(10), async move {
                a.connect_with(b_addr, client_config, server_peer).await
            });
            // The accept loop: every attempt is a Retry or refused, so none
            // comes out before the dial gives up.
            let accept = time.timeout(Duration::from_secs(10), async move {
                b.accept_attempt().await.map(super::EndpointAttempt::ignore)
            });
            let (dialled, accepted) = tokio::join!(dial, accept);
            (matches!(dialled, Some(Ok(_))), accepted.is_some())
        })
        .await;
        assert_eq!(decided, (false, false), "nothing was accepted");
        assert_eq!(
            pair.b.admission.get().expect("enabled").decisions.tracked(),
            0,
            "the admission was given back"
        );
        drop(fillers);
    })
}

/// An admitted joiner dropped before its handshake starts (the accept
/// queue or the join queue full, or the node stopping, all drop it the same
/// way) gives its admission back; one whose handshake started keeps it.
#[test]
fn a_dropped_joiner_gives_its_admission_back() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-admission-dropped", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let server_peer = PeerKey::of(pair.b_keys.public()).unwrap();
        let tls = pair
            .a
            .identity
            .client_tls_for(&server_peer, config::Alpn::Native)
            .unwrap();
        let client_config = pair.a.client_config(Arc::new(tls));
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        let tracked = drive(&pair.time, Duration::from_secs(60), async move {
            let dial = time.timeout(Duration::from_secs(10), async move {
                a.connect_with(b_addr, client_config, server_peer).await
            });
            let accept = async {
                let tracked = || b.admission.get().expect("enabled").decisions.tracked();
                let Some(super::EndpointAttempt::Joiner(joiner)) = b.accept_attempt().await else {
                    panic!("an admitted joiner");
                };
                let held = tracked();
                joiner.ignore();
                (held, tracked())
            };
            tokio::join!(dial, accept).1
        })
        .await;
        assert_eq!(
            tracked,
            (1, 0),
            "recorded while held, given back when dropped"
        );
    })
}

/// A client config for a native dial from `client` to the gateway whose
/// transport key is `server_key`.
fn native_client_config(
    client: &QuicEndpoint,
    server_key: &TransportPublicKey,
) -> (quinn::ClientConfig, PeerKey) {
    let server_peer = PeerKey::of(server_key).unwrap();
    let tls = client
        .identity
        .client_tls_for(&server_peer, config::Alpn::Native)
        .unwrap();
    (client.client_config(Arc::new(tls)), server_peer)
}

/// Item 5 (joiners inside the connection cap): a native joiner takes a
/// handshake-phase charge from its admission and gives it back at the first
/// of the exits. Each exit is a row: the joiner is dropped before its
/// handshake (`ignored`), the handshake fails (`handshake_failed`), the
/// handshake cannot finish within the window (`window_elapsed`), the Hello
/// does not arrive in time (`hello_failed`), and the join completes and the
/// connection is closed (`closed`). A promoted joiner (`promoted`) is
/// re-charged at the full rate instead.
#[test]
fn a_joiner_is_charged_from_admission_and_released_at_each_exit() {
    use super::upgrade::driver::join_gateway;
    use super::upgrade::policy::QuicPathPermits;
    use crate::transport::metrics::GatewayAdmission;
    for exit in [
        "ignored",
        "handshake_failed",
        "window_elapsed",
        "hello_failed",
        "closed",
        "promoted",
    ] {
        bounded(move || async move {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair("quic-joiner-cap-exits", net.addr(1), net.addr(2), None).await;
            let cap = QuicPathPermits::new(3);
            assert!(pair.b.attach_joiner_cap(cap.clone()));
            assert!(pair.b.enable_gateway_admission(
                pair.time.clone(),
                crate::transport::ramp::RestartRamp::already_over()
            ));
            let wrong_key = TransportKeypair::new();
            let dialed_key = if exit == "handshake_failed" {
                wrong_key.public().clone()
            } else {
                pair.b_keys.public().clone()
            };
            let (client_config, server_peer) = native_client_config(&pair.a, &dialed_key);
            let (a, b, b_addr, time, muted, cap) = (
                pair.a.clone(),
                pair.b.clone(),
                pair.b_addr,
                pair.time.clone(),
                pair.b_muted.clone(),
                cap.clone(),
            );
            let time_for_client = pair.time.clone();
            let (held, outcome, after) = drive(&pair.time, Duration::from_secs(60), async move {
                let client_time = time.clone();
                let client = async move {
                    let connection = a.connect_with(b_addr, client_config, server_peer).await;
                    if let (Ok(connection), "hello_failed" | "closed" | "promoted") =
                        (&connection, exit)
                    {
                        if exit != "hello_failed" {
                            let own = super::native::setup::own_hello(
                                b_addr,
                                0,
                                crate::transport::connection_handler::native_version::OWN,
                            );
                            drop(
                                super::native::exchange::exchange(
                                    connection,
                                    &own,
                                    true,
                                    &client_time,
                                    Duration::from_secs(8),
                                )
                                .await,
                            );
                        }
                    }
                    connection
                };
                let server = async {
                    let Some(super::EndpointAttempt::Joiner(joiner)) = b.accept_attempt().await
                    else {
                        panic!("an admitted joiner");
                    };
                    let held = cap.joiners_in_use();
                    let outcome = match exit {
                        "ignored" => {
                            joiner.ignore();
                            None
                        }
                        "promoted" => {
                            let (connection, charge) =
                                joiner.establish().await.expect("established");
                            let path = charge.promote().ok().expect("room at the full rate");
                            let promoted = (cap.joiners_in_use(), cap.in_use());
                            drop(connection);
                            drop(path);
                            assert_eq!(promoted, (0, 1), "re-charged as a path");
                            None
                        }
                        "window_elapsed" => {
                            muted.store(true, std::sync::atomic::Ordering::SeqCst);
                            Some(join_gateway(joiner, &time).await)
                        }
                        _ => Some(join_gateway(joiner, &time).await),
                    };
                    (held, outcome, (cap.joiners_in_use(), cap.in_use()))
                };
                // The client of a join that ends early has nothing to wait for.
                let client = time_for_client.timeout(Duration::from_secs(20), client);
                let (_client, server) = tokio::join!(client, server);
                server
            })
            .await;
            assert_eq!(held, 1, "{exit}: charged from admission");
            assert_eq!(after, (0, 0), "{exit}: released");
            let want = match exit {
                "ignored" | "promoted" => None,
                "handshake_failed" | "window_elapsed" => Some(GatewayAdmission::HandshakeFailed),
                "hello_failed" => Some(GatewayAdmission::HelloFailed),
                _ => Some(GatewayAdmission::Joined),
            };
            assert_eq!(outcome, want, "{exit}");
        })
    }
}

/// The join window counts from the moment the hub queued the join, so time
/// spent waiting for a join slot comes out of it: a join that waited past the
/// window ends at once and gives its charge back, and one that waited part of
/// it ends within the window as measured from the queueing, not from the
/// start of its handshake.
#[test]
fn the_join_window_counts_from_queueing() {
    use super::upgrade::driver::join_gateway;
    use super::upgrade::policy::QuicPathPermits;
    use crate::transport::metrics::GatewayAdmission;
    // (seconds waited in the queue, wanted outcome, longest total from queueing)
    for (waited, want, longest) in [
        (9u64, GatewayAdmission::HandshakeFailed, 9u64),
        (5, GatewayAdmission::HelloFailed, 9),
    ] {
        bounded(move || async move {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair("quic-joiner-window", net.addr(1), net.addr(2), None).await;
            let cap = QuicPathPermits::new(3);
            assert!(pair.b.attach_joiner_cap(cap.clone()));
            assert!(pair.b.enable_gateway_admission(
                pair.time.clone(),
                crate::transport::ramp::RestartRamp::already_over()
            ));
            let (client_config, server_peer) = native_client_config(&pair.a, pair.b_keys.public());
            let (a, b, b_addr, time) = (
                pair.a.clone(),
                pair.b.clone(),
                pair.b_addr,
                pair.time.clone(),
            );
            let (held, outcome, total, after) =
                drive(&pair.time, Duration::from_secs(60), async move {
                    let client = time.timeout(Duration::from_secs(30), async move {
                        a.connect_with(b_addr, client_config, server_peer).await
                    });
                    let server = async {
                        let Some(super::EndpointAttempt::Joiner(mut joiner)) =
                            b.accept_attempt().await
                        else {
                            panic!("an admitted joiner");
                        };
                        let queued = time.now_nanos();
                        joiner.stamp(queued);
                        let held = cap.joiners_in_use();
                        time.advance(Duration::from_secs(waited));
                        let outcome = join_gateway(joiner, &time).await;
                        let total = Duration::from_nanos(time.now_nanos() - queued);
                        (held, outcome, total, cap.joiners_in_use())
                    };
                    tokio::join!(client, server).1
                })
                .await;
            assert_eq!(held, 1, "charged while queued");
            assert_eq!(outcome, want, "waited {waited} s");
            assert!(
                total <= Duration::from_secs(longest),
                "waited {waited} s: held for {total:?} in all"
            );
            assert_eq!(after, 0, "released");
        })
    }
}

/// With no room in the cap a newcomer is ignored (no handshake, nothing
/// recorded against the address or the rate), and once a joiner releases its
/// charge the next one is admitted. Three paths of cap hold one joiner (a quarter of the cap).
#[test]
fn a_joiner_with_no_room_in_the_cap_is_ignored_until_one_is_released() {
    use super::upgrade::policy::QuicPathPermits;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let mut pair = pair("quic-joiner-cap-full", net.addr(1), net.addr(2), None).await;
        let (c, c_keys) = pair.third(net.addr(3)).await;
        let _ = c_keys;
        let cap = QuicPathPermits::new(3);
        assert!(pair.b.attach_joiner_cap(cap.clone()));
        assert!(pair.b.enable_gateway_admission(
            pair.time.clone(),
            crate::transport::ramp::RestartRamp::already_over()
        ));
        let (a_config, server_peer) = native_client_config(&pair.a, pair.b_keys.public());
        let (c_config, _) = native_client_config(&c, pair.b_keys.public());
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        let (first_held, second_admitted, ignored_count, third_admitted) =
            drive(&pair.time, Duration::from_secs(120), async move {
                let first_peer = server_peer.clone();
                let second_peer = server_peer.clone();
                let first_dial = tokio::spawn(async move {
                    drop(a.connect_with(b_addr, a_config, first_peer).await);
                });
                let Some(super::EndpointAttempt::Joiner(first)) = b.accept_attempt().await else {
                    panic!("the first joiner");
                };
                let first_held = cap.joiners_in_use();
                let admitted_before = b.admission.get().expect("enabled").decisions.tracked();
                // The second joiner finds the cap full.
                let c2 = c.clone();
                let second_dial = tokio::spawn({
                    let c_config = c_config.clone();
                    async move {
                        drop(c2.connect_with(b_addr, c_config, second_peer).await);
                    }
                });
                let second = time
                    .timeout(Duration::from_secs(10), {
                        let b = b.clone();
                        async move { b.accept_attempt().await }
                    })
                    .await;
                let second_admitted = second.is_some();
                let ignored_count = (
                    cap.joiners_in_use(),
                    b.admission.get().expect("enabled").decisions.tracked() - admitted_before,
                );
                second_dial.abort();
                // Releasing the first admits a newcomer.
                first.ignore();
                let c3 = c.clone();
                let third_dial = tokio::spawn(async move {
                    drop(c3.connect_with(b_addr, c_config, server_peer).await);
                });
                let third = time
                    .timeout(Duration::from_secs(20), {
                        let b = b.clone();
                        async move { b.accept_attempt().await }
                    })
                    .await;
                third_dial.abort();
                first_dial.abort();
                (
                    first_held,
                    second_admitted,
                    ignored_count,
                    matches!(third, Some(Some(super::EndpointAttempt::Joiner(_)))),
                )
            })
            .await;
        assert_eq!(first_held, 1);
        assert!(!second_admitted, "no room: ignored");
        assert_eq!(
            ignored_count,
            (1, 0),
            "still one charge held, and the ignored attempt recorded nothing"
        );
        assert!(third_admitted, "admitted once the charge was released");
    })
}

/// Off on an endpoint that was not given admission (a peer, or a test
/// endpoint that did not ask): an unknown source is ignored whether
/// or not the cap is attached, no joiner is ever charged, and the hub is
/// what attaches the cap.
#[test]
fn with_admission_off_no_joiner_is_charged() {
    use super::upgrade::policy::QuicPathPermits;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-joiner-cap-off", net.addr(1), net.addr(2), None).await;
        let cap = QuicPathPermits::new(4);
        assert!(pair.b.attach_joiner_cap(cap.clone()));
        assert!(!pair.b.gateway_admission_enabled());
        let (client_config, server_peer) = native_client_config(&pair.a, pair.b_keys.public());
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        let (dialed, attempt) = drive(&pair.time, Duration::from_secs(60), async move {
            let dial = time.timeout(Duration::from_secs(10), async move {
                a.connect_with(b_addr, client_config, server_peer).await
            });
            let accept = time.timeout(
                Duration::from_secs(10),
                async move { b.accept_attempt().await },
            );
            tokio::join!(dial, accept)
        })
        .await;
        assert!(dialed.is_none() || dialed.is_some_and(|dial| dial.is_err()));
        assert!(attempt.is_none(), "nothing reached the accept loop");
        assert_eq!(cap.joiners_in_use(), 0);
        assert_eq!(cap.in_use(), 0);
    });
    // The cap the joiners are charged against is the node's path permits:
    // the hub attaches them when it is built, and the accept path charges
    // before it puts the address on the allow-set.
    // Source scrapes, bounded to the production bodies (a renamed or missing
    // function fails them): the hub attaches the permits in
    // `QuicUpgrades::new`, and `EndpointCore::admit` charges before it allows.
    use crate::transport::demux::production_fn_body;
    let new_body = production_fn_body(
        include_str!("upgrade/driver.rs"),
        "    pub(in crate::transport) fn new(\n        endpoint: QuicEndpoint,",
    );
    assert!(new_body.contains("endpoint.attach_joiner_cap(policy.permits().clone());"));
    let admit = production_fn_body(
        include_str!("../quic.rs"),
        "    fn admit(&self, gate: &GatewayAdmission, incoming: quinn::Incoming)",
    );
    let charge = admit.find("try_acquire_joiner").expect("the charge");
    let allow = admit
        .find("self.sources.allow_joiner(remote)")
        .expect("the allow");
    assert!(charge < allow, "charged before the address is allowed");
}

/// The whole path on a gateway listener, as the node builds it: a test
/// override turns admission on for this one listener (and the test checks
/// it took: the endpoint admits and the join task is registered), the
/// listener's demux, accept loop, attempt router and registered join task
/// carry a native dial from an address nobody named through the handshake
/// and the Hello exchange, and the join is handed to the node (phase B).
#[test]
fn a_gateway_listener_with_admission_hands_a_join_to_the_node() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        use crate::transport::quic::breaker::BreakerOutcome;
        use crate::transport::quic::upgrade::policy::QuicPolicyConfig;
        let _seed = GlobalRng::seed_guard(SEED);
        let network = "quic-admission-listener";
        let time = VirtualTime::new();
        let _clock = Registration::time_source(network, time.clone());
        let net = crate::transport::test_net::subnet();
        let (gateway, client_addr) = (net.addr_port(1, 5100), net.addr_port(2, 5101));
        let _gateway_net = Registration::address(gateway, network);
        let _client_net = Registration::address(client_addr, network);
        let _forced = super::admission::force_on_for_test(gateway);

        let monitor = BackgroundTaskMonitor::new();
        let registrar = monitor.late_registrar();
        let wait = tokio::spawn(monitor.wait_for_any_exit());
        let mut network_config: crate::config::NetworkApiConfig =
            toml::from_str("").expect("default network config");
        network_config.transport_quic = Some("prefer".to_string());
        let gateway_keys = TransportKeypair::new();
        let (outbound, mut inbound, listener) = bind_udp_listener::<SimulationSocket>(
            gateway_keys.clone(),
            gateway.ip(),
            gateway.port(),
            true,
            UdpTransportConfig {
                quic: Some(settings()),
                quic_policy: Some(QuicPolicyConfig::new(
                    &network_config,
                    BreakerOutcome::NotConsulted,
                )),
                task_registrar: Some(registrar.clone()),
                ..UdpTransportConfig::default()
            },
        )
        .await
        .unwrap();
        let endpoint = outbound.quic_endpoint().expect("an endpoint");
        assert!(endpoint.gateway_admission_enabled(), "the override took");
        assert!(
            registrar.registered().contains(&"quic_gateway_joins"),
            "{:?}",
            registrar.registered()
        );

        let client_socket = Arc::new(DemuxSocket::wrap(
            SimulationSocket::bind(client_addr).await.expect("sim bind"),
            None,
        ));
        let client_keys = TransportKeypair::new();
        let client = QuicEndpoint::bind(
            client_socket.clone(),
            client_addr,
            time.clone(),
            &settings(),
            &client_keys,
        )
        .expect("client endpoint");
        let pump = tokio::spawn({
            let socket = client_socket.clone();
            async move {
                let mut buf = vec![0u8; MAX_RECV_PACKET_SIZE];
                while socket.recv_classified(&mut buf).await.is_ok() {}
            }
        });
        let server_peer = PeerKey::of(gateway_keys.public()).unwrap();
        let tls = client
            .identity
            .client_tls_for(&server_peer, config::Alpn::Native)
            .unwrap();
        let client_config = client.client_config(Arc::new(tls));
        let clock = time.clone();
        let client_key = client_keys.public().clone();
        let closed = drive(&time, Duration::from_secs(60), async move {
            let connection = client
                .connect_with(gateway, client_config, server_peer)
                .await
                .expect("the gateway admits the join");
            let own = super::native::setup::own_hello(
                gateway,
                0,
                crate::transport::connection_handler::native_version::OWN,
            );
            let hello = super::native::exchange::exchange(
                &connection,
                &own,
                true,
                &clock,
                Duration::from_secs(8),
            )
            .await;
            assert!(hello.is_ok(), "{hello:?}");
            // The join reaches the node as an inbound connection with the
            // key the client proved; the node dropping it closes it.
            let handed = crate::transport::InboundAcceptor::next_connection(&mut inbound)
                .await
                .expect("the join is handed to the node");
            assert_eq!(handed.native_joiner_key(), Some(client_key));
            assert_eq!(handed.remote_addr(), client_addr);
            drop(handed);
            connection.inner().closed().await
        })
        .await;
        assert!(
            matches!(&closed, quinn::ConnectionError::ApplicationClosed(close)
                if close.error_code == QuicCloseCode::NodeDroppedPeer.code().into()),
            "{closed:?}"
        );
        assert!(!wait.is_finished(), "no registered task ended");
        pump.abort();
        wait.abort();
        listener.abort();
        crate::transport::in_memory_socket::clear_quic_endpoint_clocks(network);
    })
}

/// A gateway configured `transport-quic = "prefer"` with `quic-max-paths = "0"`
/// must NOT enable gateway native admission (`QuicPolicyConfig::allows_native`
/// is false).
#[test]
fn a_gateway_with_zero_max_paths_does_not_enable_native_admission() {
    bounded(|| async move {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;
        use crate::transport::connection_handler::{UdpTransportConfig, bind_udp_listener};
        use crate::transport::quic::breaker::BreakerOutcome;
        use crate::transport::quic::upgrade::policy::QuicPolicyConfig;
        let _seed = GlobalRng::seed_guard(SEED);
        let network = "quic-admission-zero-paths";
        let time = VirtualTime::new();
        let _clock = Registration::time_source(network, time.clone());
        let net = crate::transport::test_net::subnet();
        let gateway = net.addr_port(1, 5110);
        let _gateway_net = Registration::address(gateway, network);
        let _forced = super::admission::force_on_for_test(gateway);

        let monitor = BackgroundTaskMonitor::new();
        let mut network_config: crate::config::NetworkApiConfig =
            toml::from_str("").expect("default network config");
        network_config.transport_quic = Some("prefer".to_string());
        network_config.quic_max_paths = Some("0".to_string());
        let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
            TransportKeypair::new(),
            gateway.ip(),
            gateway.port(),
            true,
            UdpTransportConfig {
                quic: Some(settings()),
                quic_policy: Some(QuicPolicyConfig::new(
                    &network_config,
                    BreakerOutcome::NotConsulted,
                )),
                task_registrar: Some(monitor.late_registrar()),
                ..UdpTransportConfig::default()
            },
        )
        .await
        .unwrap();
        let endpoint = outbound.quic_endpoint().expect("an endpoint");
        assert!(
            !endpoint.gateway_admission_enabled(),
            "quic-max-paths = 0 must disable gateway native admission"
        );
        listener.abort();
        crate::transport::in_memory_socket::clear_quic_endpoint_clocks(network);
    })
}

/// A joiner's native join (`setup::join_native`, phase B) reaches a gateway
/// that admits joins and ends with both Hellos exchanged, the joiner the
/// client whichever key is higher (the gateway admits a joiner only as the
/// server), and without a single punch.
#[test]
fn a_native_join_reaches_an_admitting_gateway_whatever_the_key_order() {
    use super::native::punch::PunchBudget;
    use super::native::setup::{NativePeer, join_native};
    use super::upgrade::driver::join_gateway;
    use crate::transport::demux::PUNCH_FIRST_BYTE;
    use crate::transport::metrics::GatewayAdmission;
    let joiner_higher = Arc::new(Mutex::new(Vec::new()));
    for gateway_is_b in [true, false] {
        let record = joiner_higher.clone();
        bounded(move || async move {
            let _seed = GlobalRng::seed_guard(SEED);
            let net = crate::transport::test_net::subnet();
            let pair = pair("quic-native-join", net.addr(1), net.addr(2), None).await;
            let (joiner, gateway, gateway_addr, joiner_key, gateway_key) = if gateway_is_b {
                (
                    pair.a.clone(),
                    pair.b.clone(),
                    pair.b_addr,
                    pair.a_keys.public().clone(),
                    pair.b_keys.public().clone(),
                )
            } else {
                (
                    pair.b.clone(),
                    pair.a.clone(),
                    pair.a_addr,
                    pair.b_keys.public().clone(),
                    pair.a_keys.public().clone(),
                )
            };
            assert!(enable_admission(&gateway, pair.time.clone()));
            let time = pair.time.clone();
            let key = gateway_key.clone();
            let (joined, admission) = drive(&pair.time, Duration::from_secs(60), async move {
                let client = async {
                    let budget = PunchBudget::default();
                    let peer = NativePeer {
                        addr: gateway_addr,
                        key: &key,
                        is_gateway: false,
                    };
                    let deadline = time.now() + Duration::from_secs(20);
                    join_native(&joiner, &budget, peer, 0, &time, deadline).await
                };
                let server = async {
                    match gateway.accept_attempt().await {
                        Some(super::EndpointAttempt::Joiner(joiner)) => {
                            join_gateway(joiner, &time).await
                        }
                        Some(super::EndpointAttempt::Allowed(_)) | None => {
                            panic!("an admitted joiner")
                        }
                    }
                };
                tokio::join!(client, server)
            })
            .await;
            let joined = joined.expect("the joiner's native join");
            drop(joined);
            assert_eq!(admission, GatewayAdmission::Joined);
            assert!(
                pair.sent()
                    .iter()
                    .all(|sent| sent.bytes.first() != Some(&PUNCH_FIRST_BYTE)),
                "a join punches nothing"
            );
            record.lock().unwrap().push(joiner_key > gateway_key);
        });
    }
    let joiner_higher = joiner_higher.lock().unwrap();
    assert_eq!(joiner_higher.len(), 2);
    assert_ne!(
        joiner_higher[0], joiner_higher[1],
        "premise: both key orders"
    );
}

/// Both Hellos of a native join carry the endpoint's `hello_version`, not
/// `native_version::OWN`: the gateway decodes the joiner's (`join_native`'s
/// `finish`) and the joiner decodes the gateway's
/// (`upgrade::driver::establish_gateway_join`).
#[test]
fn a_native_join_carries_each_endpoints_hello_version() {
    use super::native::punch::PunchBudget;
    use super::native::setup::{NativePeer, join_native};
    use super::upgrade::driver::establish_gateway_join;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let (bytes, version) = other_hello_version();
        let net = crate::transport::test_net::subnet();
        let pair = pair_with(
            "quic-native-join-version",
            net.addr(1),
            net.addr(2),
            None,
            settings_with_hello(bytes),
        )
        .await;
        assert_eq!(pair.a.hello_version(), bytes);
        assert_eq!(pair.b.hello_version(), bytes);
        let (joiner, gateway, gateway_addr) = (pair.a.clone(), pair.b.clone(), pair.b_addr);
        let key = pair.b_keys.public().clone();
        assert!(enable_admission(&gateway, pair.time.clone()));
        let time = pair.time.clone();
        let (joined, admitted) = drive(&pair.time, Duration::from_secs(60), async move {
            let client = async {
                let budget = PunchBudget::default();
                let peer = NativePeer {
                    addr: gateway_addr,
                    key: &key,
                    is_gateway: false,
                };
                let deadline = time.now() + Duration::from_secs(20);
                join_native(&joiner, &budget, peer, 0, &time, deadline).await
            };
            let server = async {
                match gateway.accept_attempt().await {
                    Some(super::EndpointAttempt::Joiner(joiner)) => {
                        establish_gateway_join(joiner, &time).await
                    }
                    Some(super::EndpointAttempt::Allowed(_)) | None => {
                        panic!("an admitted joiner")
                    }
                }
            };
            tokio::join!(client, server)
        })
        .await;
        let joined = joined.expect("the joiner's native join");
        let admitted = admitted.unwrap_or_else(|outcome| panic!("the gateway's join: {outcome:?}"));
        assert_eq!(
            joined.peer.hello.protoc_version, bytes,
            "the gateway's Hello carries its hello_version"
        );
        assert_eq!(joined.peer.version, version);
        assert_eq!(
            admitted.version, version,
            "the joiner's Hello carries its hello_version"
        );
    });
}

/// Production pin: an endpoint built from settings with no `hello_version`
/// sends `native_version::OWN`; `bind_udp_listener` sets `hello_version` from
/// the node's advertised-version override (none in production) and leaves it
/// unset without one.
#[test]
fn the_native_hello_version_is_own_unless_the_advertised_version_is_overridden() {
    use crate::transport::connection_handler::{
        UdpTransportConfig, bind_udp_listener, native_version,
    };
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-hello-version-default", net.addr(1), net.addr(2), None).await;
        assert_eq!(settings().hello_version, None);
        assert_eq!(pair.a.hello_version(), native_version::OWN);
        drop(pair);

        let (bytes, version) = other_hello_version();
        for (port, advertised, expected) in [
            (5111u16, None, native_version::OWN),
            (5112, Some(version), bytes),
        ] {
            let network = "quic-hello-version-bind";
            let time = VirtualTime::new();
            let _clock = Registration::time_source(network, time.clone());
            let addr = net.addr_port(3, port);
            let _net = Registration::address(addr, network);
            let (outbound, _inbound, listener) = bind_udp_listener::<SimulationSocket>(
                TransportKeypair::new(),
                addr.ip(),
                addr.port(),
                false,
                UdpTransportConfig {
                    quic: Some(settings()),
                    advertised_version_override: advertised,
                    ..UdpTransportConfig::default()
                },
            )
            .await
            .unwrap();
            let endpoint = outbound.quic_endpoint().expect("an endpoint");
            assert_eq!(
                endpoint.hello_version(),
                expected,
                "advertised override {advertised:?}"
            );
            listener.abort();
            crate::transport::in_memory_socket::clear_quic_endpoint_clocks(network);
        }
    })
}

/// A native join to a gateway that does not admit joins (admission off, or
/// a release before it) gets no answer and ends `TimedOut` at the end of
/// its window, so the joiner's fallback starts then.
#[test]
fn a_native_join_to_a_gateway_without_admission_times_out_in_its_window() {
    use super::native::punch::PunchBudget;
    use super::native::setup::{NATIVE_WINDOW, NativePeer, NativeSetupError, join_native};
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-native-join-off", net.addr(1), net.addr(2), None).await;
        let (a, b_addr, key, time) = (
            pair.a.clone(),
            pair.b_addr,
            pair.b_keys.public().clone(),
            pair.time.clone(),
        );
        let (result, elapsed) = drive(&pair.time, Duration::from_secs(60), async move {
            let budget = PunchBudget::default();
            let peer = NativePeer {
                addr: b_addr,
                key: &key,
                is_gateway: false,
            };
            let start = time.now();
            let result =
                join_native(&a, &budget, peer, 0, &time, start + Duration::from_secs(20)).await;
            (result, time.now() - start)
        })
        .await;
        assert!(
            matches!(result, Err(NativeSetupError::TimedOut)),
            "{result:?}"
        );
        assert_eq!(elapsed, NATIVE_WINDOW);
    })
}

/// A native join checks the gateway's key against the one the index names: a
/// gateway that proves another key is refused by the joiner's TLS, however
/// willing it is to admit joins, so the join ends in a handshake failure and
/// the joiner's UDP fallback runs.
#[test]
fn a_native_join_refuses_a_gateway_that_proves_another_key() {
    use super::native::punch::PunchBudget;
    use super::native::setup::{NativePeer, NativeSetupError, join_native};
    use super::upgrade::driver::join_gateway;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-native-join-key", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let (a, b, b_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.time.clone(),
        );
        // The index names a key that is not the gateway's.
        let named = TransportKeypair::new().public().clone();
        assert_ne!(&named, pair.b_keys.public(), "premise: another key");
        let result = drive(&pair.time, Duration::from_secs(60), async move {
            let client = async {
                let budget = PunchBudget::default();
                let peer = NativePeer {
                    addr: b_addr,
                    key: &named,
                    is_gateway: false,
                };
                let deadline = time.now() + Duration::from_secs(20);
                join_native(&a, &budget, peer, 0, &time, deadline).await
            };
            // The gateway side admits the joiner and then fails or waits;
            // only the joiner's end is under test.
            let server = async {
                if let Some(super::EndpointAttempt::Joiner(joiner)) = b.accept_attempt().await {
                    let _ = join_gateway(joiner, &time).await;
                }
            };
            let (result, ()) = tokio::join!(client, server);
            result
        })
        .await;
        assert!(
            !matches!(result, Ok(_) | Err(NativeSetupError::TooLate)),
            "a join to a gateway proving another key must not connect: {result:?}"
        );
    })
}

/// A gateway admits a native rejoin from an address that is already on its
/// demux allow-set (for example, when the previous native join connection is
/// still open on the gateway and has no `QuicPeerPermit` in `expected_clients`).
#[test]
fn a_gateway_admits_a_native_rejoin_from_an_address_already_in_the_allow_set() {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-native-rejoin-allowed", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let expected_client = PeerKey::of(pair.a_keys.public()).unwrap();
        let (a, b, b_addr, b_key, b_socket, a_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.b_keys.public().clone(),
            pair.b_socket.clone(),
            pair.a_addr,
            pair.time.clone(),
        );
        let (first_peer, second_peer) = drive(&pair.time, Duration::from_secs(60), async move {
            let (cfg1, server_peer1) = native_client_config(&a, &b_key);
            let (client1, server1) =
                tokio::join!(a.connect_with(b_addr, cfg1, server_peer1), async {
                    match b.accept_attempt().await {
                        Some(super::EndpointAttempt::Joiner(joiner)) => joiner.establish().await,
                        Some(super::EndpointAttempt::Allowed(_)) | None => {
                            panic!("expected first native joiner")
                        }
                    }
                });
            let _client1 = client1.expect("first client connected");
            let (server1, _charge1) = server1.expect("first server established");
            let first_peer = server1.peer_key().clone();
            assert!(
                b_socket.is_quic_source_allowed(a_addr),
                "premise: first joiner keeps the address on the allow-set"
            );

            // Wait past the per-address admission interval (1 s) while the
            // first connection remains open.
            time.sleep(super::admission::PER_ADDRESS_INTERVAL + Duration::from_millis(100))
                .await;

            let (cfg2, server_peer2) = native_client_config(&a, &b_key);
            let a2 = a.clone();
            let b2 = b.clone();
            let (client2, server2) = tokio::join!(
                time.timeout(Duration::from_secs(10), async move {
                    a2.connect_with(b_addr, cfg2, server_peer2).await
                }),
                time.timeout(Duration::from_secs(10), async move {
                    match b2.accept_attempt().await {
                        Some(super::EndpointAttempt::Joiner(joiner)) => joiner.establish().await,
                        Some(super::EndpointAttempt::Allowed(_)) | None => {
                            panic!("expected second native joiner")
                        }
                    }
                })
            );
            let _client2 = client2
                .expect("second client did not time out")
                .expect("second client connected");
            let (server2, _charge2) = server2
                .expect("second server did not time out")
                .expect("second server established");
            let second_peer = server2.peer_key().clone();
            drop(server1);
            drop(server2);
            (first_peer, second_peer)
        })
        .await;
        assert_eq!(first_peer, expected_client);
        assert_eq!(second_peer, expected_client);
    })
}

/// While a joiner's first native attempt is still admitted on the gateway (and
/// therefore already holds a source permit on the allow-set), the gateway
/// still admits `join_native`'s overlapping second attempt instead of ignoring
/// it.
#[test]
fn a_gateways_admission_admits_an_overlapping_second_native_join_attempt() {
    use super::native::punch::PunchBudget;
    use super::native::setup::{NativePeer, join_native};
    use super::upgrade::driver::join_gateway;
    use crate::transport::metrics::GatewayAdmission;
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let pair = pair("quic-native-overlap-join", net.addr(1), net.addr(2), None).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let (a, b, b_addr, b_key, b_socket, a_addr, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.b_addr,
            pair.b_keys.public().clone(),
            pair.b_socket.clone(),
            pair.a_addr,
            pair.time.clone(),
        );
        let (joined, second_outcome) = drive(&pair.time, Duration::from_secs(60), async move {
            let client = async {
                let budget = PunchBudget::default();
                let peer = NativePeer {
                    addr: b_addr,
                    key: &b_key,
                    is_gateway: false,
                };
                let deadline = time.now() + Duration::from_secs(20);
                join_native(&a, &budget, peer, 0, &time, deadline).await
            };
            let server = async {
                // Admitted first attempt is held without establishing, keeping
                // `a_addr` on the allow-set while the client stalls until its
                // overlapping second dial starts.
                let Some(super::EndpointAttempt::Joiner(first)) = b.accept_attempt().await else {
                    panic!("expected first admitted joiner");
                };
                assert!(
                    b_socket.is_quic_source_allowed(a_addr),
                    "premise: first joiner puts address on allow-set"
                );
                let b2 = b.clone();
                let second = time
                    .timeout(
                        Duration::from_secs(15),
                        async move { b2.accept_attempt().await },
                    )
                    .await
                    .expect("overlapping second attempt must be admitted, not ignored");
                let outcome = match second {
                    Some(super::EndpointAttempt::Joiner(joiner)) => {
                        join_gateway(joiner, &time).await
                    }
                    Some(super::EndpointAttempt::Allowed(_)) | None => {
                        panic!("expected overlapping joiner")
                    }
                };
                first.ignore();
                outcome
            };
            tokio::join!(client, server)
        })
        .await;
        let joined = joined.expect("join_native succeeded via overlapping second attempt");
        drop(joined);
        assert_eq!(second_outcome, GatewayAdmission::Joined);
    })
}

/// On an admitting gateway:
/// 1. An active `allow_peer` permit (`permits > 0`) still routes attempts to
///    `EndpointAttempt::Allowed`.
/// 2. Once that `QuicPeerPermit` is dropped while its established connection
///    still holds `KeyHold` (`permits == 0, holds == 1`) and a source permit,
///    a native join from the same address falls through to gateway admission.
/// 3. An existing outbound connection from the gateway (`connect`, holding a
///    source permit with no `expected_clients` entry) also lets a native join
///    from that address fall through to gateway admission.
#[test]
fn a_gateway_admits_a_native_join_over_an_existing_upgrade_or_outbound_permit_but_keeps_active_allow_peer()
 {
    bounded(|| async move {
        let _seed = GlobalRng::seed_guard(SEED);
        let net = crate::transport::test_net::subnet();
        let mut pair = pair("quic-join-over-permits", net.addr(1), net.addr(2), None).await;
        let c_addr = net.addr(3);
        let (c, c_keys) = pair.third(c_addr).await;
        assert!(enable_admission(&pair.b, pair.time.clone()));
        let expected_a = PeerKey::of(pair.a_keys.public()).unwrap();
        let expected_c = PeerKey::of(c_keys.public()).unwrap();
        let (a, b, a_addr, b_addr, a_key, b_key, c_key, b_socket, time) = (
            pair.a.clone(),
            pair.b.clone(),
            pair.a_addr,
            pair.b_addr,
            pair.a_keys.public().clone(),
            pair.b_keys.public().clone(),
            c_keys.public().clone(),
            pair.b_socket.clone(),
            pair.time.clone(),
        );
        let (active_allowed, join_after_upgrade_permit, join_over_outbound) =
            drive(&pair.time, Duration::from_secs(60), async move {
                // 1. Active `allow_peer` permit routes to `Allowed`.
                let permit = b.allow_peer(a_addr, &a_key).expect("allow_peer");
                let (client_upgrade, server_upgrade) =
                    tokio::join!(a.connect(b_addr, &b_key), async {
                        match b.accept_attempt().await {
                            Some(super::EndpointAttempt::Allowed(incoming)) => {
                                incoming.establish().await
                            }
                            Some(super::EndpointAttempt::Joiner(_)) | None => {
                                panic!("active allow_peer must route to Allowed, not Joiner")
                            }
                        }
                    });
                let _client_upgrade = client_upgrade.expect("upgrade client");
                let server_upgrade = server_upgrade.expect("upgrade server");
                let active_allowed = server_upgrade.peer_key().clone();

                // 2. Drop the `QuicPeerPermit` (`permits == 0`), keeping the
                // established connection alive (`holds == 1` + source permit).
                drop(permit);
                assert!(
                    b_socket.is_quic_source_allowed(a_addr),
                    "premise: established upgrade keeps source on allow-set"
                );
                assert!(
                    b.expected_clients.get(a_addr).is_none(),
                    "premise: QuicPeerPermit dropped so permits == 0"
                );
                assert!(
                    matches!(
                        b.allow_peer(a_addr, &c_key),
                        Err(QuicAllowError::KeyConflict)
                    ),
                    "premise: established connection still holds KeyHold (holds == 1)"
                );
                let (cfg_a, server_peer_a) = native_client_config(&a, &b_key);
                let a2 = a.clone();
                let b2 = b.clone();
                let (client_join_a, server_join_a) = tokio::join!(
                    time.timeout(Duration::from_secs(10), async move {
                        a2.connect_with(b_addr, cfg_a, server_peer_a).await
                    }),
                    time.timeout(Duration::from_secs(10), async move {
                        match b2.accept_attempt().await {
                            Some(super::EndpointAttempt::Joiner(joiner)) => {
                                joiner.establish().await
                            }
                            Some(super::EndpointAttempt::Allowed(_)) | None => {
                                panic!("expected Joiner once QuicPeerPermit dropped")
                            }
                        }
                    })
                );
                let _client_join_a = client_join_a
                    .expect("join over upgrade did not time out")
                    .expect("join over upgrade connected");
                let (server_join_a, _charge_a) = server_join_a
                    .expect("server join over upgrade did not time out")
                    .expect("server join over upgrade established");
                let join_after_upgrade_permit = server_join_a.peer_key().clone();

                // 3. Outbound connection from gateway `b` to `c` puts `c_addr`
                // on `b`'s allow-set with no `expected_clients` entry; a native
                // join from `c` must still be admitted.
                let c_permit = c.allow_peer(b_addr, &b_key).expect("c allows b");
                let (b_outbound, c_inbound) = tokio::join!(b.connect(c_addr, &c_key), async {
                    match c.accept_attempt().await {
                        Some(super::EndpointAttempt::Allowed(incoming)) => {
                            incoming.establish().await
                        }
                        Some(super::EndpointAttempt::Joiner(_)) | None => {
                            panic!("expected c to accept b's outbound connect")
                        }
                    }
                });
                let b_outbound = b_outbound.expect("b outbound connect");
                let _c_inbound = c_inbound.expect("c accepted b");
                drop(c_permit);
                assert!(
                    b_socket.is_quic_source_allowed(c_addr),
                    "premise: outbound connection keeps c on b's allow-set"
                );
                let (cfg_c, server_peer_c) = native_client_config(&c, &b_key);
                let c2 = c.clone();
                let b3 = b.clone();
                let (client_join_c, server_join_c) = tokio::join!(
                    time.timeout(Duration::from_secs(10), async move {
                        c2.connect_with(b_addr, cfg_c, server_peer_c).await
                    }),
                    time.timeout(Duration::from_secs(10), async move {
                        match b3.accept_attempt().await {
                            Some(super::EndpointAttempt::Joiner(joiner)) => {
                                joiner.establish().await
                            }
                            Some(super::EndpointAttempt::Allowed(_)) | None => {
                                panic!("expected Joiner over outbound permit")
                            }
                        }
                    })
                );
                let _client_join_c = client_join_c
                    .expect("join over outbound did not time out")
                    .expect("join over outbound connected");
                let (server_join_c, _charge_c) = server_join_c
                    .expect("server join over outbound did not time out")
                    .expect("server join over outbound established");
                let join_over_outbound = server_join_c.peer_key().clone();

                drop(server_upgrade);
                drop(server_join_a);
                drop(b_outbound);
                drop(server_join_c);
                (
                    active_allowed,
                    join_after_upgrade_permit,
                    join_over_outbound,
                )
            })
            .await;
        assert_eq!(active_allowed, expected_a);
        assert_eq!(join_after_upgrade_permit, expected_a);
        assert_eq!(join_over_outbound, expected_c);
    })
}

/// The sources the select scan reads: every non-test file under
/// `transport/quic`, plus the module root `quic.rs` and
/// `connection_handler.rs` (the native join hand-off), with their paths
/// relative to `src/transport`.
fn quic_sources() -> Vec<(String, String)> {
    fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, String)>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("the quic source directory is readable")
            .map(|entry| entry.expect("a readable entry").path())
            .collect();
        entries.sort();
        for path in entries {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if path.is_dir() {
                if name != "tests" {
                    walk(&path, root, out);
                }
            } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
                push(&path, root, out);
            }
        }
    }
    fn push(path: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, String)>) {
        let source = std::fs::read_to_string(path).expect("a readable source file");
        let rel = path
            .strip_prefix(root)
            .expect("under the root")
            .display()
            .to_string();
        out.push((rel, source));
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/transport");
    let mut out = Vec::new();
    walk(&root.join("quic"), &root, &mut out);
    push(&root.join("quic.rs"), &root, &mut out);
    push(&root.join("connection_handler.rs"), &root, &mut out);
    out
}

/// Whether `line` starts with an attribute that compiles its item only into
/// test builds: `#[cfg(test)]`, `#[cfg(all(test, ...))]`, or the mock
/// transport's `#[cfg(any(test, feature = "bench"))]`. Items under
/// `cfg(any(test, feature = "testing"))` are scanned: simulations build with
/// `testing`, so that code runs in them.
fn test_only_attribute(line: &str) -> Option<&str> {
    let line = line.trim_start();
    for attr in ["#[cfg(test)]", "#[cfg(any(test, feature = \"bench\"))]"] {
        if let Some(rest) = line.strip_prefix(attr) {
            return Some(rest);
        }
    }
    if line.starts_with("#[cfg(all(test") {
        let end = line.find(")]").map_or(line.len(), |at| at + 2);
        return Some(&line[end..]);
    }
    None
}

/// `source` with every comment and the contents of every string and char
/// literal replaced by spaces, byte for byte (newlines kept), so brackets and
/// `select!` are counted in code only and line and byte positions still match
/// `source`. Handles `//` and nested `/* */` comments, `"..."` with escapes,
/// raw strings `r#"..."#` (and `b`/`br` forms), and tells a char literal
/// (`'{'`, `'\''`) from a lifetime (`'a`).
fn code_only(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut out = bytes.to_vec();
    let blank = |out: &mut Vec<u8>, from: usize, to: usize| {
        for b in &mut out[from..to] {
            if *b != b'\n' {
                *b = b' ';
            }
        }
    };
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                let end = source[i..].find('\n').map_or(bytes.len(), |at| i + at);
                blank(&mut out, i, end);
                i = end;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let (mut depth, mut j) = (1, i + 2);
                while j < bytes.len() && depth > 0 {
                    if bytes[j] == b'/' && bytes.get(j + 1) == Some(&b'*') {
                        depth += 1;
                        j += 2;
                    } else if bytes[j] == b'*' && bytes.get(j + 1) == Some(&b'/') {
                        depth -= 1;
                        j += 2;
                    } else {
                        j += 1;
                    }
                }
                blank(&mut out, i, j);
                i = j;
            }
            b'r' | b'b' if i == 0 || !ident(bytes[i - 1]) => {
                // A raw string: `r`, `br`, then hashes, then `"`.
                let mut j = i + 1;
                if bytes[i] == b'b' && bytes.get(j) == Some(&b'r') {
                    j += 1;
                }
                let raw = bytes[i] == b'r' || j == i + 2;
                let hashes_from = j;
                while raw && bytes.get(j) == Some(&b'#') {
                    j += 1;
                }
                if raw && bytes.get(j) == Some(&b'"') {
                    let close: String = std::iter::once('"')
                        .chain((hashes_from..j).map(|_| '#'))
                        .collect();
                    let body = j + 1;
                    let end = source[body..]
                        .find(&close)
                        .map_or(bytes.len(), |at| body + at);
                    blank(&mut out, body, end);
                    i = (end + close.len()).min(bytes.len());
                } else {
                    i += 1;
                }
            }
            b'"' => {
                let mut j = i + 1;
                while j < bytes.len() && bytes[j] != b'"' {
                    j += if bytes[j] == b'\\' { 2 } else { 1 };
                }
                blank(&mut out, i + 1, j.min(bytes.len()));
                i = j + 1;
            }
            b'\'' => {
                // A char literal closes within a few bytes; a lifetime does not.
                let end = if bytes.get(i + 1) == Some(&b'\\') {
                    source[i + 2..].find('\'').map(|at| i + 2 + at)
                } else {
                    source[i + 1..]
                        .chars()
                        .next()
                        .map(|c| i + 1 + c.len_utf8())
                        .filter(|&at| bytes.get(at) == Some(&b'\''))
                };
                match end {
                    Some(end) => {
                        blank(&mut out, i + 1, end);
                        i = end + 1;
                    }
                    None => i += 1,
                }
            }
            _ => i += 1,
        }
    }
    String::from_utf8(out).expect("only ASCII bytes were replaced, whole characters at a time")
}

/// The index of the first line after the item that starts at `lines[start]`
/// (attributes before it already passed), or `None` if the file ends first.
/// `lines` hold code only ([`code_only`]). An item is one line when it ends
/// with `,` or `;` and opens nothing (a field, a struct-literal field, a
/// `use`, an out-of-line `mod x;`); otherwise it runs until its brackets
/// balance. A closing bracket of the enclosing item ends it too, so an
/// attribute on a last field without a trailing comma cannot run past it.
fn item_end(lines: &[&str], start: usize) -> Option<usize> {
    let mut depth = 0i64;
    let mut opened = false;
    let mut j = start;
    while j < lines.len() {
        let code = lines[j];
        for c in code.chars() {
            match c {
                '{' | '(' | '[' => {
                    depth += 1;
                    opened = true;
                }
                '}' | ')' | ']' => depth -= 1,
                _ => {}
            }
        }
        j += 1;
        let tail = code.trim_end();
        if depth < 0
            || (opened && depth == 0)
            || (!opened && (tail.ends_with(',') || tail.ends_with(';')))
        {
            return Some(j);
        }
    }
    None
}

/// The select sites in the non-test code of `source`, and those not allowed,
/// as `file:line`: a `tokio::select!` whose next non-blank line is not
/// `biased;`, and any other `select!` but `crate::deterministic_select!`
/// (a bare `select!` after `use tokio::select`, or `futures::select!`, which
/// is random by default), reported as unknown. Comments and literals are
/// blanked first ([`code_only`]). Items compiled only into tests
/// ([`test_only_attribute`]) are skipped whole ([`item_end`]), and only they:
/// an attribute on a field skips the field, an attribute on the same line as
/// its item skips that item, and an out-of-line `mod tests;` skips only
/// itself. A skipped item that never closes is reported, so a miscount
/// cannot hide the rest of a file. Limit: a select generated by another
/// macro is not seen.
fn unbiased_selects(file: &str, source: &str) -> (usize, Vec<String>) {
    let stripped = code_only(source);
    let raw: Vec<&str> = source.lines().collect();
    let lines: Vec<&str> = stripped.lines().collect();
    assert_eq!(raw.len(), lines.len(), "blanking keeps every line");
    let mut sites = 0;
    let mut found = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        if let Some(rest) = test_only_attribute(raw[i]) {
            // The item starts on this line when code follows the attribute,
            // else after any further attributes.
            let rest = &lines[i][raw[i].len() - rest.len()..];
            let end = if rest.trim().is_empty() {
                let mut j = i + 1;
                while j < lines.len() && lines[j].trim().starts_with("#[") {
                    j += 1;
                }
                item_end(&lines, j)
            } else {
                // Count from after the attribute, so its own brackets do
                // not open the item.
                let mut tail = vec![rest];
                tail.extend_from_slice(&lines[i + 1..]);
                item_end(&tail, 0).map(|n| i + n)
            };
            match end {
                Some(end) => i = end,
                None => {
                    found.push(format!("{file}:{} (test-only item never closes)", i + 1));
                    break;
                }
            }
            continue;
        }
        let code = lines[i];
        if code.contains("select!") && !code.contains("deterministic_select!") {
            sites += 1;
            if code.contains("tokio::select!") {
                let next = lines[i + 1..]
                    .iter()
                    .map(|l| l.trim())
                    .find(|l| !l.is_empty());
                if next != Some("biased;") {
                    found.push(format!("{file}:{}", i + 1));
                }
            } else {
                found.push(format!("{file}:{} (unknown select)", i + 1));
            }
        }
        i += 1;
    }
    (sites, found)
}

/// The select sites [`every_quic_select_is_biased`] must see, per file.
const EXPECTED_SELECT_SITES: &[(&str, usize)] = &[
    ("connection_handler.rs", 3),
    ("quic.rs", 2),
    ("quic/native/setup.rs", 4),
    ("quic/path.rs", 9),
    ("quic/path/bounded.rs", 1),
    ("quic/path/inbound.rs", 6),
    ("quic/rebuild.rs", 3),
    ("quic/upgrade/driver.rs", 1),
];

/// Every `tokio::select!` in the QUIC transport's non-test code, and in
/// `quic.rs` and `connection_handler.rs`, is `biased;`, and no other
/// non-deterministic select appears there. An unbiased one picks its first
/// arm from tokio's runtime RNG, which a simulation does not seed (turmoil
/// seeds it only under `tokio_unstable`), so one seed then takes different
/// paths from run to run: five such selects on the inbound path made
/// `test_same_seed_same_trace_in_one_process_past_four_minutes` diverge in
/// about one run in seven once peers connected natively. A biased select
/// states its arm order, and why no arm starves, at the site. See
/// [`unbiased_selects`] for what the scan does not see.
#[test]
fn every_quic_select_is_biased() {
    let sources = quic_sources();
    for expected in ["quic/path/inbound.rs", "quic.rs", "connection_handler.rs"] {
        assert!(
            sources.iter().any(|(file, _)| file == expected),
            "the walk found {expected} ({} files)",
            sources.len()
        );
    }
    let mut counts = std::collections::BTreeMap::new();
    let mut found = Vec::new();
    for (file, source) in &sources {
        let (n, unbiased) = unbiased_selects(file, source);
        if n > 0 {
            counts.insert(file.as_str(), n);
        }
        found.extend(unbiased);
    }
    // Exact, per file: a scan that silently stopped reading a file (or a
    // whole file gone from the walk) changes a count. A select added or
    // removed on purpose changes it too; update the table with the change.
    let expected: std::collections::BTreeMap<&str, usize> =
        EXPECTED_SELECT_SITES.iter().copied().collect();
    assert_eq!(
        counts, expected,
        "select sites per file: after adding or removing a select on purpose \
         (biased, with its arm order stated), update EXPECTED_SELECT_SITES to \
         the new count; otherwise the scan stopped reading part of a file"
    );
    assert_eq!(
        found,
        Vec::<String>::new(),
        "a `tokio::select!` in the QUIC transport must be `biased;` with its \
         arm order and starvation argument stated (see path/inbound.rs `receive`)"
    );
}

/// The scan reports an unbiased select and an unknown one, accepts a biased
/// one and `deterministic_select!`, skips only items compiled into tests
/// alone (an inline test module, a `cfg(any(test, feature = "bench"))`
/// module, a test-only struct field and struct-literal field, an attribute on
/// the same line as its item, a mid-file test module whose strings, char
/// literals and comments hold brackets) and reads
/// `cfg(any(test, feature = "testing"))`
/// code and everything after an out-of-line `mod tests;`, so
/// `every_quic_select_is_biased` cannot pass by not looking.
#[test]
fn the_select_scan_tells_biased_from_unbiased() {
    let source = "\
fn a() {
    tokio::select! {
        biased;
        _ = x => {}
    }
    crate::deterministic_select! { _ = w => {} }
}
#[cfg(test)]
mod tests;
fn b() {
    tokio::select! {
        _ = y => {}
    }
    futures::select! { _ = v => {} }
    // tokio::select! in a comment
}
struct S {
    #[cfg(test)]
    probe: u32,
    real: u32,
}
fn c() {
    let s = S {
        #[cfg(test)]
        probe: 0,
        real: 1,
    };
    tokio::select! {
        _ = u => {}
    }
}
#[cfg(test)] fn same_line() { tokio::select! { _ = t => {} } }
fn d() {
    tokio::select! {
        _ = s => {}
    }
}
#[cfg(any(test, feature = \"testing\"))]
fn sim_only() {
    tokio::select! {
        _ = r => {}
    }
}
#[cfg(any(test, feature = \"bench\"))]
pub mod mock {
    fn m() { tokio::select! { _ = z => {} } }
}
#[cfg(test)]
mod strings {
    fn s() { let _ = (\"mod tests {\", '{', '\\'', \"(\\\"setup\\\"\"); /* { */ }
    fn l<'a>(x: &'a str) -> &'a str { x }
}
fn e() {
    let _ = \"tokio::select! {\";
    tokio::select! {
        _ = q => {}
    }
}
#[cfg(test)]
mod tests {
    fn t() { tokio::select! { _ = z => {} } }
}
";
    assert_eq!(
        unbiased_selects("f.rs", source),
        (
            7,
            vec![
                "f.rs:11".to_string(),
                "f.rs:14 (unknown select)".to_string(),
                "f.rs:28".to_string(),
                "f.rs:34".to_string(),
                "f.rs:40".to_string(),
                "f.rs:55".to_string(),
            ]
        )
    );
    // A test-only item whose brackets never balance fails the scan instead
    // of hiding the rest of the file.
    assert_eq!(
        unbiased_selects("g.rs", "#[cfg(test)]\nmod t {\n    fn x() {}\n"),
        (0, vec!["g.rs:1 (test-only item never closes)".to_string()])
    );
}
