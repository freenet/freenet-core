use std::{convert::Infallible, sync::Arc, time::Duration};

use futures::{FutureExt, future::BoxFuture};
use tokio::task::JoinHandle;
use tracing::Instrument;

use super::{
    NetEventRegister, PeerId,
    network_bridge::{
        EventLoopExitReason, EventLoopNotificationsReceiver,
        event_loop_notification_channel_with_capacity, p2p_protoc::P2pConnManager,
    },
};
use crate::{
    client_events::client_event_handling,
    ring::{ConnectionManager, Location},
};
use crate::{
    client_events::{BoxedClient, combinator::ClientEventsCombinator},
    config::GlobalExecutor,
    contract::{self, ContractHandler, ContractHandlerChannel, WaitingResolution},
    message::NodeEvent,
    node::NodeConfig,
    operations::connect,
};

use super::{OpManager, background_task_monitor::BackgroundTaskMonitor};

/// Exit code requested when a node that had been up for a *healthy* amount of
/// time (>= [`MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT`]) dies on a fatal
/// (non-graceful) listener condition (#4549). `42` == `EXIT_CODE_UPDATE_NEEDED`
/// (see `crates/core/src/bin/commands/auto_update.rs`) and is matched by the
/// GENERATED systemd unit template (`crates/core/src/bin/commands/service/linux.rs`,
/// `[ "$EXIT_STATUS" = "42" ]`). Its `ExecStopPost` hook runs `freenet update`, so a
/// wedged OLD binary that ran fine for a while auto-upgrades to a fixed version (the
/// self-heal path that rolls a fix out), and `Restart=always` (`RestartSec=10`)
/// restarts it.
///
/// The unit also lists `42` in `SuccessExitStatus`, so it is treated as a clean exit
/// and does NOT count toward the `[Unit]`-section `StartLimitBurst`. That is correct
/// for a long-uptime node (a real fault / update), but it would let a *boot-wedge*
/// loop restart forever — so a fatal exit that happens too soon after start uses
/// [`FAST_CRASH_EXIT_CODE`] instead (see [`fatal_listener_exit_code`]).
///
/// Caveat (macOS): the in-process DMG/Windows wrapper treats a non-zero
/// `freenet update` result (including "already up to date") as a failure and
/// applies restart backoff; the macOS launchd CLI wrapper exports
/// `FREENET_SYSTEMD_FAST_CRASH=1` so sub-60s fatal exits emit 45 and take the
/// same backoff and give-up path. Production gateways are Linux.
const FATAL_LISTENER_EXIT_CODE: i32 = 42;

/// The exit code a gateway's planned restart for QUIC takes, an endpoint
/// death included ([`listener_exit_code`]): exported so the binary's
/// post-update rollback can pin that it never counts it as a crash.
#[doc(hidden)]
pub const QUIC_RESTART_EXIT_CODE: i32 = FATAL_LISTENER_EXIT_CODE;

/// Exit code for a fatal listener exit that happened too soon after start
/// (uptime < [`MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT`]) to be a healthy node hitting
/// an update / transient fault — i.e. a fast crash or boot-wedge (#4551).
///
/// It is deliberately DISTINCT from [`FATAL_LISTENER_EXIT_CODE`] (42) precisely so
/// the systemd unit's `SuccessExitStatus=42 43` does NOT whitelist it: systemd then
/// counts each fast-crash restart toward `StartLimitBurst`, so a tight loop trips
/// the (now correctly `[Unit]`-placed) limiter and the unit is STOPPED instead of
/// looping every ~10s forever. The boot-crash self-heal is NOT lost: the systemd
/// unit's `ExecStopPost` runs `freenet update` on exit 42 OR 45, so a boot-crash
/// that a newer release fixes still upgrades (the `freenet update` child is a
/// separate process that can succeed even when `freenet network` crashes at
/// startup). Counting and self-heal are independent.
///
/// Emitted ONLY when the binary opted in via [`enable_fast_crash_exit_code`],
/// which happens under supervisors that advertise exit-45 support (regenerated
/// Freenet systemd units, the macOS launchd CLI wrapper, and Docker; see
/// [`EMIT_FAST_CRASH_EXIT_CODE`]). Under the in-process macOS DMG/Windows
/// run-wrapper (understands only exit 42; self-heals + bounds via its own
/// backoff/50-cap), an old or custom systemd unit, or unsupervised, the node
/// keeps emitting 42 so its existing self-heal is preserved.
///
/// NOT `44`: that is `EXIT_CODE_BUNDLE_UPDATE_STAGED`, an internal `freenet update`
/// code never emitted by `freenet network`.
const FAST_CRASH_EXIT_CODE: i32 = 45;

/// Minimum uptime for a fatal listener exit to be treated as a "ran healthily,
/// then died" event eligible for the non-failure auto-update self-heal path
/// (exit [`FATAL_LISTENER_EXIT_CODE`] = 42). A fatal exit BELOW this threshold is
/// classified as a fast crash / boot-wedge and uses the counted
/// [`FAST_CRASH_EXIT_CODE`] instead so a tight loop is rate-limited.
///
/// 60s is comfortably longer than normal node startup (bind sockets, load
/// contracts, connect to gateways) yet far below any "ran for a while" duration,
/// so genuine boot-wedges fall below it while healthy nodes that later die fall
/// above it. The exact value is not safety-critical: the `StartLimitBurst=5` /
/// `StartLimitIntervalSec=120` cap only stops a *rapid* loop, and a legitimate
/// single restart (update, reboot, one-off crash) never approaches 5-in-120s
/// regardless of which code it used.
const MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT: Duration = Duration::from_secs(60);

/// Choose the process exit code for a fatal (non-graceful) network-listener exit,
/// based on how long the node had been up and whether the supervisor understands the
/// distinct fast-crash code (#4551).
///
/// - `fast_crash_enabled` && uptime < [`MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT`] →
///   [`FAST_CRASH_EXIT_CODE`] (45): a counted failure, so a tight boot-wedge loop
///   trips `StartLimitBurst` and the unit stops. The unit's `ExecStopPost` still
///   runs `freenet update` on 45, so a fixable boot-crash self-heals.
/// - otherwise → [`FATAL_LISTENER_EXIT_CODE`] (42): non-failure, fires the
///   `freenet update` self-heal hook.
///
/// `fast_crash_enabled` comes from [`EMIT_FAST_CRASH_EXIT_CODE`], which the binary
/// turns on only when the supervisor advertises exit-45 support (regenerated
/// systemd units, the macOS launchd CLI wrapper, or Docker). See that flag's
/// docs for why other supervisors keep 42.
///
/// Extracted as a pure function so the decision can be unit-tested without the
/// surrounding `process::exit` (per `.claude/rules/deployment.md`).
fn fatal_listener_exit_code(uptime: Duration, fast_crash_enabled: bool) -> i32 {
    if fast_crash_enabled && uptime < MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT {
        FAST_CRASH_EXIT_CODE
    } else {
        FATAL_LISTENER_EXIT_CODE
    }
}

/// The exit code for the fatal listener exit that ends with `error`. A
/// gateway's deliberate restart to restore QUIC
/// ([`crate::transport::GatewayQuicRestart`], #5940) always takes
/// [`FATAL_LISTENER_EXIT_CODE`], whatever the uptime: it is not a crash, and
/// the fast-crash code is counted by the unit's start limit and by the
/// post-update crash-loop rollback, so three early endpoint deaths would roll
/// a release back. The breaker bounds those restarts instead
/// (`breaker::ENDPOINT_DOWN_EXITS_TO_TRIP`).
fn listener_exit_code(error: &anyhow::Error, uptime: Duration, fast_crash_enabled: bool) -> i32 {
    if error
        .downcast_ref::<crate::transport::GatewayQuicRestart>()
        .is_some()
    {
        FATAL_LISTENER_EXIT_CODE
    } else {
        fatal_listener_exit_code(uptime, fast_crash_enabled)
    }
}

/// Exit the process with `exit_code` if `e` is a gateway's planned restart to
/// restore QUIC ([`crate::transport::GatewayQuicRestart`]), logging it as the
/// planned restart it is; return otherwise.
fn exit_for_gateway_quic_restart(e: &anyhow::Error, exit_code: i32, uptime: Duration) {
    let Some(restart) = e.downcast_ref::<crate::transport::GatewayQuicRestart>() else {
        return;
    };
    tracing::warn!(
        reason = restart.reason,
        exit_code,
        uptime_secs = uptime.as_secs(),
        "Gateway exiting for its service supervisor to restart it with QUIC on: {}",
        restart.reason
    );
    eprintln!(
        "Gateway exiting with code {exit_code} for its service supervisor to restart it with \
         QUIC on: {}",
        restart.reason
    );
    // The file log is written by a background worker that `process::exit`
    // does not wait for; give it a moment so the line above reaches the log.
    // Blocking this worker thread is harmless: the process exits next.
    std::thread::sleep(std::time::Duration::from_millis(500));
    std::process::exit(exit_code);
}

/// Exit the process because the QUIC endpoint could not be built and there is
/// no UDP to fall back to (`transport::quic::fatal_exit`). The registered
/// update check has already run. At bind time the uptime is zero, so with a
/// supervisor that understands it the code is the counted
/// [`FAST_CRASH_EXIT_CODE`]: a bind that fails at every start is bounded by
/// the unit's start limit instead of restarting forever.
pub(crate) async fn exit_for_quic_bind_failure() -> ! {
    let exit_code = fatal_listener_exit_code(
        Duration::ZERO,
        EMIT_FAST_CRASH_EXIT_CODE.load(std::sync::atomic::Ordering::Relaxed),
    );
    crate::transport::quic::fatal_exit::check_before_exit("the QUIC endpoint could not be built")
        .await;
    let supervised = crate::transport::quic::liveness::supervised_exits_enabled();
    let advice = if supervised {
        "the service manager restarts the node, and a newer release, if one exists, was staged \
         first"
    } else {
        "this node is not run under a Freenet service unit that restarts it, so unless some \
         other supervisor does, run `freenet update` and start it again, and check that the \
         network port is free and the node may bind it"
    };
    // Not `eprintln!`, which panics when stderr cannot be written.
    {
        use std::io::Write as _;
        #[allow(clippy::let_underscore_must_use)]
        let _ = writeln!(
            std::io::stderr(),
            "CRITICAL: the QUIC endpoint could not be built and there is no UDP transport to \
             fall back to. Exiting with code {exit_code}; {advice}."
        );
    }
    tracing::error!(
        exit_code,
        supervised,
        "The QUIC endpoint could not be built and there is no UDP transport to fall back to; \
         exiting ({advice})"
    );
    // The file log is written by a background worker that `process::exit` does
    // not wait for; see `exit_for_gateway_quic_restart`.
    std::thread::sleep(std::time::Duration::from_millis(500));
    std::process::exit(exit_code);
}

/// When `true`, a sub-[`MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT`] fatal listener exit
/// uses the distinct [`FAST_CRASH_EXIT_CODE`] (45) instead of the default
/// [`FATAL_LISTENER_EXIT_CODE`] (42). Off by default; the binary opts in (via
/// [`enable_fast_crash_exit_code`]) only when the supervisor advertises exit-45
/// support via `FREENET_SYSTEMD_FAST_CRASH` (regenerated systemd units, the
/// macOS launchd CLI wrapper, and Docker).
///
/// Gating is essential: under supervisors that do not handle exit 45 (such as
/// the in-process macOS DMG/Windows run-wrapper or an old/custom systemd unit),
/// emitting 45 would bypass exit-42 self-heal. Keeping the default off preserves
/// exit 42 there.
static EMIT_FAST_CRASH_EXIT_CODE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Opt in to the distinct [`FAST_CRASH_EXIT_CODE`] for fast boot-crashes (#4551).
/// Call ONLY from the production node entry point, and ONLY after confirming the
/// supervisor advertises support for exit 45 (see the entry point's marker
/// check). See [`EMIT_FAST_CRASH_EXIT_CODE`].
pub fn enable_fast_crash_exit_code() {
    EMIT_FAST_CRASH_EXIT_CODE.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// When `true`, the contract storage layer (redb) reacting to a *poisoned*
/// database — one left unusable by a transient underlying I/O error — exits the
/// process so a supervisor restart hands the node a fresh, un-poisoned database
/// handle (#4604). Off by default so simulation / integration tests and library
/// embedders never have a storage error kill their host process; only the real
/// `freenet` binary opts in via [`enable_abort_on_redb_poison`].
static ABORT_ON_REDB_POISON: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Process-start instant, captured the first time [`enable_abort_on_redb_poison`]
/// is called (at node entry). Used to pick the poison exit code: a poison that
/// occurs within [`MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT`] of start is treated as a
/// *fast crash* so a node whose database re-poisons on every boot (persistent
/// disk / RAM corruption) is bounded by the supervisor's crash-loop protection
/// instead of restart-looping forever (#4604, #4591, #4588).
static REDB_POISON_PROCESS_START: std::sync::OnceLock<std::time::Instant> =
    std::sync::OnceLock::new();

/// Enable the #4604 redb-poison fast-exit. Once the contract storage layer detects
/// that the redb database is poisoned (a transient I/O error left redb returning
/// "Previous I/O error occurred. Please close and re-open the database." from every
/// transaction), the process exits so the service manager restarts it with a fresh
/// handle and the health / auto-update hooks fire — instead of the node staying
/// "running" while 100% of contract operations fail forever. Call once from the
/// production node entry point. See [`ABORT_ON_REDB_POISON`].
pub fn enable_abort_on_redb_poison() {
    REDB_POISON_PROCESS_START.get_or_init(std::time::Instant::now);
    ABORT_ON_REDB_POISON.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// React to a detected redb poison (#4604): exit the process so a supervised
/// restart gives the node a fresh database handle. No-op when the fast-exit is not
/// enabled (tests / embedders), so the caller simply propagates the underlying
/// error as before.
///
/// The exit code reuses the SAME [`fatal_listener_exit_code`] decision as the
/// #4549 / #4551 fatal-listener path, so the poison exit integrates with the
/// existing crash-loop protection without adding a second policy:
/// - poison after a healthy uptime (>= [`MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT`]) →
///   [`FATAL_LISTENER_EXIT_CODE`] (42): non-failure, fires the `freenet update`
///   self-heal hook. A genuinely transient I/O blip (the #4604 case: a node that
///   ran healthily for hours) restarts cleanly without tripping `StartLimitBurst`.
/// - poison within the healthy-uptime window, when the supervisor understands it →
///   [`FAST_CRASH_EXIT_CODE`] (45): a *counted* failure. A database that re-poisons
///   on every boot (persistent corruption) trips `StartLimitBurst` and is counted
///   by the #4591 auto-rollback probation, so the unit is stopped / rolled back
///   instead of looping forever.
pub(crate) fn abort_process_on_redb_poison(reason: &str) {
    if !ABORT_ON_REDB_POISON.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let uptime = REDB_POISON_PROCESS_START
        .get()
        .map(std::time::Instant::elapsed)
        .unwrap_or_default();
    let exit_code = fatal_listener_exit_code(
        uptime,
        EMIT_FAST_CRASH_EXIT_CODE.load(std::sync::atomic::Ordering::Relaxed),
    );
    eprintln!(
        "CRITICAL: contract storage (redb) is poisoned by an I/O error and cannot \
         recover in-process: {reason}. Exiting with code {exit_code} so the service \
         manager restarts the node with a fresh database handle (#4604)."
    );
    tracing::error!(
        error = %reason,
        exit_code,
        uptime_secs = uptime.as_secs(),
        fast_crash = exit_code == FAST_CRASH_EXIT_CODE,
        "redb storage poisoned; forcing process exit for a supervised restart with a \
         fresh database handle (#4604). A persistent-corruption re-poison within the \
         healthy-uptime window exits with the counted fast-crash code so the \
         crash-loop protection bounds the restart loop instead of looping forever."
    );
    std::process::exit(exit_code);
}

/// When `true`, a fatal (non-graceful) exit of the network event listener aborts
/// the whole process with [`FATAL_LISTENER_EXIT_CODE`] instead of unwinding through
/// the normal teardown/return path (#4549).
///
/// In production that unwind path could hang for tens of minutes while the node sat
/// network-dead (the listener had already logged its exit), so systemd never
/// restarted it and the auto-update hook never fired — the node just spun. A prompt
/// `process::exit` converts that dark window into a quick restart.
///
/// **Off by default.** It is enabled only by the real `freenet` binary
/// ([`enable_abort_on_fatal_listener_exit`]) so that simulation / integration tests
/// and library embedders never have a fatal listener exit kill their host process.
static ABORT_ON_FATAL_LISTENER_EXIT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Enable the #4549 fast-exit behaviour: a fatal (non-graceful) network event
/// listener exit will abort the process with [`FATAL_LISTENER_EXIT_CODE`] for a
/// prompt service-manager restart, rather than risk hanging in teardown. Call once
/// from the production node entry point. See [`ABORT_ON_FATAL_LISTENER_EXIT`].
pub fn enable_abort_on_fatal_listener_exit() {
    ABORT_ON_FATAL_LISTENER_EXIT.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether a network-event-listener exit error is a *graceful* shutdown (a clean,
/// intended exit) rather than a fatal wedge that warrants a process restart.
///
/// Graceful shutdown (`NodeEvent::Disconnect`, e.g. SIGTERM or auto-update) returns
/// [`EventLoopExitReason::GracefulShutdown`]; every other listener-exit error
/// (UDP-listener death, unexpected stream end, a handler/transport error) is fatal.
///
/// Public because the `freenet` binary must classify the SAME error with the SAME
/// predicate to choose its PROCESS EXIT CODE (#5227): this predicate already
/// reported "graceful" for a SIGTERM stop while `main` still fell through to
/// `eprintln!("Error: …")` + `std::process::exit(1)`, so a clean `systemctl stop`
/// logged `status=1/FAILURE` and the crash-loop rollback counted it as a crash.
///
/// **Necessary but NOT sufficient for a success exit.** `p2p_protoc` also raises
/// [`EventLoopExitReason::GracefulShutdown`] when a critical internal channel dies
/// (`ChannelCloseReason::{Bridge, Controller, Notification, OpExecution}`) — a
/// node-fatal fault nobody requested. This predicate is deliberately permissive
/// there, because its own job is only to suppress the #4549 force-exit; a caller
/// choosing an EXIT CODE must additionally confirm the stop was REQUESTED. See
/// `bin/freenet.rs::finish_run`.
pub fn listener_exit_is_graceful(err: &anyhow::Error) -> bool {
    err.downcast_ref::<EventLoopExitReason>()
        .is_some_and(|reason| matches!(reason, EventLoopExitReason::GracefulShutdown))
}

pub(crate) struct NodeP2P {
    pub(crate) op_manager: Arc<OpManager>,
    pub(super) conn_manager: P2pConnManager,
    pub(super) peer_id: Option<PeerId>,
    pub(super) is_gateway: bool,
    /// used for testing with deterministic location
    pub(super) location: Option<Location>,
    notification_channel: EventLoopNotificationsReceiver,
    client_wait_for_transaction: ContractHandlerChannel<WaitingResolution>,
    node_controller: tokio::sync::mpsc::Receiver<NodeEvent>,
    should_try_connect: bool,
    client_events_task: BoxFuture<'static, anyhow::Error>,
    contract_executor_task: BoxFuture<'static, anyhow::Error>,
    /// Abort handles for the detached client-events and contract-executor tasks.
    /// `run_node` selects on the tasks' result futures (which only *observe*
    /// completion); aborting via these handles on the way out is what actually
    /// stops the tasks, dropping their `op_manager` clones and the contract
    /// executor's redb `Database` handle.
    ///
    /// Aborting the client-events task tears down the WebSocket server through a
    /// load-bearing channel-close chain (NOT a direct drop): abort drops the
    /// `ClientEventsCombinator` → drops the per-slot `Sender` it holds →
    /// `client_fn`'s `rx.recv()` returns `None` → `client_fn` breaks its loop →
    /// drops the `WebSocketProxy` → the proxy's `AbortOnDrop` fires, aborting the
    /// detached `axum::serve` server + token-cleanup tasks. The "client_fn breaks
    /// on rx close" step is the load-bearing link.
    ///
    /// Without these aborts, those tasks keep running — and holding the redb file
    /// lock and the bound ports — after a graceful shutdown. See issue #4401.
    detached_task_aborts: Vec<tokio::task::AbortHandle>,
    initial_join_task: Option<JoinHandle<()>>,
    session_actor_task: JoinHandle<()>,
    result_router_task: JoinHandle<()>,
    /// Monitor for background tasks spawned during node construction (Ring, OpManager, etc.)
    background_task_monitor: BackgroundTaskMonitor,
    /// Per-node persisted daily and monthly transfer totals (#6375).
    transfer_totals: Arc<crate::transport::transfer_totals::SharedTransferTotals>,
}

/// Fires the node's shutdown teardown on *every* `run_node` exit path — both the
/// normal post-event-loop return and any early `?`/return during setup (e.g. a
/// failed initial join). Without a Drop-based guard the teardown only ran on the
/// happy path, so an early return would leave the detached executor task running
/// and the redb file lock held for the process lifetime (issue #4401).
///
/// On drop it:
///   1. triggers the ring's background-task shutdown token so the long-lived
///      `Ring::new` loops (governance reaper, interest heartbeat, connection
///      maintenance, telemetry) stop promptly instead of waiting out their
///      longest sleep (issue #4278),
///   2. aborts the stored detached task handles (executor + client-events, plus
///      the session-actor / result-router / initial-join / aggressive-connect
///      tasks once they exist), and
///   3. clears the ring's redb `Storage` clones via `clear_redb_storage()`.
///
/// ## Exhaustive redb `Arc<Database>` holder set (verified for #4401)
///
/// The redb file lock releases only once *all* of these drop. Aborting the
/// executor task drops (1)+(2); `clear_redb_storage()` drops (3)+(4):
///   1. `RuntimePool::shared_state_store` — the one shared `StateStore<Storage>`.
///   2. Each `Executor<Runtime>` in the pool's `runtimes` Vec — every executor's
///      contract/state/delegate/secret stores clone the same `Storage`.
///      Both (1) and (2) live inside `NetworkContractHandler`, which is owned by
///      the detached **contract-executor task** (`contract_executor_abort`).
///   3. `ring.hosting_manager.storage`.
///   4. `ring.broken_invariants.storage`.
///
/// The session-actor, result-router, client-events, and background-monitor tasks
/// hold channels / in-memory maps only — verified to hold **no** `Storage` /
/// `Arc<Database>` clone. If a future change moves a `Storage`/`Arc<Database>`
/// clone into any other long-lived task, it MUST either be aborted here or its
/// handle dropped on shutdown, or the lock will never release.
struct ShutdownTeardown {
    aborts: Vec<tokio::task::AbortHandle>,
    ring: Arc<crate::ring::Ring>,
    fired: bool,
}

impl ShutdownTeardown {
    fn new(aborts: Vec<tokio::task::AbortHandle>, ring: Arc<crate::ring::Ring>) -> Self {
        Self {
            aborts,
            ring,
            fired: false,
        }
    }

    /// Track an abort handle for a task spawned after the guard was created
    /// (e.g. the initial-join and aggressive-connect tasks).
    fn track(&mut self, handle: tokio::task::AbortHandle) {
        self.aborts.push(handle);
    }
}

impl Drop for ShutdownTeardown {
    fn drop(&mut self) {
        if self.fired {
            return;
        }
        self.fired = true;
        // Signal the Ring's long-lived background tasks (governance reaper,
        // interest heartbeat, connection maintenance, telemetry loops, etc.)
        // to stop. They race this token against their sleeps via
        // `tokio::select!`, so a graceful shutdown returns promptly instead of
        // waiting up to ~5 minutes for the longest outstanding sleep to elapse.
        // Unlike the abort handles below, these tasks are only *observed* by
        // the BackgroundTaskMonitor (their JoinHandles are consumed there, not
        // aborted), so the cancellation token is the mechanism that actually
        // stops them. See issue #4278.
        self.ring.trigger_shutdown();
        for abort in &self.aborts {
            abort.abort();
        }
        // Drop the ring's clones of the redb `Storage` handle so the only
        // remaining references live in the (now-aborted) executor task. These
        // are the hosting-metadata and broken-invariants persistence handles
        // wired in `NetworkContractHandler::build`.
        //
        // NOTE: lock release is ASYNCHRONOUS. `AbortHandle::abort()` only
        // *signals* cancellation — the executor task's redb clones drop when the
        // runtime next polls that task to completion, which can lag by any
        // in-flight `block_in_place` WASM execution. So the OS file lock is not
        // guaranteed free the instant `run_node` returns; a caller reopening the
        // same data dir should tolerate a brief delay (the #4401 regression test
        // polls up to 10s).
        self.ring.clear_redb_storage();
    }
}

impl NodeP2P {
    /// Aggressively wait for connections during startup to avoid on-demand delays.
    /// This is an associated function that can be spawned as a task to run concurrently
    /// with the event listener. Without the event listener running, connection
    /// handshakes won't be processed.
    async fn aggressive_initial_connections_impl(
        op_manager: &Arc<OpManager>,
        min_connections: usize,
    ) {
        tracing::info!(
            "Starting aggressive connection acquisition phase (target: {} connections)",
            min_connections
        );

        // For small networks, we want to ensure all nodes discover each other quickly
        // to avoid the 10+ second delays on first GET operations
        let start = tokio::time::Instant::now();
        let max_duration = Duration::from_secs(10);
        let mut last_connection_count = 0;

        while start.elapsed() < max_duration {
            // Cooperative yielding for CI environments with limited CPU cores
            // This is critical - the event listener needs CPU time to process handshakes
            tokio::task::yield_now().await;

            let current_connections = op_manager.ring.open_connections();

            // If we've reached our target, we're done
            if current_connections >= min_connections {
                tracing::info!(
                    "Reached minimum connections target: {}/{}",
                    current_connections,
                    min_connections
                );
                break;
            }

            // Log progress when connection count changes
            if current_connections != last_connection_count {
                tracing::info!(
                    "Connection progress: {}/{} (elapsed: {}s)",
                    current_connections,
                    min_connections,
                    start.elapsed().as_secs()
                );
                last_connection_count = current_connections;
            } else {
                tracing::debug!(
                    "Current connections: {}/{}, waiting for more peers (elapsed: {}s)",
                    current_connections,
                    min_connections,
                    start.elapsed().as_secs()
                );
            }

            // Check more frequently at the beginning to detect quick connections
            let sleep_duration = if start.elapsed() < Duration::from_secs(3) {
                Duration::from_millis(250)
            } else {
                Duration::from_millis(500)
            };
            tokio::time::sleep(sleep_duration).await;
        }

        let final_connections = op_manager.ring.open_connections();
        tracing::info!(
            "Aggressive connection phase complete. Final connections: {}/{} (took {}s)",
            final_connections,
            min_connections,
            start.elapsed().as_secs()
        );
    }

    pub(super) async fn run_node(mut self) -> anyhow::Result<Infallible> {
        // Record the start time for uptime tracking in shutdown event
        let start_time = tokio::time::Instant::now();

        // Install the shutdown teardown guard BEFORE any fallible setup so the
        // detached executor/client-events tasks are aborted and the ring's redb
        // `Storage` clones are dropped on EVERY exit path — including an early
        // `?` return (e.g. a failed initial join). The session-actor and
        // result-router abort handles are folded in too so those tasks don't
        // leak on an early return; later-spawned tasks (initial-join,
        // aggressive-connect) are added via `track`. See issue #4401.
        let mut teardown = {
            let mut aborts = std::mem::take(&mut self.detached_task_aborts);
            aborts.push(self.session_actor_task.abort_handle());
            aborts.push(self.result_router_task.abort_handle());
            ShutdownTeardown::new(aborts, self.op_manager.ring.clone())
        };

        // Initialize network status tracking for the connecting page diagnostics
        let gateway_addrs: std::collections::HashSet<std::net::SocketAddr> = self
            .conn_manager
            .gateways
            .iter()
            .filter_map(|g| g.socket_addr())
            .collect();
        super::network_status::init(
            self.conn_manager.listening_port(),
            gateway_addrs,
            crate::config::PCK_VERSION.to_string(),
        );
        super::network_status::record_listening_ip(self.conn_manager.listening_ip());
        // Wire the dashboard's subscription view directly to canonical
        // ring state so the panel doesn't drift the way the legacy
        // `record_subscription` mirror did.
        let ring = self.op_manager.ring.clone();
        super::network_status::set_subscription_provider(std::sync::Arc::new({
            let ring = ring.clone();
            move || ring.dashboard_subscription_snapshot()
        }));
        let unified_ring = self.op_manager.ring.clone();
        super::network_status::set_unified_hosting_provider(std::sync::Arc::new(move || {
            unified_ring.otel_unified_hosting_snapshot()
        }));
        // Same pattern for the contract ban list (#4302) — dashboard
        // reads the canonical `Ring::contract_ban_list` so the count
        // tile + entry list can't drift from a mirrored counter.
        let ban_list_ring = self.op_manager.ring.clone();
        super::network_status::set_ban_list_provider(std::sync::Arc::new(move || {
            ban_list_ring.dashboard_ban_list_snapshot()
        }));
        // Same pattern for the unified hosting snapshot (#6636) — the
        // dashboard reads the canonical hosting cache and solver diagnostics.
        let hosting_ring = self.op_manager.ring.clone();
        super::network_status::set_hosting_provider(std::sync::Arc::new(move || {
            hosting_ring.dashboard_hosting_snapshot()
        }));

        // Per-reason hosted-contract breakdown for the OTel exporter only
        // (count + state bytes per `HostingReason`). Kept off the ring-stats
        // provider above because that one runs on every dashboard HTTP
        // request and this is an O(hosted) walk under the cache read lock.
        let reason_ring = self.op_manager.ring.clone();
        super::network_status::set_hosting_reason_provider(std::sync::Arc::new(move || {
            reason_ring.hosted_by_reason()
        }));

        // Wire live upload cap + daily/monthly transfer totals providers using
        // `Weak` references so shutdown teardown drops `OpManager` and
        // `SharedTransferTotals` cleanly instead of pinning them in statics.
        let bw_op_manager = Arc::downgrade(&self.op_manager);
        super::network_status::set_bandwidth_control_provider(std::sync::Arc::new(move || {
            bw_op_manager
                .upgrade()
                .and_then(|om| om.live_bandwidth())
                .map(|ctrl| {
                    let state = ctrl.snapshot();
                    super::network_status::BandwidthControlSnapshot {
                        upload_cap_bytes_per_sec: state.upload_cap_bytes_per_sec,
                        recommended_min_bytes_per_sec: state.recommended_min_bytes_per_sec,
                        configurable: true,
                    }
                })
                .unwrap_or_default()
        }));
        let tel_op_manager = Arc::downgrade(&self.op_manager);
        super::network_status::set_telemetry_control_provider(std::sync::Arc::new(move || {
            tel_op_manager
                .upgrade()
                .and_then(|om| om.telemetry_control())
                .map(|ctrl| {
                    let state = ctrl.snapshot();
                    super::network_status::TelemetryControlSnapshot {
                        running_enabled: state.running_enabled,
                        saved_enabled: state.saved_enabled,
                        prompted: state.prompted,
                        restart_required: state.restart_required,
                        overridden_by_cli_or_env: state.overridden_by_cli_or_env,
                        configurable: true,
                    }
                })
                .unwrap_or_default()
        }));
        let weak_totals = Arc::downgrade(&self.transfer_totals);
        super::network_status::set_transfer_totals_provider(std::sync::Arc::new(move || {
            weak_totals
                .upgrade()
                .map(|totals| totals.snapshot())
                .unwrap_or_default()
        }));

        let ring_stats = self.op_manager.ring.clone();
        super::network_status::set_ring_stats_provider(std::sync::Arc::new(move || {
            let (peer_id, own_pub_key) = {
                let pk = ring_stats.connection_manager.own_location();
                let key_bytes = pk.pub_key().as_bytes();
                let peer_id = pk.pub_key().to_string(); // 12-byte Display
                let own_pub_key = bs58::encode(key_bytes).into_string(); // full 32-byte
                (peer_id, own_pub_key)
            };
            let rate_limiter = &ring_stats.update_rate_limiter;
            let cm = &ring_stats.connection_manager;
            let succ = cm.nearest_lattice_neighbor_dist(true);
            let pred = cm.nearest_lattice_neighbor_dist(false);
            let (probes_issued, probe_improvements) = cm.lattice_probe_stats();
            super::network_status::RingStatsSnapshot {
                connection_count: cm.connection_count() as u32,
                hosted_contracts: ring_stats.hosting_contracts_count() as u32,
                peer_id,
                own_pub_key,
                updates_accepted: rate_limiter.accepted_total(),
                updates_rate_limited: rate_limiter.rejected_total(),
                updates_capacity_dropped: rate_limiter.capacity_rejected_total(),
                updates_capacity_evicted: rate_limiter.capacity_evicted_total(),
                updates_sender_budget_dropped: rate_limiter.new_pair_budget_rejected_total(),
                updates_sender_budget_unmetered: rate_limiter.new_pair_budget_untracked_total(),
                updates_merge_budget_dropped: ring_stats.contract_merge_budget.dropped_total(),
                updates_merge_budget_unmetered: ring_stats.contract_merge_budget.untracked_total(),
                broken_invariant_detections: ring_stats.broken_invariant_detections(),
                lattice_has_successor: succ.is_some(),
                lattice_has_predecessor: pred.is_some(),
                lattice_successor_distance: succ,
                lattice_predecessor_distance: pred,
                lattice_probes_issued: probes_issued,
                lattice_probe_improvements: probe_improvements,
                leaves_served: cm.leaf_count() as u32,
                is_leaf: cm.is_leaf_node(),
            }
        }));

        // Emit peer startup event
        if let Some(event) = crate::tracing::NetEventLog::peer_startup(
            &self.op_manager.ring,
            crate::config::PCK_VERSION.to_string(),
        ) {
            use either::Either;
            self.op_manager
                .ring
                .register_events(Either::Left(event))
                .await;
            tracing::info!(
                version = crate::config::PCK_VERSION,
                is_gateway = self.op_manager.ring.is_gateway(),
                "Peer startup event emitted"
            );
        }

        if self.should_try_connect {
            let join_handle = connect::initial_join_procedure(
                self.op_manager.clone(),
                &self.conn_manager.gateways,
            )
            .await?;
            self.initial_join_task = Some(join_handle);

            // Note: We don't run aggressive_initial_connections here because
            // the event listener hasn't started yet. The connect requests from
            // initial_join_procedure are queued but won't be processed until
            // the event listener runs. Instead, we'll run the aggressive
            // connection phase concurrently with the event listener below.
        }

        // The initial-join task (spawned above when connecting) outlives this
        // setup phase too; fold its abort handle into the teardown guard so an
        // early return below also stops it. The `JoinHandle` itself is detached
        // (dropping it does not cancel the task) — the guard's abort handle is
        // what tears it down.
        if let Some(join_handle) = self.initial_join_task.take() {
            teardown.track(join_handle.abort_handle());
        }

        // Spawn aggressive connection task to run concurrently with event listener.
        // This is needed because connection handshakes are processed by the event
        // listener, so we can't block waiting for connections before it starts.
        if self.should_try_connect {
            let op_manager = self.op_manager.clone();
            let min_connections = op_manager.ring.connection_manager.min_connections;
            let aggressive_conn_task = GlobalExecutor::spawn(async move {
                Self::aggressive_initial_connections_impl(&op_manager, min_connections).await;
            });
            teardown.track(aggressive_conn_task.abort_handle());
        }

        let f = self.conn_manager.run_event_listener(
            self.op_manager.clone(),
            self.client_wait_for_transaction,
            self.notification_channel,
            self.node_controller,
        );

        // Monitor spawned infrastructure tasks (session actor, result router).
        // If any of these panics or exits unexpectedly, the node runs degraded with no
        // logs or detection. Combine into a single future that produces an error.
        // Their abort handles already live in the teardown guard (folded in at
        // the top of `run_node`), so the JoinHandles can be moved into the future
        // here without losing the ability to cancel them on shutdown.
        let infra_monitor = {
            let mut session_handle = self.session_actor_task;
            let mut router_handle = self.result_router_task;
            async move {
                fn join_result_to_error(
                    name: &str,
                    r: Result<(), tokio::task::JoinError>,
                ) -> anyhow::Error {
                    match r {
                        Err(e) if e.is_panic() => anyhow::anyhow!("{name} panicked: {e}"),
                        Err(e) => anyhow::anyhow!("{name} task failed: {e}"),
                        Ok(()) => anyhow::anyhow!("{name} exited unexpectedly"),
                    }
                }
                let e: anyhow::Error = tokio::select! {
                    biased;
                    r = &mut session_handle => join_result_to_error("Session actor", r),
                    r = &mut router_handle => join_result_to_error("Result router", r),
                };
                e
            }
        };

        // Monitor background tasks registered during node construction
        // (Ring maintenance, garbage cleanup, etc.)
        let background_monitor = self.background_task_monitor.wait_for_any_exit();

        let result = crate::deterministic_select! {
            r = f => {
               let Err(e) = r;
               // #4549: on a fatal (non-graceful) listener exit, abort the process
               // immediately rather than risk hanging in the teardown/return path
               // below (in production the node sat network-dead and spun for ~37min
               // before finally exiting, so systemd never restarted it). A graceful
               // shutdown (Disconnect / SIGTERM / auto-update) must still fall through
               // to the clean teardown. Gated so only the real binary force-exits.
               if !listener_exit_is_graceful(&e)
                   && ABORT_ON_FATAL_LISTENER_EXIT.load(std::sync::atomic::Ordering::Relaxed)
               {
                   // #4551: pick 42 (non-failure, fires the auto-update self-heal
                   // hook) for a node that ran healthily before dying, vs the counted
                   // FAST_CRASH_EXIT_CODE for a fast crash / boot-wedge so a tight loop
                   // trips the unit's StartLimitBurst and is stopped instead of looping.
                   // The fast-crash code is emitted only when the binary opted in (a
                   // regenerated systemd unit that handles 45); otherwise 42 is kept so
                   // an old unit / the mac/Windows run-wrapper still self-heals.
                   let uptime = start_time.elapsed();
                   let exit_code = listener_exit_code(
                       &e,
                       uptime,
                       EMIT_FAST_CRASH_EXIT_CODE.load(std::sync::atomic::Ordering::Relaxed),
                   );
                   // #5940: a supervised gateway restarting to restore QUIC
                   // takes this same exit, but it is planned, so it is not
                   // logged as a failure.
                   //
                   // With no UDP to fall back to this exit leaves the node with
                   // no transport, so the update check runs first (bounded; a
                   // no-op while UDP exists, `transport::quic::fatal_exit`).
                   // Only for the transport-fatal cause: any other listener
                   // fault keeps its immediate exit.
                   if let Some(restart) = e.downcast_ref::<crate::transport::GatewayQuicRestart>() {
                       crate::transport::quic::fatal_exit::check_before_exit(restart.reason).await;
                   }
                   exit_for_gateway_quic_restart(&e, exit_code, uptime);
                   eprintln!("CRITICAL: Network event listener exited (fatal): {e}");
                   tracing::error!(
                       error = %e,
                       exit_code,
                       uptime_secs = uptime.as_secs(),
                       fast_crash = exit_code == FAST_CRASH_EXIT_CODE,
                       "Network event listener exited unexpectedly; forcing immediate process \
                        exit so the service manager restarts the node promptly and (for a \
                        long-uptime exit) the auto-update hook can fire (avoids the \
                        wedged-but-alive dark window, #4549; crash-loop bounding, #4551)"
                   );
                   std::process::exit(exit_code);
               }
               eprintln!("CRITICAL: Network event listener exited: {e}");
               tracing::error!("Network event listener exited: {}", e);
               Err(e)
            },
            e = self.client_events_task => {
                eprintln!("CRITICAL: Client events task exited: {e}");
                tracing::error!("Client events task exited: {:?}", e);
                Err(e)
            },
            e = self.contract_executor_task => {
                eprintln!("CRITICAL: Contract executor task exited: {e}");
                tracing::error!("Contract executor task exited: {:?}", e);
                Err(e)
            },
            e = infra_monitor => {
                eprintln!("CRITICAL: Infrastructure task exited: {e}");
                tracing::error!("Infrastructure task exited: {:?}", e);
                Err(e)
            },
            e = background_monitor => {
                eprintln!("CRITICAL: Background task exited: {e}");
                tracing::error!("Background task exited: {:?}", e);
                // #6184 backstop: a task killed by a quinn driver panic (the
                // accept loop polled on another worker in the moment before
                // Down) exits as the endpoint death does, 42, recorded once in
                // the breaker marker, not as a crash the rollback counts.
                if ABORT_ON_FATAL_LISTENER_EXIT.load(std::sync::atomic::Ordering::Relaxed)
                    && crate::transport::quic::liveness::driver_death_restart(
                        crate::transport::quic::breaker::note_endpoint_down_exit_once,
                    )
                    .await
                {
                    let restart = anyhow::Error::new(crate::transport::GatewayQuicRestart {
                        reason: "its QUIC endpoint died",
                    });
                    crate::transport::quic::fatal_exit::check_before_exit("its QUIC endpoint died").await;
                    exit_for_gateway_quic_restart(
                        &restart,
                        QUIC_RESTART_EXIT_CODE,
                        start_time.elapsed(),
                    );
                }
                Err(e)
            },
        };

        // Tear down the detached executor + client-events tasks and clear the
        // ring's redb `Storage` clones (issue #4401).
        //
        // `deterministic_select!` above only *observed* one of these futures
        // completing — the other detached tasks are still running on the
        // process-wide `GlobalExecutor`. Until they stop they keep their
        // `op_manager` clones, the `ClientEventsCombinator` (which, via the
        // channel-close chain documented on `detached_task_aborts`, owns the
        // WebSocket `axum::serve` server), and the contract executor's redb
        // `Database` handle alive — so a graceful shutdown would leave the
        // on-disk redb file locked and a stale WS server answering requests.
        //
        // The teardown now runs through `ShutdownTeardown::drop`, which also
        // fires on any early `?`/return during setup above. Fire it explicitly
        // here (idempotent) so the tasks are aborted and the redb `Storage`
        // clones dropped BEFORE we emit the shutdown event below, preserving the
        // original ordering on the happy path. Lock release is asynchronous (see
        // the guard's docs): abort only signals, so the executor task's redb
        // clones drop when the runtime next polls it to completion.
        drop(teardown);

        // Flush any unsaved daily/monthly transfer totals on shutdown (#6375)
        // via `spawn_blocking` after awaiting any in-flight periodic flush.
        self.transfer_totals.flush_async().await;

        // Emit peer shutdown event
        let (graceful, reason) = match &result {
            Ok(_) => (true, None),
            Err(e) => (false, Some(e.to_string())),
        };
        if let Some(event) = crate::tracing::NetEventLog::peer_shutdown(
            &self.op_manager.ring,
            graceful,
            reason.clone(),
            start_time,
        ) {
            use either::Either;
            self.op_manager
                .ring
                .register_events(Either::Left(event))
                .await;
            tracing::info!(
                graceful,
                reason = reason.as_deref().unwrap_or("clean exit"),
                uptime_secs = start_time.elapsed().as_secs(),
                "Peer shutdown event emitted"
            );
        }

        result
    }

    /// Build a new node and return it along with a shutdown sender.
    ///
    /// The shutdown sender can be used to trigger graceful shutdown by sending
    /// `NodeEvent::Disconnect`.
    pub(crate) async fn build<CH, const CLIENTS: usize, ER>(
        config: NodeConfig,
        clients: [BoxedClient; CLIENTS],
        event_register: ER,
        ch_builder: CH::Builder,
    ) -> anyhow::Result<(Self, tokio::sync::mpsc::Sender<NodeEvent>)>
    where
        CH: ContractHandler + Send + 'static,
        ER: NetEventRegister + Clone,
    {
        let channel_capacity = config.config.network_api.event_loop_channel_capacity;
        let (notification_channel, notification_tx) =
            event_loop_notification_channel_with_capacity(channel_capacity);
        let (mut ch_outbound, ch_inbound, wait_for_event) = contract::contract_handler_channel();
        let (client_responses, cli_response_sender) = contract::client_responses_channel();

        // Prepare session adapter channel for actor-based client management
        let (session_tx, session_rx) = tokio::sync::mpsc::channel(1000);

        // Install session adapter in contract handler
        ch_outbound.with_session_adapter(session_tx.clone());

        // Create result router channel for dual-path result delivery
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(1000);

        // Spawn Session Actor
        use crate::client_events::session_actor::SessionActor;
        let session_actor = SessionActor::new(session_rx, cli_response_sender.clone());
        let session_actor_task = GlobalExecutor::spawn(async move {
            tracing::info!("Session actor starting");
            session_actor.run().await;
            tracing::warn!("Session actor stopped");
        });

        // Spawn ResultRouter task
        use crate::client_events::result_router::ResultRouter;
        let router = ResultRouter::new(result_router_rx, session_tx.clone());
        let result_router_task = GlobalExecutor::spawn(async move {
            tracing::info!("Result router starting");
            router.run().await;
            tracing::warn!("Result router stopped");
        });

        tracing::info!("Actor-based client management infrastructure installed with result router");

        let background_task_monitor = BackgroundTaskMonitor::new();
        // Phase 1 / Phase 1.5 of the outer-loop rate-controller RFC
        // (#4074): start the cross-connection RTT shadow aggregator
        // and the out-of-band reference-path probe. Both are pure
        // observation — never read by the production data path.
        //
        // The local peer id is tagged onto every emitted event so the
        // collector can disaggregate samples by reporting node. We
        // construct it as `PeerId::new(pub_key, addr).to_string()` to
        // match the *format* used by other OTLP events (set elsewhere
        // from `KnownPeerKeyLocation::Display`).
        //
        // A non-gateway node does not know its external `own_addr` at
        // build time, so the id starts with the listener address
        // (typically `0.0.0.0:<port>`). The emitters hold a
        // `TelemetryPeerId` handle and read it per emission, so once
        // `ConnectionManager` learns the external address the id
        // follows it.
        //
        // Gate shadow telemetry and OTLP rollup tasks on telemetry being
        // enabled outside test environments (`telemetry-enabled = false` or
        // `--id` causes `TelemetryReporter::new` to return `None` and
        // `send_standalone_event_with_peer_id` to drop events). Reference-ping
        // also requires explicit opt-in because it issues real UDP DNS queries
        // at 1Hz.
        //
        // `reference_ping_enabled` defaults to `false`; production
        // gateway configs set it to `true` via
        // `telemetry.reference-ping-enabled = true` in the config
        // file (or `FREENET_REFERENCE_PING_ENABLED=true`). This keeps
        // CI integration tests (which build `NodeConfig` directly
        // without `--id`, so `is_test_environment` stays false) from
        // accidentally firing DNS traffic and perturbing
        // timing-sensitive multi-node tests. It also avoids
        // surprising opt-out operators with default Cloudflare hits.
        let shadow_telemetry_enabled =
            config.config.telemetry.enabled && !config.config.telemetry.is_test_environment;
        let reference_ping_enabled =
            shadow_telemetry_enabled && config.config.telemetry.reference_ping_enabled;
        // Phase 1.6 OS-interface-tx probe (#4074): same opt-in gating as
        // reference-ping (telemetry on + not a test env + flag set). It
        // reads /proc/net/dev at 1Hz, so it must not fire on dev machines
        // or in CI by default.
        let iface_tx_enabled = shadow_telemetry_enabled && config.config.telemetry.iface_tx_enabled;
        // A handle, not a string: a non-gateway node learns its external
        // address only after joining, and the long-running emitters below read
        // the current id on every emission. The one-shot startup events
        // (`auto_update_state`, `quic_breaker_start`) take a snapshot, which is
        // the id the node had when they fired.
        let local_peer_id = config.local_peer_id();
        // Cloned up front: `local_peer_id` is moved into the iface-tx spawn
        // below, but the payload-mix aggregator is spawned later (it needs
        // `op_manager`, which does not exist yet).
        let payload_mix_peer_id = local_peer_id.clone();
        // Load per-node persisted daily/monthly transfer totals on a blocking
        // thread before starting the 1 Hz bandwidth sampler that feeds them (#6375).
        let transfer_totals = crate::transport::transfer_totals::SharedTransferTotals::load_async(
            config.config.data_dir().join("transfer_totals.json"),
            crate::transport::TRANSPORT_METRICS.cumulative_bytes_sent(),
            crate::transport::TRANSPORT_METRICS.cumulative_bytes_received(),
        )
        .await;
        // Single coalesced 1 Hz task driving dashboard bandwidth history,
        // transfer totals, and (when telemetry is active) the three shadow
        // telemetry aggregators (RTT, demand, outbound-class).
        let telemetry_sampler_abort = spawn_telemetry_and_bandwidth_sampler(
            local_peer_id.clone(),
            shadow_telemetry_enabled,
            Some(Arc::downgrade(&transfer_totals)),
            &background_task_monitor,
        );
        if reference_ping_enabled {
            crate::transport::reference_ping::spawn_reference_ping(
                local_peer_id.clone(),
                crate::transport::reference_ping::DEFAULT_REFERENCE_TARGET,
                &background_task_monitor,
            );
        }
        if iface_tx_enabled {
            crate::transport::shadow_iface_tx::spawn_iface_tx_monitor(
                local_peer_id,
                &background_task_monitor,
            );
        }
        let connection_manager = ConnectionManager::new(&config);
        let op_manager = Arc::new(OpManager::new(
            notification_tx,
            ch_outbound,
            &config,
            event_register.clone(),
            connection_manager,
            result_router_tx,
            &background_task_monitor,
        )?);
        op_manager.ring.attach_op_manager(&op_manager);
        op_manager.set_telemetry_control(Arc::new(
            crate::tracing::telemetry::TelemetryControl::new(
                shadow_telemetry_enabled,
                config.config.telemetry.saved_enabled,
                config.config.telemetry.prompted,
                config.config.telemetry.overridden_by_cli_or_env,
                Some(config.config.config_file_dir()),
            ),
        ));

        // Fan-out payload-mix (#3335) and outbound message-kind (#4956)
        // rollups: pure OTLP-only periodic emitters backed by strictly bounded
        // per-node accumulators on `op_manager`. Only spawned when telemetry
        // is enabled outside test environments so disabled peers do not carry
        // idle rollup timer tasks.
        if shadow_telemetry_enabled {
            crate::node::network_bridge::broadcast_payload_mix::spawn_payload_mix_aggregator(
                op_manager.payload_mix.clone(),
                payload_mix_peer_id.clone(),
                &background_task_monitor,
            );
            crate::node::network_bridge::outbound_message_mix::spawn_outbound_mix_aggregator(
                op_manager.outbound_mix.clone(),
                payload_mix_peer_id,
                &background_task_monitor,
            );
        }

        // `auto_update_state` (#5975): the updater's state as the binary read
        // it at startup, once per start. Sending is a no-op unless the
        // telemetry reporter (built with the node config) is enabled.
        if let Some(state) = super::network_status::auto_update_state() {
            crate::tracing::telemetry::send_standalone_event_with_peer_id(
                "auto_update_state",
                &config.local_peer_id().get(),
                state,
            );
        }

        // `join_versions` (#5940): hourly versions of gateway joiners and live
        // neighbours. Only with telemetry on, since it exists to be uploaded.
        crate::transport::join_versions::spawn_join_versions_reporter_if_enabled(
            &config.config.telemetry,
            config.local_peer_id(),
            op_manager.ring.connection_manager.clone(),
            &background_task_monitor,
        );

        let contract_handler = CH::build(ch_inbound, op_manager.clone(), ch_builder)
            .await
            .map_err(|e| anyhow::anyhow!(e))?;

        let conn_manager = P2pConnManager::build(
            &config,
            op_manager.clone(),
            event_register,
            &background_task_monitor,
        )
        .await?;

        // `quic_breaker_start` (#6151): what the QUIC crash-loop breaker
        // decided at this start (`P2pConnManager::build` runs it), once per
        // start, including, on a unix peer, what the legacy exit-status rule
        // would have decided. Sending is a no-op unless telemetry is enabled.
        if let Some(report) = crate::transport::quic::breaker::take_start_report() {
            crate::tracing::telemetry::send_standalone_event_with_peer_id(
                "quic_breaker_start",
                &config.local_peer_id().get(),
                report.to_json(),
            );
        }

        let parent_span = tracing::Span::current();
        let contract_executor_handle = GlobalExecutor::spawn({
            let task = async move {
                tracing::info!("Contract executor task starting");
                let result = contract::contract_handling(
                    contract_handler,
                    crate::contract::user_input::dashboard_prompter_for(&config.config.ws_api),
                )
                .await;
                match &result {
                    Ok(_) => tracing::warn!("Contract executor task exiting normally (unexpected)"),
                    Err(e) => tracing::error!("Contract executor task exiting with error: {e}"),
                }
                result
            };
            task.instrument(tracing::info_span!(parent: parent_span.clone(), "contract_handling"))
        });
        // Retain the abort handle so shutdown can stop the executor task and
        // drop its redb `Database` clone (issue #4401).
        let contract_executor_abort = contract_executor_handle.abort_handle();
        let contract_executor_task = contract_executor_handle
            .map(|r| match r {
                Ok(Err(e)) => anyhow::anyhow!("Error in contract handling task: {e}"),
                Ok(Ok(_)) => anyhow::anyhow!("Contract handling task exited unexpectedly"),
                Err(e) => anyhow::anyhow!(e),
            })
            .boxed();
        // Wire each client proxy's HTTP layer to this node's op_manager BEFORE
        // the combinator consumes them (the combinator moves each boxed client
        // into a spawned task, after which it can no longer be reached). Only
        // the HTTP/WS proxies act on this — it routes the hosted-mode export
        // endpoint to the executor (P3-live of #4381). Per-node, so concurrent
        // in-process nodes never clobber each other.
        for client in clients.iter() {
            // Pass `Arc<OpManager>` behind `&dyn Any` (the trait keeps the
            // `pub(crate)` OpManager out of its public signature; the proxy
            // downcasts).
            client.set_op_manager(&op_manager as &dyn std::any::Any);
        }
        // Slot 0 = HTTP client API, Slot 1 = WebSocket proxy (from serve_client_api).
        let clients = ClientEventsCombinator::new(clients).with_slot_names(&["http", "websocket"]);
        // Create node controller channel with capacity for shutdown signal
        // We clone the sender to return it for external shutdown triggering
        let (node_controller_tx, node_controller_rx) = tokio::sync::mpsc::channel(1);
        let shutdown_tx = node_controller_tx.clone();
        let client_events_handle = GlobalExecutor::spawn({
            let op_manager_clone = op_manager.clone();
            let task = async move {
                tracing::info!("Client events task starting");
                let result = client_event_handling(
                    op_manager_clone,
                    clients,
                    client_responses,
                    node_controller_tx,
                )
                .await;
                tracing::warn!("Client events task exiting (unexpected)");
                result
            };
            task.instrument(tracing::info_span!(parent: parent_span, "client_event_handling"))
        });
        // Retain the abort handle so shutdown can stop this task and drop the
        // `ClientEventsCombinator` it owns. That drops the combinator's per-slot
        // `Sender`, which closes `client_fn`'s `rx`; `client_fn` then breaks its
        // loop and drops the `WebSocketProxy`, whose `AbortOnDrop` tears down the
        // detached `axum::serve` server + token-cleanup tasks (issue #4401). See
        // `detached_task_aborts` for the full channel-close chain.
        let client_events_abort = client_events_handle.abort_handle();
        let client_events_task = client_events_handle
            .map(|r| match r {
                Ok(_) => anyhow::anyhow!("Client event handling task exited unexpectedly"),
                Err(e) => anyhow::anyhow!(e),
            })
            .boxed();

        Ok((
            NodeP2P {
                conn_manager,
                notification_channel,
                client_wait_for_transaction: wait_for_event,
                op_manager,
                node_controller: node_controller_rx,
                should_try_connect: config.should_connect,
                peer_id: None, // PeerId removed - using PeerKeyLocation instead
                is_gateway: config.is_gateway,
                location: config.location,
                client_events_task,
                contract_executor_task,
                detached_task_aborts: vec![
                    client_events_abort,
                    contract_executor_abort,
                    telemetry_sampler_abort,
                ],
                initial_join_task: None,
                session_actor_task,
                result_router_task,
                background_task_monitor,
                transfer_totals,
            },
            shutdown_tx,
        ))
    }
}

/// Spawn the single coalesced 1 Hz task that drives dashboard bandwidth
/// history, persisted transfer totals, and (when `shadow_telemetry_enabled`)
/// the three shadow telemetry aggregators (`RttAggregator`, `DemandAggregator`,
/// `OutboundClassAggregator`).
///
/// Tick 0 fires immediately to record the initial bandwidth baseline and align
/// the shadow aggregators' starting counters; subsequent ticks run once per
/// [`crate::transport::bandwidth_history::SAMPLE_INTERVAL`]. Registered with
/// [`BackgroundTaskMonitor`]; the returned `AbortHandle` is stored in
/// `detached_task_aborts` so `ShutdownTeardown` aborts it when `run_node` exits.
fn spawn_telemetry_and_bandwidth_sampler(
    local_peer_id: crate::tracing::telemetry::TelemetryPeerId,
    shadow_telemetry_enabled: bool,
    transfer_totals: Option<
        std::sync::Weak<crate::transport::transfer_totals::SharedTransferTotals>,
    >,
    monitor: &BackgroundTaskMonitor,
) -> tokio::task::AbortHandle {
    let handle = tokio::spawn(run_telemetry_and_bandwidth_sampler(
        &crate::transport::bandwidth_history::BANDWIDTH_HISTORY,
        local_peer_id,
        shadow_telemetry_enabled,
        transfer_totals,
    ));
    let abort_handle = handle.abort_handle();
    monitor.register("telemetry_and_bandwidth_sampler", handle);
    abort_handle
}

/// Core 1 Hz sampler loop parameterized over `history` so paused-time unit
/// tests can drive an isolated [`SharedBandwidthHistory`] without mutating the
/// process-wide `BANDWIDTH_HISTORY` static.
async fn run_telemetry_and_bandwidth_sampler(
    history: &crate::transport::bandwidth_history::SharedBandwidthHistory,
    local_peer_id: crate::tracing::telemetry::TelemetryPeerId,
    shadow_telemetry_enabled: bool,
    transfer_totals: Option<
        std::sync::Weak<crate::transport::transfer_totals::SharedTransferTotals>,
    >,
) {
    let mut ticker = tokio::time::interval(crate::transport::bandwidth_history::SAMPLE_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // Immediate first tick: seed bandwidth history baseline and align
    // shadow aggregators without emitting a zero-interval sample.
    ticker.tick().await;
    crate::transport::bandwidth_history::sample_once_into(history, transfer_totals.as_ref());
    let mut shadow = shadow_telemetry_enabled.then(|| {
        (
            crate::transport::rolling_rtt_stats::RttAggregator::new(),
            crate::transport::shadow_demand::DemandAggregator::new(),
            crate::transport::shadow_demand::OutboundClassAggregator::new(),
        )
    });

    loop {
        ticker.tick().await;
        crate::transport::bandwidth_history::sample_once_into(history, transfer_totals.as_ref());
        if let Some((rtt, demand, outbound_class)) = &mut shadow {
            rtt.tick(&local_peer_id);
            demand.tick(&local_peer_id);
            outbound_class.tick(&local_peer_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #5975: `NodeP2P::build` sends the `auto_update_state` event the binary
    /// recorded at startup. Deleting the send, or sending a different event
    /// name or payload, silently ends the report with every test still green.
    #[test]
    fn build_sends_the_recorded_auto_update_state() {
        let all = include_str!("p2p_impl.rs");
        let production = &all[..all
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("test module not located; this pin cannot verify anything")];
        let code: String = production
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let start = code
            .find("pub(crate) async fn build<")
            .expect("NodeP2P::build not found");
        let (build, _) = code[start..]
            .split_once("\n    }\n")
            .expect("could not locate the end of NodeP2P::build");
        let squeezed: String = build.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            squeezed.contains(
                "iflet Some(state)=super::network_status::auto_update_state()"
                    .replace(' ', "")
                    .as_str()
            ),
            "build must read the state the binary recorded"
        );
        assert!(
            squeezed.contains(
                "send_standalone_event_with_peer_id(\"auto_update_state\",&config.local_peer_id().get(),state,)"
            ),
            "build must send it as the `auto_update_state` event with that state"
        );
    }

    /// #6151: `NodeP2P::build` sends what the crash-loop breaker decided as
    /// the `quic_breaker_start` event, after `P2pConnManager::build` (which
    /// runs the breaker), so the report exists when it is taken.
    #[test]
    fn build_sends_the_quic_breaker_start_report_after_the_breaker_ran() {
        let all = include_str!("p2p_impl.rs");
        let production = &all[..all
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("test module not located; this pin cannot verify anything")];
        let code: String = production
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let start = code
            .find("pub(crate) async fn build<")
            .expect("NodeP2P::build not found");
        let (build, _) = code[start..]
            .split_once("\n    }\n")
            .expect("could not locate the end of NodeP2P::build");
        let squeezed: String = build.chars().filter(|c| !c.is_whitespace()).collect();
        let at = |needle: &str| {
            squeezed
                .find(needle)
                .unwrap_or_else(|| panic!("NodeP2P::build must contain {needle}"))
        };
        let breaker_ran = at("letconn_manager=P2pConnManager::build(");
        let taken = at(
            "iflet Some(report)=crate::transport::quic::breaker::take_start_report()"
                .replace(' ', "")
                .as_str(),
        );
        let sent = at(
            "send_standalone_event_with_peer_id(\"quic_breaker_start\",&config.local_peer_id().get(),report.to_json(),)",
        );
        assert!(breaker_ran < taken && taken < sent);
    }

    /// #4549: the fast-exit watchdog (`process::exit(42)` on a fatal listener exit)
    /// is gated by `listener_exit_is_graceful`. A regression in this predicate is
    /// dangerous in BOTH directions: classifying a graceful shutdown as fatal would
    /// force-exit the process on every clean SIGTERM / auto-update (turning exit 0
    /// into a spurious exit-42 + auto-update on every stop); classifying a real
    /// wedge as graceful would leave the node spinning network-dead (the bug we are
    /// fixing). Pin both directions.
    #[test]
    fn listener_exit_graceful_classification() {
        // Graceful shutdown (NodeEvent::Disconnect via SIGTERM / auto-update).
        assert!(
            listener_exit_is_graceful(&EventLoopExitReason::GracefulShutdown.into()),
            "GracefulShutdown must be treated as a clean exit (no force-exit)"
        );

        // Unexpected stream end is fatal — the node must fast-exit and restart.
        assert!(
            !listener_exit_is_graceful(&EventLoopExitReason::UnexpectedStreamEnd.into()),
            "UnexpectedStreamEnd must be treated as a fatal wedge"
        );

        // Arbitrary listener errors (UDP-listener death, handler/transport errors)
        // are all fatal.
        assert!(!listener_exit_is_graceful(&anyhow::anyhow!(
            "UDP listen task exited unexpectedly — transport layer is dead"
        )));

        // The real #4549 production error is the TYPED
        // `ContractError::NoEvHandlerResponse` (not a string stand-in) — it must
        // also classify as fatal so the wedge triggers a restart.
        assert!(!listener_exit_is_graceful(
            &crate::contract::ContractError::NoEvHandlerResponse.into()
        ));
    }

    /// The fast-exit flag must be OFF by default so simulation / integration tests
    /// and library embedders never have a fatal listener exit kill their process.
    /// Only the real binary opts in via `enable_abort_on_fatal_listener_exit`.
    #[test]
    fn fatal_listener_fast_exit_is_opt_in() {
        // NOTE: deliberately does NOT call `enable_abort_on_fatal_listener_exit()`
        // (a process-global flip would affect other tests in the same binary).
        assert!(
            !ABORT_ON_FATAL_LISTENER_EXIT.load(std::sync::atomic::Ordering::Relaxed),
            "fatal-listener fast-exit must be opt-in (off unless the binary enables it)"
        );
        // #4551: the distinct fast-crash exit code (45) must ALSO be opt-in — off
        // unless the binary detects a 45-aware systemd unit. A default-on flip would
        // emit 45 under the mac/Windows wrapper or an old unit, losing the exit-42
        // self-heal.
        assert!(
            !EMIT_FAST_CRASH_EXIT_CODE.load(std::sync::atomic::Ordering::Relaxed),
            "fast-crash exit code must be opt-in (off unless the binary enables it)"
        );
        assert_eq!(
            FATAL_LISTENER_EXIT_CODE, 42,
            "must match EXIT_CODE_UPDATE_NEEDED so the systemd ExecStopPost auto-update \
             hook fires on a wedge"
        );
    }

    /// #4551: the fast-crash exit code must be distinct from the update code so the
    /// systemd unit's `SuccessExitStatus=42 43` does NOT whitelist it — otherwise a
    /// boot-wedge loop would be treated as a clean exit and never trip
    /// `StartLimitBurst`. Also pin that it does not collide with the other declared
    /// exit codes (43 = already-running, 44 = bundle-update-staged).
    #[test]
    fn fast_crash_exit_code_is_distinct_and_counted() {
        assert_eq!(
            FAST_CRASH_EXIT_CODE, 45,
            "fast-crash code is 45 (45 must stay OUT of the unit's SuccessExitStatus \
             so it counts toward StartLimitBurst)"
        );
        assert_ne!(
            FAST_CRASH_EXIT_CODE, FATAL_LISTENER_EXIT_CODE,
            "a fast crash must NOT reuse the non-failure update code 42"
        );
        // 43 = EXIT_CODE_ALREADY_RUNNING (RestartPreventExitStatus), 44 =
        // EXIT_CODE_BUNDLE_UPDATE_STAGED. The fast-crash code must avoid both.
        assert_ne!(
            FAST_CRASH_EXIT_CODE, 43,
            "must not collide with already-running (43)"
        );
        assert_ne!(
            FAST_CRASH_EXIT_CODE, 44,
            "must not collide with bundle-update-staged (44)"
        );
    }

    /// #6184: the background monitor's arm in `run_node` exits like the
    /// listener's planned restart when `driver_death_restart` says a quinn
    /// driver panic killed the task (tested in `quic::tests`); this pins that
    /// the arm calls it and takes the forced exit with the QUIC restart code.
    #[test]
    fn the_background_monitor_arm_exits_as_an_endpoint_death() {
        let src = include_str!("p2p_impl.rs");
        let arm = &src[src.find("e = background_monitor => {").expect("the arm")..];
        let arm = &arm[..arm.find("Err(e)\n").expect("the arm's end")];
        let flat: String = arm.split_whitespace().collect();
        for needle in [
            "ABORT_ON_FATAL_LISTENER_EXIT.load(std::sync::atomic::Ordering::Relaxed)&&crate::transport::quic::liveness::driver_death_restart(crate::transport::quic::breaker::note_endpoint_down_exit_once,).await",
            "exit_for_gateway_quic_restart(&restart,QUIC_RESTART_EXIT_CODE,start_time.elapsed(),);",
        ] {
            assert!(flat.contains(needle), "missing {needle} in {arm}");
        }
    }

    /// #5940: a gateway's deliberate restart to restore QUIC takes 42 at any
    /// uptime, even under a 45-aware unit; every other fatal listener exit is
    /// unchanged.
    #[test]
    fn a_gateway_quic_restart_always_exits_with_42() {
        for secs in [0u64, 1, 59, 60, 3600] {
            let uptime = Duration::from_secs(secs);
            for fast_crash in [true, false] {
                let restart =
                    anyhow::Error::new(crate::transport::GatewayQuicRestart { reason: "test" });
                assert_eq!(
                    listener_exit_code(&restart, uptime, fast_crash),
                    FATAL_LISTENER_EXIT_CODE,
                    "{secs}s, fast_crash={fast_crash}"
                );
                let other = anyhow::anyhow!("listener died");
                assert_eq!(
                    listener_exit_code(&other, uptime, fast_crash),
                    fatal_listener_exit_code(uptime, fast_crash),
                    "{secs}s, fast_crash={fast_crash}"
                );
            }
        }
    }

    /// #4551: with fast-crash enabled (a 45-aware systemd unit), a fatal listener exit
    /// that happens *soon* after start is a fast crash / boot-wedge — it must use the
    /// counted [`FAST_CRASH_EXIT_CODE`] so a tight loop trips the limiter. An exit after
    /// a *healthy* uptime keeps the non-failure update code 42 so a real fault/update
    /// self-heals and is never rate-limited.
    #[test]
    fn fatal_listener_exit_code_distinguishes_fast_crash_from_healthy_uptime() {
        // Fast crash / boot-wedge: well under the healthy-uptime threshold.
        for secs in [0u64, 1, 10, 30, 59] {
            assert_eq!(
                fatal_listener_exit_code(Duration::from_secs(secs), true),
                FAST_CRASH_EXIT_CODE,
                "with fast-crash enabled, a fatal exit after only {secs}s uptime is a \
                 fast crash → counted code"
            );
        }
        // Boundary: exactly the threshold counts as healthy (>= is update-exit).
        assert_eq!(
            fatal_listener_exit_code(MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT, true),
            FATAL_LISTENER_EXIT_CODE,
            "uptime exactly at the threshold is treated as a healthy-then-died exit"
        );
        // Healthy uptime: the node ran for a while before dying.
        for secs in [60u64, 120, 3600, 86_400] {
            assert_eq!(
                fatal_listener_exit_code(Duration::from_secs(secs), true),
                FATAL_LISTENER_EXIT_CODE,
                "a fatal exit after {secs}s uptime keeps the non-failure update code"
            );
        }
    }

    /// #4551 (Codex P2): the fast-crash exit code 45 is meaningful ONLY under a
    /// regenerated systemd unit that handles it (fast-crash DISABLED otherwise). Under
    /// the macOS/Windows run-wrapper, an OLD/custom systemd unit (e.g. a node
    /// auto-updated to this binary but not reinstalled), or unsupervised, the node must
    /// keep emitting 42 — those supervisors self-heal on 42 (and the wrapper bounds the
    /// loop with its own backoff + 50-failure cap), whereas a 45 is a generic crash that
    /// loses the self-heal. So when fast-crash is disabled, every uptime — including a
    /// fast boot-crash — must map to [`FATAL_LISTENER_EXIT_CODE`] (42).
    #[test]
    fn fatal_listener_exit_code_uses_update_code_when_fast_crash_disabled() {
        for secs in [0u64, 1, 10, 30, 59, 60, 120, 3600, 86_400] {
            assert_eq!(
                fatal_listener_exit_code(Duration::from_secs(secs), false),
                FATAL_LISTENER_EXIT_CODE,
                "with fast-crash disabled, a fatal exit after {secs}s must keep exit 42 \
                 (an old unit / the run-wrapper only understands 42); 45 would lose the \
                 self-heal"
            );
        }
        // The boundary value is also the update code when fast-crash is disabled.
        assert_eq!(
            fatal_listener_exit_code(MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT, false),
            FATAL_LISTENER_EXIT_CODE,
        );
    }

    /// #4604: the redb-poison fast-exit reuses [`fatal_listener_exit_code`], so it
    /// inherits the crash-loop protection exactly:
    /// - A poison after a *healthy* uptime exits 42 (non-failure, fires the
    ///   auto-update hook): a one-off transient I/O blip restarts cleanly.
    /// - A poison *within* the healthy window, under a supervisor that understands
    ///   it, exits the COUNTED code 45 — so a database that re-poisons on every boot
    ///   (persistent disk / RAM corruption) trips `StartLimitBurst` and the #4591
    ///   auto-rollback probation count, bounding the restart loop instead of looping
    ///   forever. This is the interaction required by issue #4604.
    #[test]
    fn redb_poison_exit_reuses_crash_loop_bounded_codes() {
        // Persistent corruption that re-poisons immediately on boot → counted code
        // so the supervisor's crash-loop protection eventually stops / rolls back.
        for secs in [0u64, 1, 30, 59] {
            assert_eq!(
                fatal_listener_exit_code(Duration::from_secs(secs), true),
                FAST_CRASH_EXIT_CODE,
                "a redb re-poison {secs}s after boot must use the COUNTED fast-crash \
                 code so a corrupt node does not restart-loop forever (#4604/#4591)"
            );
        }
        // A genuinely transient poison after a healthy run → non-failure update
        // code so the restart self-heals and is never rate-limited.
        assert_eq!(
            fatal_listener_exit_code(MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT, true),
            FATAL_LISTENER_EXIT_CODE,
            "a transient poison after a healthy uptime restarts via the non-failure \
             update code (the #4604 real-world case: ran healthily for hours)"
        );
        // Both codes are ones the supervisor already handles (declared in the
        // generated systemd unit), so no new exit-code contract is introduced.
        assert_eq!(FATAL_LISTENER_EXIT_CODE, 42);
        assert_eq!(FAST_CRASH_EXIT_CODE, 45);
    }

    /// The redb-poison fast-exit must be OFF by default so simulation / integration
    /// tests and library embedders never have a storage error kill their process.
    /// Only the real binary opts in via [`enable_abort_on_redb_poison`].
    #[test]
    fn redb_poison_abort_is_opt_in() {
        // NOTE: deliberately does NOT call `enable_abort_on_redb_poison()` (a
        // process-global flip would affect other tests in the same binary).
        assert!(
            !ABORT_ON_REDB_POISON.load(std::sync::atomic::Ordering::Relaxed),
            "redb-poison fast-exit must be opt-in (off unless the binary enables it)"
        );
    }

    /// Verify that a spawned task that panics is detected via JoinHandle.
    #[tokio::test]
    async fn test_join_handle_detects_panic() {
        let handle: JoinHandle<()> = tokio::spawn(async {
            panic!("intentional test panic");
        });
        let result = handle.await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.is_panic(),
            "JoinError should indicate a panic, got: {err}"
        );
    }

    /// Verify that a spawned task that returns cleanly produces Ok.
    #[tokio::test]
    async fn test_join_handle_detects_clean_exit() {
        let handle: JoinHandle<()> = tokio::spawn(async {
            // Clean return
        });
        let result = handle.await;
        assert!(result.is_ok(), "Clean task exit should produce Ok");
    }

    /// Three tasks: 2 sleeping, 1 panics after short delay. Verify tokio::select!
    /// triggers on the panicked task and returns a panic error.
    #[tokio::test]
    async fn test_select_catches_first_panicked_task() {
        let mut h1: JoinHandle<()> = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        let mut h2: JoinHandle<()> = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        let mut h3: JoinHandle<()> = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            panic!("task 3 panicked");
        });

        let result: anyhow::Result<()> = tokio::select! {
            biased;
            r = &mut h1 => match r {
                Err(e) if e.is_panic() => Err(anyhow::anyhow!("task 1 panicked: {e}")),
                Err(e) => Err(anyhow::anyhow!("task 1 failed: {e}")),
                Ok(()) => Err(anyhow::anyhow!("task 1 exited")),
            },
            r = &mut h2 => match r {
                Err(e) if e.is_panic() => Err(anyhow::anyhow!("task 2 panicked: {e}")),
                Err(e) => Err(anyhow::anyhow!("task 2 failed: {e}")),
                Ok(()) => Err(anyhow::anyhow!("task 2 exited")),
            },
            r = &mut h3 => match r {
                Err(e) if e.is_panic() => Err(anyhow::anyhow!("task 3 panicked: {e}")),
                Err(e) => Err(anyhow::anyhow!("task 3 failed: {e}")),
                Ok(()) => Err(anyhow::anyhow!("task 3 exited")),
            },
        };

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("task 3 panicked"),
            "Should catch the panicking task, got: {err_msg}"
        );

        // Clean up the sleeping tasks
        h1.abort();
        h2.abort();
    }

    /// Coalesced 1 Hz sampler must execute real 1 Hz ticks across two full 30 s
    /// `SHADOW_ROLLUP_WINDOW_SECS` rollup cycles in both telemetry-enabled and
    /// telemetry-disabled modes without triggering a fatal `BackgroundTaskMonitor`
    /// exit, using an isolated `SharedBandwidthHistory` so paused time never
    /// mutates the process-wide `BANDWIDTH_HISTORY` static.
    #[tokio::test(start_paused = true)]
    async fn coalesced_telemetry_and_bandwidth_sampler_survives_rollup_cycle() {
        for telemetry_enabled in [false, true] {
            let monitor = BackgroundTaskMonitor::new();
            let history = Arc::new(
                crate::transport::bandwidth_history::SharedBandwidthHistory::new_for_test(),
            );
            let history_for_task = Arc::clone(&history);
            let peer_id = crate::tracing::telemetry::TelemetryPeerId::fixed("test-peer");
            let handle = tokio::spawn(async move {
                run_telemetry_and_bandwidth_sampler(
                    &history_for_task,
                    peer_id,
                    telemetry_enabled,
                    None,
                )
                .await;
            });
            let abort_handle = handle.abort_handle();
            monitor.register("telemetry_and_bandwidth_sampler", handle);

            let mut exit = std::pin::pin!(monitor.wait_for_any_exit());
            // Use `sleep` (not `advance`) under paused time so Tokio auto-advances
            // tick-by-tick through all 65 one-second intervals across two 30 s
            // shadow rollup windows.
            let exited = tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(65)) => false,
                _ = &mut exit => true,
            };
            assert!(
                !exited,
                "coalesced 1 Hz sampler must remain alive (telemetry_enabled={telemetry_enabled})"
            );
            let recorded = history.recent().len();
            assert!(
                recorded >= 60,
                "sampler loop must have executed 1 Hz ticks (got {recorded} samples, telemetry_enabled={telemetry_enabled})"
            );
            abort_handle.abort();
        }
    }

    /// Wiring pin: `NodeP2P::build` must use the single coalesced 1 Hz sampler
    /// passing `shadow_telemetry_enabled` rather than four separate 1 Hz tasks,
    /// and must place both payload/outbound mix rollup spawns strictly inside
    /// the `if shadow_telemetry_enabled { ... }` block.
    #[test]
    fn build_uses_coalesced_sampler_and_gates_telemetry_rollups() {
        let all = include_str!("p2p_impl.rs");
        let production = &all[..all
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("test module not located")];
        // Strip both `/* ... */` block comments and `//` line comments.
        let mut stripped = String::with_capacity(production.len());
        let bytes = production.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            } else {
                stripped.push(bytes[i] as char);
                i += 1;
            }
        }
        let start = stripped
            .find("pub(crate) async fn build<")
            .expect("NodeP2P::build not found");
        let (build, _) = stripped[start..]
            .split_once("\n    }\n")
            .expect("could not locate the end of NodeP2P::build");

        let sampler_pos = build
            .find("spawn_telemetry_and_bandwidth_sampler(")
            .expect("NodeP2P::build must spawn the coalesced 1 Hz sampler");
        let sampler_end = sampler_pos
            + build[sampler_pos..]
                .find(");")
                .expect("spawn_telemetry_and_bandwidth_sampler call terminator missing");
        let sampler_call = &build[sampler_pos..sampler_end];
        assert!(
            sampler_call.contains("shadow_telemetry_enabled"),
            "spawn_telemetry_and_bandwidth_sampler must pass shadow_telemetry_enabled"
        );
        for legacy in [
            "rolling_rtt_stats::spawn_aggregator(",
            "bandwidth_history::spawn_sampler(",
            "shadow_demand::spawn_demand_aggregator(",
            "shadow_demand::spawn_outbound_class_aggregator(",
        ] {
            assert!(
                !build.contains(legacy),
                "NodeP2P::build must not spawn legacy separate 1 Hz task: {legacy}"
            );
        }

        // Extract the exact brace-balanced `if shadow_telemetry_enabled { ... }` block.
        let gate_anchor = "if shadow_telemetry_enabled {";
        let gate_start = build
            .find(gate_anchor)
            .expect("NodeP2P::build must gate payload/outbound mix aggregators");
        let body_start = gate_start + gate_anchor.len();
        let mut depth = 1usize;
        let mut gate_end = None;
        for (offset, ch) in build[body_start..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        gate_end = Some(body_start + offset);
                        break;
                    }
                }
                _ => {}
            }
        }
        let gate_body = &build[body_start..gate_end.expect("unclosed if shadow_telemetry_enabled")];
        assert!(
            gate_body.contains("spawn_payload_mix_aggregator("),
            "spawn_payload_mix_aggregator must be strictly inside if shadow_telemetry_enabled"
        );
        assert!(
            gate_body.contains("spawn_outbound_mix_aggregator("),
            "spawn_outbound_mix_aggregator must be strictly inside if shadow_telemetry_enabled"
        );
    }
}
