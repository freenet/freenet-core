#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(target_os = "linux", target_env = "musl"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[repr(transparent)]
struct JemallocConfPtr(*const std::ffi::c_char);

// SAFETY: `JemallocConfPtr` wraps a `'static` pointer to an immutable
// NUL-terminated C string literal read by jemalloc during initialization.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
unsafe impl Sync for JemallocConfPtr {}

/// Default jemalloc configuration for `linux-gnu` binaries.
///
/// Bounds arena count (`narenas:4` instead of `4 * CPUs`), shortens dirty and
/// muzzy page decay windows (`2000 ms` instead of `10000 ms`), and enables a
/// single background purge thread (`background_thread:true`,
/// `max_background_threads:1`) so idle peers return freed pages to the OS
/// promptly without spawning per-arena background threads. Operators can still
/// override any option at runtime via `MALLOC_CONF` (parsed left-to-right
/// after `malloc_conf`).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[used]
// SAFETY: jemalloc reads the weak unprefixed `const char *malloc_conf` symbol
// (enabled by `tikv-jemallocator/unprefixed_malloc_on_supported_platforms`)
// before `main()`. `JemallocConfPtr` is `#[repr(transparent)]` over
// `*const c_char`, matching the exact C ABI. `#[used]` prevents rustc/LLVM/LTO
// from discarding the unreferenced static before link time, while
// `libjemalloc_pic.a`'s live `obtain_malloc_conf` retains it under
// `--gc-sections`.
#[unsafe(export_name = "malloc_conf")]
static MALLOC_CONF: JemallocConfPtr = JemallocConfPtr(
    c"narenas:4,dirty_decay_ms:2000,muzzy_decay_ms:2000,background_thread:true,max_background_threads:1"
        .as_ptr(),
);

use anyhow::Context;
use clap::{Parser, Subcommand};
use freenet::{
    config::{Config, ConfigArgs, GlobalExecutor},
    local_node::{Executor, NodeConfig, OperationMode},
    run_local_node, run_network_node,
    server::{ClientApiPortInUse, serve_client_api},
};
use std::sync::Arc;

mod commands;
use commands::{
    open_link::OpenCommand,
    secrets_cmd::SecretsCliConfig,
    service::ServiceCommand,
    uninstall::UninstallCommand,
    update::{UpdateCommand, VerifyReleaseCommand},
};

/// Freenet - A distributed, decentralized, and censorship-resistant platform
#[derive(Parser, Debug)]
#[command(name = "freenet")]
#[command(about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    #[command(flatten)]
    config: ConfigArgs,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run the node in network mode (default if no subcommand specified)
    ///
    /// About auto-update: the node spots new releases and exits with code 42 to
    /// ask for an update, and something else has to apply it. That something is
    /// a supervisor which catches exit code 42, runs `freenet update`, and
    /// restarts the node. `freenet service install` sets one up: a systemd unit
    /// on Linux (a runit or OpenRC service where one of those runs the host), a
    /// launchd wrapper on macOS, the tray wrapper on Windows.
    ///
    /// A bare `freenet network` run has no supervisor, so it spots an update,
    /// exits, and is never restarted, leaving it on its current version. To keep
    /// a hand-run node current, run `freenet update` yourself when the logs
    /// prompt you, or install Freenet as a service. Builds from a dirty working
    /// tree skip auto-update entirely, since it would discard local changes.
    Network {
        #[command(flatten)]
        config: ConfigArgs,
    },
    /// Run the node in local mode
    Local {
        #[command(flatten)]
        config: ConfigArgs,
    },
    /// Manage the Freenet system service
    #[command(subcommand)]
    Service(ServiceCommand),
    /// Update Freenet to the latest version
    Update(UpdateCommand),
    /// Completely uninstall Freenet (service, binaries, and optionally data)
    Uninstall(UninstallCommand),
    /// Open a freenet:// link in your browser, via your local Freenet peer.
    ///
    /// This is what the operating system runs when you click a freenet:// link
    /// (for example "Open in Freenet" on freenet.org/open). It opens
    /// http://127.0.0.1:<port>/v1/contract/web/<contract-id>/... (or [::1] /
    /// your configured ws-api-address) using the endpoint from your Freenet
    /// config, or a page explaining that Freenet isn't running.
    Open(OpenCommand),
    /// Manage the node KEK (key encryption key) backend.
    ///
    /// The KEK is the master key that every per-delegate data encryption key
    /// (DEK) is derived from, via HKDF. The subcommands report its status,
    /// rotate it, or move it between backends: OS keyring, systemd credential,
    /// or a file.
    Secrets(SecretsCliConfig),
    /// Verify a release manifest and its hybrid signature set in a directory,
    /// with exactly the code and keys the updater uses. Release-pipeline gate
    /// (#6564), not for everyday use.
    #[command(hide = true)]
    VerifyRelease(VerifyReleaseCommand),
    /// Print compile-time build metadata and feature state. Release-pipeline
    /// gate (#6748) asserting shipped binaries were built without the `testing`
    /// feature; not for everyday use.
    #[command(hide = true)]
    BuildInfo,
    /// Record or query the user's telemetry preference (used by install.sh and install.ps1).
    #[command(hide = true)]
    SetTelemetryPreference {
        /// Whether to enable node telemetry.
        #[arg(long, action = clap::ArgAction::Set, required_unless_present = "check_prompted")]
        enabled: Option<bool>,
        /// Exit 0 if the user has already answered the telemetry prompt, 1 otherwise.
        #[arg(long)]
        check_prompted: bool,
        /// Optional config directory override.
        #[arg(long)]
        config_dir: Option<std::path::PathBuf>,
    },
}

/// Build metadata embedded at compile time
mod build_info {
    pub const VERSION: &str = env!("CARGO_PKG_VERSION");
    pub const GIT_COMMIT: &str = env!("GIT_COMMIT_HASH");
    pub const GIT_DIRTY: &str = env!("GIT_DIRTY");
    pub const BUILD_TIMESTAMP: &str = env!("BUILD_TIMESTAMP");
}

// Belt-and-suspenders: the `freenet` binary and library crates belong to the
// same package, so Cargo resolves `testing` identically for both; pin it at
// compile time so `freenet build-info` cannot ever disagree with the library
// crate's `#[cfg(feature = "testing")]` sites (#6748).
const _: () = assert!(
    freenet::TESTING_FEATURE == cfg!(feature = "testing"),
    "freenet binary and library crates must agree on the `testing` feature"
);

/// Raise the process's `RLIMIT_NOFILE` (open file-descriptor) soft limit up to
/// its hard limit, so a busy node does not hit `EMFILE` ("No file descriptors
/// available", os error 24).
///
/// WHY: the WASM module cache holds up to ~1024 compiled contracts, each backed
/// by a `memfd`, plus AOF segment files, UDP sockets, the WS API, etc. systemd's
/// `DefaultLimitNOFILE` soft limit is typically 1024, and freenet never raised
/// it, so a busy gateway exhausted file descriptors. The resulting `EMFILE`
/// killed a monitored background task — at the time, the periodic router refresh
/// opening an AOF segment to reload routing history; that read has since been
/// deleted (#4808 follow-up), but the module cache, the AOF *writer*, and the
/// sockets all still consume fds, so the exhaustion mode is unchanged — which the
/// `BackgroundTaskMonitor` treats as node-fatal, producing a systemd crash-loop.
/// Raising the soft limit to the hard limit at startup gives the node the FD
/// headroom the kernel already permits, without operator intervention or a
/// unit-file change.
///
/// Best-effort and non-fatal: on any error we `warn!` and continue with the
/// inherited limit rather than failing startup. No-op on non-unix.
#[cfg(unix)]
fn raise_fd_limit() {
    let mut limits = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` with a valid resource id and a properly initialized,
    // exclusively-borrowed `rlimit` out-param is sound; we check the return code
    // before reading the struct.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) } != 0 {
        let err = std::io::Error::last_os_error();
        tracing::warn!(error = %err, "failed to read RLIMIT_NOFILE; leaving fd limit unchanged");
        return;
    }

    // `rlim_t` is `u64` on linux-gnu but `i64`/`u64` varies across unix targets;
    // normalize to `u64` for logging. The cast is redundant on the CI target,
    // hence the scoped allow rather than a bare `as u64` that trips clippy.
    #[allow(clippy::unnecessary_cast)]
    let previous_soft = limits.rlim_cur as u64;
    #[allow(clippy::unnecessary_cast)]
    let hard = limits.rlim_max as u64;

    if previous_soft >= hard {
        // Already at (or above) the hard limit — nothing to raise.
        tracing::info!(
            soft = previous_soft,
            hard,
            "RLIMIT_NOFILE soft limit already at hard limit"
        );
        return;
    }

    limits.rlim_cur = limits.rlim_max;
    // SAFETY: `setrlimit` with a valid resource id and an exclusively-borrowed,
    // fully-initialized `rlimit` whose soft limit (rlim_cur) does not exceed the
    // hard limit (rlim_max) is sound.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limits) } != 0 {
        let err = std::io::Error::last_os_error();
        tracing::warn!(
            error = %err,
            soft = previous_soft,
            hard,
            "failed to raise RLIMIT_NOFILE soft limit; leaving fd limit unchanged"
        );
        return;
    }

    tracing::info!(
        soft = hard,
        hard,
        previous_soft,
        "raised RLIMIT_NOFILE soft limit"
    );
}

#[cfg(not(unix))]
fn raise_fd_limit() {
    // No RLIMIT_NOFILE concept on non-unix targets; nothing to do.
}

async fn run(config: Config) -> anyhow::Result<()> {
    // Raise the open-fd soft limit before the node starts serving, so a busy
    // node does not crash-loop on EMFILE (see `raise_fd_limit` rustdoc).
    raise_fd_limit();

    // Log build info on startup - critical for correlating logs with code version
    tracing::info!(
        version = build_info::VERSION,
        git_commit = %format!("{}{}", build_info::GIT_COMMIT, build_info::GIT_DIRTY),
        build_timestamp = build_info::BUILD_TIMESTAMP,
        "Freenet node starting"
    );

    match config.mode {
        OperationMode::Local => run_local(config).await,
        OperationMode::Network => run_network(config).await,
    }
}

async fn run_local(config: Config) -> anyhow::Result<()> {
    tracing::info!("Starting freenet node in local mode");
    let socket = config.ws_api.clone();

    let executor = Executor::from_config_local(Arc::new(config))
        .await
        .map_err(anyhow::Error::msg)?;

    run_local_node(executor, socket).await
}

/// Whether the node's automatic self-update check should be skipped entirely.
///
/// Two independent reasons, either sufficient:
/// - a dirty/dev build (`git_dirty` non-empty): `freenet update` would replace
///   the binary with a prebuilt release and discard local changes (#3245);
/// - an explicit operator opt-out (`--disable-auto-update`, #4690): for a
///   bespoke from-source deployment that intentionally runs ahead of releases
///   (e.g. web.freenet.org) and must not try to "update" itself to a published
///   release.
///
/// A clean release build with the flag unset returns `false`, so auto-update
/// stays ON by default. This is load-bearing: peers must keep updating
/// automatically given Freenet's release pace — do not flip the default.
fn auto_update_is_disabled(git_dirty: &str, disable_flag: bool) -> bool {
    !git_dirty.is_empty() || disable_flag
}

async fn run_network(config: Config) -> anyhow::Result<()> {
    tracing::info!("Starting freenet node in network mode");

    // Initialise conformance capture (RFC #5320) here rather than leaving it to the
    // first merge. It is a no-op unless FREENET_CONFORMANCE_CAPTURE_DIR is set, but
    // an operator who set it needs to see confirmation at startup: initialising
    // lazily means the "capture enabled" line only appears once traffic happens to
    // arrive, so a freshly-joined peer looks identical whether capture is working or
    // silently misconfigured.
    let _ = freenet::conformance::capture::global();

    // Honor a persistent operator disable (`freenet service disable`, #4690
    // sibling): while the marker is present the node must not run, and must stay
    // down across restarts/reboots. Idle instead of serving so the supervisor
    // keeps us as a healthy (but inert) unit rather than restart-looping.
    // `freenet service enable` removes the marker and restarts the service.
    let config_dir = config.paths().config_dir();
    if commands::daemon_control::is_daemon_disabled(&config_dir) {
        return run_disabled_idle(&config_dir).await;
    }

    // Check if another freenet process is already using the WS API port.
    // If so, bail out immediately instead of proceeding to bind and fail.
    // This prevents systemd restart loops when another instance is running.
    check_for_existing_process(&config)?;

    let clients = serve_client_api(config.ws_api.clone())
        .await
        .with_context(|| "failed to start HTTP/WebSocket client API")?;

    // #6664: record for the `freenet update` a supervisor runs after this node
    // exits whether auto-update is disabled here (the operator's flag or a
    // dirty build), now that this node holds its client API port. Written no
    // earlier: a second start that loses to a running node (exit 43) must not
    // change the running node's record.
    let recorded = commands::auto_update::record_auto_update_opt_out(auto_update_is_disabled(
        build_info::GIT_DIRTY,
        config.disable_auto_update,
    ));
    if recorded {
        tracing::info!(
            disable_auto_update = config.disable_auto_update,
            dirty_build = !build_info::GIT_DIRTY.is_empty(),
            "Auto-update opt-out record reconciled (#6664)"
        );
    } else {
        tracing::warn!(
            disable_auto_update = config.disable_auto_update,
            dirty_build = !build_info::GIT_DIRTY.is_empty(),
            "Auto-update opt-out record could not be updated; the reason is on stderr (#6664)"
        );
    }

    // Register the freenet:// link handler for a managed install whose
    // registration is missing or stale (#5726). This is how installs that
    // predate the handler get it: the auto-updater replaces the binary but
    // never re-runs the installer. Detached and best-effort; it cannot fail,
    // block or delay the node.
    commands::url_handler::spawn_self_registration();

    tracing::info!("Initializing node configuration");

    // Capture before `config` is moved into NodeConfig; threaded to the
    // update-check task so an operator opt-out (#4690) can park it.
    let disable_auto_update = config.disable_auto_update;

    // The updater's state as of this start, for the `auto_update_state`
    // telemetry event (#5975). Recorded before the node is built, which is
    // where the event is sent.
    if let Some(dir) = commands::auto_update::state_dir() {
        freenet::set_auto_update_state(commands::auto_update::update_state_summary_at(
            &dir,
            std::time::SystemTime::now(),
            auto_update_is_disabled(build_info::GIT_DIRTY, disable_auto_update),
        ));
    }

    // The QUIC crash-loop breaker (#5940): if runs with QUIC enabled keep
    // ending in a QUIC fault, QUIC stays off for a cooldown. Enabled here, before the node
    // is built, because only this binary marks its clean exits (see `main`).
    freenet::enable_quic_crash_breaker();

    // Before the node is built: a failed bind exits from inside `build`, and its
    // exit code reads this opt-in (`exit_for_quic_bind_failure`).
    // #4551: only emit the distinct fast-crash exit code (45) for a sub-60s fatal
    // exit when the supervisor actually understands it. The regenerated Freenet
    // systemd unit and macOS launchd CLI wrapper both advertise this via
    // SYSTEMD_FAST_CRASH_ENV_VAR (both run `freenet update` on 42 OR 45 and
    // count 45 toward crash-loop limits). A node running this binary under an
    // OLD/custom systemd unit (auto-updated but not reinstalled), under the
    // macOS/Windows in-process run-wrapper (knows only 42), or unsupervised
    // keeps exiting 42 so its existing exit-42 self-heal/limiting still works.
    if std::env::var_os(commands::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR).is_some() {
        freenet::enable_fast_crash_exit_code();
    }

    // #5940: a gateway exits through the fatal listener path, for its
    // supervisor to restart it, when that restores QUIC: its QUIC endpoint
    // died, or a crash-breaker cooldown that kept QUIC off for the run ended.
    // Only under our own unit's marker: a gateway started by hand, or by a
    // systemd unit that may not restart it, would stay down, so it keeps
    // running over UDP instead. Peers never exit for this.
    match gateway_quic_restarts(commands::auto_update::supervisor_status()) {
        GatewayQuicRestarts::Enabled => freenet::enable_gateway_quic_restarts(),
        GatewayQuicRestarts::OffUnverified => freenet::note_gateway_supervisor_unverified(),
        GatewayQuicRestarts::Off => {}
    }

    // W-S6: once there is no UDP to fall back to, a transport-fatal exit (a QUIC
    // endpoint that cannot be built or that died) runs this update check first,
    // so the release that fixes the node is staged before the exit. Dark while
    // `QUIC_BREAKER_UDP_FALLBACK` is true: the library does not call it.
    FATAL_EXIT_UPDATE_DISABLED.store(
        auto_update_is_disabled(build_info::GIT_DIRTY, disable_auto_update),
        std::sync::atomic::Ordering::Relaxed,
    );
    freenet::register_fatal_exit_update_check(fatal_exit_update_check);

    let node_config = NodeConfig::new(config)
        .await
        .with_context(|| "failed while loading node config")?;

    let node = node_config
        .build(clients)
        .await
        .with_context(|| "failed while building the node")?;

    // Get shutdown handle before starting the node
    let shutdown_handle = node.shutdown_handle();

    // Run node with signal handling for graceful shutdown
    run_network_node_with_signals(node, shutdown_handle, disable_auto_update).await
}

/// Park the process in an inert "disabled" state until it receives a shutdown
/// signal. Entered when `freenet service disable` has written the daemon-
/// disabled marker (checked in `run_network`).
///
/// The node deliberately does NOT bind the WS API or join the network: it stays
/// a live-but-idle process so the service supervisor (systemd unit, launchd
/// agent, or tray wrapper) keeps it as a healthy unit instead of restart-looping
/// on a fast exit. It does no work until re-enabled. `freenet service enable`
/// removes the marker and restarts the service to bring the node back.
///
/// Returning `Ok(())` on SIGTERM/SIGINT means a `systemctl stop` (or the wrapper
/// killing the child) exits cleanly; with no signal the process simply parks
/// indefinitely, which is the whole point of "disabled until turned on again".
async fn run_disabled_idle(config_dir: &std::path::Path) -> anyhow::Result<()> {
    use tokio::signal;

    tracing::warn!(
        marker = %commands::daemon_control::disabled_marker_path(config_dir).display(),
        "Freenet background daemon is DISABLED (`freenet service disable`). The node will NOT \
         start or join the network and will remain idle until you run `freenet service enable`. \
         This persists across restarts and reboots."
    );

    #[cfg(unix)]
    {
        let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
            .context("failed to install SIGTERM handler")?;
        tokio::select! {
            _ = signal::ctrl_c() => {},
            _ = sigterm.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        // An error here (no Ctrl+C handler) also ends the wait, as before.
        drop(signal::ctrl_c().await);
    }

    tracing::info!("Disabled daemon received shutdown signal; exiting cleanly.");
    Ok(())
}

/// Run the network node with signal handling for graceful shutdown.
///
/// This function handles SIGTERM and SIGINT (Ctrl+C) to trigger graceful shutdown,
/// allowing the node to properly close peer connections and clean up resources.
///
/// It also monitors for version mismatches with other peers (especially the gateway).
/// When a mismatch is detected, it checks GitHub to verify a newer version exists
/// before returning an UpdateNeededError (which causes exit code 42).
async fn run_network_node_with_signals(
    node: freenet::Node,
    shutdown_handle: freenet::ShutdownHandle,
    // Operator opt-out of the self-update check (#4690); captured from `Config`
    // by the caller before the node is built. Default false → auto-update ON.
    disable_auto_update: bool,
) -> anyhow::Result<()> {
    use commands::auto_update::{
        HandshakeFailureTrigger, UPDATE_REPOLL_INTERVAL, UPDATE_REPOLL_JITTER_FRACTION,
        UpdateCheckResult, check_if_update_available, claim_update_attempt,
        claim_update_attempt_after_staging, clear_version_mismatch, get_open_connection_count,
        has_reached_max_backoff, has_version_mismatch, jittered_repoll_interval,
        repoll_deadline_while_cooling, reset_backoff, should_attempt_update, startup_update_check,
        update_attempt_claimable, update_attempt_would_spend_retry, version_mismatch_generation,
    };
    use commands::update::stage_latest_release;
    use freenet::transport::{
        clear_urgent_update, get_bootstrap_rounds_without_connection, get_highest_seen_version,
        is_urgent_update,
    };
    use tokio::signal;

    // #4549: this is the real node process (not a test / embedded use), so enable the
    // fast-exit watchdog — a fatal network-event-listener exit will abort the process
    // (code 42) for a prompt systemd restart + auto-update, instead of risking a hang
    // in teardown that leaves the node network-dead and spinning.
    freenet::enable_abort_on_fatal_listener_exit();

    // #4604: this is the real node process, so let the contract storage layer
    // exit-for-restart if redb gets poisoned by a transient I/O error (e.g. a disk
    // EIO / filesystem csum failure). Without this the node stays "running" while
    // every contract GET/PUT/UPDATE fails forever; with it, the supervisor restarts
    // the node with a fresh database handle. The exit code reuses the fatal-listener
    // decision above, so a database that re-poisons on every boot (persistent
    // corruption) is bounded by the same crash-loop protection rather than looping.
    freenet::enable_abort_on_redb_poison();

    // #4073 crash-loop auto-rollback: once this (possibly freshly auto-updated)
    // node has run healthily for the commit window, clear any post-update
    // probation marker so ordinary later crashes never trigger a rollback. The
    // window mirrors MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT — a node that survives
    // it has cleared the same fast-crash boundary. Fire-and-forget: if the node
    // crashes before the window elapses, the task dies with the process and the
    // probation marker stays armed (so the supervisor's post-stop `freenet
    // update` can count the crash and eventually roll back).
    let commit_probation_task = {
        let version = build_info::VERSION.to_string();
        GlobalExecutor::spawn(async move {
            // #6151: a start the QUIC crash-loop breaker backed off does not
            // count the wait, with the transport closed, as healthy uptime:
            // the window starts again once the transport can open.
            wait_for_healthy_window(
                std::time::Duration::from_secs(commands::rollback::COMMIT_HEALTHY_UPTIME_SECS),
                freenet::wait_for_quic_transport_open,
            )
            .await;
            // `spawn_blocking`, not a direct call: `commit_probation` does
            // synchronous filesystem work (`read_to_string`, `remove_file`) and
            // then takes the process-global stderr lock to write one line. Under
            // the shipped unit that stderr is a journald socket, so a stopped or
            // backed-up journald would park a runtime WORKER — and every later
            // `eprintln!` in the process queues behind the same lock. The commit
            // itself is fire-and-forget either way, so the failure mode this
            // avoids is entirely in the runtime, not here.
            let _stderr_may_block = tokio::task::spawn_blocking(move || {
                commands::rollback::commit_probation(&version);
            })
            .await;
        })
    };

    // Set up SIGTERM handler for Unix systems
    #[cfg(unix)]
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
        .context("failed to install SIGTERM handler")?;
    // The QUIC crash-loop breaker arms its marker only from here on (#5940):
    // a SIGTERM before the handler exists ends the node without its clean
    // exit, which would read as a crash. Windows has no such handler and arms
    // once the transport is up.
    freenet::quic_breaker_signals_ready();

    // Set when THIS process asks the node to stop because an operator signalled
    // it (SIGTERM from `systemctl stop`, SIGINT from Ctrl+C). Load-bearing for
    // the exit code: see `finish_run` — an "operator asked us to stop" exit is a
    // SUCCESS, but the same `EventLoopExitReason::GracefulShutdown` value is
    // ALSO produced by a fault (a critical internal channel dying, see
    // `p2p_protoc::ChannelCloseReason`), which must keep failing loudly.
    let shutdown_requested = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Spawn a task to listen for shutdown signals and trigger graceful shutdown
    let signal_task = {
        let shutdown_handle = shutdown_handle.clone();
        let shutdown_requested = Arc::clone(&shutdown_requested);
        GlobalExecutor::spawn(async move {
            #[cfg(unix)]
            let shutdown_reason = tokio::select! {
                _ = signal::ctrl_c() => "received SIGINT (Ctrl+C)",
                _ = sigterm.recv() => "received SIGTERM",
            };

            #[cfg(not(unix))]
            let shutdown_reason = {
                // An error here (no Ctrl+C handler) also ends the wait, as before.
                drop(signal::ctrl_c().await);
                "received SIGINT (Ctrl+C)"
            };

            tracing::info!(reason = shutdown_reason, "Initiating graceful shutdown");
            // Record the request BEFORE making it, so the flag is always visible
            // by the time the event loop can observe the shutdown and return.
            shutdown_requested.store(true, std::sync::atomic::Ordering::SeqCst);
            shutdown_handle.shutdown().await;
        })
    };

    // Spawn a task to handle SIGUSR1 for on-demand jemalloc heap profile dumps.
    // Send SIGUSR1 to dump a heap profile: kill -USR1 <pid>
    #[cfg(all(unix, feature = "jemalloc-prof"))]
    let heap_dump_task = {
        let mut sigusr1 = signal::unix::signal(signal::unix::SignalKind::user_defined1())
            .context("failed to install SIGUSR1 handler")?;
        GlobalExecutor::spawn(async move {
            loop {
                sigusr1.recv().await;
                let timestamp = chrono::Utc::now().format("%Y%m%d-%H%M%S");
                let path = format!("/tmp/freenet-heap.{timestamp}.heap");
                tracing::info!(%path, "SIGUSR1 received, dumping heap profile");
                match std::ffi::CString::new(path.as_str()) {
                    Ok(c_path) => {
                        // prof.dump mallctl expects a *const c_char (pointer to filename)
                        let ptr: *const libc::c_char = c_path.as_ptr();
                        // SAFETY: `ptr` points to a valid null-terminated C string
                        // (`c_path` is alive for the duration of the call), and
                        // "prof.dump" is a valid jemalloc mallctl key that accepts
                        // a `*const c_char` pointer to a filename.
                        let result = unsafe { tikv_jemalloc_ctl::raw::write(b"prof.dump\0", ptr) };
                        match result {
                            Ok(()) => tracing::info!(%path, "Heap profile dumped"),
                            Err(e) => tracing::error!(error = %e, "Failed to dump heap profile"),
                        }
                    }
                    Err(e) => tracing::error!(error = %e, "Invalid heap dump path"),
                }
            }
        })
    };

    // Monitor for version mismatches and check for updates (#3204).
    //
    // Four update triggers (checked each 60s tick):
    //   1. Urgent update: remote's min_compatible > our version → verify with GitHub, exit immediately
    //   2. Decentralized discovery: highest_seen_version > our version → start stagger timer,
    //      verify with GitHub when timer expires
    //   3. Legacy mismatch: existing backoff-based mechanism (fallback)
    //   4. Periodic re-poll (#4073): re-run the direct startup GitHub check on a
    //      recurring, jittered ~6h schedule so a long-running node still notices a
    //      new release without a restart — even when every peer is on the same old
    //      version (so triggers 1-3 never fire). Detection-only: feeds the SAME
    //      exit-42 path.
    //
    // GitHub verification before exit-42 is always required — decentralized discovery
    // tells us *when* to check, GitHub confirms *what* to install.
    //
    // Every trigger prepares the update first (#5790) and exits only when that
    // says to (#5799). When GitHub cannot be reached for the release the node
    // stays on its current binary and records a cooldown (1 h, 2 h, then 4 h),
    // which every trigger checks before it asks GitHub or claims a retry.
    //
    // Disabled for dirty builds — `freenet update` replaces the binary with a
    // prebuilt release, which would discard local modifications (#3245)
    let (update_tx, mut update_rx) = tokio::sync::oneshot::channel::<String>();
    // Two independent reasons to skip auto-update: a dirty/dev build (#3245) OR
    // an explicit operator opt-out for a from-source deployment that runs ahead
    // of releases (#4690). A clean release build with the flag unset keeps
    // auto-update ON — see `auto_update_is_disabled`.
    let auto_update_disabled = auto_update_is_disabled(build_info::GIT_DIRTY, disable_auto_update);
    let mut update_check_task = GlobalExecutor::spawn(async move {
        use std::time::Instant;

        // Temporaries a killed write left behind never heal on their own,
        // since each write uses a new name (#5799).
        commands::rollback::sweep_stale_atomic_temps();

        // Test builds only: end the task by a panic, so a real-process test
        // can drive the exit taken when it dies without sending (#5974). The
        // panic waits for the QUIC breaker's marker to be armed, so the test
        // can observe the clean exit clearing it however slowly the node
        // starts; the value is a further delay in seconds after arming. The
        // wait is bounded so a node whose marker never arms still ends; the
        // test's own marker wait reports that case first.
        #[cfg(feature = "testing")]
        if let Some(delay) = std::env::var("FREENET_TEST_UPDATE_TASK_PANICS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
        {
            let give_up = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
            while !freenet::quic_breaker_armed() && tokio::time::Instant::now() < give_up {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            tokio::time::sleep(std::time::Duration::from_secs(delay)).await;
            panic!("test fault: the update-check task panics");
        }

        if auto_update_disabled {
            // Loud, operator-visible (issue #4580): this node never even checks
            // for updates, so it will stay on its current version indefinitely
            // with no further signal. Surface WHY rather than staying silent.
            if disable_auto_update {
                tracing::warn!(
                    "Auto-update is DISABLED by configuration (--disable-auto-update): this node \
                     will NOT detect or apply updates and will stay on version {} until you update \
                     it out-of-band. Intended only for a from-source deployment that manages its \
                     own builds (e.g. web.freenet.org); a normal release node should NOT set this.",
                    build_info::VERSION,
                );
            } else {
                // Dirty/dev build: auto-update would clobber local changes (#3245).
                tracing::warn!(
                    git_dirty = build_info::GIT_DIRTY,
                    "Auto-update is DISABLED for this dirty (locally modified) build: this node \
                     will NOT detect or apply updates and will stay on version {} until you act. \
                     This is expected for a local build. Run `freenet update` manually to switch \
                     to the latest release, or install a clean release build to re-enable \
                     auto-update.",
                    build_info::VERSION,
                );
            }
            std::future::pending::<()>().await;
            return;
        }

        // A release staged for an update this binary already is (#5790) has
        // served its purpose, however the update was applied.
        commands::update::discard_stale_staged(build_info::VERSION);

        // --- Startup update check (#3864) ---
        //
        // Ask GitHub directly, once at boot, whether a newer release exists.
        // This closes the "offline-for-days transient peer" gap where a node
        // that has fallen out of the compatible-version window has no way to
        // discover the new release via peer handshake (handshakes with an
        // incompatible peer may never complete), so the peer-signal-driven
        // update loop below never fires.
        //
        // Cross-platform: on Linux (systemd ExecStopPost), macOS (wrapper
        // script), and Windows (wrapper loop), a successful update is
        // propagated through `update_tx` → graceful shutdown → exit 42 →
        // the service manager runs `freenet update --quiet` and restarts
        // the freshly installed binary.
        //
        // Small jitter (0-60s) avoids a thundering-herd GitHub API hit when
        // many nodes restart together (e.g. post-outage). Jitter lives in
        // the caller so the helper stays pure and unit-testable.
        //
        // Fail-open: any GitHub / parse error returns None and the node
        // continues booting normally into the peer-signal loop below.
        //
        // A locked-out node (#3934) runs this check only when it can claim its
        // once-per-cooldown retry. Ungated, every restart after a failed retry
        // would ask again and exit 42 again, a burst of failed installs a day
        // bounded only by the GitHub poll budget, which on Windows counts
        // toward the wrapper's give-up limit. Claimed before logging, so a skip
        // never reads as a check that ran. `startup_update_check` takes the
        // claim's token, so the check cannot run without it.
        //
        // #5799: a release that could not be fetched recently is cooling down.
        // GitHub would only report it again, so the check is skipped, before
        // any request and before the claim.
        //
        // #6152: the decision is made here without spending anything
        // (`peek_update_attempt`), and the retry is claimed only after the
        // jitter, right before GitHub is asked (`claim_after_jitter`). This
        // task runs beside the node, so a node that dies during the jitter
        // used to spend its daily retry without a check.
        let cooling = commands::rollback::update_cooldown_pending(build_info::VERSION);
        let startup_attempt = match &cooling {
            Some(_) => None,
            None => Some(commands::auto_update::peek_update_attempt()),
        };
        if let Some((version, left)) = &cooling {
            tracing::warn!(
                version = %version,
                retry_in_min = left.as_secs().div_ceil(60),
                "Startup update check skipped: {version} is cooling down after failed attempts \
                 (#5799)"
            );
        }
        if let Some(Err(reason)) = &startup_attempt {
            tracing::warn!(
                reason = %reason,
                "Startup update check skipped: {reason}. Run `freenet update` to update now."
            );
        }
        // #6151: a node the crash-loop breaker found in a QUIC crash loop,
        // with no UDP to fall back to, checks within seconds: it is broken, and a
        // fixed release is what ends the loop. The claim below still applies.
        let startup_jitter_secs = startup_update_jitter_secs(
            freenet::quic_crash_loop_update_now(),
            freenet::config::GlobalRng::random_u64(),
        );
        // Test builds only: push the startup check out of the way, so a
        // real-process test of the check before a fatal exit is the only
        // claimant of the update attempt.
        #[cfg(feature = "testing")]
        let startup_jitter_secs = std::env::var("FREENET_TEST_STARTUP_UPDATE_JITTER_SECS")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(startup_jitter_secs);
        // `startup_check_ran` is true only if the claim, made after the
        // jitter, allowed the check.
        let (startup_check_ran, latest) = match startup_attempt {
            Some(Ok(())) => {
                let jitter =
                    tokio::time::sleep(std::time::Duration::from_secs(startup_jitter_secs));
                let checked = commands::auto_update::claim_after_jitter(
                    jitter,
                    claim_update_attempt,
                    |attempt| {
                        tracing::info!(
                            current = build_info::VERSION,
                            jitter_secs = startup_jitter_secs,
                            "Startup update check against GitHub"
                        );
                        startup_update_check(attempt, build_info::VERSION)
                    },
                )
                .await;
                match checked {
                    Ok(latest) => (true, latest),
                    Err(reason) => {
                        tracing::warn!(
                            reason = %reason,
                            "Startup update check skipped: {reason}. Run `freenet update` to update now."
                        );
                        (false, None)
                    }
                }
            }
            Some(Err(_)) | None => (false, None),
        };
        if let Some(new_version) = latest {
            // #4073: don't auto-update to a version that is locally BLOCKED — a
            // crash-loop known-bad pin OR a version that has repeatedly failed to
            // install (checksum / signature / download / extract). The installer
            // would refuse it anyway; gating here avoids a needless exit-42
            // restart cycle and is what stops the failed-install loop.
            if commands::rollback::is_version_pinned_bad(&new_version)
                || commands::rollback::is_version_install_gated(&new_version)
            {
                tracing::warn!(
                    new_version = %new_version,
                    "Startup check: newer version is locally blocked (crash-loop known-bad pin or \
                     repeated install failures); not triggering auto-update (#4073)"
                );
            } else {
                tracing::info!(
                    new_version = %new_version,
                    "Startup check: newer version on GitHub, triggering auto-update"
                );
                if stage_latest_release(build_info::VERSION, Some(&new_version))
                    .await
                    .should_exit()
                {
                    #[allow(clippy::let_underscore_must_use)]
                    let _ = update_tx.send(new_version);
                    return;
                }
            }
        }
        // INFO, not `debug!`: release builds set `release_max_level_info`
        // (crates/core/Cargo.toml), so a `debug!` here is compiled OUT of every
        // shipped binary. That left the startup check with no observable ENDING
        // on the outcome it takes most often. "The check finished and decided to
        // stay put" looked exactly like "the check was killed mid-request", and
        // the release canary (#5222) cannot pass a binary safely without telling
        // those apart: absence of a parse error is evidence that parsing worked
        // only if the check is known to have finished. Without this line Gate A
        // would wave through a binary carrying the #5221 bug whenever GitHub
        // answered slowly enough that the canary stopped the node first.
        //
        // Reached on EVERY non-triggering outcome -- already up to date, GitHub
        // unreachable, unparseable tag, #4073 locally-blocked version -- so it
        // claims only that the check ended. The WARN above it, if any, says why.
        // Do not reword it into a claim about the version, and do not change the
        // leading phrase: scripts/auto-update-canary.sh greps for it, and
        // scripts/auto-update-canary_test.sh pins it against this file.
        //
        // Only when the check actually ran: a skip above is its own terminal
        // line, and this one must keep meaning "the check finished".
        if startup_check_ran {
            tracing::info!(
                current = build_info::VERSION,
                "Startup update check complete: staying on the current version"
            );
        }

        /// Parse our version string into a (major, minor, patch) tuple for comparison.
        fn parse_our_version() -> Option<(u8, u8, u16)> {
            let parts: Vec<&str> = build_info::VERSION.split('.').collect();
            if parts.len() < 3 {
                return None;
            }
            let major: u8 = parts[0].parse().ok()?;
            let minor: u8 = parts[1].parse().ok()?;
            // Patch may have pre-release suffix
            let patch_str = parts[2].split('-').next()?;
            let patch: u16 = patch_str.parse().ok()?;
            Some((major, minor, patch))
        }

        const HARD_EXIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(6 * 3600);
        // The sentinel the max-backoff fallback sends: it knows no version.
        const GATEWAY_MISMATCH: &str = "unknown (gateway mismatch)";
        // Stagger timer: random delay 0-4 hours before updating on decentralized discovery.
        const MAX_STAGGER_SECS: u64 = 4 * 3600;
        // After a stagger check returns Skipped (GitHub unreachable or no update),
        // wait at least this long before re-arming. Prevents polling GitHub every
        // few hours indefinitely when peers report a version that isn't on GitHub yet.
        const STAGGER_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

        // Compute the delay until the next periodic GitHub re-poll, jittering the
        // base interval by ±UPDATE_REPOLL_JITTER_FRACTION using GlobalRng so nodes
        // that booted together do not poll (and restart) in lockstep.
        let repoll_delay = || {
            let rand_unit = freenet::config::GlobalRng::random_range(0.0_f64..1.0);
            jittered_repoll_interval(
                UPDATE_REPOLL_INTERVAL,
                UPDATE_REPOLL_JITTER_FRACTION,
                rand_unit,
            )
        };

        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        let mut last_mismatch_generation = version_mismatch_generation();
        let mut isolated_mismatch_since: Option<Instant> = None;
        let mut stagger_deadline: Option<Instant> = None;
        let mut stagger_cooldown_until: Option<Instant> = None;
        // First periodic re-poll is one (jittered) interval out; the boot-time
        // startup_update_check above already covered "right now".
        let mut next_repoll = Instant::now() + repoll_delay();
        // Update check when the node cannot join (#5940 prerequisite). It only
        // adds a check; the boot check and the re-poll above are untouched.
        let mut handshake_trigger = HandshakeFailureTrigger::default();
        // A boot check that ran counts as this rule's last check, so a node
        // that cannot connect at boot does not ask GitHub again a minute or
        // two later.
        handshake_trigger.seed_from_boot_check(Instant::now(), startup_check_ran);
        let our_version = parse_our_version();
        // #5799: while a newer release cools down after failed attempts,
        // nothing asks GitHub or claims a retry; the signals are kept and act
        // once it ends. A cheap file read, re-read at every gate, so a trigger
        // that stays partway through a tick holds every later one in it too.
        let cooling = || commands::rollback::update_cooldown_pending(build_info::VERSION).is_some();

        loop {
            interval.tick().await;

            // --- Priority 1: Urgent update (breaking change) ---
            if is_urgent_update() && !cooling() {
                tracing::warn!("Urgent update needed (remote's min_compatible > our version)");
                match check_if_update_available(build_info::VERSION).await {
                    UpdateCheckResult::UpdateAvailable(new_version) => {
                        tracing::info!(
                            new_version = %new_version,
                            "Urgent update confirmed on GitHub, triggering immediate auto-update"
                        );
                        if stage_latest_release(build_info::VERSION, Some(&new_version))
                            .await
                            .should_exit()
                        {
                            #[allow(clippy::let_underscore_must_use)]
                            let _ = update_tx.send(new_version);
                            return;
                        }
                    }
                    UpdateCheckResult::Skipped => {
                        // GitHub not reachable or no update yet; will retry next tick
                    }
                    UpdateCheckResult::RateLimited => {
                        // #4073: our own GitHub-poll rate limiter denied the
                        // check. Do nothing and retry when the bucket refills —
                        // do NOT exit 42 (the supervisor's `freenet update`
                        // shares the empty bucket and would no-op).
                    }
                    UpdateCheckResult::CoolingDown => {
                        // #5799: the release could not be fetched recently. The
                        // urgent signal is kept; it acts once the cooldown ends.
                    }
                    UpdateCheckResult::PinnedKnownBad => {
                        // #4073: the only newer release is pinned known-bad on
                        // this node after a crash-loop rollback. Stop trying to
                        // exit for it (the updater would only refuse it). Clear
                        // the driving signals; they re-arm on the next peer
                        // handshake, which will pick up a later, strictly-newer fix.
                        clear_urgent_update();
                        clear_version_mismatch();
                        tracing::warn!(
                            "Urgent update target is pinned known-bad after a crash-loop \
                             rollback; staying put (#4073)"
                        );
                    }
                }
            }

            // --- Priority 2: Decentralized version discovery (staggered) ---
            if let (Some(our_ver), Some(highest)) = (our_version, get_highest_seen_version()) {
                if highest > our_ver {
                    // Don't re-arm stagger if we're in cooldown after a failed check.
                    let in_cooldown =
                        stagger_cooldown_until.is_some_and(|until| Instant::now() < until);

                    if stagger_deadline.is_none() && !in_cooldown {
                        let stagger_secs =
                            freenet::config::GlobalRng::random_u64() % MAX_STAGGER_SECS;
                        let deadline =
                            Instant::now() + std::time::Duration::from_secs(stagger_secs);
                        tracing::info!(
                            highest_seen = %format!("{}.{}.{}", highest.0, highest.1, highest.2),
                            our_version = build_info::VERSION,
                            stagger_secs,
                            "Newer version discovered via peer handshake, stagger timer started"
                        );
                        stagger_deadline = Some(deadline);
                    }

                    if let Some(deadline) = stagger_deadline {
                        if Instant::now() >= deadline && !cooling() {
                            tracing::info!("Stagger timer expired, checking GitHub for updates");
                            match check_if_update_available(build_info::VERSION).await {
                                UpdateCheckResult::UpdateAvailable(new_version) => {
                                    tracing::info!(
                                        new_version = %new_version,
                                        "Update confirmed on GitHub after stagger, triggering auto-update"
                                    );
                                    if stage_latest_release(build_info::VERSION, Some(&new_version))
                                        .await
                                        .should_exit()
                                    {
                                        #[allow(clippy::let_underscore_must_use)]
                                        let _ = update_tx.send(new_version);
                                        return;
                                    }
                                }
                                UpdateCheckResult::Skipped => {
                                    // GitHub unreachable or no update yet. Enter cooldown
                                    // to avoid re-arming every tick (highest > our_ver is
                                    // permanently true once set).
                                    stagger_deadline = None;
                                    stagger_cooldown_until =
                                        Some(Instant::now() + STAGGER_COOLDOWN);
                                }
                                UpdateCheckResult::RateLimited => {
                                    // #4073: rate-limited by our own bucket — keep the
                                    // stagger deadline armed (do NOT enter the long
                                    // cooldown) so we re-check promptly once the bucket
                                    // refills, without hitting GitHub meanwhile.
                                }
                                UpdateCheckResult::CoolingDown => {
                                    // #5799: keep the deadline; the check runs
                                    // again once the cooldown ends.
                                }
                                UpdateCheckResult::PinnedKnownBad => {
                                    // #4073: discovered version is pinned known-bad
                                    // after a crash-loop rollback. Drop the stagger
                                    // and cool down (don't re-arm every tick); a
                                    // later strictly-newer fix will re-trigger.
                                    stagger_deadline = None;
                                    stagger_cooldown_until =
                                        Some(Instant::now() + STAGGER_COOLDOWN);
                                    tracing::warn!(
                                        "Staggered update target is pinned known-bad after a \
                                         crash-loop rollback; cooling down (#4073)"
                                    );
                                }
                            }
                        }
                    }
                }
            }

            // --- Priority 3: Legacy mismatch-based update (fallback) ---
            // Reset backoff when a fresh mismatch signal arrives.
            let current_generation = version_mismatch_generation();
            if current_generation != last_mismatch_generation {
                last_mismatch_generation = current_generation;
                reset_backoff();
                tracing::info!(
                    generation = current_generation,
                    "Fresh version mismatch — reset update check backoff"
                );
            }

            if has_version_mismatch() {
                let open_connections = get_open_connection_count();

                if open_connections == 0 {
                    isolated_mismatch_since.get_or_insert_with(Instant::now);
                } else {
                    isolated_mismatch_since = None;
                }

                // Hard timeout: force exit if isolated with mismatch for too long.
                if let Some(since) = isolated_mismatch_since {
                    // A locked-out node (#3934) that cannot claim its retry
                    // must not exit 42 here either. The claim is spent only on
                    // an actual exit, after staging decides (#5799), so a stay
                    // keeps a locked-out node's daily retry. That claim skips
                    // the release cooldown, which staging records before it
                    // says to exit; the check before staging honoured it.
                    // Either way the 6h window restarts, so this is not
                    // re-evaluated every tick.
                    if since.elapsed() > HARD_EXIT_TIMEOUT && !cooling() {
                        if update_attempt_claimable() {
                            tracing::error!(
                                isolated_secs = since.elapsed().as_secs(),
                                "Isolated with version mismatch >6h — forcing exit for auto-update"
                            );
                            if stage_latest_release(build_info::VERSION, None)
                                .await
                                .should_exit()
                                && claim_update_attempt_after_staging().is_ok()
                            {
                                #[allow(clippy::let_underscore_must_use)]
                                let _ = update_tx.send("unknown (hard timeout)".to_string());
                                return;
                            }
                        }
                        // Staying, or no retry to spend: the mismatch is kept.
                        isolated_mismatch_since = Some(Instant::now());
                    }
                }

                // A locked-out node does not check GitHub here, so saying it
                // does every 60s tick would be both noise and false.
                if cooling() {
                    tracing::debug!("Version mismatch detected; the release is cooling down");
                } else if should_attempt_update() {
                    tracing::info!("Version mismatch detected, checking GitHub for updates...");
                } else {
                    tracing::debug!("Version mismatch detected; auto-update locked out");
                }

                // Cooling down (#5799): no check, so no max-backoff fallback.
                let checked = if cooling() {
                    UpdateCheckResult::CoolingDown
                } else {
                    check_if_update_available(build_info::VERSION).await
                };
                match checked {
                    UpdateCheckResult::UpdateAvailable(new_version) => {
                        tracing::info!(
                            new_version = %new_version,
                            "Newer version confirmed on GitHub, triggering auto-update"
                        );
                        if stage_latest_release(build_info::VERSION, Some(&new_version))
                            .await
                            .should_exit()
                        {
                            #[allow(clippy::let_underscore_must_use)]
                            let _ = update_tx.send(new_version);
                            return;
                        }
                    }
                    UpdateCheckResult::Skipped if has_reached_max_backoff() => {
                        let open_connections = get_open_connection_count();
                        if open_connections == 0 {
                            // Claimed like every other self-initiated exit 42,
                            // so a locked-out node (#3934) cannot loop through
                            // here, and claimed only on an actual exit, after
                            // staging decides (#5799), so a stay keeps the
                            // retry; as for the hard timeout, that claim skips
                            // the cooldown staging records. On refusal the mismatch is KEPT rather than
                            // cleared: the node still knows it is isolated on an
                            // old version, so its next allowed retry (usually the
                            // peer-signal check above, once the cooldown passes)
                            // happens promptly instead of waiting for a re-poll.
                            if update_attempt_claimable() {
                                tracing::warn!(
                                    "Max backoff + 0 connections — \
                                     trusting gateway version signal, exiting for auto-update"
                                );
                                if stage_latest_release(build_info::VERSION, None)
                                    .await
                                    .should_exit()
                                    && claim_update_attempt_after_staging().is_ok()
                                {
                                    #[allow(clippy::let_underscore_must_use)]
                                    let _ = update_tx.send(GATEWAY_MISMATCH.to_string());
                                    return;
                                }
                                // Staying (#5799): the mismatch is kept, and a
                                // fresh backoff makes this fallback wait for it to
                                // climb back to the maximum (about an hour)
                                // instead of firing every tick.
                                reset_backoff();
                            }
                        } else {
                            tracing::info!(
                                open_connections,
                                "Max backoff reached but node has connections — \
                                 clearing version mismatch flag"
                            );
                            clear_version_mismatch();
                        }
                    }
                    UpdateCheckResult::Skipped => {}
                    UpdateCheckResult::RateLimited => {
                        // #4073: our own GitHub-poll rate limiter denied the
                        // check. Crucially do NOT fall through to the max-backoff
                        // "trust the gateway, exit 42" fallback above (this is a
                        // separate match arm, so a RateLimited result never
                        // reaches it): the supervisor's `freenet update` shares
                        // the same empty bucket and would just exit "already up to
                        // date", so exiting here would be a pointless restart loop.
                        // Keep the mismatch flag and retry once the bucket refills.
                    }
                    UpdateCheckResult::CoolingDown => {
                        // #5799: like RateLimited, a separate arm so it never
                        // reaches the max-backoff "trust the gateway, exit 42"
                        // fallback. The mismatch flag is kept.
                    }
                    UpdateCheckResult::PinnedKnownBad => {
                        // #4073: the gateway-advertised newer release is pinned
                        // known-bad after a crash-loop rollback. Clear the
                        // mismatch so the legacy "max-backoff + 0 connections ->
                        // exit 42" / hard-timeout fallbacks never fire for a
                        // version the updater will only refuse — that would be a
                        // slow exit-42 restart loop. The flag re-arms on the next
                        // mismatch handshake, catching a later strictly-newer fix.
                        clear_version_mismatch();
                        isolated_mismatch_since = None;
                        tracing::warn!(
                            "Version-mismatch update target is pinned known-bad after a \
                             crash-loop rollback; staying put (#4073)"
                        );
                    }
                }
            } else {
                isolated_mismatch_since = None;
            }

            // --- Priority 3b: Check on handshake failure ---
            //
            // A node with no connection whose last few bootstrap rounds, each
            // sent to every known gateway, all failed asks GitHub now instead
            // of waiting for the next re-poll (up to 7.5 h away): the network
            // may have moved past this version. Same claim, blocked-version
            // gate and staging as the re-poll; at most one check an hour per process
            // (the cap is in memory and restarts with the process). Not
            // run while a release cools down, and then it does not use up the
            // hour. It also stays out when the claim would spend a locked-out
            // node's daily retry (#3934): this fires when the node is likely
            // offline, so the retry would go on a fetch that cannot succeed.
            // The hour starts only once the claim is granted.
            if !cooling()
                && handshake_trigger.due(
                    Instant::now(),
                    get_open_connection_count(),
                    get_bootstrap_rounds_without_connection(),
                )
                && !update_attempt_would_spend_retry()
            {
                if let Ok(attempt) = claim_update_attempt() {
                    handshake_trigger.record_started(Instant::now());
                    tracing::info!(
                        rounds = get_bootstrap_rounds_without_connection(),
                        checks_started = commands::auto_update::handshake_failure_checks_started(),
                        "No connection after repeated gateway handshake failures: checking GitHub"
                    );
                    match detect_unblocked_release(attempt).await {
                        ReleaseCheck::NoneNewer => {}
                        ReleaseCheck::Blocked(new_version) => {
                            tracing::warn!(
                                new_version = %new_version,
                                "Handshake-failure check: newer version is locally blocked; not triggering auto-update"
                            );
                        }
                        ReleaseCheck::Newer(new_version) => {
                            tracing::info!(
                                new_version = %new_version,
                                "Handshake-failure check: newer version on GitHub, triggering auto-update"
                            );
                            if stage_latest_release(build_info::VERSION, Some(&new_version))
                                .await
                                .should_exit()
                            {
                                #[allow(clippy::let_underscore_must_use)]
                                let _ = update_tx.send(new_version);
                                return;
                            }
                        }
                    }
                }
            }

            // --- Priority 4: Periodic direct GitHub re-poll (#4073) ---
            //
            // Independent of any peer signal: re-run the SAME one-shot startup
            // GitHub check on a recurring, jittered schedule so a node that has
            // been up for a long time still notices a new release without a
            // restart. Before this, once the boot-time startup check ran, all
            // further detection depended on a peer signal (priorities 1-3); if an
            // entire network sat on the same old version, no node re-checked GitHub
            // and a freshly published release was never picked up.
            //
            // Detection-only: a discovered update feeds the SAME `update_tx` →
            // graceful-shutdown → exit-42 → `freenet update` path as every trigger
            // above — identical to the startup check — so all existing
            // apply/verify/signing safety (checksum fail-closed #4586, signature
            // verify #4587, crash-loop bounding #4551/#4588) applies unchanged.
            //
            // Fail-open + self-throttling: `startup_update_check` returns None on
            // any GitHub/parse/network error, so a failed poll (rate-limit,
            // outage) simply retries at the next interval (~6h) — it never hammers
            // the API or crashes the node. At 6h ± 25% the minimum interval is
            // ~4.5h, far under GitHub's unauthenticated 60 req/hr/IP limit. The
            // 60s tick advances `next_repoll`, so only one re-poll runs per
            // interval and (being sequential in this single task) it never
            // overlaps an in-flight check.
            // Not run while cooling down; the deadline is pulled in to the
            // cooldown's end below (#5799).
            if Instant::now() >= next_repoll && !cooling() {
                next_repoll = Instant::now() + repoll_delay();
                // Respect the persistent auto-update failure lockout (#3934).
                // When installs keep failing (e.g. a non-writable binary path)
                // the failure counter reaches MAX_UPDATE_FAILURES and the
                // peer-signal triggers (priorities 1-3) stop exiting for
                // auto-update via `check_if_update_available`. The periodic
                // re-poll MUST honor the same lockout — otherwise a locked-out
                // long-running node would exit-42 every interval and make the
                // supervisor rerun the same failing update, reintroducing the
                // exact loop the lockout exists to stop. The boot-time startup
                // check honours it too, through the same claim. A successful
                // manual `freenet update` clears the counter and re-enables this
                // path, and a locked-out node gets one retry per
                // UPDATE_LOCKOUT_COOLDOWN, claimed here before it asks GitHub,
                // so a stable node is not stranded forever.
                if let Ok(attempt) = claim_update_attempt() {
                    tracing::debug!(
                        current = build_info::VERSION,
                        "Periodic re-poll: checking GitHub directly for a newer release"
                    );
                    if let Some(new_version) =
                        startup_update_check(attempt, build_info::VERSION).await
                    {
                        // #4073 (rebase onto #4591/#4593): mirror the boot-time
                        // startup check — never exit-42 to a version that is
                        // locally BLOCKED (crash-loop known-bad pin OR repeatedly
                        // failed install: checksum / signature / download /
                        // extract). The installer would refuse it anyway, so an
                        // exit-42 here is a pointless restart cycle; gating it is
                        // what keeps the failed-install loop stopped. (Rate-limit
                        // is already honored upstream: this path reaches GitHub
                        // through `get_latest_version`, which consumes a node
                        // token and returns None here when the bucket is empty.)
                        if commands::rollback::is_version_pinned_bad(&new_version)
                            || commands::rollback::is_version_install_gated(&new_version)
                        {
                            tracing::warn!(
                                new_version = %new_version,
                                "Periodic re-poll: newer version is locally blocked (crash-loop \
                                 known-bad pin or repeated install failures); not triggering \
                                 auto-update (#4073)"
                            );
                        } else {
                            tracing::info!(
                                new_version = %new_version,
                                "Periodic re-poll: newer version on GitHub, triggering auto-update"
                            );
                            if stage_latest_release(build_info::VERSION, Some(&new_version))
                                .await
                                .should_exit()
                            {
                                #[allow(clippy::let_underscore_must_use)]
                                let _ = update_tx.send(new_version);
                                return;
                            }
                        }
                    }
                } else {
                    // Once per lockout episode, not once per 6h tick: a failed
                    // retry raises the failure count, which announces it again.
                    // Mirrors `LOCKOUT_WARNED_AT` in `check_if_update_available`.
                    static LOCKOUT_REPORTED_AT: std::sync::atomic::AtomicU32 =
                        std::sync::atomic::AtomicU32::new(u32::MAX);
                    let failures = commands::auto_update::get_update_failure_count();
                    if LOCKOUT_REPORTED_AT.swap(failures, std::sync::atomic::Ordering::Relaxed)
                        != failures
                    {
                        // The second state where the update machinery is silently
                        // OFF (#5244). This was `debug!`, which release builds
                        // compile out entirely (`release_max_level_info`), and the
                        // loud once-per-process warning in `check_if_update_available`
                        // is only reachable from the PEER-signal triggers — so on a
                        // node whose peers all share its version, nothing said this
                        // node would never update again.
                        //
                        // Once per episode, mirroring `LOCKOUT_WARNED_AT`: the
                        // condition usually persists until an operator acts, so
                        // repeating it every 6h is noise.
                        // Names the file as well as the command: the lockout can
                        // also be reached with the counter UNREADABLE, and in that
                        // state `freenet update` cannot clear it (the removal is
                        // best-effort and fails the same way the read did), so
                        // "run freenet update" alone would be advice that does not
                        // work. `--force` bypasses the gate for a one-off recovery.
                        // Print the directory actually in use: it is not always
                        // under HOME (see `auto_update::state_dir`).
                        let state = commands::auto_update::state_dir().map_or_else(
                            || "the Freenet state directory".to_string(),
                            |d| d.display().to_string(),
                        );
                        freenet::stderr_line!(
                            "Freenet: auto-update is LOCKED OUT on this node (repeated failed \
                         installs, #3934, or an unreadable failure counter). After failed installs it \
                         retries at most once a day; an unreadable counter stays locked until it can be read. Run `freenet \
                         update` manually, or delete `update_failures` in {state}. `freenet \
                         update --force` bypasses the gate for a single run."
                        );
                        tracing::warn!(
                            "Periodic re-poll: skipped — auto-update locked out after repeated \
                         failed installs (#3934); run `freenet update` to recover"
                        );
                    }
                }
            }

            // #5799: while a release cools down, the next re-poll is at the
            // cooldown's end (plus up to 5 min), not a whole re-poll interval
            // away, so a node no peer prompts retries on the cooldown's
            // schedule. Last in the tick, so it covers boot (the first tick
            // runs at once), a trigger or re-poll that stayed in this tick, and
            // a cooldown recorded by another process.
            if let Some((_, left)) =
                commands::rollback::update_cooldown_pending(build_info::VERSION)
            {
                next_repoll = repoll_deadline_while_cooling(
                    next_repoll,
                    Instant::now(),
                    left,
                    freenet::config::GlobalRng::random_range(0.0_f64..1.0),
                );
            }
        }
    });

    // Run the node - it will exit when it receives the shutdown signal or an update is needed
    let result = tokio::select! {
        r = run_network_node(node) => r,
        signal = &mut update_rx => {
            match &signal {
                Ok(version) => {
                    tracing::info!(version = %version, "Initiating graceful shutdown for auto-update");
                }
                Err(_) => {
                    // The update task dropped its sender without sending. Every
                    // return in it follows a send and the disabled path pends
                    // forever, so this is a panic. `main` exits
                    // EXIT_CODE_UPDATE_TASK_ENDED (46), not 0: launchd treats 0
                    // as a deliberate stop, and the macOS and Windows wrappers
                    // relaunch it without ever trying an update (#5974). Every
                    // supervisor restarts 46 with backoff, and the post-update
                    // rollback does not count it as a crash. If an operator
                    // asked the node to stop meanwhile, `finish_run` makes it 0.
                    // The task has ended, so logging its cause returns at once.
                    log_update_task_end(&mut update_check_task).await;
                    tracing::error!(
                        "Auto-update task ended unexpectedly; exiting so the supervisor \
                         restarts the node"
                    );
                }
            }
            // Trigger graceful shutdown before exiting. This properly closes peer
            // connections instead of just dropping them. `shutdown()` does not
            // wait on the update task, so it cannot hang on its absence.
            shutdown_handle.shutdown().await;
            Err(update_signal_to_error(signal))
        }
    };

    // Classified now, before the pause and the runtime drop below, so the QUIC
    // crash-loop breaker's marker is cleared well inside the supervisor's stop
    // timeout (#5940): a SIGKILL after it would leave the marker armed.
    let result = finish_run(
        result,
        shutdown_requested.load(std::sync::atomic::Ordering::SeqCst),
    );
    if quic_breaker_exit_is_clean(&result) {
        freenet::quic_breaker_clean_exit();
    }

    // Clean up tasks
    signal_task.abort();
    update_check_task.abort();
    commit_probation_task.abort();
    #[cfg(all(unix, feature = "jemalloc-prof"))]
    heap_dump_task.abort();

    // Allow time for channels to drain and tasks to clean up.
    // 100ms was insufficient; 2s gives spawned tasks time to notice cancellation
    // and complete their cleanup without being forcefully killed by SIGKILL.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    if result.is_ok() {
        tracing::info!("Graceful shutdown complete");
    }

    result
}

/// What asking GitHub for a newer release found, after the local blocks.
enum ReleaseCheck {
    /// No release newer than this binary, or GitHub could not be reached.
    NoneNewer,
    /// A newer release this node must not install: pinned known-bad after a
    /// crash-loop rollback, or its install repeatedly failed (#4073).
    Blocked(String),
    /// A newer release that may be installed.
    Newer(String),
}

/// The one-shot GitHub check and the local-block gate shared by the
/// handshake-failure trigger and the update check before a fatal exit: each
/// logs and acts on the result its own way.
async fn detect_unblocked_release(attempt: commands::auto_update::UpdateAttempt) -> ReleaseCheck {
    let Some(new_version) =
        commands::auto_update::startup_update_check(attempt, build_info::VERSION).await
    else {
        return ReleaseCheck::NoneNewer;
    };
    if commands::rollback::is_version_pinned_bad(&new_version)
        || commands::rollback::is_version_install_gated(&new_version)
    {
        ReleaseCheck::Blocked(new_version)
    } else {
        ReleaseCheck::Newer(new_version)
    }
}

/// Whether auto-update is off for this process (a dirty build or the operator's
/// opt-out), so the update check before a fatal exit stays out.
static FATAL_EXIT_UPDATE_DISABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The check registered with the library to run before a transport-fatal exit
/// (`freenet::register_fatal_exit_update_check`).
fn fatal_exit_update_check()
-> std::pin::Pin<Box<dyn std::future::Future<Output = freenet::FatalExitCheckEnd> + Send>> {
    Box::pin(check_for_update_before_fatal_exit())
}

/// Wait for an operator's stop (SIGTERM, or Ctrl+C), which ends the update
/// check before a fatal exit: the node's own signal handling is not running
/// yet or any more at that point, and a stop that waits out the check can run
/// into the service manager's stop timeout.
///
/// The SIGTERM listener is installed when this is called, not when the future
/// is first polled, so a SIGTERM that arrives as the check starts is not
/// missed. Ctrl+C's handler is installed on the first poll, which the caller's
/// `select!` makes at once, before the check's own steps run.
fn stop_signal() -> impl std::future::Future<Output = ()> {
    use tokio::signal;
    #[cfg(unix)]
    let sigterm = signal::unix::signal(signal::unix::SignalKind::terminate()).ok();
    async move {
        // Registered independently: a SIGTERM listener that could not be
        // installed must not make Ctrl+C a no-op.
        let term = async {
            #[cfg(unix)]
            if let Some(mut sigterm) = sigterm {
                sigterm.recv().await;
                return;
            }
            std::future::pending::<()>().await;
        };
        // A Ctrl+C handler that could not be installed is not a stop.
        let interrupt = async {
            if signal::ctrl_c().await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            () = term => {},
            () = interrupt => {},
        }
    }
}

/// [`check_for_update_before_fatal_exit_steps`], abandoned when an operator
/// asks the process to stop.
async fn check_for_update_before_fatal_exit() -> freenet::FatalExitCheckEnd {
    let stop = stop_signal();
    tokio::select! {
        () = check_for_update_before_fatal_exit_steps() => freenet::FatalExitCheckEnd::Finished,
        () = stop => {
            tracing::info!("Fatal-exit update check: stopped by a signal, exiting now");
            freenet::FatalExitCheckEnd::Stopped
        }
    }
}

/// Test builds only: make the check hang or panic, so a real-process test can
/// drive the exit's bound, its reaction to a stop and to a panicking check.
#[cfg(feature = "testing")]
async fn test_fatal_exit_check_faults() {
    if std::env::var_os("FREENET_TEST_FATAL_EXIT_CHECK_PANICS").is_some() {
        panic!("test fault: the fatal-exit update check panics");
    }
    if std::env::var_os("FREENET_TEST_FATAL_EXIT_CHECK_HANGS").is_some() {
        tracing::info!("Fatal-exit update check: test fault, hanging");
        std::future::pending::<()>().await;
    }
}

/// The steps of the handshake-failure check (cooling and retry-spend gates, the
/// claim, `detect_unblocked_release`, `stage_latest_release`), without its
/// `update_tx` send: the caller exits the
/// process whatever this finds, and the supervisor's update hook installs what
/// was staged. Bounded by the caller's timeout; fails open on every error.
async fn check_for_update_before_fatal_exit_steps() {
    #[cfg(feature = "testing")]
    test_fatal_exit_check_faults().await;
    use commands::auto_update::{claim_update_attempt, update_attempt_would_spend_retry};
    use commands::update::stage_latest_release;
    if FATAL_EXIT_UPDATE_DISABLED.load(std::sync::atomic::Ordering::Relaxed) {
        tracing::info!("Fatal-exit update check skipped: auto-update is disabled on this node");
        return;
    }
    if commands::rollback::update_cooldown_pending(build_info::VERSION).is_some()
        || update_attempt_would_spend_retry()
    {
        tracing::warn!(
            "Fatal-exit update check skipped: a release is cooling down or the update retry is \
             locked out"
        );
        return;
    }
    let Ok(attempt) = claim_update_attempt() else {
        tracing::warn!("Fatal-exit update check skipped: the update attempt claim was refused");
        return;
    };
    tracing::info!(
        current = build_info::VERSION,
        "Fatal-exit update check: asking GitHub before the process exits"
    );
    let new_version = match detect_unblocked_release(attempt).await {
        ReleaseCheck::NoneNewer => {
            tracing::info!("Fatal-exit update check: no newer release found");
            return;
        }
        ReleaseCheck::Blocked(new_version) => {
            tracing::warn!(
                new_version = %new_version,
                "Fatal-exit update check: newer version is locally blocked; not staging it"
            );
            return;
        }
        ReleaseCheck::Newer(new_version) => new_version,
    };
    tracing::info!(
        new_version = %new_version,
        "Fatal-exit update check: newer version on GitHub, staging it before the exit"
    );
    let staged = stage_latest_release(build_info::VERSION, Some(&new_version)).await;
    tracing::info!(new_version = %new_version, staged = ?staged, "Fatal-exit update check: finished");
}

/// The startup update check waits a random 0 to this many seconds first
/// (thundering-herd jitter). A gateway's QUIC restore restart waits longer
/// (`freenet::QUIC_RESTORE_MIN_UPTIME`).
const STARTUP_UPDATE_JITTER_MAX_SECS: u64 = 60;

/// Whether a gateway may exit to restore QUIC (#5940).
#[derive(Debug, PartialEq, Eq)]
enum GatewayQuicRestarts {
    /// Our own unit's marker (`FREENET_SUPERVISED`): it restarts the node.
    Enabled,
    /// systemd without our marker: it may not restart the node (a
    /// `systemd-run` command, `Restart=no`), so off, with a WARN.
    OffUnverified,
    /// No supervisor.
    Off,
}

/// Only a supervisor known to restart the node turns gateway restarts on.
fn gateway_quic_restarts(status: commands::auto_update::SupervisorStatus) -> GatewayQuicRestarts {
    use commands::auto_update::SupervisorStatus;
    match status {
        SupervisorStatus::Supervised => GatewayQuicRestarts::Enabled,
        SupervisorStatus::SupervisedUnverified => GatewayQuicRestarts::OffUnverified,
        SupervisorStatus::Unsupervised => GatewayQuicRestarts::Off,
    }
}

/// Sleep `window`, then, if `wait_for_open` had to wait for the transport to
/// open (a QUIC crash-loop backoff, #6151), sleep a whole `window` again, until
/// it has not. The update probation commits after this, so the backoff's wait
/// with the transport closed never counts as healthy uptime.
// No upper bound on purpose: if a backoff flag were ever left pending, this
// keeps the rollback armed rather than committing a probation for a node whose
// transport never opened, which is the failure the wait exists to prevent.
async fn wait_for_healthy_window<Fut: std::future::Future<Output = bool>>(
    window: std::time::Duration,
    wait_for_open: impl Fn() -> Fut,
) {
    loop {
        tokio::time::sleep(window).await;
        if !wait_for_open().await {
            break;
        }
    }
}

/// The startup update check's jitter when the QUIC crash-loop breaker found
/// this start in a crash loop with no UDP to fall back to (#6151): short, so
/// the check is still prompt, but a fleet that crashes together does not send
/// its checks to GitHub at the same second (peers behind one NAT share its
/// unauthenticated rate limit).
const CRASH_LOOP_UPDATE_JITTER_MAX_SECS: u64 = 5;

/// The startup update check's jitter: under [`CRASH_LOOP_UPDATE_JITTER_MAX_SECS`]
/// when the QUIC crash-loop breaker found this start in a crash loop with no
/// UDP to fall back to (#6151), otherwise `random` reduced to under [`STARTUP_UPDATE_JITTER_MAX_SECS`].
fn startup_update_jitter_secs(crash_loop: bool, random: u64) -> u64 {
    if crash_loop {
        random % CRASH_LOOP_UPDATE_JITTER_MAX_SECS
    } else {
        random % STARTUP_UPDATE_JITTER_MAX_SECS
    }
}

/// Whether a finished run (after [`finish_run`]) ended cleanly for the QUIC
/// crash-loop breaker (#5940): an operator stop, which `finish_run` made `Ok`,
/// or an auto-update exit. A dead update-check task ([`UpdateTaskEndedError`])
/// is also clean: the fault is not QUIC's, and it must not turn QUIC off. Every
/// other ending leaves the marker armed.
fn quic_breaker_exit_is_clean(result: &anyhow::Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(e) => {
            e.downcast_ref::<commands::auto_update::UpdateNeededError>()
                .is_some()
                || e.downcast_ref::<UpdateTaskEndedError>().is_some()
        }
    }
}

/// Decide what a finished node run means for the PROCESS EXIT CODE (#5227).
///
/// `run_network_node` reports a clean SIGTERM/SIGINT stop as
/// `Err(EventLoopExitReason::GracefulShutdown)` — a typed sentinel, not a real
/// error. `main` used to hand that straight to its `eprintln!("Error: …")` +
/// `std::process::exit(1)` fallback, so a deliberate `systemctl stop` was logged
/// as `status=1/FAILURE`; and because `rollback::classify_stop` treats any
/// status outside {0, 2, 42, 43, 44, 46} as a crash, three clean stops of a freshly
/// updated node inside its post-update probation window were enough to trigger
/// an auto-rollback of a perfectly healthy release (#4073).
///
/// Two conditions are required to map that to a success exit, and the second is
/// the load-bearing one:
///
/// 1. `listener_exit_is_graceful(&err)` — the SAME predicate the #4549
///    fatal-listener force-exit path uses, so the two cannot disagree about
///    which errors are candidates.
/// 2. `shutdown_requested` — THIS process asked the node to stop, because an
///    operator signalled it.
///
/// (1) alone is NOT sufficient, and this is the whole reason the flag exists.
/// `p2p_protoc` raises the very same `GracefulShutdown` when a critical internal
/// channel dies (`ChannelCloseReason::{Bridge, Controller, Notification,
/// OpExecution}`) — a node-fatal fault that logs `CRITICAL: Channel closed …`.
/// `client_events.rs` likewise sends the identical `NodeEvent::Disconnect` when
/// every client transport has died, a degraded state its own comments call
/// "restart recommended". Neither is distinguishable from an operator stop at the
/// p2p layer, so this flag is the sole discriminator. Both must keep a non-zero
/// exit: on Linux that is what still fires the unit's `ExecStopPost` self-heal
/// and counts the crash toward probation, and the macOS/Windows wrappers relaunch
/// an exit 0 without checking for an update or counting a crash (#5228).
///
/// The auto-update exit is untouched: it surfaces as `UpdateNeededError`, not an
/// `EventLoopExitReason`, so it still exits 42 and still fires the supervisor's
/// `freenet update` hook. In the rare race where an update is detected in the
/// same instant as a SIGTERM, the unbiased `select!` above may resolve the node
/// arm and the exit is a clean 0 — the operator asked us to stop, so stopping
/// wins, and the update is picked up by `startup_update_check` on the next boot.
///
/// The same holds for a dead update-check task ([`UpdateTaskEndedError`],
/// #5974) when a stop was requested: the operator asked the node to stop, so it
/// exits 0 like any other stop, and the next start runs the update task again.
/// Without a stop request it stays an error and `main` exits
/// [`commands::auto_update::EXIT_CODE_UPDATE_TASK_ENDED`], which every
/// supervisor restarts.
fn finish_run(result: anyhow::Result<()>, shutdown_requested: bool) -> anyhow::Result<()> {
    match result {
        Err(e) if shutdown_requested && freenet::listener_exit_is_graceful(&e) => Ok(()),
        Err(e) if shutdown_requested && e.downcast_ref::<UpdateTaskEndedError>().is_some() => {
            Ok(())
        }
        other => other,
    }
}

/// Exit code when another freenet instance is already running.
/// Listed in RestartPreventExitStatus and SuccessExitStatus in the systemd
/// service file so systemd does not restart and does not count it as a failure.
const EXIT_CODE_ALREADY_RUNNING: i32 = 43;

/// Error returned when another freenet process already occupies the WS API port.
#[derive(Debug, thiserror::Error)]
#[error("another freenet instance is already running")]
struct AlreadyRunningError;

/// Error returned by the startup preflight ([`check_for_existing_process`])
/// when a non-Freenet process already occupies the WS API port on the primary
/// address. (A conflict on the dual-stack companion is never fatal; see
/// `server::serve_dual_stack`.) Never use it for a bind-time conflict: those
/// exit 1 as on v0.2.178 (see [`classify_bind_conflict_exit`]), and only borrow
/// its text as a hint.
///
/// Exits with [`commands::auto_update::EXIT_CODE_PORT_IN_USE`] (47) rather than
/// `EXIT_CODE_ALREADY_RUNNING` (43) or generic crash (1): interactive users get
/// a non-zero exit with an actionable `--ws-api-port` message, while rollback
/// and service supervisors treat 47 as a non-crash external port conflict
/// (never rolling back, never running `pkill`, and backing off rather than
/// tight-looping or triggering post-stop updates).
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct PortInUseError {
    message: String,
}

impl PortInUseError {
    fn new(
        port: u16,
        addr: std::net::SocketAddr,
        pid: Option<u32>,
        process_name: Option<String>,
    ) -> Self {
        let owner = match (process_name, pid) {
            (Some(name), Some(pid)) => format!(" ({name}, PID {pid})"),
            (None, Some(pid)) => format!(" (PID {pid})"),
            (Some(name), None) => format!(" ({name})"),
            (None, None) => String::new(),
        };
        // Deliberately say "occupied by another process" rather than "already in use":
        // deployed pre-PR macOS launchd wrappers keep running their in-memory shell
        // loop after self-update and grep stderr for "already in use" to trigger
        // `pkill -f "freenet network"`. Avoiding that phrase prevents an updated
        // binary exiting 47 from causing an older wrapper to kill unrelated nodes.
        Self {
            message: format!(
                "Port {port} ({addr}) is occupied by another process{owner}. \
                 Stop that process or start Freenet on a different port with --ws-api-port."
            ),
        }
    }
}

/// Classification of whatever process currently answers on the WS API port.
///
/// Only positive evidence produces [`PortOccupant::Other`]. If neither the HTTP
/// probe nor `/proc` yields positive evidence that the holder is non-Freenet
/// (for example a busy/wedged Freenet node owned by another UID or on macOS or
/// Windows whose `/v1/version` timed out), we return [`PortOccupant::Unknown`]
/// and fall back conservatively to [`AlreadyRunningError`] (exit 43).
#[derive(Debug, Clone, PartialEq, Eq)]
enum PortOccupant {
    /// Another Freenet instance (identified via `/v1/version` or process name).
    Freenet,
    /// Positively identified non-Freenet program holding the port.
    Other { process_name: Option<String> },
    /// The listener closed between the initial TCP probe and the HTTP probe,
    /// so the port is now free (retry or proceed to bind rather than exiting).
    Gone,
    /// Occupant could not be positively identified (e.g. probe timed out with
    /// no readable PID); conservatively handled like an existing Freenet node.
    Unknown,
}

/// Outcome of the startup `GET /v1/version` probe against an occupied port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HttpProbeResult {
    /// Answered with a valid complete `/v1/version` JSON payload AND the
    /// product-specific `x-freenet-node: true` header.
    FreenetVerified,
    /// Answered with a valid complete `{"version": "<non-empty>"}` JSON payload
    /// without `x-freenet-node: true` (older Freenet builds prior to the
    /// identity header, or an unrelated server with a generic `/v1/version`).
    FreenetLegacy,
    /// Sent positive complete non-Freenet bytes (e.g. another HTTP server,
    /// >8 KiB response, invalid framing, SSH/Redis/Postgres banner, or TLS alert).
    NonFreenet,
    /// The peer actively refused the probe connection (listener exited in the
    /// window between the initial connect check and this probe, OR a wildcard
    /// fallback probed loopback while the listener is on another IP).
    ConnectionRefused,
    /// Timed out, errored mid-stream, received 0 bytes, returned incomplete
    /// headers/body, or got a 408/429/5xx response from an overloaded server.
    Inconclusive,
}

/// The update-check task ended without asking for an update (#5974).
#[derive(Debug, thiserror::Error)]
#[error("the auto-update task ended unexpectedly")]
struct UpdateTaskEndedError;

/// The error the node exits with when the update-check task ends without
/// sending. `main` turns it into
/// [`commands::auto_update::EXIT_CODE_UPDATE_TASK_ENDED`] (46), which every
/// supervisor restarts and the post-update rollback does not count as a crash.
fn update_task_ended() -> anyhow::Error {
    UpdateTaskEndedError.into()
}

/// What the `update_rx` arm of the run `select!` resolves to: an update exit
/// when a version arrived, [`UpdateTaskEndedError`] when the sender was dropped.
fn update_signal_to_error(
    signal: Result<String, tokio::sync::oneshot::error::RecvError>,
) -> anyhow::Error {
    match signal {
        Ok(new_version) => commands::auto_update::UpdateNeededError { new_version }.into(),
        Err(_) => update_task_ended(),
    }
}

/// How the update-check task ended, as far as its handle says.
#[derive(Debug, PartialEq, Eq)]
enum UpdateTaskEnd {
    /// It returned without asking for an update.
    Returned,
    /// It panicked; the payload as text.
    Panicked(String),
    /// Its handle reported a failure that is not a panic (a cancellation).
    Failed(String),
    /// Its handle did not resolve within the bound.
    Unresolved,
}

/// How long [`log_update_task_end`] waits for the handle to resolve.
const UPDATE_TASK_END_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Classify how the update-check task ended. The task has already dropped its
/// sender, so this normally returns at once; the timeout bounds it if the
/// handle has not resolved yet. Separate from the logging so a test can assert
/// on the classification without a tracing capture.
async fn update_task_end(task: &mut tokio::task::JoinHandle<()>) -> UpdateTaskEnd {
    match tokio::time::timeout(UPDATE_TASK_END_WAIT, task).await {
        Ok(Ok(())) => UpdateTaskEnd::Returned,
        Ok(Err(e)) if e.is_panic() => {
            let payload = e.into_panic();
            let msg = payload
                .downcast_ref::<&str>()
                .map(|s| (*s).to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "non-string panic payload".to_string());
            UpdateTaskEnd::Panicked(msg)
        }
        Ok(Err(e)) => UpdateTaskEnd::Failed(e.to_string()),
        Err(_) => UpdateTaskEnd::Unresolved,
    }
}

/// Log why the update-check task ended (panic payload if it panicked).
async fn log_update_task_end(task: &mut tokio::task::JoinHandle<()>) {
    match update_task_end(task).await {
        UpdateTaskEnd::Returned => {
            tracing::error!("Auto-update task returned without requesting an update");
        }
        UpdateTaskEnd::Panicked(msg) => {
            tracing::error!(panic = %msg, "Auto-update task panicked");
        }
        UpdateTaskEnd::Failed(error) => {
            tracing::error!(error = %error, "Auto-update task failed");
        }
        UpdateTaskEnd::Unresolved => {
            tracing::error!("Auto-update task has not finished; cause unknown");
        }
    }
}

/// How many times to probe the WS API port before concluding it is genuinely
/// held by a live process.
///
/// A process that was just OOM-killed can keep its listening socket
/// answering for a short window while the kernel finishes tearing it down.
/// Before this retry loop existed, a single 500ms probe treated that corpse
/// exactly like a live instance and exited 43 immediately — and because
/// `Restart=always` retried within milliseconds, every restart attempt hit
/// the same still-answering corpse, burning systemd's `StartLimitBurst`
/// before the socket was actually released and leaving the gateway down
/// with no self-heal (#4565, 2026-07-17 vega outage).
///
/// # The corpse window, measured
///
/// The budget below is anchored to measurement, not to the intuition that a
/// socket "goes away within seconds". Measured on Linux 6.8 (nova, 2026-09)
/// by SIGKILLing a process holding a LISTEN socket and polling until
/// `connect()` was refused:
///
/// | RSS at kill | LISTEN socket released at |
/// |-------------|---------------------------|
/// | 8 GiB       | t = 2.0 s                 |
/// | 20 GiB      | t = 1.8 s                 |
/// | 24 GiB      | t = 6.2 s                 |
///
/// The window tracks how much work `exit_mm()` has to do, which is why a
/// large-RSS gateway holds its socket for seconds where a small process
/// releases it in microseconds.
///
/// 6 attempts 1s apart sleeps ~5s in total (5 sleeps — the last attempt does
/// not sleep after itself), which covers the 8 GiB and 20 GiB cases outright.
///
/// It does **not** cover the 24 GiB case: at 6.2s this loop has already given
/// up and exited 43. That is stated rather than rounded up to "comfortably
/// outlasts". The residual benefit in that case is a different one, and still
/// worth having: spending ~5s per attempt spreads systemd's
/// `StartLimitBurst=5` over ~25s instead of the milliseconds it took on
/// 2026-07-17, so the burst is no longer exhausted before the socket is
/// released and `Restart=always` still gets a real attempt afterwards.
const EXISTING_PROCESS_PROBE_ATTEMPTS: u32 = 6;

/// How long to wait between probes.
///
/// Deliberately **unjittered**, overriding `.claude/rules/code-style.md`'s
/// "all retry/backoff loops MUST apply random jitter". Recorded here so the
/// override is a decision on the record rather than a finding every future
/// review and lint bot re-raises.
///
/// Jitter exists to break up a thundering herd: many independent retriers
/// converging on one contended resource, where synchronised retries amplify
/// the contention they are waiting out. This loop has none of that shape.
///
/// - It is a single process, polling its own loopback port and its own
///   `/proc`, a bounded 6 times, once at startup. There is no fleet.
/// - What it waits on is the kernel finishing `exit_files()` for a dead
///   process. That runs on the kernel's own schedule; a loopback `connect()`
///   and a `/proc/<pid>` stat neither compete for it nor push back on it, so
///   aligned polls cannot prolong what they are waiting for.
/// - Concurrent freenet instances poll different ports by construction — each
///   probes only its own configured `ws_api` port — so there is no shared
///   queue for them to synchronise on even in the multi-instance case.
const EXISTING_PROCESS_PROBE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Build the socket address to probe before binding the WS API: the PRIMARY
/// address only. On Unix a wildcard bind address (`0.0.0.0`, `::`) is mapped
/// to its family's loopback, which is where a `connect` to the wildcard goes
/// there anyway. On Windows a wildcard primary is NOT probed: v0.2.178 probed
/// the literal wildcard, which never connects on Windows, so such a node went
/// on to bind and, on a conflict, exited 1, which supervisors follow with
/// `freenet update`. Probing loopback instead made it exit 43/47, which they
/// never do (#6842 regression). See [`ws_api_probe_addrs_on`].
///
/// Deliberately not the dual-stack companion (`127.0.0.1:7509` when the
/// primary default is `[::1]:7509`): `server::serve_dual_stack` treats the
/// companion as best-effort, so anything answering there (an IPv4-only
/// `ssh -L`, docker-proxy) must not stop startup. Probing it made such a node
/// exit 43/47, which no supervisor follows with `freenet update`, so it could
/// never be reached by a later fix (#6842 regression).
fn ws_api_probe_addrs(address: std::net::IpAddr, port: u16) -> Vec<std::net::SocketAddr> {
    ws_api_probe_addrs_on(address, port, cfg!(windows))
}

/// [`ws_api_probe_addrs`] with the platform passed in, so the Windows rule is
/// tested on every host.
fn ws_api_probe_addrs_on(
    address: std::net::IpAddr,
    port: u16,
    windows: bool,
) -> Vec<std::net::SocketAddr> {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    if windows && address.is_unspecified() {
        return Vec::new();
    }

    let connectable = |ip: IpAddr| match ip {
        IpAddr::V4(v4) => IpAddr::V4(if v4.is_unspecified() {
            Ipv4Addr::LOCALHOST
        } else {
            v4
        }),
        IpAddr::V6(v6) => IpAddr::V6(if v6.is_unspecified() {
            Ipv6Addr::LOCALHOST
        } else {
            v6
        }),
    };

    vec![SocketAddr::from((connectable(address), port))]
}

fn probe_occupied_addr(addrs: &[std::net::SocketAddr]) -> Option<std::net::SocketAddr> {
    use std::net::TcpStream;
    use std::time::Duration;

    addrs
        .iter()
        .copied()
        .find(|addr| TcpStream::connect_timeout(addr, Duration::from_millis(500)).is_ok())
}

/// Read the process short name (`/proc/<pid>/comm`) on Linux.
#[cfg(target_os = "linux")]
fn pid_process_name(pid: u32) -> Option<String> {
    let comm = std::fs::read_to_string(format!("/proc/{pid}/comm")).ok()?;
    let trimmed = comm.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[cfg(not(target_os = "linux"))]
fn pid_process_name(_pid: u32) -> Option<String> {
    None
}

/// Overall wall-clock budget for probing `GET /v1/version` on an occupied port.
/// Matches `commands::open_link::probe_version_on` (1500 ms) so a loaded
/// Freenet node has time to reply while a trickle/tarpit listener cannot stall
/// startup past this bound.
const HTTP_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(1500);

/// Maximum response bytes read during the `/v1/version` probe (matches
/// `commands::open_link::probe_version_on`).
const HTTP_PROBE_MAX_BYTES: usize = 8192;

/// Send a bounded `GET /v1/version` request to `addr` to determine whether the
/// listener is a Freenet node, positively a non-Freenet responder, or
/// inconclusive (timed out / failed with 0 bytes).
fn probe_http_occupant(addr: std::net::SocketAddr) -> HttpProbeResult {
    probe_http_occupant_with_timeout(addr, HTTP_PROBE_TIMEOUT)
}

fn probe_http_occupant_with_timeout(
    addr: std::net::SocketAddr,
    timeout: std::time::Duration,
) -> HttpProbeResult {
    use commands::open_link::{VersionProbeOutcome, probe_version_tcp};

    // Classify immediately as soon as we have a complete framed response (or
    // clear non-HTTP bytes), without waiting for keep-alive EOF or the 1500 ms
    // deadline. Close-delimited HTTP 200 responses have `saw_eof == false` mid-
    // stream so we wait for EOF rather than accepting a JSON prefix early.
    match probe_version_tcp(
        addr,
        timeout,
        HTTP_PROBE_MAX_BYTES,
        |bytes, saw_eof, hit_cap| match classify_http_probe_response(bytes, saw_eof, hit_cap) {
            HttpProbeResult::Inconclusive => None,
            definitive @ (HttpProbeResult::FreenetVerified
            | HttpProbeResult::FreenetLegacy
            | HttpProbeResult::NonFreenet
            | HttpProbeResult::ConnectionRefused) => Some(definitive),
        },
    ) {
        VersionProbeOutcome::Refused => HttpProbeResult::ConnectionRefused,
        VersionProbeOutcome::Inconclusive => HttpProbeResult::Inconclusive,
        VersionProbeOutcome::Classified(result) => result,
    }
}

/// Pure classifier for raw bytes returned by a `GET /v1/version` probe.
///
/// Tracks EOF (`saw_eof`) and the 8 KiB read cap (`hit_cap`) separately so:
/// - Complete framed responses (`Content-Length` or `Transfer-Encoding: chunked`)
///   and non-200/non-HTTP responses classify immediately without waiting for EOF.
/// - Close-delimited HTTP 200 responses are only considered complete once
///   `saw_eof` is true (never accepting a JSON prefix before EOF).
/// - Invalid/conflicting `Content-Length` headers and responses hitting the
///   8 KiB cap without matching Freenet's ~150-byte `/v1/version` reply
///   classify positively as [`HttpProbeResult::NonFreenet`].
/// - Incomplete HTTP headers/bodies before EOF/cap and `408`/`429`/`5xx`
///   responses stay [`HttpProbeResult::Inconclusive`].
fn classify_http_probe_response(response: &[u8], saw_eof: bool, hit_cap: bool) -> HttpProbeResult {
    use commands::open_link::{
        FreenetVersionMatch, HttpBodyFraming, classify_freenet_version_response,
        complete_http_body_with_eof, http_body_framing,
    };

    if response.is_empty() {
        return HttpProbeResult::Inconclusive;
    }
    let text = String::from_utf8_lossy(response);
    match classify_freenet_version_response(&text, saw_eof) {
        FreenetVersionMatch::Verified { .. } => return HttpProbeResult::FreenetVerified,
        FreenetVersionMatch::Legacy => return HttpProbeResult::FreenetLegacy,
        FreenetVersionMatch::NoMatch => {}
    }
    if text.starts_with("HTTP/") {
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            return if hit_cap {
                HttpProbeResult::NonFreenet
            } else {
                HttpProbeResult::Inconclusive
            };
        };
        let status_code = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok());
        return match status_code {
            Some(408 | 429 | 500..=599) => HttpProbeResult::Inconclusive,
            Some(200) => {
                if hit_cap
                    || http_body_framing(head) == HttpBodyFraming::Invalid
                    || complete_http_body_with_eof(head, body, saw_eof).is_some()
                {
                    HttpProbeResult::NonFreenet
                } else {
                    HttpProbeResult::Inconclusive
                }
            }
            _ => HttpProbeResult::NonFreenet,
        };
    }
    if !saw_eof && !hit_cap && "HTTP/".starts_with(text.as_ref()) {
        return HttpProbeResult::Inconclusive;
    }
    HttpProbeResult::NonFreenet
}

/// Pure occupant classifier combining the HTTP probe result with optional
/// `/proc/<pid>/comm` metadata. Only positive evidence yields
/// [`PortOccupant::Other`].
///
/// `probe_reaches_conflict` is `true` when the probed socket address is the
/// actual conflicting listener's address (or a non-wildcard address), and
/// `false` when a wildcard bind (`0.0.0.0` / `::`) had to fall back to probing
/// loopback without knowing the listener's concrete IP. When `false`, a
/// `ConnectionRefused` on loopback does NOT mean the conflicting listener
/// vanished, so it is treated as `Inconclusive` and never discards a resolved
/// PID/process name.
fn classify_occupant_from_signals(
    http: HttpProbeResult,
    pid: Option<u32>,
    self_pid: u32,
    process_name: Option<String>,
    probe_reaches_conflict: bool,
) -> PortOccupant {
    let effective_http = if http == HttpProbeResult::ConnectionRefused && !probe_reaches_conflict {
        HttpProbeResult::Inconclusive
    } else {
        http
    };

    if effective_http == HttpProbeResult::ConnectionRefused {
        return PortOccupant::Gone;
    }
    if effective_http == HttpProbeResult::FreenetVerified {
        return PortOccupant::Freenet;
    }
    // Positive process-name identity for another live `freenet` process beats
    // a non-version HTTP reply (e.g. older build without `/v1/version`, host
    // filter rejection, or a transient error under load).
    if matches!((pid, process_name.as_deref()), (Some(p), Some("freenet")) if p != self_pid) {
        return PortOccupant::Freenet;
    }
    match effective_http {
        HttpProbeResult::FreenetVerified => PortOccupant::Freenet,
        HttpProbeResult::FreenetLegacy => {
            // A generic `{"version": "..."}` reply without `x-freenet-node: true`
            // may be an older Freenet release (conservative fallback -> Freenet
            // when no contradicting process name is available), OR an unrelated
            // server on Linux whose `/proc/<pid>/comm` proves it is not `freenet`.
            match (pid, process_name) {
                (Some(p), Some(name)) if p != self_pid => PortOccupant::Other {
                    process_name: Some(name),
                },
                _ => PortOccupant::Freenet,
            }
        }
        HttpProbeResult::ConnectionRefused => PortOccupant::Gone,
        HttpProbeResult::NonFreenet => PortOccupant::Other { process_name },
        HttpProbeResult::Inconclusive => match (pid, process_name) {
            (Some(p), Some(name)) if p != self_pid => PortOccupant::Other {
                process_name: Some(name),
            },
            _ => PortOccupant::Unknown,
        },
    }
}

/// Classify the live process answering on `addr` using positive evidence from
/// `GET /v1/version` and (on Linux) `/proc/<pid>/comm`.
fn classify_port_occupant(addr: std::net::SocketAddr, pid: Option<u32>) -> PortOccupant {
    classify_port_occupant_with_reachability(addr, pid, true)
}

fn classify_port_occupant_with_reachability(
    addr: std::net::SocketAddr,
    pid: Option<u32>,
    probe_reaches_conflict: bool,
) -> PortOccupant {
    let http = probe_http_occupant(addr);
    let process_name = if http == HttpProbeResult::FreenetVerified {
        None
    } else {
        pid.and_then(pid_process_name)
    };
    classify_occupant_from_signals(
        http,
        pid,
        std::process::id(),
        process_name,
        probe_reaches_conflict,
    )
}

fn wildcard_to_loopback(addr: std::net::SocketAddr) -> std::net::SocketAddr {
    match addr.ip() {
        std::net::IpAddr::V4(v4) if v4.is_unspecified() => {
            std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, addr.port()))
        }
        std::net::IpAddr::V6(v6) if v6.is_unspecified() => {
            std::net::SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, addr.port()))
        }
        std::net::IpAddr::V4(_) | std::net::IpAddr::V6(_) => addr,
    }
}

/// Map a bind-time [`ClientApiPortInUse`] conflict and its live-occupant
/// classification to `(exit_code, stderr_message)`.
///
/// The exit code is always `1`, whatever the occupant, and stderr is what
/// v0.2.178 printed for every bind-time failure, so every supervisor handles
/// it exactly as it did then. Under systemd `ExecStopPost`, nix and docker,
/// exit 1 runs `freenet update`; the Windows wrapper does too for a
/// `PermissionDenied` (excluded port range). #6842 mapped a bind-time
/// `Freenet` occupant to 43 and `Other` / `PermissionDenied` to 47, which no
/// supervisor follows with an update, so a node that hit one could never be
/// reached by a later fix. Rule: no condition that was update-reachable on
/// v0.2.178 may become non-update-reachable.
///
/// The message always starts with the full error chain, as on v0.2.178. For
/// an `AddrInUse` conflict that contains "already in use", which the macOS and
/// Windows wrappers read as a port conflict: they kill a stale `freenet
/// network` and retry (without an update) instead of counting a probation
/// crash, which could roll back and pin a good release. Dropping the phrase
/// would change both. A `PermissionDenied` message must NOT contain it, as on
/// v0.2.178, or the Windows wrapper would kill-and-retry an excluded port range
/// instead of updating. An occupant-specific hint follows on its own line.
///
/// Exits 43/47 remain only for the startup preflight
/// ([`check_for_existing_process`]), which found a live listener on the
/// primary before binding. v0.2.178 exited 43 there too.
fn classify_bind_conflict_exit(
    occupant: PortOccupant,
    conflict_addr: std::net::SocketAddr,
    pid: Option<u32>,
    err: &anyhow::Error,
) -> (i32, String) {
    let hint = match occupant {
        PortOccupant::Freenet => Some(format!(
            "Another freenet instance is listening on {conflict_addr}. If freenet is \
             installed as a service, use 'freenet service stop' before running manually."
        )),
        PortOccupant::Other { process_name } => Some(
            PortInUseError::new(conflict_addr.port(), conflict_addr, pid, process_name).to_string(),
        ),
        PortOccupant::Unknown | PortOccupant::Gone => None,
    };
    let msg = match hint {
        Some(hint) => format!("Error: {err:#}\n{hint}"),
        None => format!("Error: {err:#}"),
    };
    (1, msg)
}

fn check_for_existing_process(config: &Config) -> anyhow::Result<()> {
    let addrs = ws_api_probe_addrs(config.ws_api.address, config.ws_api.port);
    check_for_existing_process_with(
        config.ws_api.port,
        EXISTING_PROCESS_PROBE_ATTEMPTS,
        EXISTING_PROCESS_PROBE_INTERVAL,
        || probe_occupied_addr(&addrs),
        find_process_on_addr,
        pid_is_alive,
        classify_port_occupant,
    )
}

/// Core retry/liveness logic behind [`check_for_existing_process`], with the
/// socket probe, PID lookup, PID-liveness check, and occupant classifier
/// injected so the retry and classification behavior can be unit-tested
/// without real sockets or `/proc`.
///
/// This is a one-time, bounded startup gate that runs before any shutdown
/// signal handling is wired up (there is nothing to interrupt against yet),
/// so a plain blocking sleep between attempts is used rather than routing
/// through a cancellable async retry loop.
///
/// That ordering is what makes the blocking sleep *correct* rather than
/// merely unmonitored: no signal handler is installed until
/// `run_network_node_with_signals`, so for the whole of these ~5s the
/// **default signal disposition** still applies, and `systemctl stop`
/// (SIGTERM) or Ctrl-C (SIGINT) terminates the process immediately. There is
/// no handler that the sleep could be delaying.
fn check_for_existing_process_with(
    port: u16,
    max_attempts: u32,
    retry_interval: std::time::Duration,
    mut find_occupied_addr: impl FnMut() -> Option<std::net::SocketAddr>,
    mut find_owning_pid: impl FnMut(std::net::SocketAddr) -> Option<u32>,
    mut pid_is_alive: impl FnMut(u32) -> bool,
    mut classify_occupant: impl FnMut(std::net::SocketAddr, Option<u32>) -> PortOccupant,
) -> anyhow::Result<()> {
    let mut last_occupied_addr = None;
    for attempt in 1..=max_attempts {
        let Some(occupied_addr) = find_occupied_addr() else {
            return Ok(());
        };
        last_occupied_addr = Some(occupied_addr);

        match find_owning_pid(occupied_addr) {
            // The fast-fail path for a live process whose PID we can confirm.
            //
            // `pid_is_alive` is not what detects a corpse: a corpse does not
            // reach this arm at all, because it presents as `None` (see that
            // arm). Its job here is to narrow the fast fail: we abandon startup
            // immediately only for a PID we can still see in `/proc`, and
            // everything else falls through to the retry.
            Some(pid) if pid_is_alive(pid) => match classify_occupant(occupied_addr, Some(pid)) {
                PortOccupant::Freenet => {
                    tracing::warn!(
                        port = port,
                        addr = %occupied_addr,
                        pid = pid,
                        "Another freenet process (PID {pid}) is already listening on port {port}. \
                         If freenet is installed as a service, use 'freenet service stop' before \
                         running manually. Otherwise use 'kill {pid}' to stop it."
                    );
                    return Err(AlreadyRunningError.into());
                }
                PortOccupant::Unknown => {
                    tracing::warn!(
                        port = port,
                        addr = %occupied_addr,
                        pid = pid,
                        "Port {port} is occupied by an unidentified process (PID {pid}); \
                         conservatively assuming another freenet instance is running. \
                         If freenet is installed as a service, use 'freenet service stop' before \
                         running manually, or use --ws-api-port to pick a different port."
                    );
                    return Err(AlreadyRunningError.into());
                }
                PortOccupant::Other { process_name } => {
                    let err = PortInUseError::new(port, occupied_addr, Some(pid), process_name);
                    tracing::warn!(port = port, addr = %occupied_addr, pid = pid, "{err}");
                    return Err(err.into());
                }
                PortOccupant::Gone => {
                    tracing::debug!(
                        port = port,
                        addr = %occupied_addr,
                        pid = pid,
                        attempt = attempt,
                        max_attempts = max_attempts,
                        "Listener closed during HTTP probe; retrying"
                    );
                }
            },
            Some(pid) => {
                // A PID was resolved from the socket's inode, but `/proc/<pid>`
                // had already gone by the time we checked it.
                //
                // This is NOT the OOM-kill corpse case, despite reading like
                // it: it requires the fd table to still be readable during the
                // scan and the process to vanish entirely in the microseconds
                // before the liveness check (a narrow race, not the field
                // behaviour). The corpse arrives as `None`; see below.
                //
                // Retry anyway: whatever produced it, nothing here justifies
                // an unrecoverable exit 43.
                tracing::debug!(
                    port = port,
                    pid = pid,
                    attempt = attempt,
                    max_attempts = max_attempts,
                    "Port answering but owning PID is no longer alive; retrying (#4565)"
                );
            }
            None => {
                // THE LOAD-BEARING RETRY BRANCH: this, not the `Some(pid)` arm
                // above, is what saves the node after an OOM kill.
                //
                // A corpse presents as `None`. Linux's `do_exit` runs
                // `exit_mm()` before `exit_files()`, so for a SIGKILLed
                // large-RSS process `/proc/<pid>/fd` becomes unreadable
                // (EACCES) within ~25-50ms while the LISTEN socket survives
                // for seconds (measured: see EXISTING_PROCESS_PROBE_ATTEMPTS).
                // `find_process_on_port` identifies the owner by scanning
                // `/proc/*/fd` for the socket's inode, so throughout the
                // corpse window it matches nothing and returns `None`.
                // (`/proc/<pid>` itself survives the whole window, so
                // `pid_is_alive` would report a corpse ALIVE if a PID for one
                // ever did reach it.)
                //
                // Two other situations land here, and both want this same
                // retry before bailing out:
                //
                //   * A genuinely live instance owned by a DIFFERENT uid.
                //     Reading `/proc/<pid>/fd` requires the same uid or root,
                //     so a manual `freenet network` run as your own user
                //     against the system service running as the `freenet` user
                //     gets `None`.
                //
                //   * Non-Linux, where `find_process_on_port` returns `None`
                //     unconditionally (see `pid_is_alive`'s non-Linux note).
                //
                // If the port is still occupied on the last attempt we classify
                // the occupant via HTTP probe below.
                tracing::debug!(
                    port = port,
                    attempt = attempt,
                    max_attempts = max_attempts,
                    "Port answering but owning PID could not be determined; retrying (#4565)"
                );
            }
        }

        if attempt < max_attempts {
            std::thread::sleep(retry_interval);
        }
    }

    let Some(occupied_addr) = last_occupied_addr else {
        return Ok(());
    };
    match classify_occupant(occupied_addr, None) {
        PortOccupant::Freenet => {
            tracing::warn!(
                port = port,
                addr = %occupied_addr,
                "Port {port} is still occupied by another freenet instance after {max_attempts} attempts. \
                 If freenet is installed as a service, use 'freenet service stop' before \
                 running manually."
            );
            Err(AlreadyRunningError.into())
        }
        PortOccupant::Unknown => {
            tracing::warn!(
                port = port,
                addr = %occupied_addr,
                "Port {port} is still occupied by an unidentified process after {max_attempts} attempts; \
                 conservatively assuming another freenet instance is running. \
                 If freenet is installed as a service, use 'freenet service stop' before \
                 running manually, or use --ws-api-port to pick a different port."
            );
            Err(AlreadyRunningError.into())
        }
        PortOccupant::Other { process_name } => {
            let err = PortInUseError::new(port, occupied_addr, None, process_name);
            tracing::warn!(port = port, addr = %occupied_addr, "{err}");
            Err(err.into())
        }
        PortOccupant::Gone => {
            tracing::debug!(
                port = port,
                addr = %occupied_addr,
                "Listener closed during final HTTP probe; proceeding to bind"
            );
            Ok(())
        }
    }
}

/// Whether the PID resolved from a listening socket is still present in
/// `/proc`.
///
/// This does **not** detect the OOM-kill corpse of #4565, and an earlier
/// version of this comment claimed it did. `/proc/<pid>` outlives the LISTEN
/// socket, so a corpse would report ALIVE here — but a corpse never reaches
/// this function at all, because `exit_files()` tears down its fd table first
/// and `find_process_on_port` therefore returns `None` for the whole window.
/// See the `None` arm of `check_for_existing_process_with`.
///
/// Its actual job is to narrow the fast-fail arm: exit 43 immediately only
/// for a process we can still see, and let everything else retry.
#[cfg(target_os = "linux")]
fn pid_is_alive(pid: u32) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

/// We can't cheaply determine PID liveness off Linux; `find_process_on_port`
/// already returns `None` there unconditionally, so this is unreachable in
/// practice.
///
/// The consequence of that `None` is worth stating plainly, because it is a
/// real behavioural change for non-Linux operators: on macOS and Windows
/// EVERY occupied-port startup now takes the `None` retry branch and pays the
/// full ~5s probe budget before exiting 43, where before this change it
/// exited immediately. There is no PID lookup on those platforms for the
/// fast-fail arm to work from.
#[cfg(not(target_os = "linux"))]
fn pid_is_alive(_pid: u32) -> bool {
    true
}

/// Format an IPv4 address the way Linux `/proc/net/tcp` prints `local_address`:
/// the raw 4 bytes interpreted as a native-endian `u32` in uppercase hex.
#[cfg(target_os = "linux")]
fn proc_hex_ipv4(ip: std::net::Ipv4Addr) -> String {
    format!("{:08X}", u32::from_ne_bytes(ip.octets()))
}

/// Format an IPv6 address the way Linux `/proc/net/tcp6` prints `local_address`:
/// four consecutive native-endian `u32` words in uppercase hex.
#[cfg(target_os = "linux")]
fn proc_hex_ipv6(ip: std::net::Ipv6Addr) -> String {
    let o = ip.octets();
    let w0 = u32::from_ne_bytes([o[0], o[1], o[2], o[3]]);
    let w1 = u32::from_ne_bytes([o[4], o[5], o[6], o[7]]);
    let w2 = u32::from_ne_bytes([o[8], o[9], o[10], o[11]]);
    let w3 = u32::from_ne_bytes([o[12], o[13], o[14], o[15]]);
    format!("{w0:08X}{w1:08X}{w2:08X}{w3:08X}")
}

/// Try to find the PID of the process listening on `addr` (exact IP or wildcard
/// for that family, plus IPv6 dual-stack wildcard / IPv4-mapped fallback for an
/// IPv4 target). Returns `None` if we cannot determine it (non-Linux, different
/// UID, or OOM-kill corpse window).
#[cfg(target_os = "linux")]
fn parse_proc_hex_ip(ip_hex: &str) -> Option<std::net::IpAddr> {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    match ip_hex.len() {
        8 => {
            let word = u32::from_str_radix(ip_hex, 16).ok()?;
            Some(IpAddr::V4(Ipv4Addr::from(word.to_ne_bytes())))
        }
        32 => {
            let w0 = u32::from_str_radix(ip_hex.get(0..8)?, 16)
                .ok()?
                .to_ne_bytes();
            let w1 = u32::from_str_radix(ip_hex.get(8..16)?, 16)
                .ok()?
                .to_ne_bytes();
            let w2 = u32::from_str_radix(ip_hex.get(16..24)?, 16)
                .ok()?
                .to_ne_bytes();
            let w3 = u32::from_str_radix(ip_hex.get(24..32)?, 16)
                .ok()?
                .to_ne_bytes();
            let mut octets = [0u8; 16];
            octets[0..4].copy_from_slice(&w0);
            octets[4..8].copy_from_slice(&w1);
            octets[8..12].copy_from_slice(&w2);
            octets[12..16].copy_from_slice(&w3);
            let v6 = Ipv6Addr::from(octets);
            if let Some(v4) = v6.to_ipv4_mapped() {
                Some(IpAddr::V4(v4))
            } else {
                Some(IpAddr::V6(v6))
            }
        }
        _ => None,
    }
}

/// Find the listening socket colliding with `addr`, returning `(pid, actual_local_addr)`.
///
/// On Linux `/proc/net/tcp{,6}` is world-readable, so `actual_local_addr` can be
/// recovered even when the owning process runs under another UID (where `pid` is
/// `None`). Knowing the exact bound IP lets a wildcard bind conflict (`0.0.0.0`
/// or `::`) probe the real listener (e.g. `127.0.0.2:port`) instead of getting
/// `ConnectionRefused` on `127.0.0.1:port`.
fn find_listener_on_addr(
    addr: std::net::SocketAddr,
) -> (Option<u32>, Option<std::net::SocketAddr>) {
    #[cfg(target_os = "linux")]
    {
        use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

        let port_hex = format!("{:04X}", addr.port());
        let found = match addr {
            SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
                // A wildcard IPv4 bind (`0.0.0.0:port`) conflicts with a listener
                // on ANY IPv4 address for that port (e.g. `127.0.0.2:port`), or
                // a dual-stack IPv6 wildcard (`::`) listener.
                find_listening_socket_for_addr("/proc/net/tcp", &port_hex, &[]).or_else(|| {
                    let any_v6 = proc_hex_ipv6(Ipv6Addr::UNSPECIFIED);
                    find_listening_socket_for_addr("/proc/net/tcp6", &port_hex, &[&any_v6])
                })
            }
            SocketAddr::V4(v4) => {
                let exact = proc_hex_ipv4(*v4.ip());
                let any_v4 = proc_hex_ipv4(Ipv4Addr::UNSPECIFIED);
                find_listening_socket_for_addr("/proc/net/tcp", &port_hex, &[&exact, &any_v4])
                    .or_else(|| {
                        // A Linux dual-stack IPv6 socket (`::` with IPV6_V6ONLY=0,
                        // or IPv4-mapped `::ffff:x.x.x.x`) accepts IPv4 connects
                        // even though it appears only in `/proc/net/tcp6`.
                        let any_v6 = proc_hex_ipv6(Ipv6Addr::UNSPECIFIED);
                        let mapped = proc_hex_ipv6(v4.ip().to_ipv6_mapped());
                        find_listening_socket_for_addr(
                            "/proc/net/tcp6",
                            &port_hex,
                            &[&any_v6, &mapped],
                        )
                    })
            }
            SocketAddr::V6(v6) if v6.ip().is_unspecified() => {
                // A wildcard IPv6 bind (`[::]:port`) conflicts with a listener on
                // ANY IPv6 address for that port.
                find_listening_socket_for_addr("/proc/net/tcp6", &port_hex, &[])
            }
            SocketAddr::V6(v6) => {
                let exact = proc_hex_ipv6(*v6.ip());
                let any_v6 = proc_hex_ipv6(Ipv6Addr::UNSPECIFIED);
                find_listening_socket_for_addr("/proc/net/tcp6", &port_hex, &[&exact, &any_v6])
            }
        };

        let Some((target_inode, local_ip)) = found else {
            return (None, None);
        };
        let local_addr = local_ip.map(|ip| SocketAddr::from((ip, addr.port())));

        // Scan /proc/*/fd/ to find which process owns this inode
        let expected_link = format!("socket:[{target_inode}]");
        let pid = std::fs::read_dir("/proc").ok().and_then(|proc_dir| {
            for entry in proc_dir.filter_map(|e| e.ok()) {
                let pid_str = entry.file_name();
                let pid_str = pid_str.to_string_lossy();
                if !pid_str.chars().all(|c| c.is_ascii_digit()) {
                    continue;
                }
                let fd_dir = format!("/proc/{pid_str}/fd");
                if let Ok(fds) = std::fs::read_dir(&fd_dir) {
                    for fd in fds.filter_map(|e| e.ok()) {
                        if let Ok(link) = std::fs::read_link(fd.path()) {
                            if link.to_string_lossy() == expected_link {
                                return pid_str.parse().ok();
                            }
                        }
                    }
                }
            }
            None
        });
        (pid, local_addr)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = addr;
        (None, None)
    }
}

fn find_process_on_addr(addr: std::net::SocketAddr) -> Option<u32> {
    find_listener_on_addr(addr).0
}

/// Search a `/proc/net/tcp{,6}` file for a LISTEN socket on `port_hex` whose
/// local IP hex matches one of `allowed_ips`, returning `(inode, local_ip)`.
#[cfg(target_os = "linux")]
fn find_listening_socket_for_addr(
    proc_path: &str,
    port_hex: &str,
    allowed_ips: &[&str],
) -> Option<(String, Option<std::net::IpAddr>)> {
    let contents = std::fs::read_to_string(proc_path).ok()?;
    parse_listening_socket_for_addr(&contents, port_hex, allowed_ips)
}

/// Parse `/proc/net/tcp{,6}` content for a LISTEN socket on `port_hex` bound to
/// one of `allowed_ips`, returning `(inode, parsed_local_ip)`.
///
/// The format has a header line followed by socket entries. Each entry has
/// whitespace-separated fields:
///   [0]=sl [1]=local_address [2]=rem_address [3]=st [4]=tx_queue:rx_queue
///   [5]=tr:tm->when [6]=retrnsmt [7]=uid [8]=timeout [9]=inode ...
///
/// State 0A = TCP_LISTEN. The local_address format is hex_ip:hex_port.
#[cfg(target_os = "linux")]
fn parse_listening_socket_for_addr(
    contents: &str,
    port_hex: &str,
    allowed_ips: &[&str],
) -> Option<(String, Option<std::net::IpAddr>)> {
    for line in contents.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 10 {
            continue;
        }
        if fields[3] == "0A" {
            if let Some((ip_hex, entry_port_hex)) = fields[1].rsplit_once(':') {
                if entry_port_hex == port_hex
                    && (allowed_ips.is_empty() || allowed_ips.contains(&ip_hex))
                {
                    return Some((fields[9].to_string(), parse_proc_hex_ip(ip_hex)));
                }
            }
        }
    }
    None
}

#[cfg(all(test, target_os = "linux"))]
fn parse_listening_inode_for_addr(
    contents: &str,
    port_hex: &str,
    allowed_ips: &[&str],
) -> Option<String> {
    parse_listening_socket_for_addr(contents, port_hex, allowed_ips).map(|(inode, _)| inode)
}

/// Format the two-line stdout emitted by `freenet --version`.
pub(crate) fn format_version_output(
    version: &str,
    git_commit: &str,
    git_dirty: &str,
    build_timestamp: &str,
) -> String {
    format!(
        "Freenet version: {version} ({git_commit}{git_dirty})\nBuild timestamp: {build_timestamp}\n"
    )
}

/// Format the key=value stdout emitted by `freenet build-info` (#6748).
pub(crate) fn format_build_info_output(
    version: &str,
    git_commit: &str,
    git_dirty: &str,
    build_timestamp: &str,
    testing: bool,
    testing_marker: &str,
) -> String {
    format!(
        "version={version}\ngit_commit={git_commit}{git_dirty}\nbuild_timestamp={build_timestamp}\ntesting={testing}\nmarker={testing_marker}\n"
    )
}

fn run_node(config_args: ConfigArgs) -> anyhow::Result<()> {
    if config_args.version {
        print!(
            "{}",
            format_version_output(
                config_args.current_version(),
                build_info::GIT_COMMIT,
                build_info::GIT_DIRTY,
                build_info::BUILD_TIMESTAMP,
            )
        );
        return Ok(());
    }

    let runtime_sizing = config_args.tokio_runtime_sizing();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(runtime_sizing.worker_threads)
        .max_blocking_threads(runtime_sizing.max_blocking_threads)
        .thread_keep_alive(runtime_sizing.thread_keep_alive)
        // Name threads to distinguish main runtime from any rogue runtimes
        // Rogue runtimes would use default "tokio-runtime-w" name
        .thread_name("freenet-main")
        .enable_all()
        .build()
        .unwrap();

    // The node runs on a worker thread, never on the main thread. `block_on`
    // polls its future on the calling thread, and the main thread's stack is
    // fixed by the platform: 1 MiB on Windows, against 2 MiB for every thread
    // std spawns. Polled there, the node's nested startup futures used most of
    // it (about 900 KiB measured in a Linux debug build at the first event
    // loop turn), within a few KiB of the Windows limit: a branch that grew
    // those frames slightly overflowed at startup on Windows. A spawned task
    // is polled by a worker, so the main thread only waits on the join
    // handle. `tests/main_thread_stack.rs` pins it by starting the node with
    // a small main-thread stack and workers at their production size.
    //
    // The root future is now an ordinary task on a worker, so synchronous
    // work on its path (config build, logger setup, node construction) holds
    // a worker while it runs. With `worker_threads` set to the CPU count, a
    // 1-vCPU host has one worker, so a long blocking call here would stall
    // the whole runtime. Nothing on that path blocks for long today; anything
    // added that does belongs in `spawn_blocking`.
    let node = rt.spawn(async move {
        let config = config_args.build().await?;
        freenet::config::set_logger(None, None, config.paths().log_dir());
        // Same reason as the info! below: `ConfigArgs::build()` resolves the
        // client API's bind address, but it runs with no subscriber installed,
        // so it records the decision instead of logging it. Replay it here —
        // this is the only place an operator learns that their node stopped
        // answering clients on other machines, and why.
        config.log_client_api_exposure();
        // Same reason: a loopback `network-address` dropped from config.toml
        // (#5798) is reported only on the boot that moved it.
        config.log_network_address_migration();
        // Same reason: the empty-gateways.toml warning (#5552) is recorded by
        // `build()`, which then overwrites the file.
        config.log_ignored_empty_gateways_file();
        // Same reason: a gateway list that could not be fetched, or whose
        // signature is bad (#6565), is recorded by `build()`.
        config.log_gateway_index_error();
        // Same reason: a gateways.toml that could not be read or written is
        // recorded by `build()`.
        config.log_gateways_file_problems();
        // Same reason: a legacy `compile-isolation = "off"` read as the default,
        // or a failed config.toml rewrite, is recorded by `build()`.
        config.log_config_file_notes();
        // UDP-only tuning keys are accepted-and-ignored once legacy UDP is removed.
        config.log_udp_only_settings();
        // The logger is needed before this info which is why it's here instead of above
        tracing::info!(
            worker_threads = runtime_sizing.worker_threads,
            max_blocking_threads = runtime_sizing.max_blocking_threads,
            thread_keep_alive_secs = runtime_sizing.thread_keep_alive.as_secs(),
            desktop_profile = runtime_sizing.is_desktop_profile,
            "Tokio runtime configured with bounded thread pools"
        );
        // Surface the early-`main` umask override now that tracing is
        // installed — operators with a custom `UMask=` see the change.
        log_umask_override();
        run(config).await
    });
    match rt.block_on(node) {
        Ok(result) => result?,
        // A panic in the node keeps unwinding from `main`, as it did when the
        // node ran on this thread.
        Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
        Err(join) => return Err(anyhow::anyhow!("the node task was cancelled: {join}")),
    }

    Ok(())
}

/// Carry the client-API exposure flags across the subcommand boundary.
///
/// `--ws-api-address` / `--allowed-host` / `--allowed-source-cidrs` placed
/// BEFORE the subcommand (`freenet --ws-api-address :: network`) land in the
/// top-level `ConfigArgs`, which the `Network`/`Local` arms otherwise discard —
/// the same trap `--disable-auto-update` hit in #4690.
///
/// This matters more since the client API started defaulting to loopback
/// (GHSA-824h-7x5x-wfmf): these three flags are exactly how an operator asks
/// for a wider bind, so silently dropping one leaves the node loopback-only
/// while the operator believes they opted out. Previously the same typo was
/// harmless, because network mode bound `::` either way.
///
/// The subcommand's own value wins; the top-level one only fills a gap.
fn merge_pre_subcommand_ws_api_args(config: &mut ConfigArgs, top_level: &ConfigArgs) {
    config.ws_api.address = config.ws_api.address.or(top_level.ws_api.address);
    config.ws_api.allowed_host = config
        .ws_api
        .allowed_host
        .take()
        .or_else(|| top_level.ws_api.allowed_host.clone());
    config.ws_api.allowed_source_cidrs = config
        .ws_api
        .allowed_source_cidrs
        .take()
        .or_else(|| top_level.ws_api.allowed_source_cidrs.clone());
}

/// The `quic-ignore-crash-breaker` value for a `network`/`local` run. The
/// flag can be given before the subcommand (top-level `matches`) or after it,
/// and its environment variable fills both copies, so the value is chosen by
/// where it came from: the command line after the subcommand, then before
/// it, then the environment.
fn quic_ignore_crash_breaker_from(matches: &clap::ArgMatches) -> Option<bool> {
    bool_flag_across_subcommand(matches, "quic_ignore_crash_breaker")
}

/// The `telemetry-enabled` value for a `network`/`local` run, chosen like
/// [`quic_ignore_crash_breaker_from`]. `freenet --telemetry-enabled=false
/// network` puts the flag in the top-level `ConfigArgs`, which the node arms
/// otherwise discard, so the opt-out would parse and then be ignored.
fn telemetry_enabled_from(matches: &clap::ArgMatches) -> Option<bool> {
    bool_flag_across_subcommand(matches, "telemetry_enabled")
}

/// An `Option<bool>` flag of `ConfigArgs` that can be given before the
/// subcommand (top-level `matches`) or after it. Its environment variable
/// fills both copies, so a plain `sub.or(top)` would let the environment
/// beat a flag given before the subcommand. The value is chosen by where it
/// came from: the command line after the subcommand, then before it, then
/// the environment.
fn bool_flag_across_subcommand(matches: &clap::ArgMatches, id: &str) -> Option<bool> {
    use clap::parser::ValueSource;
    let read = |m: &clap::ArgMatches| {
        let value = m.try_get_one::<bool>(id).ok().flatten().copied()?;
        Some((value, m.value_source(id)?))
    };
    let sub = matches.subcommand().and_then(|(_, m)| read(m));
    let top = read(matches);
    let from_cli = |v: Option<(bool, ValueSource)>| {
        v.filter(|(_, source)| *source == ValueSource::CommandLine)
            .map(|(value, _)| value)
    };
    from_cli(sub)
        .or(from_cli(top))
        .or(sub.map(|(value, _)| value))
        .or(top.map(|(value, _)| value))
}

fn freenet_main() -> anyhow::Result<()> {
    // #6739: first, so an install that lands while this process runs is always
    // dated after it; the probation commit uses this to tell a marker that
    // protects the binary that replaced this process from a stale one.
    commands::rollback::note_process_start();
    // Parsed in two steps so the node arms can see where a value came from
    // (`quic_ignore_crash_breaker_from`); errors exit as `Cli::parse` does.
    // Decided before parsing, which would reject arguments macOS adds (#6093).
    let argv: Vec<_> = std::env::args_os().collect();
    let app_launch = cfg!(target_os = "macos") && commands::service::is_macos_app_launch(&argv);
    let parser = <Cli as clap::CommandFactory>::command();
    // #6664: a node start without `--disable-auto-update` clears this binary's
    // auto-update opt-out record BEFORE parsing, so a start clap rejects (an
    // argument only a newer release knows, exit 2) cannot leave the record in
    // place for the post-exit `freenet update` to honour. The record is
    // written only later, by a running node (`run_network`).
    if !app_launch {
        let subcommands: Vec<String> = parser
            .get_subcommands()
            .flat_map(|c| std::iter::once(c.get_name()).chain(c.get_all_aliases()))
            .map(str::to_string)
            .collect();
        if commands::auto_update::is_node_start_without_opt_out(&argv, &subcommands) {
            commands::auto_update::record_auto_update_opt_out(false);
        }
    }
    let matches = if app_launch {
        parser.get_matches_from(argv.iter().take(1))
    } else {
        parser.get_matches()
    };
    let cli =
        <Cli as clap::FromArgMatches>::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());

    let command = if app_launch {
        Some(Command::Service(ServiceCommand::RunWrapper))
    } else {
        cli.command
    };

    match command {
        // The link-handler commands need no node directories: skip building
        // ConfigPaths, which creates them (and has no default in debug builds).
        Some(Command::Service(ServiceCommand::UrlHandler(cmd))) => cmd.run(),
        Some(Command::Service(cmd)) => {
            // Build ConfigPaths lazily only for service subcommands that read
            // node config/data directories (Status, Disable, Enable, Report).
            // Commands like `sudo freenet service install --system` must not
            // eagerly create root-owned 0o700 data directories inside $HOME
            // before their own handler runs (see #3717).
            let named_config_dir = cli.config.config_paths.config_dir.clone();
            cmd.run(
                build_info::VERSION,
                build_info::GIT_COMMIT,
                build_info::GIT_DIRTY,
                build_info::BUILD_TIMESTAMP,
                named_config_dir,
                || {
                    Ok(std::sync::Arc::new(
                        cli.config.config_paths.build(cli.config.id.as_deref())?,
                    ))
                },
            )
        }
        Some(Command::Update(cmd)) => {
            // #5244: this process previously ran with NO subscriber installed —
            // `set_logger` is called only on the node path — so every
            // `tracing::warn!`/`error!` in the installer was a no-op. That is
            // the process the supervisor runs from `ExecStopPost` to drive
            // crash-loop rollback, so its warnings are exactly the ones an
            // operator needs. WARN (not INFO) because this runs on every
            // non-clean stop of a crash-looping node.
            freenet::config::set_cli_logger(tracing::level_filters::LevelFilter::WARN);
            cmd.run(build_info::VERSION)
        }
        Some(Command::Uninstall(cmd)) => cmd.run(),
        Some(Command::VerifyRelease(cmd)) => cmd.run(),
        Some(Command::BuildInfo) => {
            // Printing `TESTING_FEATURE_MARKER` here keeps its bytes referenced
            // from `main()`, preventing LTO / `--gc-sections` / Mach-O
            // `-dead_strip` from dropping the static marker scanned on
            // cross-compile runners (#6748). Do not drop the `marker=` line.
            print!(
                "{}",
                format_build_info_output(
                    build_info::VERSION,
                    build_info::GIT_COMMIT,
                    build_info::GIT_DIRTY,
                    build_info::BUILD_TIMESTAMP,
                    freenet::TESTING_FEATURE,
                    freenet::TESTING_FEATURE_MARKER,
                )
            );
            Ok(())
        }
        Some(Command::SetTelemetryPreference {
            enabled,
            check_prompted,
            config_dir,
        }) => {
            let dir = match config_dir.or(cli.config.config_paths.config_dir) {
                Some(d) => d,
                None => freenet::config::ConfigPathsArgs::default()
                    .build(None)?
                    .config_dir(),
            };
            if check_prompted {
                if freenet::config::is_telemetry_prompted(&dir) {
                    return Ok(());
                }
                std::process::exit(1);
            }
            if let Some(enabled) = enabled {
                freenet::config::persist_telemetry_preference(&dir, enabled, true)?;
            }
            Ok(())
        }
        // Launched by the OS with an untrusted link from any website: no
        // config build (it fetches gateways), no node, no setup wizard.
        Some(Command::Open(cmd)) => cmd.run(cli.config.config_paths.config_dir.as_deref()),
        Some(Command::Secrets(cfg)) => {
            // CLI utility; uses simple current-thread runtime (no
            // multi-thread / blocking-pool tuning needed for IO-light
            // KEK marker reads + status print).
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(commands::secrets_cmd::run(cfg))
        }
        Some(Command::Network { mut config }) => {
            // #6700: record this process's version for the post-stop `freenet
            // update` of the same systemd unit run, which is the binary ON DISK
            // and so not this one once an install replaces it. Written first,
            // before anything that can fail, so the record exists for as much
            // of this process's life as possible. A no-op unless systemd
            // started this process directly (see `should_record_running_node`).
            commands::rollback::record_running_node(build_info::VERSION);
            config.mode = Some(OperationMode::Network);
            // `--disable-auto-update` placed BEFORE the subcommand lands in the
            // top-level `cli.config`, which this arm otherwise discards. Merge it
            // so the safety opt-out works in either position instead of being
            // silently ignored (#4690) — critical because a silently-ignored
            // opt-out leaves the from-source node auto-updating (the exact loop
            // we are preventing).
            config.disable_auto_update |= cli.config.disable_auto_update;
            merge_pre_subcommand_ws_api_args(&mut config, &cli.config);
            config.network_api.quic_ignore_crash_breaker = quic_ignore_crash_breaker_from(&matches);
            config.telemetry.enabled = telemetry_enabled_from(&matches);
            run_node(config)
        }
        Some(Command::Local { mut config }) => {
            config.mode = Some(OperationMode::Local);
            config.disable_auto_update |= cli.config.disable_auto_update;
            merge_pre_subcommand_ws_api_args(&mut config, &cli.config);
            config.network_api.quic_ignore_crash_breaker = quic_ignore_crash_breaker_from(&matches);
            config.telemetry.enabled = telemetry_enabled_from(&matches);
            run_node(config)
        }
        None => {
            // Handle --version before the setup wizard so it works in CI
            // and headless environments where a GUI dialog would hang.
            if cli.config.version {
                return run_node(cli.config);
            }
            // On Windows, if not installed, show setup wizard before starting.
            // If already installed, start the background service (with tray icon)
            // instead of running in console mode — this is what users expect when
            // double-clicking freenet.exe or running it from the command line.
            if commands::setup_wizard::maybe_show_setup_wizard()? {
                return Ok(());
            }
            // Default behavior: run with the config from top-level args
            run_node(cli.config)
        }
    }
}

/// Stores the operator's umask at the moment `set_secure_umask` ran,
/// so a `tracing::info!` emitted later (after the logger is installed
/// in `run_node`) can surface the override in operator logs. Only used
/// for observability; the load-bearing behaviour is the `libc::umask`
/// call itself.
#[cfg(unix)]
static PRIOR_UMASK: std::sync::OnceLock<u32> = std::sync::OnceLock::new();

/// Defense-in-depth umask tightening for the secrets subsystem.
///
/// PR #4195 / issue #4141 added explicit `OpenOptions::mode(0o600)` at
/// every known secret-writing call site. Setting the process umask to
/// `0o077` here is the belt-and-suspenders companion: any future
/// `File::create` added in the secrets subsystem that forgets to go
/// through `create_owner_only` will still land at `0o600` (and any
/// `fs::create_dir` at `0o700`) rather than silently inheriting the
/// operator's umask (typically `0o022` → world-readable).
///
/// MUST run before any thread is spawned. `umask(2)` is per-thread on
/// macOS — child threads inherit their creator's umask at thread-create
/// time, so a worker thread spawned before this call would keep the
/// (default, permissive) inherited umask. On Linux umask is per-process
/// so the constraint is weaker, but the same call site is correct for
/// both platforms.
///
/// See: issue #4196.
#[cfg(unix)]
fn set_secure_umask() {
    // SAFETY: `umask(2)` is a thread-safe POSIX syscall that simply
    // installs a new mask and returns the prior value.
    let prior = unsafe { libc::umask(0o077) };
    // `set` is a no-op if a prior call already populated the cell
    // (e.g. when a test exercises `set_secure_umask` directly after
    // `main` already ran in the same process). The first writer wins;
    // that's fine — the value is purely informational.
    #[allow(clippy::let_underscore_must_use)]
    let _ = PRIOR_UMASK.set(prior as u32);
}

#[cfg(not(unix))]
fn set_secure_umask() {}

#[cfg(all(target_os = "linux", target_env = "musl"))]
fn disable_transparent_huge_pages() {
    const ZERO: libc::c_ulong = 0;
    // SAFETY: `prctl` is variadic; all four trailing arguments are passed at
    // `c_ulong` width as required by the Linux kernel ABI. `PR_SET_THP_DISABLE`
    // takes no pointer arguments; best-effort ignore any failure on restricted
    // sandboxes or older kernels.
    let _rc = unsafe {
        libc::prctl(
            libc::PR_SET_THP_DISABLE,
            1 as libc::c_ulong,
            ZERO,
            ZERO,
            ZERO,
        )
    };
}

/// The statistics of this binary's global allocator, for `router_snapshot`.
///
/// There is no musl version, because a release build of mimalloc has nothing
/// usable to report: it does not count live allocations (`MI_STAT=0`), and its
/// committed-bytes counter keeps counting pages it has returned to the OS.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn allocator_stats() -> freenet::AllocatorStats {
    use tikv_jemalloc_ctl::{epoch, stats};
    // jemalloc serves these from a snapshot that only `epoch` refreshes.
    if epoch::advance().is_err() {
        return freenet::AllocatorStats::default();
    }
    let bytes = |read: tikv_jemalloc_ctl::Result<usize>| read.ok().map(|n| n as u64);
    freenet::AllocatorStats {
        allocated_bytes: bytes(stats::allocated::read()),
        active_bytes: bytes(stats::active::read()),
        resident_bytes: bytes(stats::resident::read()),
    }
}

/// Log the umask override at INFO once the tracing subscriber is up.
/// Operators who configured a non-default umask via systemd `UMask=`,
/// a wrapper script, or a login shell see the override in normal logs
/// instead of having to guess from on-disk file modes.
#[cfg(unix)]
fn log_umask_override() {
    if let Some(prior) = PRIOR_UMASK.get() {
        tracing::info!(
            prior_umask = format_args!("{:#05o}", prior),
            new_umask = format_args!("{:#05o}", 0o077),
            "tightened process umask for secrets defense-in-depth (issue #4196)"
        );
    }
}

#[cfg(not(unix))]
fn log_umask_override() {}

fn main() {
    // A compile worker is this binary started with a hidden first argument. It
    // must run before anything else here (no logging, no config, no runtime) and
    // never returns; for any other start this returns at once.
    freenet::run_compile_worker_if_requested();

    // Anchor the bootstrap-latency clock at process start, before anything
    // else, so `freenet.bootstrap.time_to_min_connections_seconds` measures
    // what its name says — including config load, storage open and the
    // cached-peer fast-reconnect path (issue #4787).
    freenet::mark_process_start();

    // Defense-in-depth: tighten umask BEFORE the tokio runtime spawns
    // any worker threads. See `set_secure_umask` and issue #4196.
    set_secure_umask();

    // Disable transparent huge pages for linux-musl processes so kernels with
    // `transparent_hugepage=always` or `khugepaged` do not promote mimalloc's
    // 2 MiB-aligned anonymous arenas into 2 MiB pages (`libmimalloc-sys`'s
    // `no_thp` feature omits explicit `madvise(MADV_HUGEPAGE)` calls, while
    // `PR_SET_THP_DISABLE` blocks kernel-driven promotion as well).
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    disable_transparent_huge_pages();

    // See `allocator_stats` for why only jemalloc builds have one.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    freenet::set_allocator_stats_source(allocator_stats);

    use commands::auto_update::{
        EXIT_CODE_UPDATE_NEEDED, EXIT_CODE_UPDATE_TASK_ENDED, SupervisorStatus, UpdateNeededError,
        supervisor_status,
    };

    match freenet_main() {
        Ok(()) => std::process::exit(0),
        Err(e) => {
            // Check if this is an "update needed" error from auto-update detection
            if let Some(update) = e.downcast_ref::<UpdateNeededError>() {
                // Auto-update is supervised-install-only: the node never replaces
                // its own binary. It exits 42 and relies on a supervisor (systemd
                // ExecStopPost, the macOS launchd wrapper, or the Windows/Linux
                // in-process run-wrapper loop) to run `freenet update` and restart
                // it. A bare `freenet network` run has no supervisor, so without a
                // loud warning the update is detected and then silently never
                // applied (issue #4580). Scale the message by whether we have any
                // evidence of a supervisor.
                match supervisor_status() {
                    SupervisorStatus::Supervised => {
                        tracing::info!(
                            new_version = %update.new_version,
                            "Update {} detected; exiting with code {EXIT_CODE_UPDATE_NEEDED} for \
                             the service supervisor to apply it and restart.",
                            update.new_version,
                        );
                        freenet::stderr_line!(
                            "Update needed, exiting for service wrapper to handle update..."
                        );
                    }
                    SupervisorStatus::SupervisedUnverified => {
                        // Under systemd but without our authoritative marker: the
                        // unit may or may not have the exit-42 → `freenet update`
                        // ExecStopPost hook (e.g. a custom or pre-marker unit).
                        // Warn, but more softly than the bare-CLI case, and tell
                        // the operator how to confirm.
                        tracing::warn!(
                            new_version = %update.new_version,
                            "Update {} detected; exiting with code {EXIT_CODE_UPDATE_NEEDED}. This \
                             process is under systemd but its unit was not marked with \
                             FREENET_SUPERVISED, so we cannot confirm it has the exit-42 → \
                             `freenet update` hook. If updates do not apply automatically, \
                             reinstall the service with `freenet service install` (or add an \
                             ExecStopPost that runs `freenet update` on exit 42).",
                            update.new_version,
                        );
                        freenet::stderr_line!(
                            "Update {} detected, exiting with code {EXIT_CODE_UPDATE_NEEDED} for a \
                             service supervisor to apply it. If updates do not apply, reinstall \
                             with `freenet service install`.",
                            update.new_version,
                        );
                    }
                    SupervisorStatus::Unsupervised => {
                        tracing::error!(
                            new_version = %update.new_version,
                            "Update {} was detected, but this process does NOT appear to be \
                             running under a Freenet service supervisor. Auto-update only works \
                             when Freenet is installed as a service (`freenet service install`): \
                             the node exits with code {EXIT_CODE_UPDATE_NEEDED} expecting the \
                             supervisor to run `freenet update` and restart it. A bare \
                             `freenet network` run will now EXIT WITHOUT UPDATING and will not be \
                             restarted. Run `freenet update` and relaunch, or install Freenet as \
                             a service so future updates apply automatically.",
                            update.new_version,
                        );
                        freenet::stderr_line!(
                            "WARNING: update {} detected but no service supervisor was found. \
                             Exiting with code {EXIT_CODE_UPDATE_NEEDED} WITHOUT applying the \
                             update. Run `freenet update` and relaunch, or install Freenet as a \
                             service (`freenet service install`) so updates apply automatically.",
                            update.new_version,
                        );
                    }
                }
                std::process::exit(EXIT_CODE_UPDATE_NEEDED);
            }
            // Another instance is already running — exit cleanly so systemd
            // does not enter a restart loop.
            if e.downcast_ref::<AlreadyRunningError>().is_some() {
                freenet::stderr_line!(
                    "Another freenet instance is already running. \
                     Exiting without error to avoid restart loop."
                );
                std::process::exit(EXIT_CODE_ALREADY_RUNNING);
            }
            if e.downcast_ref::<PortInUseError>().is_some() {
                freenet::stderr_line!("Error: {e}");
                std::process::exit(commands::auto_update::EXIT_CODE_PORT_IN_USE);
            }
            if let Some(conflict) = ClientApiPortInUse::find_in_chain(&e) {
                let conflict_addr = conflict.addr();
                let (pid, listener_addr) = find_listener_on_addr(conflict_addr);
                let probe_addr = listener_addr
                    .map(wildcard_to_loopback)
                    .unwrap_or_else(|| wildcard_to_loopback(conflict_addr));
                // If a wildcard bind (`0.0.0.0` / `::`) fell back to probing
                // loopback without knowing the conflicting socket's concrete
                // IP, a `ConnectionRefused` on loopback does not prove the
                // conflicting listener vanished.
                let probe_reaches_conflict =
                    listener_addr.is_some() || !conflict_addr.ip().is_unspecified();
                let occupant = classify_port_occupant_with_reachability(
                    probe_addr,
                    pid,
                    probe_reaches_conflict,
                );
                let (code, msg) = classify_bind_conflict_exit(occupant, conflict_addr, pid, &e);
                freenet::stderr_line!("{msg}");
                std::process::exit(code);
            }
            // The update-check task died (#5974): a code of its own, so that
            // supervisors restart the node while the post-update rollback does
            // not count it as a crash (see EXIT_CODE_UPDATE_TASK_ENDED).
            if e.downcast_ref::<UpdateTaskEndedError>().is_some() {
                freenet::stderr_line!(
                    "Error: {e}. Exiting with code {EXIT_CODE_UPDATE_TASK_ENDED} for the service \
                     supervisor to restart the node."
                );
                std::process::exit(EXIT_CODE_UPDATE_TASK_ENDED);
            }
            freenet::stderr_line!("Error: {e:?}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    use super::{parse_listening_inode_for_addr, proc_hex_ipv4, proc_hex_ipv6};

    /// #5940: only our own unit's marker turns gateway restarts on; systemd
    /// alone (`INVOCATION_ID`) leaves them off, with a WARN.
    #[test]
    fn gateway_quic_restarts_need_our_supervisor_marker() {
        use super::commands::auto_update::SupervisorStatus;
        use super::{GatewayQuicRestarts, gateway_quic_restarts};
        assert_eq!(
            gateway_quic_restarts(SupervisorStatus::Supervised),
            GatewayQuicRestarts::Enabled
        );
        assert_eq!(
            gateway_quic_restarts(SupervisorStatus::SupervisedUnverified),
            GatewayQuicRestarts::OffUnverified
        );
        assert_eq!(
            gateway_quic_restarts(SupervisorStatus::Unsupervised),
            GatewayQuicRestarts::Off
        );
    }

    /// #6151: the startup update check skips its jitter only in a QUIC crash
    /// loop with no UDP to fall back to, and the update task takes its jitter
    /// from that decision.
    #[test]
    fn a_crash_loop_checks_for_an_update_at_once() {
        assert_eq!(super::startup_update_jitter_secs(true, 0), 0);
        assert_eq!(super::startup_update_jitter_secs(true, 3), 3);
        assert_eq!(super::startup_update_jitter_secs(true, 5), 0);
        assert!(super::startup_update_jitter_secs(true, u64::MAX) < 5);
        assert_eq!(super::startup_update_jitter_secs(false, 59), 59);
        assert_eq!(
            super::startup_update_jitter_secs(false, 60 + 7),
            7,
            "under the cap"
        );
        let src = include_str!("freenet.rs");
        let task = fn_body(src, "async fn run_network_node_with_signals(");
        let squeezed: String = task.split_whitespace().collect();
        assert!(
            squeezed.contains(
                "letstartup_jitter_secs=startup_update_jitter_secs(freenet::quic_crash_loop_update_now(),freenet::config::GlobalRng::random_u64(),);"
            ),
            "the startup check takes its jitter from the crash-loop decision"
        );
    }

    /// #6151: the breaker and the post-update crash-loop rollback are ordered,
    /// with and without UDP, and both orders are asserted whatever
    /// `UDP_FALLBACK` is, so flipping it cannot make this vacuous. Each run the
    /// breaker counts ended in a crash the rollback also counts (a release
    /// whose crashes are all QUIC panics; the rollback also counts unrelated
    /// crashes, which the breaker does not, so one of those lets the rollback
    /// act first).
    ///
    /// With UDP, a peer's breaker trips, and the peer falls back to UDP,
    /// while the rollback's count is still short of its threshold: the start
    /// that trips runs with QUIC off, so it adds no QUIC crash.
    ///
    /// With no UDP, the rollback acts first: the run that makes the breaker
    /// back off ends in the crash that brings the rollback's count to its
    /// threshold, and that happens before the next start, which is where
    /// the backoff begins. A rollback is then the better outcome than a longer
    /// wait. If the breaker needed fewer short runs than the rollback needs
    /// crashes, the backoff would come first and this fails.
    #[test]
    fn the_breaker_and_the_crash_loop_rollback_are_ordered_with_and_without_udp() {
        let with_udp = freenet::quic_breaker_short_runs_to_trip(false, true);
        assert!(with_udp >= 1);
        assert!(
            !crate::commands::rollback::should_rollback(with_udp),
            "the rollback would act at {with_udp} crashes, no later than the peer breaker"
        );
        for is_gateway in [false, true] {
            let without_udp = freenet::quic_breaker_short_runs_to_trip(is_gateway, false);
            assert!(
                crate::commands::rollback::should_rollback(without_udp),
                "with no UDP the backoff (gateway: {is_gateway}) begins after {without_udp} \
                 crashes, but the rollback needs {}: the backoff would come first",
                crate::commands::rollback::ROLLBACK_CRASH_THRESHOLD
            );
        }
        assert!(crate::commands::rollback::should_rollback(
            crate::commands::rollback::ROLLBACK_CRASH_THRESHOLD
        ));
    }

    /// #6151: the update probation does not commit while a crash-loop backoff
    /// holds the transport closed, and commits one window after it opens.
    /// Counting the wait as healthy uptime would clear the probation marker
    /// (and with it any rollback that is retrying, see
    /// `commands::rollback`'s `a_rollback_that_could_not_run_is_retried_by_a_later_crash`).
    #[tokio::test(start_paused = true)]
    async fn a_backed_off_start_does_not_commit_the_probation_until_the_transport_opens() {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
        let window = std::time::Duration::from_secs(60);
        let committed = std::sync::Arc::new(AtomicBool::new(false));
        let waits = std::sync::Arc::new(AtomicU32::new(0));
        let backoff_over = std::sync::Arc::new(tokio::sync::Notify::new());
        // The backoff wait: the first call waits (as the transport's 60 s
        // wait does) for `backoff_over`, later calls find nothing pending.
        let task = {
            let (committed, waits, backoff_over) =
                (committed.clone(), waits.clone(), backoff_over.clone());
            tokio::spawn(async move {
                super::wait_for_healthy_window(window, || {
                    let (waits, backoff_over) = (waits.clone(), backoff_over.clone());
                    async move {
                        if waits.fetch_add(1, Ordering::SeqCst) == 0 {
                            backoff_over.notified().await;
                            true
                        } else {
                            false
                        }
                    }
                })
                .await;
                committed.store(true, Ordering::SeqCst);
            })
        };
        // Far past the window, with the backoff still running.
        tokio::time::sleep(window * 10).await;
        assert!(
            !committed.load(Ordering::SeqCst),
            "the backoff's wait counted as healthy uptime"
        );
        backoff_over.notify_one();
        tokio::time::sleep(window - std::time::Duration::from_secs(1)).await;
        assert!(
            !committed.load(Ordering::SeqCst),
            "the window did not start again at the end of the wait"
        );
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        task.await.unwrap();
        assert!(committed.load(Ordering::SeqCst));
        // A start with no backoff commits after one window, as before.
        let start = tokio::time::Instant::now();
        super::wait_for_healthy_window(window, || async { false }).await;
        assert_eq!(start.elapsed(), window);
    }

    /// The commit task waits through `wait_for_healthy_window` and the
    /// library's transport-open signal; reverting it to a bare sleep, which
    /// counts a backoff's wait as uptime, fails this.
    #[test]
    fn the_probation_commit_task_waits_for_the_transport() {
        let src = include_str!("freenet.rs");
        let task = fn_body(src, "async fn run_network_node_with_signals(");
        let squeezed: String = task.split_whitespace().collect();
        assert!(
            squeezed.contains(
                "wait_for_healthy_window(std::time::Duration::from_secs(commands::rollback::COMMIT_HEALTHY_UPTIME_SECS),freenet::wait_for_quic_transport_open,).await;"
            ),
            "the probation commit must not run while the transport is closed"
        );
    }

    /// #5940: a gateway's restarts to restore QUIC stay under the start
    /// limit of the units `freenet service install` writes, which counts
    /// every start, exit 42 included, and the first start too. In any window
    /// of that length the starts are at most: one start, the free restarts
    /// after the first `ENDPOINT_DOWN_EXITS_TO_TRIP - 1` endpoint deaths, the
    /// start the next death trips, and one cooldown-end restart. Only one
    /// fits: every gateway cooldown is longer than the window, and the
    /// `QUIC_RESTORE_MIN_UPTIME` floor shortens only the wait for a cooldown
    /// already nearly over when the node started.
    #[cfg(target_os = "linux")]
    #[test]
    fn gateway_quic_restarts_stay_under_the_unit_start_limit() {
        let units = [
            super::commands::service::generate_user_service_file(
                std::path::Path::new("/usr/bin/freenet"),
                std::path::Path::new("/tmp/logs"),
            ),
            super::commands::service::generate_system_service_file(
                std::path::Path::new("/usr/bin/freenet"),
                std::path::Path::new("/tmp/logs"),
                "freenet",
                std::path::Path::new("/home/freenet"),
            ),
        ];
        for unit in units {
            let value = |key: &str| -> u64 {
                unit.lines()
                    .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
                    .unwrap_or_else(|| panic!("{key} in the unit"))
                    .trim()
                    .parse()
                    .unwrap()
            };
            let burst = value("StartLimitBurst");
            let interval = value("StartLimitIntervalSec");
            assert!(unit.contains("Environment=FREENET_SUPERVISED=1"));
            assert!(
                freenet::GATEWAY_QUIC_BREAKER_COOLDOWN.as_secs() > interval,
                "one cooldown-end restart per window"
            );
            let initial_start = 1;
            let free_restarts = freenet::ENDPOINT_DOWN_EXITS_TO_TRIP as u64 - 1;
            let tripping_start = 1;
            let cooldown_end_restarts = 1;
            let worst_starts =
                initial_start + free_restarts + tripping_start + cooldown_end_restarts;
            assert!(
                worst_starts < burst,
                "{worst_starts} restarts in {interval} s against a limit of {burst}"
            );
        }
    }

    /// #5940: a gateway's restart at the end of a breaker cooldown comes at
    /// least `QUIC_RESTORE_MIN_UPTIME` after the start, which must be later
    /// than the startup update check, so the restart never pre-empts it.
    #[test]
    fn the_quic_restore_floor_follows_the_startup_update_check() {
        assert!(
            freenet::QUIC_RESTORE_MIN_UPTIME
                > std::time::Duration::from_secs(super::STARTUP_UPDATE_JITTER_MAX_SECS + 20),
            "the floor leaves time for the check after the longest jitter"
        );
    }

    /// #5227 truth table for the process exit code. The end-to-end proof is
    /// `tests/graceful_shutdown_exit_code.rs` (it asserts the real process's
    /// status); this pins the decision itself, including the case that test
    /// cannot drive a live node into — an UNREQUESTED `GracefulShutdown`, raised
    /// when a critical internal channel dies (`p2p_protoc::ChannelCloseReason`)
    /// or every client transport is lost (`client_events.rs`).
    ///
    /// Restoring the bug (`finish_run` returning `result`), broadening the guard
    /// to `Err(_) => Ok(())`, or dropping either conjunct fails this test.
    #[test]
    fn finish_run_maps_only_a_requested_graceful_stop_to_success() {
        use super::commands::auto_update::UpdateNeededError;
        use super::finish_run;
        use freenet::EventLoopExitReason;

        // The bug: an operator-requested stop is a SUCCESS.
        assert!(
            finish_run(Err(EventLoopExitReason::GracefulShutdown.into()), true).is_ok(),
            "a SIGTERM/SIGINT stop must exit 0, or systemd logs status=1/FAILURE for a \
             clean `systemctl stop` and the post-update probation counts it as a crash"
        );

        // The trap: the SAME sentinel is raised by a critical-channel death that
        // nobody asked for. It must keep failing, or the macOS/Windows wrappers
        // read "normal shutdown" and leave the node DOWN, and systemd skips the
        // ExecStopPost self-heal and the probation crash count.
        assert!(
            finish_run(Err(EventLoopExitReason::GracefulShutdown.into()), false).is_err(),
            "an UNREQUESTED graceful-shutdown exit is a fault and must stay non-zero"
        );

        // Ordinary fatal listener exits are untouched, requested or not.
        assert!(finish_run(Err(EventLoopExitReason::UnexpectedStreamEnd.into()), true).is_err());
        assert!(finish_run(Err(anyhow::anyhow!("boom")), true).is_err());

        // Auto-update must still exit 42, or `ExecStopPost` (which skips `0|43`)
        // never runs `freenet update`.
        let update = finish_run(
            Err(UpdateNeededError {
                new_version: "9.9.9".to_string(),
            }
            .into()),
            true,
        )
        .expect_err("update exit must not become a success");
        assert_eq!(
            update
                .downcast_ref::<UpdateNeededError>()
                .map(|u| u.new_version.as_str()),
            Some("9.9.9"),
            "the UpdateNeededError must survive so `main` exits 42"
        );

        // A run that somehow returned Ok stays Ok.
        assert!(finish_run(Ok(()), false).is_ok());
    }

    /// Whitespace-stripped view of source text, so a source-scrape pin survives
    /// `rustfmt` re-wrapping a call across lines (`shutdown_requested\n
    /// .store(..)` would otherwise stop matching a contiguous needle).
    fn squeeze(src: &str) -> String {
        src.chars().filter(|c| !c.is_whitespace()).collect()
    }

    /// The part of this file BEFORE its `#[cfg(test)] mod tests`, i.e. production
    /// code only.
    ///
    /// A pin that counts occurrences across the whole file counts its own
    /// assertion literals too (`include_str!` pulls in the test module), so it
    /// can never assert "exactly once". Cutting the region here is a structural
    /// fix rather than the `concat!("a", "b")` needle-splitting used elsewhere in
    /// this module, which only holds until someone writes the contiguous string.
    ///
    /// `.expect`, not a silent fallback: if the attribute stops matching, the
    /// region would widen to the whole file and the pin would pass vacuously.
    /// Refuse instead. (Same fail-closed reasoning as `commands::auto_update`'s
    /// `fn_body`; see `.claude/rules/bug-prevention-patterns.md`.)
    ///
    /// Uniqueness is asserted rather than taking the first match: a second
    /// `#[cfg(test)] mod` added ABOVE this one would truncate the region early
    /// and hide any production code below it — fail-OPEN in exactly the
    /// direction a bounded region exists to protect.
    fn production_region(src: &str) -> &str {
        let anchor = "\n#[cfg(test)]\nmod ";
        assert_eq!(
            src.matches(anchor).count(),
            1,
            "expected exactly one `#[cfg(test)] mod` in this file — the region this \
             pin counts over is bounded by it, and an earlier one would truncate \
             the region and hide production code"
        );
        let tests_at = src
            .find(anchor)
            .expect("test module not located — this pin cannot bound anything");
        &src[..tests_at]
    }

    /// Slice `src` from `opener` (which must end at the block's `{`) to its
    /// brace-matched close.
    ///
    /// Panics when the anchor is missing or the braces never balance, so a moved
    /// anchor fails LOUDLY rather than silently widening the scoped region —
    /// the #5102 failure mode that shipped twice.
    fn braced_block<'a>(src: &'a str, opener: &str) -> &'a str {
        delimited_block(src, opener, '{', '}')
    }

    /// As `braced_block`, for an arbitrary delimiter pair — used to slice a call's
    /// argument list, where asserting on a substring would let a widened
    /// expression through (`shutdown_requested.load(..) || whatever`).
    fn delimited_block<'a>(src: &'a str, opener: &str, open: char, close: char) -> &'a str {
        assert!(
            opener.ends_with(open),
            "opener must end at the opening delimiter: {opener}"
        );
        // Uniqueness, for the same reason `production_region` asserts it: this
        // returns the FIRST match, so a second anchor would be sliced past in
        // silence and every assertion below would describe the wrong block —
        // fail-OPEN, the direction a bounded region exists to prevent.
        assert_eq!(
            src.matches(opener).count(),
            1,
            "expected exactly one `{opener}` in the scanned region; this slice \
             takes the first, so any other is invisible to the pin that consumes it"
        );
        let at = src
            .find(opener)
            .unwrap_or_else(|| panic!("block anchor not found: {opener}"));
        let body_start = at + opener.len();
        let mut depth = 1usize;
        for (i, c) in src[body_start..].char_indices() {
            if c == open {
                depth += 1;
            } else if c == close {
                depth -= 1;
                if depth == 0 {
                    return &src[body_start..body_start + i];
                }
            }
        }
        panic!("delimiters never balanced after: {opener}");
    }

    /// #5230 rests entirely on `shutdown_requested` meaning EXACTLY "an operator
    /// asked THIS process to stop". `finish_run` maps
    /// `EventLoopExitReason::GracefulShutdown` to a success exit only when that
    /// flag is set, because the identical sentinel is ALSO raised by faults — a
    /// dead critical `p2p_protoc` channel, or `client_events` losing every client
    /// transport. Those must keep exiting non-zero, or systemd skips the unit's
    /// `ExecStopPost` self-heal and the macOS/Windows wrappers read "normal
    /// shutdown" and leave the node DOWN.
    ///
    /// The whole discrimination therefore depends on there being exactly ONE
    /// place that sets the flag. `finish_run_maps_only_a_requested_graceful_stop_to_success`
    /// above takes it as a parameter, so it cannot see WHERE it is set: a second
    /// store elsewhere would launder a fault into a success exit — the node exits
    /// 0, looks healthy, and stays dead — with the entire suite green. The
    /// tempting site is the auto-update arm of the `select!` in
    /// `run_network_node_with_signals`, which also calls `shutdown_handle
    /// .shutdown()` but is NOT an operator stop (it must keep exiting 42).
    ///
    /// So: the flag is mentioned in production only in the four ways below, its
    /// one store is in the signal-handler task, and it happens only after a
    /// signal has actually arrived.
    ///
    /// The check is CLOSED-WORLD — an enumeration of every permitted mention —
    /// rather than a blocklist of forbidden spellings. A blocklist was the first
    /// attempt and it leaked badly: `(*shutdown_requested).store(..)`,
    /// `shutdown_requested.as_ref().store(..)`, and passing `&shutdown_requested`
    /// to a helper that stores through it all raise the flag while matching no
    /// banned string. Enumerating what is ALLOWED needs no foresight about how
    /// the next author might spell it.
    #[test]
    fn shutdown_requested_is_stored_only_by_the_signal_handler() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        let signal_task = squeeze(braced_block(prod, "let signal_task = {"));

        // Anti-vacuity: if brace matching ran past the block, these markers from
        // later in `run_network_node_with_signals` would be inside it, and the
        // containment assertion below would prove nothing. `update_tx` and
        // `startup_update_check` bound the NEAR side of an over-run (the update
        // loop, immediately after this block); the rest bound the far side.
        for escaped in [
            "update_tx",
            "startup_update_check",
            "run_network_node(",
            "UpdateNeededError",
            "finish_run(",
        ] {
            assert!(
                !signal_task.contains(&squeeze(escaped)),
                "the scoped signal-task block escaped its braces (found `{escaped}`) — \
                 this pin would pass vacuously"
            );
        }
        // Anti-vacuity, other direction: confirm we scoped the right block. The
        // marker must be one the TEMPTING block does not share — awaiting a
        // signal is unique to this task, whereas `shutdown_handle.shutdown()`
        // appears in the auto-update arm too and so would not discriminate. A set
        // rather than one literal, so extracting the cfg-gated wait into a helper
        // (a legitimate refactor) does not panic with a misleading message.
        let awaits_a_signal = ["ctrl_c()", "sigterm.recv()", "shutdown_signal("]
            .iter()
            .filter_map(|m| signal_task.rfind(&squeeze(m)))
            .max()
            .expect("scoped block is not the signal-handler task: it awaits no signal");

        // Every mention of the flag in production, in source order, identified by
        // what FOLLOWS it. Anything else — any spelling, any new call site, any
        // borrow handed to a helper — changes this list and fails.
        let flat = squeeze(prod);
        let follows: Vec<String> = flat
            .split("shutdown_requested")
            .skip(1)
            .map(|after| after.chars().take(13).collect())
            .collect();
        let expected = [
            // The `Arc<AtomicBool>` in `run_network_node_with_signals`:
            "=Arc::new(std", // the declaration
            "=Arc::clone(&", // the signal task's own handle
            ");GlobalExecu", // ... the argument to that clone
            ".store(true,s", // THE one write, in the signal task
            ".load(std::sy", // the read that feeds `finish_run`
            // `finish_run`'s parameter of the same name is a DISTINCT binding, a
            // plain `bool`, so it cannot raise the flag:
            ":bool)->anyho", // the parameter
            "&&freenet::li", // the guard that consumes it
            // ... and the guard for a dead update-check task (#5974), which
            // also only reads the parameter:
            "&&e.downcast_",
        ];
        assert_eq!(
            follows, expected,
            "production mentions `shutdown_requested` in a way this pin does not \
             recognise. Every mention is enumerated on purpose: a new one is a new \
             way to raise the flag (`(*flag).store(..)`, `flag.as_ref().store(..)`, \
             `helper(&flag)`, `swap`/`fetch_or`/`compare_exchange`, a second \
             `Arc::clone`), and raising it outside an operator stop makes \
             `finish_run` report a FAULT as a clean exit 0 — the service manager \
             skips its self-heal and the node stays dead (#5230). If the change is \
             legitimate, extend the list deliberately"
        );

        // The enumeration above identifies each mention by only the first 13
        // characters that follow it, which stops well short of the initialiser:
        // `AtomicBool::new(true)` leaves all seven windows byte-identical, keeps
        // the single store where it belongs, and still raises the flag before any
        // signal arrives — so EVERY fault exits 0. That is the #5230 hole itself,
        // reached without tripping anything else in this file or in
        // `tests/graceful_shutdown_exit_code.rs`, which asserts SIGTERM => 0 and
        // is equally satisfied by a flag that is never false.
        //
        // Pinned separately rather than by widening the windows: reaching `false`
        // needs ~50 characters, which would drag that much incidental following
        // text into all seven entries and make every adjacent edit churn the list.
        assert_eq!(
            flat.matches(&squeeze(
                "shutdown_requested = Arc::new(std::sync::atomic::AtomicBool::new(false))"
            ))
            .count(),
            1,
            "the flag must be DECLARED false, exactly once. It means `an operator \
             asked THIS process to stop`, so any initialiser that can be true \
             before the signal task observes a signal makes `finish_run` report a \
             FAULT as a clean exit 0 — the service manager skips its self-heal and \
             the node stays dead (#5230)"
        );

        let store_at = signal_task
            .find(&squeeze("shutdown_requested.store("))
            .unwrap_or_else(|| {
                panic!(
                    "the one store must live in the signal-handler task, which is \
                     the only place that knows an operator (SIGTERM/SIGINT) asked \
                     us to stop (#5230)"
                )
            });
        // Location alone is not the invariant: a store hoisted ABOVE the signal
        // await would still sit inside this block, yet would raise the flag
        // unconditionally at startup and launder EVERY fault into a clean exit 0.
        assert!(
            store_at > awaits_a_signal,
            "the store must come AFTER the signal await, not before it — a hoisted \
             store raises the flag at startup, so every fault exits 0 (#5230)"
        );
    }

    /// The write site is only half of #5230: `finish_run` must be FED the flag.
    ///
    /// `finish_run(result, true)` reopens the identical hole without touching the
    /// store, and so does widening the argument
    /// (`shutdown_requested.load(..) || transports_lost`) — which is not
    /// hypothetical, since lost client transports are one of the two faults that
    /// must keep exiting non-zero. No other test covers this: the truth-table test
    /// takes the bool as a parameter and `tests/graceful_shutdown_exit_code.rs`
    /// drives it with a real signal.
    ///
    /// So the whole argument list is matched, not a prefix of it.
    #[test]
    fn finish_run_is_fed_the_live_shutdown_flag() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        // `= finish_run(` is the CALL; `fn finish_run(` is the definition. Keying
        // on the `=` identifies the call wherever it sits in the file.
        //
        // `delimited_block` asserts `= finish_run(` is unique, but a second call
        // written `return finish_run(result, true);` carries no `=`, so it would
        // slip past that check while re-opening the hole this pin is named for.
        // Exactly two mentions: the one call, and the definition.
        assert_eq!(
            prod.matches("finish_run(").count(),
            2,
            "expected exactly one `finish_run` CALL and one definition in \
             production. A second call site is not inspected by this pin, so it \
             could be fed a constant and make every fault exit 0 (#5230)"
        );
        let args = squeeze(delimited_block(prod, "= finish_run(", '(', ')'));
        assert!(
            args.contains(&squeeze("shutdown_requested.load(")),
            "`finish_run` must receive the live `shutdown_requested` flag — a \
             constant would make every fault exit 0 (#5230); got `{args}`"
        );
        for widened in ["||", "&&", "true", "false"] {
            assert!(
                !args.contains(widened),
                "`finish_run`'s argument must be the flag ALONE: `{widened}` widens \
                 the operator-stop test to cover something else, which is the #5230 \
                 fault-laundering hole in a new spelling; got `{args}`"
            );
        }
    }

    #[test]
    fn auto_update_default_stays_enabled_flag_and_dirty_disable() {
        use super::auto_update_is_disabled;
        // LOAD-BEARING invariant (#4690): a clean release build with the flag
        // UNSET must keep auto-update ON, or every peer stops updating given
        // Freenet's release pace. This test fails if the default ever flips.
        assert!(
            !auto_update_is_disabled("", false),
            "clean build + no flag must keep auto-update ON"
        );
        // Explicit operator opt-out disables it (the try.freenet.org from-source case).
        assert!(
            auto_update_is_disabled("", true),
            "--disable-auto-update must turn auto-update OFF"
        );
        // A dirty/dev build still disables regardless of the flag (#3245).
        assert!(auto_update_is_disabled("src/main.rs", false));
        assert!(auto_update_is_disabled("src/main.rs", true));
    }

    /// The production half of this file, code lines only, so a commented-out
    /// call cannot satisfy a pin (#6664).
    fn production_code() -> String {
        let src = include_str!("freenet.rs").replace("\r\n", "\n");
        src.split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module")
            .0
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The body of the top-level `fn` whose signature starts with `sig`.
    fn top_level_body(code: &str, sig: &str) -> String {
        let at = code
            .find(&format!("\n{sig}"))
            .unwrap_or_else(|| panic!("`{sig}` not found"));
        let body = &code[at + 1..];
        body[..body.find("\n}\n").expect("end of fn")].to_string()
    }

    /// #6664: a running node writes the auto-update opt-out record only after
    /// it holds its client API port, so a second start that exits 43 never
    /// changes it; and it bases the record on `auto_update_is_disabled`, so a
    /// dirty build (which never self-updates) records it too.
    #[test]
    fn the_opt_out_record_is_written_by_the_node_once_it_holds_its_port() {
        let code = production_code();
        let run = top_level_body(&code, "async fn run_network(config: Config)");
        let pos = |needle: &str| {
            run.find(needle)
                .unwrap_or_else(|| panic!("run_network no longer contains `{needle}`"))
        };
        let existing = pos("check_for_existing_process(&config)?;");
        let bound = pos("serve_client_api(config.ws_api.clone())");
        let write =
            pos("commands::auto_update::record_auto_update_opt_out(auto_update_is_disabled(");
        assert!(
            existing < bound && bound < write,
            "the write must follow the port"
        );
        assert_eq!(
            run.matches("record_auto_update_opt_out(").count(),
            1,
            "one write site in run_network"
        );
        let call = &run[write..write + run[write..].find(';').expect("end of call")];
        let call: String = call.split_whitespace().collect();
        assert!(
            call.contains(
                "auto_update_is_disabled(build_info::GIT_DIRTY,config.disable_auto_update,)"
            ),
            "the record must follow the same decision as the node's own check: {call}"
        );
        // The dirty-build half of that decision.
        assert!(super::auto_update_is_disabled("-dirty", false));
        assert!(!super::auto_update_is_disabled("", false));

        // And nowhere else writes it: the early path only ever clears.
        let main = top_level_body(&code, "fn freenet_main()");
        let clear = main
            .find("commands::auto_update::record_auto_update_opt_out(false);")
            .expect("freenet_main clears the record for a flagless node start");
        let parse = main.find("parser.get_matches()").expect("parse");
        assert!(
            clear < parse,
            "the clear must run before clap can reject the arguments"
        );
        assert_eq!(
            code.matches("record_auto_update_opt_out(").count(),
            2,
            "exactly the early clear and the late write"
        );
    }

    /// The pre-parse classifier against the CLI's real subcommands: a typo'd
    /// or future argument still counts as a node start, and the subcommands
    /// that start no node are recognised by their real names (#6664).
    #[test]
    fn the_pre_parse_node_start_check_uses_the_real_subcommands() {
        let mut parser = <super::Cli as clap::CommandFactory>::command();
        // Built, so clap's generated `help` argument is listed too.
        parser.build();
        let subs: Vec<String> = parser
            .get_subcommands()
            .flat_map(|c| std::iter::once(c.get_name()).chain(c.get_all_aliases()))
            .map(str::to_string)
            .collect();
        let argv = |args: &[&str]| -> Vec<std::ffi::OsString> {
            std::iter::once("freenet")
                .chain(args.iter().copied())
                .map(Into::into)
                .collect()
        };
        let starts = |args: &[&str]| {
            super::commands::auto_update::is_node_start_without_opt_out(&argv(args), &subs)
        };
        assert!(starts(&[]));
        assert!(starts(&["network"]));
        assert!(starts(&["local"]));
        assert!(starts(&["network", "--not-a-flag-yet"]));
        assert!(!starts(&["network", "--disable-auto-update"]));
        assert!(!starts(&["--disable-auto-update", "network"]));
        // The help and version flags print and exit, so they must leave the
        // record alone. Their spellings come from the real CLI, so renaming
        // one (or adding a short form) fails here until the scan knows it.
        let mut info_flags = Vec::new();
        for id in ["help", "version"] {
            let arg = parser
                .get_arguments()
                .find(|a| a.get_id() == id)
                .unwrap_or_else(|| panic!("the CLI has no `{id}` argument"));
            if let Some(short) = arg.get_short() {
                info_flags.push(format!("-{short}"));
            }
            if let Some(long) = arg.get_long() {
                info_flags.push(format!("--{long}"));
            }
        }
        assert!(info_flags.contains(&"-v".to_string()), "{info_flags:?}");
        for flag in &info_flags {
            assert!(!starts(&[flag]), "`{flag}` starts no node");
            assert!(
                !starts(&["network", flag]),
                "`network {flag}` starts no node"
            );
        }
        for sub in [
            "update",
            "service",
            "uninstall",
            "open",
            "secrets",
            "verify-release",
            "build-info",
        ] {
            assert!(subs.iter().any(|s| s == sub), "`{sub}` is a subcommand");
            assert!(!starts(&[sub]), "`{sub}` starts no node");
        }
    }

    #[test]
    fn disable_auto_update_flag_honored_before_or_after_subcommand() {
        use super::{Cli, Command};
        use clap::Parser;
        // The flag may appear BEFORE or AFTER the `network` subcommand. Before
        // it, clap parses it into the top-level `cli.config`; after it, into the
        // subcommand's `config`. `freenet_main` OR-merges the two so BOTH
        // positions disable auto-update — a silently-ignored safety opt-out
        // (#4690) would leave the from-source node auto-updating (Codex review).
        for argv in [
            ["freenet", "network", "--disable-auto-update"],
            ["freenet", "--disable-auto-update", "network"],
        ] {
            let cli = Cli::try_parse_from(argv).expect("parse");
            let sub = match cli.command {
                Some(Command::Network { config }) => config.disable_auto_update,
                _ => panic!("expected network subcommand"),
            };
            // Mirrors the OR-merge in freenet_main's Network/Local arms.
            assert!(
                sub || cli.config.disable_auto_update,
                "flag must be honored in either position: {argv:?}"
            );
        }
    }

    /// Same trap, for the flags that now decide the client API's bind: placed
    /// before the subcommand they land in the top-level `ConfigArgs`, which the
    /// `Network`/`Local` arms discard. Dropping one leaves the node
    /// loopback-only while the operator believes they widened it.
    #[test]
    fn ws_api_exposure_flags_are_honored_before_the_subcommand() {
        use super::{Cli, Command, merge_pre_subcommand_ws_api_args};
        use clap::Parser;
        for argv in [
            vec![
                "freenet",
                "--ws-api-address",
                "::",
                "--allowed-host",
                "node.example",
                "--allowed-source-cidrs",
                "100.64.0.0/10",
                "network",
            ],
            vec![
                "freenet",
                "network",
                "--ws-api-address",
                "::",
                "--allowed-host",
                "node.example",
                "--allowed-source-cidrs",
                "100.64.0.0/10",
            ],
        ] {
            let cli = Cli::try_parse_from(&argv).expect("parse");
            let mut config = match cli.command {
                Some(Command::Network { config }) => config,
                _ => panic!("expected network subcommand"),
            };
            merge_pre_subcommand_ws_api_args(&mut config, &cli.config);
            assert_eq!(
                config.ws_api.address,
                Some("::".parse().unwrap()),
                "--ws-api-address must survive in either position: {argv:?}"
            );
            assert_eq!(
                config.ws_api.allowed_host.as_deref(),
                Some(&["node.example".to_string()][..]),
                "--allowed-host must survive in either position: {argv:?}"
            );
            assert_eq!(
                config.ws_api.allowed_source_cidrs.as_deref(),
                Some(&["100.64.0.0/10".to_string()][..]),
                "--allowed-source-cidrs must survive in either position: {argv:?}"
            );
        }
    }

    /// One case of the test below, run in a child process with the case in
    /// its environment. In a normal test run (no case set) it does nothing.
    #[test]
    fn quic_ignore_crash_breaker_case_in_a_child() {
        use super::{Cli, quic_ignore_crash_breaker_from};
        use clap::CommandFactory;
        let Ok(argv) = std::env::var("FREENET_TEST_QUIC_OVERRIDE_ARGV") else {
            return;
        };
        let expected = std::env::var("FREENET_TEST_QUIC_OVERRIDE_EXPECTED").expect("expected");
        let argv: Vec<&str> = argv.split(' ').collect();
        let matches = Cli::command()
            .try_get_matches_from(&argv)
            .unwrap_or_else(|e| panic!("{argv:?}: {e}"));
        assert_eq!(
            format!("{:?}", quic_ignore_crash_breaker_from(&matches)),
            expected,
            "{argv:?}"
        );
    }

    /// `--quic-ignore-crash-breaker` given on the command line, before or
    /// after the subcommand, beats its environment variable; after the
    /// subcommand beats before it; and the environment applies otherwise.
    ///
    /// Each case runs in a child process with the variable set there, so this
    /// process's environment, which other tests read while parsing `Cli`, is
    /// never changed.
    #[test]
    fn quic_ignore_crash_breaker_prefers_the_command_line_over_the_environment() {
        const VAR: &str = "FREENET_QUIC_IGNORE_CRASH_BREAKER";
        const FLAG_TRUE: &str = "--quic-ignore-crash-breaker=true";
        const FLAG_FALSE: &str = "--quic-ignore-crash-breaker=false";
        let cases: [(Option<&str>, &[&str], Option<bool>); 9] = [
            (None, &["freenet", "network"], None),
            (None, &["freenet", FLAG_TRUE, "network"], Some(true)),
            (
                None,
                &["freenet", "network", "--quic-ignore-crash-breaker"],
                Some(true),
            ),
            (
                None,
                &["freenet", FLAG_TRUE, "network", FLAG_FALSE],
                Some(false),
            ),
            (Some("true"), &["freenet", "network"], Some(true)),
            (Some("0"), &["freenet", "network"], Some(false)),
            (
                Some("true"),
                &["freenet", FLAG_FALSE, "network"],
                Some(false),
            ),
            (
                Some("true"),
                &["freenet", "network", FLAG_FALSE],
                Some(false),
            ),
            (Some("1"), &["freenet", "local", FLAG_FALSE], Some(false)),
        ];
        let exe = std::env::current_exe().expect("test binary");
        for (env, argv, expected) in cases {
            let mut child = std::process::Command::new(&exe);
            child
                .args([
                    "--exact",
                    "tests::quic_ignore_crash_breaker_case_in_a_child",
                    "--nocapture",
                ])
                .env("FREENET_TEST_QUIC_OVERRIDE_ARGV", argv.join(" "))
                .env(
                    "FREENET_TEST_QUIC_OVERRIDE_EXPECTED",
                    format!("{expected:?}"),
                );
            match env {
                Some(value) => child.env(VAR, value),
                None => child.env_remove(VAR),
            };
            let out = child.output().expect("run the test binary");
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                out.status.success() && stdout.contains("1 passed"),
                "{VAR}={env:?} {argv:?}: the child must run the case and pass.\n\
                 stdout:\n{stdout}\nstderr:\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        // Both node arms take the value this way.
        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        for arm in [
            "Some(Command::Network { mut config }) => {",
            "Some(Command::Local { mut config }) => {",
        ] {
            assert!(
                squeeze(braced_block(prod, arm)).contains(&squeeze(
                    "config.network_api.quic_ignore_crash_breaker = \
                     quic_ignore_crash_breaker_from(&matches);"
                )),
                "`{arm}` must take the override from quic_ignore_crash_breaker_from"
            );
        }
    }

    /// One case of the test below, run in a child process with the case in
    /// its environment. In a normal test run (no case set) it does nothing.
    #[test]
    fn set_telemetry_preference_subcommand_parses_flags() {
        use super::{Cli, Command};
        use clap::Parser;
        let cli = Cli::try_parse_from([
            "freenet",
            "set-telemetry-preference",
            "--enabled=true",
            "--config-dir",
            "/tmp/freenet-tel-test",
        ])
        .expect("set-telemetry-preference --enabled=true must parse");
        match cli.command {
            Some(Command::SetTelemetryPreference {
                enabled,
                check_prompted,
                config_dir,
            }) => {
                assert_eq!(enabled, Some(true));
                assert!(!check_prompted);
                assert_eq!(
                    config_dir.as_deref(),
                    Some(std::path::Path::new("/tmp/freenet-tel-test"))
                );
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let check =
            Cli::try_parse_from(["freenet", "set-telemetry-preference", "--check-prompted"])
                .expect("--check-prompted must parse without --enabled");
        match check.command {
            Some(Command::SetTelemetryPreference {
                enabled,
                check_prompted,
                ..
            }) => {
                assert_eq!(enabled, None);
                assert!(check_prompted);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn telemetry_enabled_case_in_a_child() {
        use super::{Cli, telemetry_enabled_from};
        use clap::CommandFactory;
        let Ok(argv) = std::env::var("FREENET_TEST_TELEMETRY_FLAG_ARGV") else {
            return;
        };
        let expected = std::env::var("FREENET_TEST_TELEMETRY_FLAG_EXPECTED").expect("expected");
        let argv: Vec<&str> = argv.split(' ').collect();
        let matches = Cli::command()
            .try_get_matches_from(&argv)
            .unwrap_or_else(|e| panic!("{argv:?}: {e}"));
        assert_eq!(
            format!("{:?}", telemetry_enabled_from(&matches)),
            expected,
            "{argv:?}"
        );
    }

    /// `--telemetry-enabled` works before or after the subcommand: before #6785
    /// `freenet --telemetry-enabled=false network` was a parse error, and a
    /// value given there that the node arm dropped would leave telemetry on
    /// while the operator believes it is off. The command line beats the
    /// environment in either position, after the subcommand beats before it,
    /// and a bare flag before the subcommand does not swallow it.
    ///
    /// Each case runs in a child process with `FREENET_TELEMETRY_ENABLED` set
    /// there, so this process's environment is never changed.
    #[test]
    fn telemetry_enabled_flag_is_honoured_before_or_after_the_subcommand() {
        const VAR: &str = "FREENET_TELEMETRY_ENABLED";
        const OFF: &str = "--telemetry-enabled=false";
        const ON: &str = "--telemetry-enabled=true";
        const BARE: &str = "--telemetry-enabled";
        let cases: [(Option<&str>, &[&str], Option<bool>); 11] = [
            (None, &["freenet", "network"], None),
            (None, &["freenet", OFF, "network"], Some(false)),
            (None, &["freenet", "network", OFF], Some(false)),
            (None, &["freenet", OFF, "local"], Some(false)),
            (None, &["freenet", BARE, "network"], Some(true)),
            (None, &["freenet", "network", BARE], Some(true)),
            (None, &["freenet", OFF, "network", ON], Some(true)),
            (Some("true"), &["freenet", OFF, "network"], Some(false)),
            (Some("false"), &["freenet", BARE, "network"], Some(true)),
            (Some("false"), &["freenet", "network"], Some(false)),
            (Some("true"), &["freenet", "local", OFF], Some(false)),
        ];
        let exe = std::env::current_exe().expect("test binary");
        for (env, argv, expected) in cases {
            let mut child = std::process::Command::new(&exe);
            child
                .args([
                    "--exact",
                    "tests::telemetry_enabled_case_in_a_child",
                    "--nocapture",
                ])
                .env("FREENET_TEST_TELEMETRY_FLAG_ARGV", argv.join(" "))
                .env(
                    "FREENET_TEST_TELEMETRY_FLAG_EXPECTED",
                    format!("{expected:?}"),
                );
            match env {
                Some(value) => child.env(VAR, value),
                None => child.env_remove(VAR),
            };
            let out = child.output().expect("run the test binary");
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                out.status.success() && stdout.contains("1 passed"),
                "{VAR}={env:?} {argv:?}: the child must run the case and pass.\n\
                 stdout:\n{stdout}\nstderr:\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        // Both node arms take the value this way.
        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        for arm in [
            "Some(Command::Network { mut config }) => {",
            "Some(Command::Local { mut config }) => {",
        ] {
            assert!(
                squeeze(braced_block(prod, arm)).contains(&squeeze(
                    "config.telemetry.enabled = telemetry_enabled_from(&matches);"
                )),
                "`{arm}` must take telemetry-enabled from telemetry_enabled_from"
            );
        }
    }

    /// #6700: the `network` arm, the one the systemd units start, records the
    /// running version for its post-stop run, as its first statement. Without the call the post-stop
    /// run never knows the stopped process's version, so a crash of a process
    /// an install replaced is charged to the new version again. Line comments
    /// are stripped first, so a commented-out call does not satisfy this.
    #[test]
    fn the_network_arm_records_the_running_version_for_the_post_stop_run() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        let arm = braced_block(prod, "Some(Command::Network { mut config }) => {");
        // The FIRST statement, not merely present: everything before it is time
        // this process can crash without a record, and a crash then is counted
        // against whatever version is installed.
        assert!(
            squeeze(arm).starts_with(&squeeze(
                "commands::rollback::record_running_node(build_info::VERSION);"
            )),
            "record_running_node must be the first statement of the `network` arm (#6700)"
        );
    }

    /// #6739: `freenet_main` records the process start time as its FIRST
    /// statement. Recorded later, an install landing in between would be dated
    /// before this process and its marker discarded as stale again. Line
    /// comments are stripped first, so a commented-out call does not satisfy
    /// this.
    #[test]
    fn freenet_main_records_the_process_start_first() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        let body = braced_block(prod, "fn freenet_main() -> anyhow::Result<()> {");
        assert!(
            squeeze(body).starts_with(&squeeze("commands::rollback::note_process_start();")),
            "note_process_start must be the first statement of freenet_main (#6739)"
        );
    }

    /// The subcommand's own value wins; the top-level one only fills a gap.
    #[test]
    fn subcommand_ws_api_address_beats_the_pre_subcommand_one() {
        use super::{Cli, Command, merge_pre_subcommand_ws_api_args};
        use clap::Parser;
        let cli = Cli::try_parse_from([
            "freenet",
            "--ws-api-address",
            "::",
            "network",
            "--ws-api-address",
            "127.0.0.1",
        ])
        .expect("parse");
        let mut config = match cli.command {
            Some(Command::Network { config }) => config,
            _ => panic!("expected network subcommand"),
        };
        merge_pre_subcommand_ws_api_args(&mut config, &cli.config);
        assert_eq!(config.ws_api.address, Some("127.0.0.1".parse().unwrap()));
    }

    #[test]
    #[cfg(unix)]
    fn raise_fd_limit_does_not_lower_soft_limit() {
        // Normalize `rlim_t` (u64 on linux-gnu, varies elsewhere) to u64 for
        // arithmetic / comparison without tripping clippy on the redundant cast.
        #[allow(clippy::unnecessary_cast)]
        fn as_u64(v: libc::rlim_t) -> u64 {
            v as u64
        }

        let mut before = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit with a valid resource id and an initialized,
        // exclusively-borrowed out-param is sound; we check the return code.
        let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut before) };
        assert_eq!(rc, 0, "getrlimit should succeed");

        let orig_soft = as_u64(before.rlim_cur);
        let hard = as_u64(before.rlim_max);

        // To exercise the ACTUAL raise branch (not the soft==hard no-op that is
        // the common CI case), first LOWER our soft limit to a finite value
        // strictly below hard, then call `raise_fd_limit()` and assert it raised
        // back up to hard. Lowering one's OWN soft limit never requires
        // privilege, but if the sandbox forbids even that we fall back to the
        // weaker "no-decrease" assertion so the test is never flaky.
        let lowered_to: Option<u64> = if hard != as_u64(libc::RLIM_INFINITY) && hard > 1 {
            // Pick a finite target strictly below hard: min(orig_soft, hard/2),
            // floored at 1 so we never request 0 fds.
            let target = orig_soft.min(hard / 2).max(1);
            // Guard: only meaningful if we can land strictly below hard.
            if target < hard {
                let lowered = libc::rlimit {
                    rlim_cur: target as libc::rlim_t,
                    rlim_max: before.rlim_max,
                };
                // SAFETY: setrlimit with a valid resource id and a fully
                // initialized rlimit whose soft (target < hard) does not exceed
                // the unchanged hard limit is sound.
                let rc = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lowered) };
                if rc == 0 { Some(target) } else { None }
            } else {
                None
            }
        } else {
            None
        };

        // Must not panic and must be safe to call.
        super::raise_fd_limit();

        let mut after = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: same invariants as the `before` read above.
        let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut after) };
        assert_eq!(rc, 0, "getrlimit should succeed after raising");
        let after_soft = as_u64(after.rlim_cur);
        let after_hard = as_u64(after.rlim_max);

        match lowered_to {
            Some(target) => {
                // We genuinely lowered the soft limit, so `raise_fd_limit` had a
                // real raise to perform. It must have raised the soft limit back
                // up to the hard limit (and at minimum strictly above where we
                // lowered it to).
                assert_eq!(
                    after_soft, after_hard,
                    "raise_fd_limit must raise the soft limit up to the hard limit \
                     (lowered_to={target}, hard={after_hard}, after_soft={after_soft})"
                );
                assert!(
                    after_soft > target,
                    "raise_fd_limit must strictly increase the lowered soft limit: \
                     lowered_to={target}, after={after_soft}"
                );
            }
            None => {
                // Could not lower (already minimal, infinite hard limit, or
                // sandbox forbade it): fall back to the no-decrease invariant.
                assert!(
                    after_soft >= orig_soft,
                    "soft fd limit must not decrease: before={orig_soft}, after={after_soft}"
                );
            }
        }

        // The soft limit must never exceed the hard limit (an invariant the OS
        // enforces, but we assert it to catch a logic error in the helper).
        assert!(
            after_soft <= after_hard,
            "soft fd limit must not exceed hard limit: soft={after_soft}, hard={after_hard}"
        );

        // Restore the original soft limit so we don't leak a changed limit into
        // other tests sharing this process. Best-effort; ignore failures.
        let restore = libc::rlimit {
            rlim_cur: before.rlim_cur,
            rlim_max: before.rlim_max,
        };
        // SAFETY: restoring the exact limits we read at entry is sound.
        let _ = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &restore) };
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_parse_listening_inode_ipv4() {
        use std::net::Ipv4Addr;

        let loopback_hex = proc_hex_ipv4(Ipv4Addr::LOCALHOST);
        let other_hex = proc_hex_ipv4(Ipv4Addr::new(127, 0, 0, 2));
        let any_hex = proc_hex_ipv4(Ipv4Addr::UNSPECIFIED);

        // Real /proc/net/tcp format with LISTEN sockets on distinct IPs + ESTABLISHED entry
        let content = format!(
            "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n               0: {other_hex}:1D55 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 44444 1 0000000000000000 100 0 0 10 0\n               1: {any_hex}:1D55 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 54321 1 0000000000000000 100 0 0 10 0\n               2: {loopback_hex}:0035 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 11111 1 0000000000000000 100 0 0 10 0\n               3: {any_hex}:1D55 {loopback_hex}:E234 01 00000000:00000000 00:00000000 00000000  1000        0 99999 1 0000000000000000 100 0 0 10 0"
        );

        // Looking up 127.0.0.1:7509 skips 127.0.0.2:7509 (44444) and matches wildcard 0.0.0.0 (54321)
        assert_eq!(
            parse_listening_inode_for_addr(&content, "1D55", &[&loopback_hex, &any_hex]),
            Some("54321".to_string())
        );
        // Looking up 127.0.0.2:7509 matches exact IP (44444)
        assert_eq!(
            parse_listening_inode_for_addr(&content, "1D55", &[&other_hex, &any_hex]),
            Some("44444".to_string())
        );
        // Port 53 (0x0035) on 127.0.0.1 is listening; 127.0.0.2 does NOT match it
        assert_eq!(
            parse_listening_inode_for_addr(&content, "0035", &[&loopback_hex, &any_hex]),
            Some("11111".to_string())
        );
        assert_eq!(
            parse_listening_inode_for_addr(&content, "0035", &[&other_hex, &any_hex]),
            None
        );
        // Port 8080 (0x1F90) is not present
        assert_eq!(
            parse_listening_inode_for_addr(&content, "1F90", &[&loopback_hex, &any_hex]),
            None
        );
        // Wildcard bind (empty allowed_ips) matches a listener on any IPv4 (e.g. 127.0.0.2)
        let non_loopback = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n\
   0: 0200007F:1D55 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 99887 1 0000000000000000 100 0 0 10 0\n";
        assert_eq!(
            parse_listening_inode_for_addr(non_loopback, "1D55", &[&loopback_hex, &any_hex]),
            None
        );
        assert_eq!(
            parse_listening_inode_for_addr(non_loopback, "1D55", &[]),
            Some("99887".to_string())
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_parse_listening_inode_ipv6() {
        use std::net::{Ipv4Addr, Ipv6Addr};

        let loopback6 = proc_hex_ipv6(Ipv6Addr::LOCALHOST);
        let any6 = proc_hex_ipv6(Ipv6Addr::UNSPECIFIED);
        let mapped4 = proc_hex_ipv6(Ipv4Addr::LOCALHOST.to_ipv6_mapped());

        let content = format!(
            "  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n               0: {loopback6}:1D55 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 67890 1 0000000000000000 100 0 0 10 0\n               1: {mapped4}:1D56 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 77777 1 0000000000000000 100 0 0 10 0"
        );

        assert_eq!(
            parse_listening_inode_for_addr(&content, "1D55", &[&loopback6, &any6]),
            Some("67890".to_string())
        );
        // ::1 listener does NOT match IPv4-mapped lookup
        assert_eq!(
            parse_listening_inode_for_addr(&content, "1D55", &[&any6, &mapped4]),
            None
        );
        // IPv4-mapped listener matches IPv4 fallback lookup
        assert_eq!(
            parse_listening_inode_for_addr(&content, "1D56", &[&any6, &mapped4]),
            Some("77777".to_string())
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_parse_listening_inode_short_line() {
        let content = "\
  sl  local_address rem_address   st
   0: 00000000:1D55 00000000:0000 0A";

        assert_eq!(
            parse_listening_inode_for_addr(content, "1D55", &["00000000"]),
            None
        );
    }

    /// The `Some(dead_pid)` shape: a PID resolved from the socket's inode
    /// that has vanished from `/proc` by the time liveness is checked.
    ///
    /// This is a narrow race rather than the field behaviour — the real
    /// OOM-kill corpse presents as `None`, covered by
    /// `check_for_existing_process_with_retries_past_a_corpse_with_no_resolvable_pid`
    /// below. Kept because the arm exists and must keep retrying.
    #[test]
    fn check_for_existing_process_with_retries_past_a_dying_corpse() {
        use super::check_for_existing_process_with;
        let addr: std::net::SocketAddr = "127.0.0.1:1234".parse().unwrap();

        let mut probes = 0u32;
        let result = check_for_existing_process_with(
            1234,
            5,
            std::time::Duration::ZERO,
            || {
                probes += 1;
                (probes <= 2).then_some(addr)
            },
            |_port| Some(999),
            |_pid| false, // PID 999 no longer exists: a corpse.
            |_addr, _pid| unreachable!("dead PID must retry rather than classify"),
        );

        assert!(
            result.is_ok(),
            "must succeed once the corpse's socket clears, not exit 43 on the first probe"
        );
        assert_eq!(probes, 3, "must stop probing as soon as the port frees");
    }

    /// A genuinely live process holding the port must fail immediately:
    /// retrying against a real conflict would only delay a correct exit,
    /// and (per #4565) burn part of the retry budget for no benefit.
    #[test]
    fn check_for_existing_process_with_fails_fast_on_a_live_process() {
        use super::{
            AlreadyRunningError, PortInUseError, PortOccupant, check_for_existing_process_with,
        };
        let addr: std::net::SocketAddr = "127.0.0.1:1234".parse().unwrap();

        let mut probes = 0u32;
        let result = check_for_existing_process_with(
            1234,
            5,
            std::time::Duration::ZERO,
            || {
                probes += 1;
                Some(addr)
            },
            |_port| Some(42),
            |_pid| true, // Genuinely alive.
            |_addr, _pid| PortOccupant::Freenet,
        );

        assert!(
            result
                .expect_err("live freenet must fail")
                .downcast_ref::<AlreadyRunningError>()
                .is_some()
        );
        assert_eq!(
            probes, 1,
            "must not keep retrying once a live owning process is confirmed"
        );

        // Live non-Freenet process must also fail fast, returning PortInUseError (not exit 43).
        let mut other_probes = 0u32;
        let other_err = check_for_existing_process_with(
            1234,
            5,
            std::time::Duration::ZERO,
            || {
                other_probes += 1;
                Some(addr)
            },
            |_port| Some(77),
            |_pid| true,
            |_addr, _pid| PortOccupant::Other {
                process_name: Some("python3".to_string()),
            },
        )
        .expect_err("live non-Freenet process must fail");
        assert!(other_err.downcast_ref::<AlreadyRunningError>().is_none());
        assert!(other_err.downcast_ref::<PortInUseError>().is_some());
        let msg = format!("{other_err}");
        assert!(
            msg.contains("python3"),
            "should include process name: {msg}"
        );
        assert!(msg.contains("PID 77"), "should include PID: {msg}");
        assert!(
            msg.contains("occupied by another process"),
            "should describe port occupation: {msg}"
        );
        assert!(
            !msg.contains("already in use"),
            "PortInUseError must omit 'already in use' so pre-PR macOS wrappers never pkill: {msg}"
        );
        assert!(
            msg.contains("--ws-api-port"),
            "should suggest --ws-api-port: {msg}"
        );
        assert_eq!(
            other_probes, 1,
            "must fail fast on live non-Freenet occupant"
        );
    }

    /// If the port never frees and no PID can be identified (e.g. non-Linux,
    /// or a permissions gap), the retry loop must still terminate and classify
    /// the occupant via HTTP probe (AlreadyRunningError for Freenet,
    /// PortInUseError for another process) rather than looping forever.
    #[test]
    fn check_for_existing_process_with_exhausts_retries_when_never_freed() {
        use super::{
            AlreadyRunningError, PortInUseError, PortOccupant, check_for_existing_process_with,
        };
        let addr: std::net::SocketAddr = "127.0.0.1:1234".parse().unwrap();

        let mut probes = 0u32;
        let result = check_for_existing_process_with(
            1234,
            3,
            std::time::Duration::ZERO,
            || {
                probes += 1;
                Some(addr)
            },
            |_port| None, // Can't identify an owning PID.
            |_pid| false,
            |_addr, _pid| PortOccupant::Freenet,
        );

        assert!(
            result
                .expect_err("port stays occupied the whole time")
                .downcast_ref::<AlreadyRunningError>()
                .is_some()
        );
        assert_eq!(probes, 3, "must attempt exactly max_attempts probes");

        // Same retry-exhaustion path for a non-Freenet occupant (e.g. macOS/Windows or different UID).
        let mut other_probes = 0u32;
        let other_err = check_for_existing_process_with(
            1234,
            3,
            std::time::Duration::ZERO,
            || {
                other_probes += 1;
                Some(addr)
            },
            |_port| None,
            |_pid| false,
            |_addr, _pid| PortOccupant::Other { process_name: None },
        )
        .expect_err("port stays occupied by non-Freenet process");
        assert!(other_err.downcast_ref::<AlreadyRunningError>().is_none());
        assert!(other_err.downcast_ref::<PortInUseError>().is_some());
        assert_eq!(other_probes, 3);

        // Inconclusive/Unknown occupant (e.g. wedged different-UID Freenet node)
        // must conservatively fall back to AlreadyRunningError (exit 43).
        let unknown_err = check_for_existing_process_with(
            1234,
            3,
            std::time::Duration::ZERO,
            || Some(addr),
            |_addr| None,
            |_pid| false,
            |_addr, _pid| PortOccupant::Unknown,
        )
        .expect_err("port stays occupied by unknown occupant");
        assert!(
            unknown_err.downcast_ref::<AlreadyRunningError>().is_some(),
            "PortOccupant::Unknown must fall back to AlreadyRunningError, got: {unknown_err:#}"
        );
    }

    /// A corpse on the first attempt followed by a DIFFERENT, genuinely live
    /// process taking the port (e.g. some other service raced to bind it
    /// during the retry window) must still be caught rather than retried away.
    #[test]
    fn check_for_existing_process_with_recognizes_liveness_over_multiple_attempts() {
        use super::{PortOccupant, check_for_existing_process_with};
        use std::cell::Cell;
        let addr: std::net::SocketAddr = "127.0.0.1:1234".parse().unwrap();

        let find_pid_calls: Cell<u32> = Cell::new(0);
        let result = check_for_existing_process_with(
            1234,
            5,
            std::time::Duration::ZERO,
            || Some(addr),
            |_port| {
                find_pid_calls.set(find_pid_calls.get() + 1);
                if find_pid_calls.get() == 1 {
                    Some(999) // corpse
                } else {
                    Some(42) // live process
                }
            },
            |pid| pid == 42,
            |_addr, _pid| PortOccupant::Freenet,
        );

        assert!(result.is_err());
        assert_eq!(find_pid_calls.get(), 2);
    }

    /// Regression test for the ACTUAL production path of #4565 (2026-07-17
    /// vega outage).
    ///
    /// During the corpse window `find_process_on_port` returns `None`, not
    /// `Some(dead_pid)`: Linux's `do_exit` runs `exit_mm()` before
    /// `exit_files()`, so a SIGKILLed large-RSS process loses a readable
    /// `/proc/<pid>/fd` within ~25-50ms while its LISTEN socket survives for
    /// seconds (measured on nova: 8 GiB -> 2.0s, 20 GiB -> 1.8s, 24 GiB ->
    /// 6.2s). The inode scan therefore matches nothing for the whole window.
    ///
    /// So this (not the `Some(999)` + not-alive test above) is the case
    /// that reproduces the outage and the case the fix has to survive. The
    /// port answers on the first two probes and frees on the third.
    #[test]
    fn check_for_existing_process_with_retries_past_a_corpse_with_no_resolvable_pid() {
        use super::check_for_existing_process_with;
        let addr: std::net::SocketAddr = "127.0.0.1:1234".parse().unwrap();

        let mut probes = 0u32;
        let mut pid_lookups = 0u32;
        let result = check_for_existing_process_with(
            1234,
            super::EXISTING_PROCESS_PROBE_ATTEMPTS,
            std::time::Duration::ZERO,
            || {
                probes += 1;
                (probes <= 2).then_some(addr)
            },
            |_port| {
                pid_lookups += 1;
                // The corpse's fd table is already gone: nothing to match.
                None
            },
            |_pid| unreachable!("no PID is resolvable during the corpse window"),
            |_addr, _pid| unreachable!("must not classify until retries exhaust"),
        );

        assert!(
            result.is_ok(),
            "an unresolvable owner must be retried past, not treated as a live \
             instance — this is the branch that self-heals the OOM-kill outage"
        );
        assert_eq!(
            probes, 3,
            "must probe until the corpse's socket clears, then stop"
        );
        assert_eq!(
            pid_lookups, 2,
            "each occupied probe must attempt an owner lookup"
        );
    }

    /// Wiring pin: `check_for_existing_process` must actually pass the probe
    /// budget constants through to `check_for_existing_process_with`, and the
    /// attempt count must be greater than one.
    ///
    /// Without this, a regression setting `EXISTING_PROCESS_PROBE_ATTEMPTS = 1`
    /// deletes the entire retry — restoring the exact 2026-07-17 failure mode
    /// — while every behavioural test above stays green, because they all pass
    /// their own attempt counts in as arguments and so cannot see the constant.
    /// Inlining a literal at the call site would be just as invisible.
    ///
    /// The scraped region is bounded to the function body via `braced_block`
    /// (not a bare `split_once`, which would match the later occurrence in
    /// this test's own assertion strings and pass vacuously — the #5102
    /// failure mode, see `.claude/rules/bug-prevention-patterns.md`), and over
    /// `production_region` so the test module is excluded outright.
    #[test]
    fn check_for_existing_process_wires_up_the_retry_budget() {
        // A `const` block, so a regression to `ATTEMPTS = 1` fails the build
        // outright rather than waiting for anyone to run this test. (It is also
        // what `clippy::assertions_on_constants` requires of an assertion whose
        // operands are all compile-time constants.)
        const {
            assert!(
                super::EXISTING_PROCESS_PROBE_ATTEMPTS > 1,
                "a single attempt is not a retry: with ATTEMPTS = 1 the loop \
                 probes once and exits 43, which is precisely the pre-#4565 \
                 behaviour that burned systemd's StartLimitBurst against a \
                 corpse's socket"
            );
        }

        let src = strip_line_comments(include_str!("freenet.rs"));
        let prod = production_region(&src);
        let body = squeeze(braced_block(
            prod,
            "fn check_for_existing_process(config: &Config) -> anyhow::Result<()> {",
        ));

        // Anti-vacuity: if brace matching over-ran the function, these markers
        // from `check_for_existing_process_with` immediately below would be
        // inside the region and the assertions would prove nothing.
        for escaped in ["AlreadyRunningError", "port_is_occupied()", "thread::sleep"] {
            assert!(
                !body.contains(&squeeze(escaped)),
                "the scoped function body escaped its braces (found `{escaped}`) \
                 — this pin would pass vacuously"
            );
        }

        for constant in [
            "EXISTING_PROCESS_PROBE_ATTEMPTS",
            "EXISTING_PROCESS_PROBE_INTERVAL",
        ] {
            assert!(
                body.contains(constant),
                "`check_for_existing_process` must pass `{constant}` to \
                 `check_for_existing_process_with`; a hard-coded literal there \
                 would make the constant (and its recorded justification) dead \
                 code that no test can see"
            );
        }
    }

    /// A loopback port that refuses connections and that the OS gives to nobody
    /// who binds port 0 until this is dropped.
    ///
    /// Binding port 0 and dropping the listener also gives a port that refuses,
    /// but the kernel may then hand that port to any test running in parallel,
    /// and a probe meant to be refused reaches that test's listener instead.
    struct ClosedPort {
        addr: std::net::SocketAddr,
        _holder: socket2::Socket,
        _peer: std::net::TcpListener,
    }

    /// Reserve `addr` (port 0 picks a free port) as a [`ClosedPort`].
    ///
    /// The holder is bound to `addr` and connected to a listener elsewhere, so
    /// the port is in use but nobody listens on it. Being bound is not enough
    /// on every OS: BSD-derived stacks may drop a SYN to a bound, unconnected
    /// socket, and the probe then times out instead of being refused.
    ///
    /// This does not stop a bind to this exact port with `SO_REUSEADDR` on macOS
    /// and the BSDs, which ignore connected sockets in that case. std's
    /// `TcpListener` sets that option on Unix, but tests only bind port 0.
    fn reserve_closed_port(addr: std::net::SocketAddr) -> std::io::Result<ClosedPort> {
        let peer = std::net::TcpListener::bind((addr.ip(), 0))?;
        let holder = socket2::Socket::new(
            socket2::Domain::for_address(addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )?;
        holder.bind(&addr.into())?;
        holder.connect(&peer.local_addr()?.into())?;
        let addr = holder
            .local_addr()?
            .as_socket()
            .expect("an IP socket has an IP address");
        Ok(ClosedPort {
            addr,
            _holder: holder,
            _peer: peer,
        })
    }

    /// Generous limit for probes that must be refused. Linux and macOS refuse at
    /// once, but Windows retries a refused loopback connect for about 2 s first.
    const REFUSED_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    /// A [`ClosedPort`] must refuse the probe and, unlike a port whose listener
    /// was dropped, must stay in use meanwhile.
    #[test]
    fn closed_port_refuses_probes_and_stays_in_use_while_held() {
        use super::{HttpProbeResult, probe_http_occupant_with_timeout};
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};

        for ip in [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ] {
            if ip.is_ipv6() && TcpListener::bind((ip, 0)).is_err() {
                eprintln!("skipping IPv6: no IPv6 loopback on this host");
                continue;
            }
            let closed = reserve_closed_port(SocketAddr::from((ip, 0))).unwrap();
            // Not std's `TcpListener`: see `reserve_closed_port` on `SO_REUSEADDR`.
            let taken = socket2::Socket::new(
                socket2::Domain::for_address(closed.addr),
                socket2::Type::STREAM,
                Some(socket2::Protocol::TCP),
            )
            .unwrap()
            .bind(&closed.addr.into())
            .expect_err("the reserved port must stay in use");
            assert_eq!(taken.kind(), std::io::ErrorKind::AddrInUse, "{ip}");
            assert_eq!(
                probe_http_occupant_with_timeout(closed.addr, REFUSED_PROBE_TIMEOUT),
                HttpProbeResult::ConnectionRefused,
                "{ip}"
            );
        }
    }

    /// Regression for #6842 (lane D audit F1): the startup preflight must
    /// ignore ANY listener on the dual-stack companion while the primary is
    /// free, whatever it classifies as (a silent socket -> Unknown, a foreign
    /// HTTP service -> Other, a Freenet node -> Freenet), in both families.
    /// #6842 probed the companion and exited 43 (Unknown/Freenet) or 47
    /// (Other), which no supervisor follows with `freenet update`; v0.2.178
    /// never probed it, started, and served on the primary.
    #[tokio::test]
    async fn check_for_existing_process_ignores_every_companion_only_occupant() {
        use std::io::Write;
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpListener};

        if TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_err() {
            eprintln!("skipping: no IPv6 loopback on this host");
            return;
        }
        const NOT_FOUND: &[u8] =
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found";
        const FREENET: &[u8] = b"HTTP/1.1 200 OK\r\nx-freenet-node: true\r\nContent-Type: application/json\r\nContent-Length: 21\r\nConnection: close\r\n\r\n{\"version\":\"0.2.178\"}";
        let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let v6 = IpAddr::V6(Ipv6Addr::LOCALHOST);

        for (holder_ip, primary_ip) in [(v4, v6), (v6, v4)] {
            for (label, response) in [
                ("silent listener", None),
                ("foreign HTTP service", Some(NOT_FOUND)),
                ("Freenet node", Some(FREENET)),
            ] {
                // Keep the primary port reserved: if another test took it, the
                // preflight would rightly report a conflict there.
                let (listener, _primary, port) = (0..16)
                    .find_map(|_| {
                        let l = TcpListener::bind((holder_ip, 0)).ok()?;
                        let p = l.local_addr().ok()?.port();
                        let primary = reserve_closed_port((primary_ip, p).into()).ok()?;
                        Some((l, primary, p))
                    })
                    .expect("should find a port free on the primary family");
                let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let srv = response.map(|response| {
                    listener.set_nonblocking(true).unwrap();
                    let listener = listener.try_clone().unwrap();
                    let stop = std::sync::Arc::clone(&stop);
                    std::thread::spawn(move || {
                        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                            match listener.accept() {
                                Ok((mut stream, _)) => {
                                    drop(stream.set_nonblocking(false));
                                    drop(stream.set_read_timeout(Some(
                                        std::time::Duration::from_millis(200),
                                    )));
                                    let mut buf = [0u8; 512];
                                    drop(std::io::Read::read(&mut stream, &mut buf));
                                    drop(stream.write_all(response));
                                }
                                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                    std::thread::sleep(std::time::Duration::from_millis(5));
                                }
                                Err(_) => break,
                            }
                        }
                    })
                });

                let tmp = tempfile::tempdir().unwrap();
                let mut args = freenet::config::ConfigArgs {
                    mode: Some(super::OperationMode::Local),
                    ..Default::default()
                };
                args.ws_api.address = Some(primary_ip);
                args.ws_api.ws_api_port = Some(port);
                let cfg_dir = tmp.path().join("cfg");
                let data_dir = tmp.path().join("data");
                let log_dir = tmp.path().join("logs");
                std::fs::create_dir_all(&cfg_dir).unwrap();
                std::fs::create_dir_all(&data_dir).unwrap();
                std::fs::create_dir_all(&log_dir).unwrap();
                args.config_paths.config_dir = Some(cfg_dir);
                args.config_paths.data_dir = Some(data_dir);
                args.config_paths.log_dir = Some(log_dir);
                let config = args.build().await.unwrap();

                let result = super::check_for_existing_process(&config);
                stop.store(true, std::sync::atomic::Ordering::Relaxed);
                if let Some(srv) = srv {
                    drop(srv.join());
                }
                assert!(
                    result.is_ok(),
                    "a {label} on companion {holder_ip} (primary {primary_ip} free) \
                     must not fail startup: {:?}",
                    result.err()
                );
                drop(listener);
            }
        }
    }

    /// Regression test: when a non-Freenet process holds the primary
    /// `127.0.0.1:<port>`, `check_for_existing_process` must detect the
    /// conflict and return a non-`AlreadyRunningError` error telling the user
    /// the port is occupied and suggesting `--ws-api-port`. (Only the primary
    /// is probed; see `ws_api_probe_addrs`.)
    #[tokio::test]
    async fn check_for_existing_process_detects_non_freenet_on_primary_ipv4() {
        use std::io::Write;
        use std::net::{IpAddr, Ipv4Addr, TcpListener};

        let tmp = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();

        listener.set_nonblocking(true).unwrap();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_srv = std::sync::Arc::clone(&stop);
        let srv = std::thread::spawn(move || {
            while !stop_srv.load(std::sync::atomic::Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        drop(stream.set_nonblocking(false));
                        drop(stream.set_read_timeout(Some(std::time::Duration::from_millis(200))));
                        let mut buf = [0u8; 512];
                        drop(std::io::Read::read(&mut stream, &mut buf));
                        drop(stream.write_all(
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found",
                        ));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let mut args = freenet::config::ConfigArgs {
            mode: Some(super::OperationMode::Local),
            ..Default::default()
        };
        args.ws_api.address = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        args.ws_api.ws_api_port = Some(port);
        let cfg_dir = tmp.path().join("cfg");
        let data_dir = tmp.path().join("data");
        let log_dir = tmp.path().join("logs");
        std::fs::create_dir_all(&cfg_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&log_dir).unwrap();
        args.config_paths.config_dir = Some(cfg_dir);
        args.config_paths.data_dir = Some(data_dir);
        args.config_paths.log_dir = Some(log_dir);
        let config = args.build().await.unwrap();

        let err = super::check_for_existing_process(&config)
            .expect_err("non-Freenet listener on the primary 127.0.0.1 must be detected");
        assert!(
            err.downcast_ref::<super::AlreadyRunningError>().is_none(),
            "non-Freenet listener must NOT be misclassified as AlreadyRunningError (exit 43): {err:#}"
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("occupied by another process"),
            "error must describe port occupation: {msg}"
        );
        assert!(
            !msg.contains("already in use"),
            "PortInUseError must omit 'already in use' so pre-PR macOS wrappers never pkill: {msg}"
        );
        assert!(
            msg.contains("--ws-api-port"),
            "error must tell the user how to choose another port with --ws-api-port: {msg}"
        );
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        drop(srv.join());
    }

    /// Regression test: a silent in-process listener (0 bytes before deadline,
    /// no external non-Freenet PID) has no positive non-Freenet signal, so it
    /// must conservatively fall back to `AlreadyRunningError` (exit 43) rather
    /// than misclassifying a wedged Freenet node as an unrelated process.
    #[tokio::test]
    async fn check_for_existing_process_falls_back_to_already_running_on_inconclusive_silent_listener()
     {
        use std::net::{IpAddr, Ipv4Addr, TcpListener};

        let tmp = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        // Keep the listener open without reading/writing anything.

        let mut args = freenet::config::ConfigArgs {
            mode: Some(super::OperationMode::Local),
            ..Default::default()
        };
        args.ws_api.address = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        args.ws_api.ws_api_port = Some(port);
        let cfg_dir = tmp.path().join("cfg");
        let data_dir = tmp.path().join("data");
        let log_dir = tmp.path().join("logs");
        std::fs::create_dir_all(&cfg_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&log_dir).unwrap();
        args.config_paths.config_dir = Some(cfg_dir);
        args.config_paths.data_dir = Some(data_dir);
        args.config_paths.log_dir = Some(log_dir);
        let config = args.build().await.unwrap();

        let err = super::check_for_existing_process(&config)
            .expect_err("silent TCP listener on the primary 127.0.0.1 must still fail startup");
        assert!(
            err.downcast_ref::<super::AlreadyRunningError>().is_some(),
            "inconclusive silent listener with no positive non-Freenet evidence must fall back to AlreadyRunningError, got: {err:#}"
        );
        drop(listener);
    }

    /// Regression test: a mock Freenet `/v1/version` server on the primary
    /// `127.0.0.1:<port>` must still be classified as `AlreadyRunningError` (exit 43).
    #[tokio::test]
    async fn check_for_existing_process_classifies_freenet_version_endpoint_as_already_running() {
        use std::io::Write;
        use std::net::{IpAddr, Ipv4Addr, TcpListener};

        let tmp = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_srv = std::sync::Arc::clone(&stop);
        let srv = std::thread::spawn(move || {
            while !stop_srv.load(std::sync::atomic::Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        drop(stream.set_nonblocking(false));
                        drop(stream.set_read_timeout(Some(std::time::Duration::from_millis(200))));
                        let mut buf = [0u8; 512];
                        let n = std::io::Read::read(&mut stream, &mut buf).unwrap_or(0);
                        if n > 0 {
                            let body = r#"{"version":"0.2.178"}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            drop(stream.write_all(resp.as_bytes()));
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let mut args = freenet::config::ConfigArgs {
            mode: Some(super::OperationMode::Local),
            ..Default::default()
        };
        args.ws_api.address = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        args.ws_api.ws_api_port = Some(port);
        let cfg_dir = tmp.path().join("cfg");
        let data_dir = tmp.path().join("data");
        let log_dir = tmp.path().join("logs");
        std::fs::create_dir_all(&cfg_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&log_dir).unwrap();
        args.config_paths.config_dir = Some(cfg_dir);
        args.config_paths.data_dir = Some(data_dir);
        args.config_paths.log_dir = Some(log_dir);
        let config = args.build().await.unwrap();

        let err = super::check_for_existing_process(&config)
            .expect_err("mock Freenet listener on the primary 127.0.0.1 must be detected");
        assert!(
            err.downcast_ref::<super::AlreadyRunningError>().is_some(),
            "Freenet /v1/version listener must return AlreadyRunningError (exit 43), got: {err:#}"
        );

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        drop(srv.join());
    }

    #[test]
    fn ws_api_probe_addrs_probes_only_the_primary_and_maps_wildcards() {
        // Regression for #6842: the startup preflight must not probe the
        // dual-stack companion. Anything answering there (an IPv4-only
        // `ssh -L 7509:...`, docker-proxy) made startup exit 47 or 43, which
        // no supervisor follows with `freenet update`, while the node could
        // have served on the free primary exactly as v0.2.178 did.
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

        assert_eq!(
            super::ws_api_probe_addrs(IpAddr::V6(Ipv6Addr::LOCALHOST), 7509),
            vec![SocketAddr::from((Ipv6Addr::LOCALHOST, 7509))]
        );
        assert_eq!(
            super::ws_api_probe_addrs_on(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509, false),
            vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 7509))]
        );
        assert_eq!(
            super::ws_api_probe_addrs_on(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 7509, false),
            vec![SocketAddr::from((Ipv6Addr::LOCALHOST, 7509))]
        );
        assert_eq!(
            super::ws_api_probe_addrs(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)), 7509),
            vec![SocketAddr::from((Ipv4Addr::new(192, 168, 1, 50), 7509))]
        );

        // Windows: a wildcard primary is not probed at all. v0.2.178 probed the
        // literal wildcard, which never connects on Windows, so the node went on
        // to bind and exited 1 (update-reachable) on a conflict; probing
        // loopback made it exit 43/47 instead (#6842 regression).
        assert!(
            super::ws_api_probe_addrs_on(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509, true).is_empty()
        );
        assert!(
            super::ws_api_probe_addrs_on(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 7509, true).is_empty()
        );
        assert_eq!(
            super::ws_api_probe_addrs_on(IpAddr::V6(Ipv6Addr::LOCALHOST), 7509, true),
            vec![SocketAddr::from((Ipv6Addr::LOCALHOST, 7509))]
        );
        assert_eq!(
            super::ws_api_probe_addrs_on(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509, true),
            vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 7509))]
        );
    }

    #[test]
    fn classify_occupant_from_signals_requires_positive_evidence_for_other() {
        use super::{HttpProbeResult, PortOccupant, classify_occupant_from_signals};

        let self_pid = 1000;
        // Verified Freenet header -> Freenet even without PID or under renamed binary
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::FreenetVerified,
                Some(2000),
                self_pid,
                Some("freenet-custom".to_string()),
                true,
            ),
            PortOccupant::Freenet
        );
        // Legacy `/v1/version` (no x-freenet-node header) + no PID -> conservative Freenet fallback
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::FreenetLegacy,
                None,
                self_pid,
                None,
                true,
            ),
            PortOccupant::Freenet
        );
        // Legacy `/v1/version` + Linux `freenet` comm -> Freenet
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::FreenetLegacy,
                Some(2000),
                self_pid,
                Some("freenet".to_string()),
                true,
            ),
            PortOccupant::Freenet
        );
        // Legacy `/v1/version` + Linux non-freenet comm (unrelated app serving {"version":"1.0"}) -> Other
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::FreenetLegacy,
                Some(2000),
                self_pid,
                Some("python3".to_string()),
                true,
            ),
            PortOccupant::Other {
                process_name: Some("python3".to_string())
            }
        );
        assert_eq!(
            classify_occupant_from_signals(HttpProbeResult::NonFreenet, None, self_pid, None, true),
            PortOccupant::Other { process_name: None }
        );
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::NonFreenet,
                Some(2000),
                self_pid,
                Some("nginx".to_string()),
                true,
            ),
            PortOccupant::Other {
                process_name: Some("nginx".to_string())
            }
        );
        // Inconclusive HTTP + different PID named "freenet" -> wedged Freenet node
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::Inconclusive,
                Some(2000),
                self_pid,
                Some("freenet".to_string()),
                true,
            ),
            PortOccupant::Freenet
        );
        // Inconclusive HTTP + different PID with non-Freenet comm (e.g. silent nc/python3) -> Other
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::Inconclusive,
                Some(2000),
                self_pid,
                Some("python3".to_string()),
                true,
            ),
            PortOccupant::Other {
                process_name: Some("python3".to_string())
            }
        );
        // Inconclusive HTTP + no PID (macOS/Windows/different UID) -> Unknown (safe exit 43 fallback)
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::Inconclusive,
                None,
                self_pid,
                None,
                true,
            ),
            PortOccupant::Unknown
        );
        // Inconclusive HTTP + PID with unreadable comm -> Unknown
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::Inconclusive,
                Some(2000),
                self_pid,
                None,
                true,
            ),
            PortOccupant::Unknown
        );
        // Inconclusive HTTP + self PID -> Unknown
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::Inconclusive,
                Some(self_pid),
                self_pid,
                Some("freenet-test".to_string()),
                true,
            ),
            PortOccupant::Unknown
        );
        // Wildcard fallback (probe_reaches_conflict = false): loopback ConnectionRefused
        // must NOT discard a resolved non-freenet PID or misclassify as Gone.
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::ConnectionRefused,
                Some(2000),
                self_pid,
                Some("nginx".to_string()),
                false,
            ),
            PortOccupant::Other {
                process_name: Some("nginx".to_string())
            }
        );
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::ConnectionRefused,
                None,
                self_pid,
                None,
                false,
            ),
            PortOccupant::Unknown
        );
        // Exact probe address (probe_reaches_conflict = true): ConnectionRefused -> Gone
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::ConnectionRefused,
                Some(2000),
                self_pid,
                Some("nginx".to_string()),
                true,
            ),
            PortOccupant::Gone
        );
    }

    #[test]
    fn classify_occupant_from_signals_freenet_comm_beats_non_freenet_http() {
        use super::{HttpProbeResult, PortOccupant, classify_occupant_from_signals};

        let self_pid = 1000;
        assert_eq!(
            classify_occupant_from_signals(
                HttpProbeResult::NonFreenet,
                Some(2000),
                self_pid,
                Some("freenet".to_string()),
                true,
            ),
            PortOccupant::Freenet,
            "live freenet process must classify as Freenet even on non-version HTTP reply"
        );
    }

    #[test]
    fn classify_http_probe_response_handles_partial_and_5xx_conservatively() {
        use super::{HttpProbeResult, classify_http_probe_response};

        // Verified Freenet response (with x-freenet-node: true) -> FreenetVerified even before EOF
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nx-freenet-node: true\r\nContent-Length: 21\r\n\r\n{\"version\":\"0.2.178\"}",
                false,
                false,
            ),
            HttpProbeResult::FreenetVerified
        );
        // Legacy close-delimited Freenet response -> Inconclusive mid-stream, FreenetLegacy at EOF
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"version\":\"0.2.178\"}",
                false,
                false,
            ),
            HttpProbeResult::Inconclusive
        );
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"version\":\"0.2.178\"}",
                true,
                false,
            ),
            HttpProbeResult::FreenetLegacy
        );
        // Close-delimited JSON prefix followed by trailing non-JSON at EOF -> NonFreenet
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\n\r\n{\"version\":\"0.2.178\"}trailing",
                true,
                false,
            ),
            HttpProbeResult::NonFreenet
        );
        // Complete framed non-Freenet 200 -> NonFreenet immediately even before EOF (keep-alive)
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\n<html>hi</html>",
                false,
                false,
            ),
            HttpProbeResult::NonFreenet
        );
        // Large (>8 KiB) non-Freenet 200 response that hit read cap -> NonFreenet (not Inconclusive)
        let mut big = b"HTTP/1.1 200 OK\r\nContent-Length: 20000\r\n\r\n".to_vec();
        big.resize(super::HTTP_PROBE_MAX_BYTES, b'a');
        assert_eq!(
            classify_http_probe_response(&big, false, true),
            HttpProbeResult::NonFreenet
        );
        // Invalid Content-Length -> NonFreenet (not silently treated as close-delimited)
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nContent-Length: nope\r\n\r\n{\"version\":\"0.2.178\"}",
                true,
                false,
            ),
            HttpProbeResult::NonFreenet
        );
        // Incomplete HTTP headers (no \r\n\r\n) -> Inconclusive
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json",
                false,
                false,
            ),
            HttpProbeResult::Inconclusive
        );
        // 200 OK body truncated before EOF -> Inconclusive
        assert_eq!(
            classify_http_probe_response(b"HTTP/1.1 200 OK\r\n\r\n{\"ver", false, false),
            HttpProbeResult::Inconclusive
        );
        // 503 / 429 / 408 -> Inconclusive (overloaded/transient server)
        for resp in [
            &b"HTTP/1.1 503 Service Unavailable\r\n\r\nbusy"[..],
            &b"HTTP/1.1 429 Too Many Requests\r\n\r\nslow down"[..],
            &b"HTTP/1.1 408 Request Timeout\r\n\r\ntimeout"[..],
        ] {
            assert_eq!(
                classify_http_probe_response(resp, true, false),
                HttpProbeResult::Inconclusive
            );
        }
        // Complete 404 from another HTTP service -> NonFreenet
        assert_eq!(
            classify_http_probe_response(b"HTTP/1.1 404 Not Found\r\n\r\nnot found", false, false),
            HttpProbeResult::NonFreenet
        );
        // Non-HTTP banner -> NonFreenet
        assert_eq!(
            classify_http_probe_response(b"SSH-2.0-OpenSSH_9.6\r\n", false, false),
            HttpProbeResult::NonFreenet
        );
        // Partial "HT" before EOF -> Inconclusive
        assert_eq!(
            classify_http_probe_response(b"HT", false, false),
            HttpProbeResult::Inconclusive
        );
    }

    /// #6842 regression: a bind-time conflict exits 1 whatever the occupant
    /// (a Freenet node, a foreign service, nothing identifiable, or a Windows
    /// `WSAEACCES` excluded port range), as on v0.2.178. 1 is what supervisors
    /// follow with `freenet update`; #6842's 43/47 here are not.
    #[test]
    fn classify_bind_conflict_exit_always_exits_1_update_reachable() {
        use super::{PortOccupant, classify_bind_conflict_exit};
        use std::net::{Ipv4Addr, SocketAddr};

        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 7509));
        // Wrap with outer context just as run_network() does so we verify the
        // full cause chain is printed instead of only the outer context line.
        let err = anyhow::anyhow!(
            "Port 7509 (127.0.0.1:7509) is already in use. Stop that process or specify --ws-api-port."
        )
        .context("failed to start HTTP/WebSocket client API");
        let perm_err = anyhow::anyhow!(
            "Port 7509 (127.0.0.1:7509) cannot be bound (permission denied). Check excludedportrange or --ws-api-port."
        )
        .context("failed to start HTTP/WebSocket client API");

        let (code, msg) = classify_bind_conflict_exit(PortOccupant::Freenet, addr, Some(42), &err);
        assert_eq!(code, 1, "bind-time Freenet occupant: {msg}");
        assert!(
            msg.contains("Another freenet instance is listening") && msg.contains("--ws-api-port")
        );
        assert!(
            msg.contains("already in use"),
            "must keep v0.2.178's 'already in use' (wrappers' port-conflict signal): {msg}"
        );

        let (code, msg) = classify_bind_conflict_exit(
            PortOccupant::Other {
                process_name: Some("nginx".to_string()),
            },
            addr,
            Some(99),
            &err,
        );
        assert_eq!(code, 1, "bind-time foreign occupant: {msg}");
        assert!(msg.contains("nginx") && msg.contains("--ws-api-port"));
        assert!(
            msg.contains("already in use"),
            "must keep v0.2.178's 'already in use' (wrappers' port-conflict signal): {msg}"
        );

        let (code, msg) = classify_bind_conflict_exit(PortOccupant::Unknown, addr, None, &err);
        assert_eq!(code, 1);
        assert!(
            msg.contains("already in use") && msg.contains("--ws-api-port"),
            "unknown branch must print full cause chain (not just outer context): {msg}"
        );

        // Windows WSAEACCES / excluded port range: no listener to identify.
        // Its stderr must not say "already in use" (nor did v0.2.178's), or the
        // Windows wrapper would kill-and-retry instead of running an update.
        for occupant in [
            PortOccupant::Unknown,
            PortOccupant::Gone,
            PortOccupant::Freenet,
            PortOccupant::Other { process_name: None },
        ] {
            let (code, msg) = classify_bind_conflict_exit(occupant, addr, None, &perm_err);
            assert_eq!(code, 1, "PermissionDenied bind failure: {msg}");
            assert!(msg.contains("excludedportrange") && msg.contains("--ws-api-port"));
            assert!(!msg.contains("already in use"), "{msg}");
        }
    }

    #[test]
    fn check_for_existing_process_with_proceeds_when_listener_vanishes_during_probe() {
        use super::{PortOccupant, check_for_existing_process_with};
        use std::net::{Ipv4Addr, SocketAddr};
        use std::time::Duration;

        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 7509));
        // Live-PID fast-fail arm: listener vanishes during HTTP probe -> retries
        // and succeeds once port is free on attempt 2.
        let mut attempts = 0u32;
        check_for_existing_process_with(
            7509,
            3,
            Duration::ZERO,
            || {
                attempts += 1;
                (attempts == 1).then_some(addr)
            },
            |_addr| Some(4242),
            |_pid| true,
            |_addr, _pid| PortOccupant::Gone,
        )
        .expect("vanished listener during live-PID probe must retry and succeed");
        assert_eq!(attempts, 2);

        // Final-attempt None-PID arm: listener vanishes during final HTTP probe ->
        // proceeds to real bind instead of exiting 43 on a now-free port.
        check_for_existing_process_with(
            7509,
            2,
            Duration::ZERO,
            || Some(addr),
            |_addr| None,
            |_pid| true,
            |_addr, _pid| PortOccupant::Gone,
        )
        .expect("vanished listener during final probe must proceed to bind");
    }

    #[test]
    fn probe_http_occupant_handles_split_body_premature_eof_and_refused() {
        use super::{
            HttpProbeResult, classify_http_probe_response, probe_http_occupant_with_timeout,
        };
        use std::io::{Read, Write};
        use std::net::{Ipv4Addr, TcpListener};
        use std::time::Duration;

        // 1. Premature EOF on Content-Length 200 (not timeout) -> Inconclusive
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\n{\"ver",
                true,
                false,
            ),
            HttpProbeResult::Inconclusive
        );
        // 2. Premature EOF on chunked 200 without 0-chunk -> Inconclusive
        assert_eq!(
            classify_http_probe_response(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n15\r\n{\"version\":\"0.2.178\"}\r\n",
                true,
                false,
            ),
            HttpProbeResult::Inconclusive
        );

        // 3. Split body across two TCP writes -> FreenetLegacy (no identity header)
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut req = [0u8; 512];
            let n = s.read(&mut req).unwrap();
            assert!(n > 0);
            let body = r#"{"version":"0.2.178"}"#;
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            s.write_all(header.as_bytes()).unwrap();
            s.write_all(&body.as_bytes()[..10]).unwrap();
            s.flush().unwrap();
            std::thread::sleep(Duration::from_millis(25));
            s.write_all(&body.as_bytes()[10..]).unwrap();
            s.flush().unwrap();
        });
        assert_eq!(
            probe_http_occupant_with_timeout(addr, Duration::from_secs(2)),
            HttpProbeResult::FreenetLegacy
        );
        srv.join().unwrap();

        // 3b. Keep-alive non-Freenet 200 with Content-Length classifies immediately
        // without waiting for EOF or the overall deadline.
        let ka_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let ka_addr = ka_listener.local_addr().unwrap();
        let ka_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ka_done_srv = std::sync::Arc::clone(&ka_done);
        let ka_srv = std::thread::spawn(move || {
            let (mut s, _) = ka_listener.accept().unwrap();
            let mut req = [0u8; 512];
            drop(s.read(&mut req));
            let body = "<html>hello</html>";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            drop(s.write_all(resp.as_bytes()));
            drop(s.flush());
            while !ka_done_srv.load(std::sync::atomic::Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let ka_start = std::time::Instant::now();
        let ka_res = probe_http_occupant_with_timeout(ka_addr, Duration::from_secs(2));
        let ka_elapsed = ka_start.elapsed();
        ka_done.store(true, std::sync::atomic::Ordering::Relaxed);
        ka_srv.join().unwrap();
        assert_eq!(ka_res, HttpProbeResult::NonFreenet);
        assert!(
            ka_elapsed < Duration::from_secs(1),
            "keep-alive framed non-Freenet 200 must classify immediately, took {ka_elapsed:?}"
        );

        // 4. Closed port -> ConnectionRefused (so preflight knows occupant vanished)
        let closed = reserve_closed_port((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        assert_eq!(
            probe_http_occupant_with_timeout(closed.addr, REFUSED_PROBE_TIMEOUT),
            HttpProbeResult::ConnectionRefused
        );
    }

    #[test]
    fn probe_http_occupant_enforces_overall_deadline_against_trickle_listener() {
        use std::io::Write;
        use std::net::{Ipv4Addr, TcpListener};
        use std::time::{Duration, Instant};

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_srv = std::sync::Arc::clone(&stop);
        let srv = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                drop(stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n"));
                while !stop_srv.load(std::sync::atomic::Ordering::Relaxed) {
                    if stream.write_all(b"X").is_err() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        });

        let start = Instant::now();
        let result = super::probe_http_occupant_with_timeout(addr, Duration::from_millis(150));
        let elapsed = start.elapsed();

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        drop(srv.join());

        assert_eq!(
            result,
            super::HttpProbeResult::Inconclusive,
            "incomplete trickling 200 response must stay Inconclusive at deadline"
        );
        assert!(
            elapsed < Duration::from_millis(1000),
            "overall deadline must bound trickle reads, took {elapsed:?}"
        );
    }

    /// Regression test: `probe_http_occupant` must send an RFC-valid HTTP/1.1
    /// request that the real hyper/axum client API server accepts with 200 OK
    /// on both IPv4 and IPv6 loopback (not 400 Bad Request from obs-fold or
    /// host-header rejection).
    #[tokio::test]
    async fn probe_http_occupant_recognizes_real_freenet_client_api_server() {
        use freenet::config::WebsocketApiConfig;
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpListener};

        // One server per family, each on a listener bound here, so no port is
        // released and bound again for a parallel test to take in between. Both
        // keep the `[::1]` config, as on a dual-stack node, whose IPv4 socket
        // shares the router (and Host allowlist) built for `[::1]`.
        let mut servers = Vec::new();
        let mut addrs = Vec::new();
        for ip in [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ] {
            let listener = TcpListener::bind((ip, 0)).unwrap();
            let addr = listener.local_addr().unwrap();
            let cfg = WebsocketApiConfig {
                address: IpAddr::V6(Ipv6Addr::LOCALHOST),
                port: addr.port(),
                ..Default::default()
            };
            servers.push(
                freenet::server::serve_client_api_with_listener(cfg, listener)
                    .await
                    .expect("real client API server should start on its listener"),
            );
            addrs.push(addr);
        }

        for addr in addrs.iter().copied() {
            let result = tokio::task::spawn_blocking(move || super::probe_http_occupant(addr))
                .await
                .unwrap();
            assert_eq!(
                result,
                super::HttpProbeResult::FreenetVerified,
                "probe_http_occupant must recognize real Freenet client API with verified header on {addr}"
            );
        }

        // `freenet open` parses the real server's instance id on both sockets.
        // The id belongs to the process, so both servers report the same one.
        use super::commands::open_link::{FreenetVersionMatch, probe_version_on};
        let (v4_addr, v6_addr) = (addrs[0], addrs[1]);
        let [v4, v6] = tokio::task::spawn_blocking(move || {
            [probe_version_on(v4_addr), probe_version_on(v6_addr)]
        })
        .await
        .unwrap();
        assert!(
            matches!(v4, FreenetVersionMatch::Verified { instance: Some(_) }),
            "{v4:?}"
        );
        assert_eq!(v4, v6);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn parse_proc_hex_ip_round_trips_ipv4_and_ipv6_and_wildcard_finds_specific_addr() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};

        let v4 = Ipv4Addr::new(127, 0, 0, 2);
        let v4_hex = super::proc_hex_ipv4(v4);
        assert_eq!(super::parse_proc_hex_ip(&v4_hex), Some(IpAddr::V4(v4)));

        let v6 = Ipv6Addr::LOCALHOST;
        let v6_hex = super::proc_hex_ipv6(v6);
        assert_eq!(super::parse_proc_hex_ip(&v6_hex), Some(IpAddr::V6(v6)));

        let mapped_hex = super::proc_hex_ipv6(v4.to_ipv6_mapped());
        assert_eq!(super::parse_proc_hex_ip(&mapped_hex), Some(IpAddr::V4(v4)));

        // Bind a real socket on 127.0.0.2:0 and query with wildcard 0.0.0.0:port:
        // find_listener_on_addr must recover both our PID and the concrete 127.0.0.2 addr.
        let holder = TcpListener::bind((v4, 0)).unwrap();
        let port = holder.local_addr().unwrap().port();
        let (pid, actual_addr) =
            super::find_listener_on_addr(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)));
        assert_eq!(pid, Some(std::process::id()));
        assert_eq!(actual_addr, Some(SocketAddr::from((v4, port))));
        drop(holder);
    }

    /// Guard for tests that temporarily change `umask(2)`. Serializes all
    /// `ScopedUmask` callers in this test binary via a process-wide mutex and
    /// restores the previous mask on drop (including on panic).
    ///
    /// Note: `umask(2)` is process-global on Linux (and POSIX), so this only
    /// serializes tests that opt in via `ScopedUmask`, and nested calls on the
    /// same thread would deadlock.
    #[cfg(unix)]
    pub(crate) struct ScopedUmask {
        prior: libc::mode_t,
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    #[cfg(unix)]
    impl ScopedUmask {
        pub(crate) fn new(mask: libc::mode_t) -> Self {
            static UMASK_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
            let lock = UMASK_TEST_LOCK
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // SAFETY: `umask(2)` is a thread-safe POSIX syscall and `UMASK_TEST_LOCK`
            // serializes all umask-mutating tests in this binary.
            let prior = unsafe { libc::umask(mask) };
            Self { prior, _lock: lock }
        }
    }

    #[cfg(unix)]
    impl Drop for ScopedUmask {
        fn drop(&mut self) {
            // SAFETY: `umask(2)` is a thread-safe POSIX syscall.
            unsafe {
                libc::umask(self.prior);
            }
        }
    }

    /// Regression test for issue #4196: a plain `File::create` from
    /// inside a `tokio::spawn`'d task on a tokio worker thread must
    /// land at mode `0o600` after `set_secure_umask` runs, even though
    /// the call site does NOT go through the `create_owner_only`
    /// helper. This is the defense-in-depth guarantee the umask
    /// provides for any future secret-writing call that forgets the
    /// explicit `OpenOptions::mode(0o600)`.
    #[cfg(unix)]
    #[test]
    fn umask_persists_into_tokio_worker_thread() {
        use std::os::unix::fs::PermissionsExt;

        // Force a permissive baseline umask so we are actually testing
        // that `set_secure_umask` tightens it (not that the test
        // harness already happened to start at 0o077). `ScopedUmask`
        // serializes umask-mutating tests and restores the prior mask on drop.
        let _umask_guard = ScopedUmask::new(0o022);

        // Sanity-check the baseline by creating a file BEFORE
        // tightening: under `umask(0o022)` it should land at `0o644`.
        let temp = tempfile::tempdir().expect("tempdir");
        let baseline_path = temp.path().join("baseline-default-umask");
        std::fs::File::create(&baseline_path).expect("create baseline");
        let baseline_mode = std::fs::metadata(&baseline_path)
            .expect("stat baseline")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            baseline_mode, 0o644,
            "baseline file under umask(0o022) should be 0o644, got {baseline_mode:o}; \
             test setup is invalid"
        );

        // Function under test: tighten the umask, then build a fresh
        // multi-thread runtime so that the worker threads inherit the
        // new umask at pthread-create time (macOS-correct).
        super::set_secure_umask();

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build runtime");

        let worker_file_path = temp.path().join("created-from-tokio-worker");
        let worker_dir_path = temp.path().join("created-from-tokio-worker-dir");
        let worker_file_for_task = worker_file_path.clone();
        let worker_dir_for_task = worker_dir_path.clone();
        rt.block_on(async move {
            tokio::spawn(async move {
                // Deliberately use plain `File::create` / `create_dir`
                // — NOT `create_owner_only` / `ensure_owner_only_dir`
                // — to exercise the umask path on both file and
                // directory creates. `0o600` for files and `0o700`
                // for dirs is the contract the docs commit to in
                // `docs/secrets-at-rest.md`.
                std::fs::File::create(&worker_file_for_task).expect("create file from worker");
                std::fs::create_dir(&worker_dir_for_task).expect("create dir from worker");
            })
            .await
            .expect("worker task");
        });

        let worker_file_mode = std::fs::metadata(&worker_file_path)
            .expect("stat worker file")
            .permissions()
            .mode()
            & 0o777;
        let worker_dir_mode = std::fs::metadata(&worker_dir_path)
            .expect("stat worker dir")
            .permissions()
            .mode()
            & 0o777;

        // Restore the prior umask BEFORE asserting (via ScopedUmask::drop) so
        // a failure does not leak a tightened mask into subsequent tests. We
        // deliberately do NOT restore on the tokio worker threads: macOS umask
        // is per-thread, but the runtime is dropped at the end of this block,
        // so the worker threads exit before any other test can observe their
        // state.
        drop(_umask_guard);

        assert_eq!(
            worker_file_mode, 0o600,
            "file created from tokio worker after set_secure_umask() should be 0o600, \
             got {worker_file_mode:o}"
        );
        assert_eq!(
            worker_dir_mode, 0o700,
            "directory created from tokio worker after set_secure_umask() should be 0o700, \
             got {worker_dir_mode:o}"
        );
    }

    /// Strip Rust `//` line comments from source text so a source-scrape pin
    /// matches only on actual code, not on a comment that happens to mention the
    /// searched token (addresses the "passes with commented-out code" brittleness
    /// the Codex review flagged). Crude but sufficient: we only feed it our own
    /// source and never have `//` inside a string literal on the matched lines.
    /// The body of the column-0 free function whose definition starts with
    /// `signature`, ending at its closing brace (the first `\n}\n`). Refuses,
    /// rather than widening silently, a signature matched inside the test
    /// module (where a pin's own literal would satisfy it), an indented one
    /// (a method, whose `\n}\n` is the enclosing impl's), and a region that
    /// escaped into the test module. The pattern of `commands::auto_update`'s
    /// tests, as AGENTS.md asks of every source-scrape pin.
    fn fn_body<'a>(src: &'a str, signature: &str) -> &'a str {
        let at = src
            .find(signature)
            .unwrap_or_else(|| panic!("definition not found: {signature}"));
        let tests_at = src
            .find("\n#[cfg(test)]\nmod ")
            .map(|i| i + 1)
            .expect("test module not located; this guard cannot verify anything");
        assert!(
            at < tests_at,
            "`{signature}` matched inside the test module"
        );
        assert!(
            at == 0 || src.as_bytes()[at - 1] == b'\n',
            "fn_body only supports column-0 free functions; `{signature}` is indented"
        );
        let (body, _) = src[at + signature.len()..]
            .split_once("\n}\n")
            .unwrap_or_else(|| panic!("could not locate end of: {signature}"));
        assert!(
            !body.contains("\n#[cfg(test)]\nmod "),
            "region for `{signature}` escaped into the test module"
        );
        body
    }

    fn strip_line_comments(src: &str) -> String {
        src.lines()
            .map(|line| line.split_once("//").map(|(code, _)| code).unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The handshake-failure update check (#5940 prerequisite) stays plugged
    /// in: the update task consults the rule behind the cooling gate, skips a
    /// node whose claim would spend its locked-out retry, claims, and only then
    /// records the start; and the maintenance loop publishes the pacer's real
    /// round count (a constant fails).
    #[test]
    fn the_handshake_failure_check_is_wired_in_order() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let body = fn_body(&src, "async fn run_network_node_with_signals(");
        let flat: String = body.split_whitespace().collect();
        assert!(
            flat.contains(
                "handshake_trigger.seed_from_boot_check(Instant::now(),startup_check_ran);"
            ),
            "a boot check that ran must seed the trigger's interval"
        );
        let gate = flat
            .find("if!cooling()&&handshake_trigger.due(")
            .expect("the update task must consult the trigger behind the cooling gate");
        let after = &flat[gate..];
        let spend = after
            .find("!update_attempt_would_spend_retry()")
            .expect("the trigger must skip a node whose claim would spend its retry");
        let claim = after
            .find("claim_update_attempt()")
            .expect("the trigger claims");
        let record = after
            .find("handshake_trigger.record_started(")
            .expect("the trigger records a started check");
        assert!(spend < claim && claim < record, "spend gate, claim, record");
        assert!(after.contains("get_bootstrap_rounds_without_connection()"));

        let ring = strip_line_comments(include_str!("../ring.rs"));
        let ring_flat: String = ring.split_whitespace().collect();
        assert!(
            ring_flat.contains(
                "set_bootstrap_rounds_without_connection(op_manager.bootstrap_pacer.lock().rounds_without_connection(),)"
            ),
            "connection_maintenance must publish BootstrapPacer::rounds_without_connection"
        );
    }

    /// The update check before a fatal exit takes the same gates as the
    /// handshake-failure trigger, in the same order, and detects through the
    /// function both share. The gates are written out in each place because the
    /// trigger's are interleaved with its own state and pinned in order above,
    /// so this pins the second copy: dropping any gate, or the claim, fails.
    #[test]
    fn the_fatal_exit_update_check_has_every_gate_in_order() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let body: String = fn_body(&src, "async fn check_for_update_before_fatal_exit_steps(")
            .split_whitespace()
            .collect();
        let mut at = 0;
        for step in [
            "FATAL_EXIT_UPDATE_DISABLED.load(",
            "update_cooldown_pending(build_info::VERSION)",
            "update_attempt_would_spend_retry()",
            "claim_update_attempt()",
            "detect_unblocked_release(attempt)",
            "stage_latest_release(build_info::VERSION,Some(&new_version))",
        ] {
            let found = body[at..]
                .find(step)
                .unwrap_or_else(|| panic!("`{step}` missing or out of order in {body}"));
            at += found + step.len();
        }
        assert!(
            !body.contains("update_tx"),
            "the fatal-exit check exits the process itself and sends no update"
        );
        let detect: String = fn_body(&src, "async fn detect_unblocked_release(")
            .split_whitespace()
            .collect();
        for needle in [
            "startup_update_check(attempt,build_info::VERSION)",
            "is_version_pinned_bad(&new_version)",
            "is_version_install_gated(&new_version)",
        ] {
            assert!(
                detect.contains(needle),
                "detect_unblocked_release lacks {needle}"
            );
        }
        let task: String = fn_body(&src, "async fn run_network_node_with_signals(")
            .split_whitespace()
            .collect();
        assert!(
            task.contains("matchdetect_unblocked_release(attempt).await{"),
            "the handshake trigger must detect through the shared function"
        );
        // A stop ends the check, and the registration is in `run_network`.
        let wrapper: String = fn_body(&src, "async fn check_for_update_before_fatal_exit(")
            .split_whitespace()
            .collect();
        assert!(wrapper.contains("()=stop=>"), "{wrapper}");
        let run: String = fn_body(&src, "async fn run_network(")
            .split_whitespace()
            .collect();
        let register = run
            .find("freenet::register_fatal_exit_update_check(fatal_exit_update_check)")
            .expect("registration");
        assert!(register < run.find(".build(clients)").expect("build"));
    }

    /// #5975: `run_network` records the updater's state BEFORE the node is
    /// built, because the node sends it as the `auto_update_state` event while
    /// it is built. Deleting the call, or moving it after `.build(`, silently
    /// ends the report.
    #[test]
    fn run_network_records_the_update_state_before_building_the_node() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let body = fn_body(&src, "async fn run_network(");
        let record = body
            .find("freenet::set_auto_update_state(")
            .expect("run_network no longer records the auto-update state (#5975)");
        let build = body
            .find(".build(clients)")
            .expect("could not locate the node build in run_network");
        assert!(
            record < build,
            "the auto-update state must be recorded before the node is built (#5975)"
        );
        let call = &body[record..build];
        assert!(
            call.contains("update_state_summary_at("),
            "the recorded value must be the updater's summary (#5975)"
        );
    }

    /// Source-scrape pin for issue #4580: the exit-42 handler in `main()` MUST
    /// branch on supervisor status and escalate to a loud `error!` on the
    /// unsupervised path. A bare `freenet network` run that detects an update,
    /// exits 42, and dies without applying it is exactly the silent failure this
    /// PR makes diagnosable; a regression that drops the branch (back to a bare
    /// "exiting for service wrapper to handle update") would re-hide it.
    #[test]
    fn exit_42_path_warns_loudly_when_unsupervised() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let (_, after_branch) = src
            .split_once("if let Some(update) = e.downcast_ref::<UpdateNeededError>() {")
            .expect("exit-42 branch not found in main()");
        let (branch_body, _) = after_branch
            .split_once("std::process::exit(EXIT_CODE_UPDATE_NEEDED);")
            .expect("could not locate end of exit-42 branch");
        assert!(
            branch_body.contains("SupervisorStatus::Unsupervised"),
            "exit-42 handler must distinguish the unsupervised case (#4580)"
        );
        assert!(
            branch_body.contains("tracing::error!"),
            "exit-42 handler must log at error! level on the unsupervised path \
             so the silent 'detected update, exited, never applied' failure is \
             diagnosable (#4580)"
        );
    }

    /// #5940: the QUIC crash-loop breaker's marker is cleared on a clean
    /// ending (an operator stop or an auto-update exit) and on no other.
    #[test]
    fn quic_breaker_exit_is_clean_only_for_a_stop_or_an_update() {
        use super::commands::auto_update::UpdateNeededError;
        use super::{finish_run, quic_breaker_exit_is_clean};
        use freenet::EventLoopExitReason;
        let clean = |result, requested| quic_breaker_exit_is_clean(&finish_run(result, requested));
        assert!(clean(Ok(()), false));
        assert!(clean(
            Err(EventLoopExitReason::GracefulShutdown.into()),
            true
        ));
        assert!(clean(
            Err(UpdateNeededError {
                new_version: "9.9.9".to_string()
            }
            .into()),
            false
        ));
        assert!(!clean(
            Err(EventLoopExitReason::GracefulShutdown.into()),
            false
        ));
        assert!(!clean(
            Err(EventLoopExitReason::UnexpectedStreamEnd.into()),
            true
        ));
        assert!(!clean(Err(anyhow::anyhow!("boom")), true));
    }

    /// #5974: when the update task ends without sending (it panicked), the
    /// node must exit non-zero. An exit 0 is a deliberate stop to launchd, and
    /// the macOS and Windows wrappers never try an update after one (before
    /// #5228 they left the node down). The select arm must resolve through
    /// `update_signal_to_error`, and must not produce `Ok(())`.
    #[test]
    fn a_dropped_update_sender_exits_non_zero() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let body = fn_body(&src, "async fn run_network_node_with_signals(");
        let (_, arm) = body
            .split_once("= &mut update_rx => {")
            .expect("update_rx select arm not found");
        let (arm, _) = arm
            .split_once("\n    };\n")
            .expect("end of the select! not found");
        let arm: String = arm.split_whitespace().collect();
        assert!(
            arm.contains("Err(update_signal_to_error("),
            "the update_rx arm must return update_signal_to_error(..): {arm}"
        );
        assert!(!arm.contains("Ok(())"), "the arm must not exit 0: {arm}");
        // The arm logs the task's cause and runs the graceful shutdown, both
        // before it returns the error.
        let ret = arm
            .find("Err(update_signal_to_error(")
            .expect("checked above");
        for needed in ["log_update_task_end(", "shutdown_handle.shutdown().await"] {
            let at = arm
                .find(needed)
                .unwrap_or_else(|| panic!("the update_rx arm must call {needed}: {arm}"));
            assert!(at < ret, "{needed} must come before the arm returns: {arm}");
        }
        // The cause is logged in the dropped-sender branch of the match, not
        // in the `Ok(version)` branch (where it would await a task that is
        // still running) and not after the match (where it would also run on
        // the update path).
        let ok_branch = arm
            .find("Ok(version)=>{")
            .expect("the arm matches Ok(version)");
        let err_branch = arm.find("Err(_)=>{").expect("the arm matches Err(_)");
        let shutdown = arm
            .find("shutdown_handle.shutdown().await")
            .expect("checked above");
        assert!(ok_branch < err_branch && err_branch < shutdown, "{arm}");
        let logs: Vec<usize> = arm
            .match_indices("log_update_task_end(")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(logs.len(), 1, "one log_update_task_end call: {arm}");
        assert!(
            err_branch < logs[0] && logs[0] < shutdown,
            "log_update_task_end must sit in the Err(_) branch: {arm}"
        );
    }

    /// #5974: the classification `log_update_task_end` logs, for each way the
    /// task can end. Asserted on the classification, not on captured tracing
    /// events: the bin has no capture helper, and a per-callsite `Interest`
    /// race (#5314) would make a capture here flaky. The real-process test
    /// `a_panicking_update_task_exits_46_and_leaves_the_breaker_marker_clean`
    /// asserts the logged line for the panic case.
    #[tokio::test]
    async fn the_update_task_end_is_classified_by_how_it_ended() {
        use super::{UpdateTaskEnd, update_task_end};

        let mut t = tokio::spawn(async { panic!("a literal") });
        assert_eq!(
            update_task_end(&mut t).await,
            UpdateTaskEnd::Panicked("a literal".to_string())
        );

        let n = 7;
        let mut t = tokio::spawn(async move { panic!("formatted {n}") });
        assert_eq!(
            update_task_end(&mut t).await,
            UpdateTaskEnd::Panicked("formatted 7".to_string())
        );

        let mut t = tokio::spawn(async { std::panic::panic_any(42u32) });
        assert_eq!(
            update_task_end(&mut t).await,
            UpdateTaskEnd::Panicked("non-string panic payload".to_string())
        );

        let mut t = tokio::spawn(async {});
        assert_eq!(update_task_end(&mut t).await, UpdateTaskEnd::Returned);

        let mut t = tokio::spawn(std::future::pending::<()>());
        t.abort();
        assert!(matches!(
            update_task_end(&mut t).await,
            UpdateTaskEnd::Failed(_)
        ));
    }

    /// #5974: a task that has not finished is given 2 s, then reported as
    /// unresolved; the node does not wait on it forever.
    #[tokio::test(start_paused = true)]
    async fn an_unfinished_update_task_is_reported_after_the_bound() {
        use super::{UpdateTaskEnd, update_task_end};
        let mut t = tokio::spawn(std::future::pending::<()>());
        let start = tokio::time::Instant::now();
        assert_eq!(update_task_end(&mut t).await, UpdateTaskEnd::Unresolved);
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(2));
        t.abort();
    }

    /// #5974: the behaviour behind that arm: a dropped sender is an
    /// `UpdateTaskEndedError`, a sent version is the update exit.
    #[tokio::test]
    async fn the_update_signal_maps_to_the_right_error() {
        use super::commands::auto_update::UpdateNeededError;
        use super::{AlreadyRunningError, UpdateTaskEndedError, update_signal_to_error};
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        drop(tx);
        let err = update_signal_to_error(rx.await);
        assert!(err.downcast_ref::<UpdateTaskEndedError>().is_some());
        assert!(err.downcast_ref::<UpdateNeededError>().is_none());
        assert!(err.downcast_ref::<AlreadyRunningError>().is_none());

        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        tx.send("0.9.9".to_string()).unwrap();
        let err = update_signal_to_error(rx.await);
        let needed = err
            .downcast_ref::<UpdateNeededError>()
            .expect("a sent version is the update exit");
        assert_eq!(needed.new_version, "0.9.9");
    }

    /// #5974: the error the closed-channel arm returns is neither the update
    /// exit (42) nor the already-running exit (43); `main` gives it its own
    /// code (46). Without a stop request it stays an error through
    /// `finish_run`; with one it becomes a clean stop (exit 0), because the
    /// operator asked the node to stop. Either way it is a clean exit for the
    /// QUIC breaker: the fault is the update task's, not QUIC's.
    #[test]
    fn update_task_ended_is_its_own_failure_unless_a_stop_was_requested() {
        use super::commands::auto_update::UpdateNeededError;
        use super::{
            AlreadyRunningError, UpdateTaskEndedError, finish_run, quic_breaker_exit_is_clean,
            update_task_ended,
        };
        let err = update_task_ended();
        assert!(err.downcast_ref::<UpdateNeededError>().is_none());
        assert!(err.downcast_ref::<AlreadyRunningError>().is_none());

        let result = finish_run(Err(update_task_ended()), false);
        let err = result
            .as_ref()
            .expect_err("no stop requested: still an error");
        assert!(err.downcast_ref::<UpdateTaskEndedError>().is_some());
        assert!(quic_breaker_exit_is_clean(&result));

        let result = finish_run(Err(update_task_ended()), true);
        assert!(result.is_ok(), "a requested stop exits 0");
        assert!(quic_breaker_exit_is_clean(&result));
    }

    /// #5940: the clean-exit call runs right after the run is classified and
    /// before the 2 s pause and the runtime drop, so it finishes inside a
    /// supervisor's stop timeout. It is the binary's only call. Reads the raw
    /// source and counts calls at line start only, so a commented-out call
    /// does not count.
    #[test]
    fn quic_breaker_clean_exit_runs_before_the_shutdown_pause() {
        const CALL: &str = "freenet::quic_breaker_clean_exit();";
        let src = include_str!("freenet.rs");
        assert_eq!(
            src.lines()
                .filter(|l| l.trim_start().starts_with(CALL))
                .count(),
            1,
            "one clean-exit call in the binary"
        );
        let lines: Vec<&str> = fn_body(src, "async fn run_network_node_with_signals(")
            .lines()
            .map(str::trim_start)
            .collect();
        let line_of = |text: &str| {
            let found: Vec<usize> = (0..lines.len())
                .filter(|&i| lines[i].starts_with(text))
                .collect();
            assert_eq!(found.len(), 1, "expected one `{text}`: {found:?}");
            found[0]
        };
        let classified = line_of("let result = finish_run(");
        let guard = line_of("if quic_breaker_exit_is_clean(&result) {");
        let call = line_of(CALL);
        let pause = line_of("tokio::time::sleep(std::time::Duration::from_secs(2)).await;");
        assert!(
            classified < guard && guard + 1 == call && call < pause,
            "classify, then clear the marker, then pause: {classified} {guard} {call} {pause}"
        );
    }

    /// #5940: the breaker arms only once the SIGTERM handler is installed, so
    /// `run_network_node_with_signals` reports it right after installing the
    /// handler and before the signal task and the node run.
    #[test]
    fn quic_breaker_signals_ready_follows_the_sigterm_handler() {
        let lines: Vec<&str> = fn_body(
            include_str!("freenet.rs"),
            "async fn run_network_node_with_signals(",
        )
        .lines()
        .map(str::trim_start)
        .collect();
        let line_of = |text: &str| {
            let found: Vec<usize> = (0..lines.len())
                .filter(|&i| lines[i].starts_with(text))
                .collect();
            assert_eq!(found.len(), 1, "expected one `{text}`: {found:?}");
            found[0]
        };
        let handler = line_of("let mut sigterm = signal::unix::signal(");
        let ready = line_of("freenet::quic_breaker_signals_ready();");
        let signal_task = line_of("let signal_task = {");
        assert!(
            handler < ready && ready < signal_task,
            "signals_ready must come right after the SIGTERM handler is installed"
        );
    }

    /// Source-scrape pin for #4580: the dirty-build branch that disables
    /// auto-update entirely must be operator-visible (`warn!`), not a quiet
    /// `info!`. A dirty build never checks for updates, so the only signal an
    /// operator gets is this line.
    #[test]
    fn dirty_build_disables_update_loudly() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let (_, after_guard) = src
            .split_once("if auto_update_disabled {")
            .expect("dirty-build guard not found");
        let (guard_body, _) = after_guard
            .split_once("std::future::pending::<()>().await;")
            .expect("could not locate end of dirty-build guard");
        assert!(
            guard_body.contains("tracing::warn!"),
            "the dirty-build auto-update-disabled branch must log at warn! so it \
             is operator-visible (#4580)"
        );
    }

    /// #5790: every exit for auto-update must first download the release while
    /// the node is still running. A trigger that sends without staging hands
    /// the download back to systemd's `ExecStopPost`, whose `TimeoutStopSec`
    /// kills it on a slow link, and the node restart-loops on the old version.
    /// The sends stay inline (the canary pins them), so this checks each one
    /// is directly preceded by the staging call.
    #[test]
    fn every_update_trigger_downloads_before_exiting() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module not found")
            .0;
        // Whitespace-free, so rustfmt's line breaks do not matter. Comments
        // were stripped above.
        let flat: String = production.split_whitespace().collect();
        // Every send, in whatever form, so a trigger spelled differently from
        // the `let _ =` form cannot slip past the check below.
        let all_sends = production.matches(concat!("update_tx", ".send(")).count();
        let mut sends = 0;
        for (at, _) in flat.match_indices(concat!("let_=update_tx", ".send(")) {
            sends += 1;
            let site = &flat[at..];
            let stmt = &site[..site.find(';').map_or(site.len(), |end| end + 1)];
            // #5790: staging first. #5799: and the send only when it says to
            // exit.
            let decision = flat[..at]
                .rfind("ifstage_latest_release(build_info::VERSION,")
                .unwrap_or_else(|| panic!("`{stmt}` must call stage_latest_release first"));
            let between = &flat[decision..at];
            // The two version-less triggers also spend their lockout claim
            // there, only once staging has said to exit.
            let exit_only = [
                ").await.should_exit(){#[allow(clippy::let_underscore_must_use)]",
                ").await.should_exit()&&claim_update_attempt_after_staging().is_ok()\
                 {#[allow(clippy::let_underscore_must_use)]",
            ];
            assert!(
                exit_only.iter().any(|end| between.ends_with(end))
                    && between.matches(';').count() == 0,
                "update trigger `{stmt}` must send only when staging says to exit: {between}"
            );
            assert!(
                site[stmt.len()..].starts_with("return;}"),
                "update trigger `{stmt}` must return inside the staging decision"
            );
            // #5799: no driving signal is cleared on the way to the decision,
            // or a stay would drop it.
            let since = [
                "UpdateCheckResult::UpdateAvailable(new_version)=>{",
                "claim_update_attempt()",
                "ifupdate_attempt_claimable(){",
                "ifletSome(new_version)=latest{",
                "ifletSome(new_version)=startup_update_check(attempt,build_info::VERSION).await{",
            ]
            .iter()
            .filter_map(|anchor| flat[..decision].rfind(anchor))
            .max()
            .unwrap_or_else(|| panic!("no decision anchor before `{stmt}`"));
            assert!(
                !flat[since..decision].contains("clear_"),
                "update trigger `{stmt}` clears a signal before staging decides"
            );
        }
        assert_eq!(
            sends, 8,
            "expected the 8 update trigger sites in freenet.rs"
        );
        // Stale staged releases are cleared once auto-update is known to be on,
        // before the startup check can stage a new one. Bounded to the
        // function that runs the update task, so these anchors cannot be
        // satisfied anywhere else in the file.
        let task = fn_body(&src, "async fn run_network_node_with_signals(");
        let cleanup = task
            .find("commands::update::discard_stale_staged(build_info::VERSION);")
            .expect("the update task must clear stale staged releases (#5790)");
        let disabled_return = task
            .find("std::future::pending::<()>().await;")
            .expect("auto-update-disabled branch not found");
        let startup_check = task
            .find("let cooling = commands::rollback::update_cooldown_pending(build_info::VERSION);")
            .expect("startup update check not found");
        // The temp sweep (#5799) runs whether or not auto-update is on: the
        // crash-loop rollback records it cleans up are written either way.
        let sweep = task
            .find("commands::rollback::sweep_stale_atomic_temps();")
            .expect("the update task must sweep stale atomic-write temporaries");
        assert!(sweep < disabled_return);
        assert!(
            disabled_return < cleanup && cleanup < startup_check,
            "discard_stale_staged must run after the auto-update-disabled return and \
             before the startup check"
        );
        assert_eq!(
            all_sends, sends,
            "every send on update_tx must use the checked `let _ =` trigger form"
        );
    }

    /// The update-check task writes to stderr only through calls that cannot
    /// panic: `eprintln!` panics when stderr cannot be written (a full disk
    /// under the supervisor's log), which would end the task, and with it
    /// every later update check.
    #[test]
    fn the_update_task_never_panics_writing_stderr() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let task = fn_body(&src, "async fn run_network_node_with_signals(");
        let start = task
            .find("let mut update_check_task = GlobalExecutor::spawn(async move {")
            .expect("update task");
        let end = start
            + task[start..]
                .find("let result = tokio::select!")
                .expect("end of the update task");
        let region = &task[start..end];
        assert!(region.contains("auto-update is LOCKED OUT"));
        assert!(
            !region.contains(concat!("eprint", "ln!(")),
            "the update task must not use eprintln!"
        );
    }

    /// #6152: the startup check decides without spending (`peek`), and claims
    /// a locked-out node's retry only after the jitter, inside
    /// `claim_after_jitter`, so a node that dies during the jitter spends
    /// nothing. `claim_after_jitter` itself is tested in auto_update.rs.
    #[test]
    fn the_startup_check_claims_after_its_jitter() {
        let flat = squeeze(production_region(&strip_line_comments(include_str!(
            "freenet.rs"
        ))));
        let peek = flat
            .find("Some(commands::auto_update::peek_update_attempt())")
            .expect("the startup check peeks first");
        let jitter = flat
            .find("letjitter=tokio::time::sleep(std::time::Duration::from_secs(startup_jitter_secs));")
            .expect("the jitter");
        let claim = flat
            .find("commands::auto_update::claim_after_jitter(jitter,claim_update_attempt,")
            .expect("claimed after the jitter");
        assert!(peek < jitter && jitter < claim);
        assert!(
            !flat[peek..claim].contains("claim_update_attempt()"),
            "nothing claims between the peek and the jitter"
        );
    }

    /// #5799: while a newer release cools down, no trigger asks GitHub or
    /// claims a lockout retry, and every CoolingDown arm keeps its signal and
    /// does not send. Every gate re-reads the record, so a stay early in a tick
    /// holds the later triggers in it. The two triggers that know no version
    /// restart their own wait when staging stays, rather than firing every
    /// tick. The re-poll is pulled in to the cooldown's end, last in the tick.
    #[test]
    fn update_triggers_wait_out_a_cooling_release() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let flat = squeeze(production_region(&src));
        for (gate, what) in [
            (
                "letcooling=commands::rollback::update_cooldown_pending(build_info::VERSION);\
                 letstartup_attempt=match&cooling{Some(_)=>None,\
                 None=>Some(commands::auto_update::peek_update_attempt()),};",
                "the startup check, before its claim (made after the jitter, #6152)",
            ),
            (
                "letcooling=||commands::rollback::update_cooldown_pending(build_info::VERSION).is_some();",
                "the loop's check, a closure so every gate re-reads it",
            ),
            ("ifis_urgent_update()&&!cooling(){", "the urgent check"),
            ("ifInstant::now()>=deadline&&!cooling(){", "the stagger"),
            (
                "ifsince.elapsed()>HARD_EXIT_TIMEOUT&&!cooling(){ifupdate_attempt_claimable(){",
                "the isolation hard timeout, before its claim",
            ),
            (
                "letchecked=ifcooling(){UpdateCheckResult::CoolingDown}else{\
                 check_if_update_available(build_info::VERSION).await};",
                "the mismatch check and its max-backoff fallback",
            ),
            ("ifInstant::now()>=next_repoll&&!cooling(){", "the re-poll"),
            // Split with concat! so this file's own text does not add to the
            // canary's count of `update_tx` sends.
            (
                concat!(
                    ".should_exit()&&claim_update_attempt_after_staging().is_ok()",
                    "{#[allow(clippy::let_underscore_must_use)]let_=update_tx",
                    ".send(\"unknown(hardtimeout)\".to_string());return;}}",
                    "isolated_mismatch_since=Some(Instant::now());}"
                ),
                "the hard timeout's stay, which restarts its window",
            ),
            (
                concat!(
                    ".should_exit()&&claim_update_attempt_after_staging().is_ok()",
                    "{#[allow(clippy::let_underscore_must_use)]let_=update_tx",
                    ".send(GATEWAY_MISMATCH.to_string());return;}reset_backoff();"
                ),
                "the max-backoff fallback's stay, which restarts the backoff",
            ),
            (
                // Ends the loop body (`}}`), then the task (`});`).
                "ifletSome((_,left))=commands::rollback::update_cooldown_pending(build_info::VERSION)\
                 {next_repoll=repoll_deadline_while_cooling(next_repoll,Instant::now(),left,\
                 freenet::config::GlobalRng::random_range(0.0_f64..1.0),);}}});",
                "the re-poll pulled in to the cooldown's end, last in every tick",
            ),
        ] {
            assert_eq!(flat.matches(gate).count(), 1, "{what} (#5799): `{gate}`");
        }
        // The claims after staging are the two that skip the release
        // cooldown; every claim before staging honours it.
        assert_eq!(
            flat.matches("claim_update_attempt_after_staging()").count(),
            2,
            "only the version-less triggers claim after staging"
        );
        assert!(
            !flat.contains("!cooling{") && !flat.contains("ifcooling{"),
            "a gate reads a cooling flag captured earlier in the tick"
        );
        let arms: Vec<&str> = flat
            .split("UpdateCheckResult::CoolingDown=>{")
            .skip(1)
            .collect();
        assert_eq!(arms.len(), 3, "urgent / stagger / mismatch");
        for arm in arms {
            let arm = &arm[..arm.find('}').unwrap()];
            assert!(arm.is_empty(), "a CoolingDown arm does nothing: {arm}");
        }
    }

    /// #4073: a version pinned known-bad after a crash-loop rollback must never
    /// cause the node to exit for auto-update — the updater would only refuse it,
    /// producing a slow exit-42 restart loop (the Codex finding on the reworked
    /// PR). Every `UpdateCheckResult::PinnedKnownBad` arm in the update loop must
    /// therefore handle the case WITHOUT calling `update_tx.send` (the only thing
    /// that drives the exit-42 update path).
    #[test]
    fn pinned_known_bad_never_triggers_exit_42() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        // Build the needle from fragments so this test's OWN source text does not
        // self-match the contiguous arm marker (include_str! pulls in this file).
        let needle = concat!("UpdateCheckResult::", "PinnedKnownBad =>");
        let arms: Vec<&str> = src.split(needle).skip(1).collect();
        assert_eq!(
            arms.len(),
            3,
            "expected a PinnedKnownBad arm in each of the 3 update-trigger \
             priorities (urgent / stagger / legacy mismatch) (#4073)"
        );
        for (i, arm) in arms.iter().enumerate() {
            // Bound each arm to before the next match's first arm (capped at 400
            // chars) so a later UpdateAvailable send can't leak into the window.
            let end = arm
                .find("UpdateCheckResult::")
                .unwrap_or(arm.len())
                .min(400);
            let body = &arm[..end];
            assert!(
                !body.contains("update_tx.send"),
                "PinnedKnownBad arm #{i} must NOT send an update — exiting 42 to a \
                 pinned version would loop (#4073)"
            );
        }
        // The legacy-mismatch arm must also clear the mismatch flag so the
        // max-backoff / hard-timeout exit-42 fallbacks never fire.
        assert!(
            src.contains("Version-mismatch update target is pinned known-bad"),
            "the legacy-mismatch PinnedKnownBad arm must clear the mismatch flag (#4073)"
        );
    }

    /// #4073: a `RateLimited` update-check result (our own GitHub-poll bucket was
    /// empty) must NEVER drive an exit-42 update. Routing it through the
    /// `Skipped` path would let the legacy "max-backoff + 0 connections -> exit
    /// 42" gateway-trust fallback fire on a poll we deliberately skipped, and
    /// since the supervisor-side `freenet update` shares the same empty bucket it
    /// would just no-op — a pointless restart loop. So every `RateLimited` arm
    /// must be its own arm that does NOT call `update_tx.send`.
    #[test]
    fn rate_limited_never_triggers_exit_42() {
        let src = strip_line_comments(include_str!("freenet.rs"));
        let needle = concat!("UpdateCheckResult::", "RateLimited =>");
        let arms: Vec<&str> = src.split(needle).skip(1).collect();
        assert_eq!(
            arms.len(),
            3,
            "expected a RateLimited arm in each of the 3 update-trigger priorities \
             (urgent / stagger / legacy mismatch) (#4073)"
        );
        for (i, arm) in arms.iter().enumerate() {
            let end = arm
                .find("UpdateCheckResult::")
                .unwrap_or(arm.len())
                .min(400);
            let body = &arm[..end];
            assert!(
                !body.contains("update_tx.send"),
                "RateLimited arm #{i} must NOT send an update — exiting 42 while \
                 rate-limited would loop (#4073)"
            );
        }
    }

    /// Source-scrape pin for #4580: each Freenet supervisor must set the
    /// `FREENET_SUPERVISED` marker on the `freenet network` child it spawns, so
    /// the node can tell it is supervised and log calmly instead of erroring on
    /// the exit-42 path. These run on every platform (we scrape source text, not
    /// the cfg-gated generators) so a regression on any one platform's path is
    /// caught by CI regardless of the runner OS.
    #[test]
    fn supervisors_set_supervised_marker() {
        // The in-process wrapper loop (Windows + Linux service run-wrapper).
        let wrapper_src = include_str!("commands/service/wrapper.rs");
        assert!(
            wrapper_src.contains("SUPERVISED_ENV_VAR"),
            "the in-process wrapper must set the FREENET_SUPERVISED marker on the \
             network child it spawns (#4580)"
        );

        // The macOS launchd wrapper script.
        let macos_src = include_str!("commands/service/macos.rs");
        assert!(
            macos_src.contains("supervised_env = super::super::auto_update::SUPERVISED_ENV_VAR")
                && macos_src.contains("export {supervised_env}=1"),
            "the macOS wrapper script must export the FREENET_SUPERVISED marker \
             so the launchd-supervised node detects its supervisor (#4580)"
        );

        // Both systemd unit templates (user + system).
        let linux_src = include_str!("commands/service/linux.rs");
        let marker_count = linux_src
            .matches("Environment=FREENET_SUPERVISED=1")
            .count();
        assert!(
            marker_count >= 2,
            "both systemd unit templates must set Environment=FREENET_SUPERVISED=1 \
             (#4580); found {marker_count}"
        );

        // The Nix supervisor (`nix/freenet-node.sh`, run by the `freenet-node`
        // package). It is a Freenet supervisor exactly as the systemd units and
        // the launchd wrapper are, so it owes the same marker.
        //
        // Read with `std::fs` rather than `include_str!`: the file lives ABOVE
        // `crates/core`, so an `include_str!` would be a compile-time dependency
        // on a path outside the crate and would break a packaged build of it.
        // A missing file PANICS here rather than skipping -- a pin that
        // disappears with its subject is worse than no pin.
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let read_repo_file = |rel: &str| -> String {
            let path = repo_root.join(rel);
            std::fs::read_to_string(&path).unwrap_or_else(|e| {
                panic!(
                    "could not read {} ({e}). The Nix supervisor is pinned here for \
                     the same reason as the systemd and launchd ones (#4580); if it \
                     moved, update this test rather than removing it.",
                    path.display()
                )
            })
        };

        // STATEMENT POSITION, not mere presence. `nix/freenet-node.sh` documents
        // the systemd directives it mirrors in its own header comments, so a
        // bare `contains` would be satisfied by prose describing a marker the
        // script no longer sets.
        //
        // The needle must survive stripping the line's comment. A
        // `!trimmed.starts_with('#')` test rejected only a FULL-LINE comment
        // and passed vacuously for a trailing one: `child=0  # export
        // FREENET_SUPERVISED=1` satisfied it while the script exported nothing.
        // Verified by performing that edit, per the "test the pin by performing
        // the edit" rule in .claude/rules/bug-prevention-patterns.md. Splitting
        // on the first `#` is sound for every file scraped here -- shell, nix,
        // YAML and the nix code blocks inside docs/nix.md all comment with `#`,
        // and no line carrying one of these needles has a `#` before it.
        //
        // EVERY POSITIVE assertion below goes through this, not just the ones
        // about the wrapper. Two used a bare whole-file `contains` and were
        // therefore satisfied by a COMMENTED-OUT line, which is the realistic
        // edit (deletion fails loudly; disabling does not, and disabling is
        // what a person does while debugging -- exactly when the pin is the
        // only thing left watching). Measured: commenting out the three
        // `assert_eq "$(self_of ...)"` lines in the wrapper test, with BOTH
        // `network` and `update` simultaneously run from the read-only store
        // seed, left the shell suite, the rule-lint counter, this pin and
        // shellcheck all green over the failure the wrapper's own header calls
        // "the single worst failure this package has".
        //
        // The one NEGATIVE assertion (docs must not offer `on-failure`)
        // deliberately keeps the bare `contains`: for a must-not-appear needle
        // the broader match is the stronger one, and stripping comments there
        // would let the forbidden form back in as an example.
        // A nested `fn`, not a closure: closure inference ties the argument and
        // return to one lifetime, which does not typecheck for a borrow-through.
        //
        // A bare `split('#')` also truncates at a `#` that is CODE, not a
        // comment -- `${#arr[@]}` is the one that occurs here, and
        // `nix/freenet-node.sh` has such a line. No needle is affected (none
        // sits after a `${#...}` on its line), but the next one could be, so
        // cut only where a comment can actually begin: at a line-leading `#`,
        // or at a `#` preceded by whitespace. That is the shell/nix/YAML
        // convention, and it leaves `${#arr[@]}` and `%s#%s` intact.
        fn code_of(line: &str) -> &str {
            let trimmed = line.trim_start();
            if trimmed.starts_with('#') {
                return "";
            }
            match line
                .char_indices()
                .find(|&(i, c)| c == '#' && i > 0 && line.as_bytes()[i - 1].is_ascii_whitespace())
            {
                Some((i, _)) => &line[..i],
                None => line,
            }
        }
        let has_statement =
            |src: &str, needle: &str| src.lines().any(|line| code_of(line).contains(needle));

        // `code_of` is only as good as its notion of where a comment starts, and
        // it is easy to make it eat code. These four pin both directions.
        assert_eq!(code_of("  # a full-line comment").trim(), "");
        assert_eq!(code_of("foo=1  # trailing").trim_end(), "foo=1");
        assert_eq!(
            code_of("    if [ \"${#failures[@]}\" -gt 0 ]; then"),
            "    if [ \"${#failures[@]}\" -gt 0 ]; then",
            "a `#` that is CODE must not truncate the line -- `${{#arr[@]}}` is \
             the shape that occurs in nix/freenet-node.sh"
        );
        assert_eq!(
            code_of("printf '%s#%s' \"$a\" \"$b\""),
            "printf '%s#%s' \"$a\" \"$b\"",
            "nor a `#` with no whitespace before it"
        );

        let nix_src = read_repo_file("nix/freenet-node.sh");
        let supervised_export = format!(
            "export {}=1",
            super::commands::auto_update::SUPERVISED_ENV_VAR
        );
        assert!(
            has_statement(&nix_src, &supervised_export),
            "the Nix supervisor must `{supervised_export}` on the node it runs, so the \
             node detects its supervisor instead of erroring on the exit-42 path (#4580)"
        );
        // The marker is a CLAIM that something applies the update. These two
        // pin that the claim is true: the script must actually invoke the
        // updater, and must forward the node's status so crash-loop rollback
        // can classify it (#4073).
        assert!(
            has_statement(&nix_src, "update --quiet"),
            "the Nix supervisor sets the supervised marker, so it must actually run \
             `freenet update --quiet` on a non-graceful exit (#4580/#4073)"
        );
        assert!(
            has_statement(
                &nix_src,
                super::commands::rollback::POST_STOP_EXIT_CODE_ENV_VAR
            ),
            "the Nix supervisor must forward the node's exit status via {} so \
             crash-loop auto-rollback can tell a post-stop restart from a manual \
             update (#4073)",
            super::commands::rollback::POST_STOP_EXIT_CODE_ENV_VAR
        );
        // The wrapper's seed/re-seed decision must be driven by ONE predicate --
        // "can this binary update itself?" -- not by a version comparison. The
        // distinction is the whole invariant: a CLEAN OLDER binary walks itself
        // to the current release, while a DIRTY NEWER one never exits 42 again,
        // so ordering versions answers the wrong question and each refusal
        // layered on top of it opened a new stuck corner.
        assert!(
            has_statement(&nix_src, "self_update_blocker"),
            "the Nix supervisor must decide what to run from whether the binary can \
             UPDATE ITSELF, not from which version is newer: a clean older binary is \
             forward progress (it exits 42 and walks itself to current), a dirty newer \
             one is a dead end (GIT_DIRTY is an auto-update kill switch)"
        );
        assert!(
            has_statement(&nix_src, "binary_is_dirty"),
            "the Nix supervisor must recognise a -dirty build specifically: it never \
             auto-updates, and `freenet --version` prints the marker on the COMMIT \
             HASH, so a version comparison alone cannot see it"
        );
        // ...and the ONE refusal that is genuinely about which version.
        //
        // It is standing in for a safety net that is absent rather than backing
        // one up: `capture_known_good` and `begin_probation` run only inside
        // `commands::update`, so EVERY binary the wrapper installs -- not just a
        // pinned-bad one -- arrives with no known-good snapshot and no probation
        // marker, and #4073 rollback cannot fire for a version the wrapper
        // itself first put there. `handle_post_stop_at` drops a marker belonging
        // to a different version rather than mis-applying it, so the residual is
        // a loud flap (the wrapper's own limiter plus `Restart=always`), not a
        // wrong-version rollback. The wrapper header says so next to the guard.
        assert!(
            has_statement(&nix_src, "version_is_pinned_bad"),
            "the Nix supervisor must consult the node's known-bad pin before replacing \
             a peer that is still serving. `is_version_pinned_bad` only refuses to \
             INSTALL such a version; nothing refuses to RUN one already in place, and \
             the wrapper installs it with no probation marker, so rollback could never \
             fire"
        );
        // The pin lives under the node's HOME whenever that is usable (falling
        // back to $STATE_DIRECTORY only when it is not), and `dirs::home_dir()` falls back
        // to `getpwuid_r` when $HOME is unset or empty -- so the node writes a
        // pin in an environment where a `[ -n "$HOME" ]` guard sees nothing.
        // systemd exports $HOME only for a unit with `User=`, which the
        // documented root-capable shapes need not have. Verified by execution:
        // same pin on disk, only $HOME differing, the guard refused with it set
        // and installed the pinned-bad version with it unset.
        assert!(
            has_statement(&nix_src, "passwd_home"),
            "the Nix supervisor must mirror `dirs::home_dir()`'s passwd fallback when \
             $HOME is unset or empty, or the known-bad lookup fails OPEN in exactly \
             the environment (a systemd unit without `User=`, a scrubbed container) \
             where the node still writes the pin"
        );
        // ...under the name and in the directory the node actually uses. Both
        // sides are scraped so a rename on either fails here, rather than
        // leaving the shell reading a path that is now always absent -- which
        // reads exactly like "no pin", the fail-open direction.
        // Matched as a complete quoted path segment (`/known_bad_version"`), not
        // as a bare substring: a bare one is satisfied by any name this is a
        // PREFIX of, and a suffixed near-miss is exactly the drift to catch.
        let pin_file_needle = format!("/{}\"", super::commands::rollback::KNOWN_BAD_FILE);
        assert!(
            has_statement(&nix_src, &pin_file_needle),
            "the Nix supervisor must read the known-bad pin from the file the node \
             writes it to ({})",
            super::commands::rollback::KNOWN_BAD_FILE
        );
        // The directory half cannot be taken from a constant -- `state_dir()`
        // builds the path inline -- so it is pinned from BOTH sides instead:
        // move it in Rust and this fails, naming the shell file that has to
        // move with it. Note what each half is worth. The Rust-side assertion
        // is decisive. The shell-side one is a floor, not a proof: the wrapper
        // also uses this path for its own XDG fallback, so it would survive
        // deleting the known-bad lookup. What actually proves the wrapper reads
        // the pin THERE is the behavioural case in the wrapper suite, which
        // writes the pin only under a fake $HOME (verified by execution:
        // dropping that directory from the lookup turns it red).
        let auto_update_src = include_str!("commands/auto_update.rs");
        const NODE_STATE_DIR: &str = ".local/state/freenet";
        assert!(
            auto_update_src.contains(NODE_STATE_DIR),
            "auto_update::state_dir() is expected to resolve to {NODE_STATE_DIR} under \
             HOME, which is where the node writes the known-bad pin and therefore \
             where nix/freenet-node.sh looks for it. If it moved, move the wrapper too"
        );
        assert!(
            has_statement(&nix_src, NODE_STATE_DIR),
            "the Nix supervisor must know about HOME/{NODE_STATE_DIR}: that is where \
             `auto_update::state_dir()` puts the known-bad pin whenever HOME is usable, \
             falling back to $STATE_DIRECTORY only when it is not"
        );
        // ...and the flake must actually build that script, or the assertions
        // above guard a file nothing runs.
        let node_nix = read_repo_file("nix/node.nix");
        assert!(
            has_statement(&node_nix, "./freenet-node.sh"),
            "nix/node.nix must build the supervisor from ./freenet-node.sh, or the \
             pins above guard a script the `freenet-node` package never runs (#4580)"
        );
        // ...and the flake must make that supervised output the DEFAULT.
        // Changing `default` to the bare `freenet` leaves every other test in
        // the tree green while silently turning `nix run
        // github:freenet/freenet-core` -- the headline command in docs/nix.md --
        // into a peer that never updates itself.
        let flake_nix = read_repo_file("flake.nix");
        assert!(
            has_statement(&flake_nix, "default = freenet-node;"),
            "flake.nix must set `packages.default = freenet-node`, so the documented \
             `nix run github:freenet/freenet-core` gets the supervised, self-updating node \
             instead of a peer pinned forever to the flake's version"
        );

        // A source scrape cannot see a statement wrapped in `if false; then ...
        // fi`, and should not pretend to: what catches that is EXECUTION. So
        // pin the executable guard as well -- that it exists, that it asserts
        // the property these text markers only stand in for, and that CI runs
        // it. Without this, deleting the behavioural test silently downgrades
        // every assertion above to "the text is still somewhere in the file".
        let wrapper_test = read_repo_file("scripts/nix-node-wrapper_test.sh");
        assert!(
            has_statement(&wrapper_test, "self_of network")
                && has_statement(&wrapper_test, "self_of update"),
            "scripts/nix-node-wrapper_test.sh must assert WHICH binary `freenet network` and \
             `freenet update` ran. Run either from the read-only /nix/store seed and \
             `current_exe()` is un-renameable, every update fails with EROFS, and after \
             MAX_UPDATE_FAILURES the node stops exiting 42 at all -- a silently and \
             permanently stale peer, which is the whole failure this package exists to avoid"
        );
        // ...and the two re-seed refusals above are likewise only text until
        // something drives them. Their cases feed the wrapper a store binary
        // that is newer AND unusable, in each of the two ways.
        // The needles are the ASSERTION TEXT of the driving cases, not the knob
        // names that set them up. `"-dirty\""` and `"WRAP_PINNED_BAD"` were both
        // satisfied by the suite's own declaration and reset lines, which
        // survive deleting every case that uses them: measured by deleting the
        // three refusal cases, which left the shell suite green AND this pin
        // green, and then by stubbing `version_is_pinned_bad` to always return
        // false, which also left both green -- zero coverage of the guard this
        // pin exists to protect. These two strings occur exactly once each, in
        // an `assert_contains` naming the behaviour, so commenting the case out
        // strips them with `code_of` and this fails closed.
        assert!(
            has_statement(&wrapper_test, "it is a -dirty build")
                && has_statement(&wrapper_test, "KNOWN-BAD"),
            "scripts/nix-node-wrapper_test.sh must drive BOTH halves of the re-seed \
             decision that depend on more than \"can it update itself\" -- a -dirty \
             binary and a version pinned known-bad -- or the source pins above are \
             satisfied by guards that never fire"
        );
        let ci_yml = read_repo_file(".github/workflows/ci.yml");
        assert!(
            has_statement(&ci_yml, "bash scripts/nix-node-wrapper_test.sh"),
            "CI must run scripts/nix-node-wrapper_test.sh, or the Nix supervisor's only \
             behavioural guard never executes and these source scrapes are all that is left"
        );

        // The documented unit must RESTART a wrapper that stood down. The
        // wrapper exits 0 both for a clean shutdown and for exit 43 ("another
        // instance already holds the port"), and the #3967 stale-orphan
        // pre-flight is deliberately NOT ported (a KNOWN DIVERGENCE recorded in
        // the wrapper header). Under `Restart = "on-failure"` a peer blocked by
        // a stale orphan is therefore dead forever with nothing to revive it.
        let nix_docs = read_repo_file("docs/nix.md");
        assert!(
            has_statement(&nix_docs, "Restart = \"always\";"),
            "the docs/nix.md example unit must use `Restart = \"always\"`, so a wrapper that \
             stood down is retried rather than left dead (the wrapper's exit 0 does not mean \
             the peer is healthy)"
        );
        assert!(
            !nix_docs.contains("Restart = \"on-failure\""),
            "docs/nix.md must not offer `Restart = \"on-failure\"` for freenet-node: it \
             restarts only on a non-zero exit, and the peer-is-stood-down case exits 0"
        );
        // ...and the unit must not inherit systemd's own start limit on top of
        // the wrapper's. Its default (burst 5 / interval 10s) never fires at
        // `RestartSec = 30`, so an operator who lowers RestartSec reinstates
        // the #3967 permanent death this example exists to prevent.
        assert!(
            has_statement(&nix_docs, "startLimitIntervalSec = 0;"),
            "the docs/nix.md example unit must disable systemd's own start limit, or \
             lowering RestartSec puts the unit permanently in `failed` on the fifth \
             exit -- dead forever, with nothing to revive it (#3967)"
        );

        // A packager surface documented on the same page: all three provenance
        // variables treat EMPTY as "no override". `SOURCE_DATE_EPOCH` was the
        // odd one out and PANICKED the build for a set-but-empty value, which
        // is what a wrapper produces when it forwards a variable it has not
        // got. This is a SOURCE SCRAPE, not execution: `cargo test` has no test
        // target for a build script, so nothing can run the arm.
        let build_rs = read_repo_file("crates/core/build.rs");
        assert!(
            has_statement(&build_rs, r#"Ok("") | Err(_) => chrono::Utc::now()"#),
            "crates/core/build.rs must treat an EMPTY SOURCE_DATE_EPOCH as \"no \
             override\", as its FREENET_GIT_COMMIT_HASH and FREENET_GIT_IS_DIRTY \
             siblings do and as docs/nix.md documents -- not panic the build"
        );
    }

    /// Every self-initiated exit 42 must spend the lockout claim first, so a
    /// node locked out by repeated failed installs (#3934) retries at most once
    /// per cooldown. The two GitHub checks (boot and periodic re-poll) are
    /// gated by the type system: `startup_update_check` takes the claim's
    /// `UpdateAttempt`. The two fallbacks below exit 42 without asking GitHub,
    /// so they are pinned here instead: each send must sit inside the block
    /// whose condition spends the claim, and must occur exactly once, so an
    /// ungated copy elsewhere fails too. The needles are split with `concat!`
    /// so this file does not grow extra trigger-send sites for
    /// scripts/auto-update-canary_test.sh's trigger-site count to trip on.
    /// "Startup update check complete" means the check RAN and finished; the
    /// release canary (#5222) greps for it on exactly that premise. A startup
    /// check skipped by the lockout claim logs its own line instead, so the
    /// completion line must sit inside the block gated on the claim.
    #[test]
    fn startup_completion_line_is_not_logged_for_a_skipped_check() {
        let prod = squeeze(production_region(&strip_line_comments(include_str!(
            "freenet.rs"
        ))));
        let complete = "\"Startupupdatecheckcomplete:stayingonthecurrentversion\"";
        assert_eq!(prod.matches(complete).count(), 1);
        assert!(
            braced_block(&prod, "ifstartup_check_ran{").contains(complete),
            "the startup completion line must only log when the lockout claim allowed the check"
        );
    }

    #[test]
    fn fallback_update_exits_are_gated_on_the_lockout_claim() {
        let prod = squeeze(production_region(&strip_line_comments(include_str!(
            "freenet.rs"
        ))));
        let max_backoff_arm = braced_block(
            &prod,
            "UpdateCheckResult::Skippedifhas_reached_max_backoff()=>{",
        );
        let isolated = braced_block(max_backoff_arm, "ifopen_connections==0{");
        for (region, send) in [
            (
                braced_block(&prod, "ifsince.elapsed()>HARD_EXIT_TIMEOUT&&!cooling(){"),
                concat!("update_tx", ".send(\"unknown(hardtimeout)\".to_string())"),
            ),
            (
                isolated,
                concat!("update_tx", ".send(GATEWAY_MISMATCH.to_string())"),
            ),
        ] {
            assert_eq!(
                prod.matches(send).count(),
                1,
                "expected exactly one `{send}`; a second one would bypass the claim"
            );
            // Staging is attempted only when a claim would be granted, and the
            // claim (a locked-out node's daily retry) is spent only on the
            // exit itself (#3934, #5799), by the claim that does not consult
            // the release cooldown staging has just recorded.
            let gated = format!(
                ".should_exit()&&claim_update_attempt_after_staging().is_ok()\
                 {{#[allow(clippy::let_underscore_must_use)]let_={send}"
            );
            assert!(
                braced_block(region, "ifupdate_attempt_claimable(){").contains(&gated),
                "`{send}` must be gated by update_attempt_claimable() and spend the claim \
                 only on exit"
            );
        }
        // ...and with no connections at max backoff the version mismatch is
        // KEPT, whether no claim is available (#3934) or staging stays on this
        // binary (#5799); a stay restarts the backoff instead.
        assert_eq!(isolated.matches("clear_version_mismatch()").count(), 0);
        assert!(
            braced_block(isolated, "ifupdate_attempt_claimable(){").contains("reset_backoff();")
        );
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn jemalloc_reads_exported_malloc_conf() {
        // SAFETY: `mallctl` matches the unprefixed C ABI exported by jemalloc
        // (`tikv-jemallocator/unprefixed_malloc_on_supported_platforms`) on
        // `linux-gnu`.
        unsafe extern "C" {
            fn mallctl(
                name: *const std::ffi::c_char,
                oldp: *mut std::ffi::c_void,
                oldlenp: *mut usize,
                newp: *mut std::ffi::c_void,
                newlen: usize,
            ) -> std::ffi::c_int;
        }

        // SAFETY: callers must ensure `T` matches the exact C ABI type
        // documented for `name` in jemalloc's `src/ctl.c`.
        unsafe fn read_mallctl<T: Default>(name: &std::ffi::CStr) -> T {
            let mut value = T::default();
            let mut len = std::mem::size_of::<T>();
            // SAFETY: `name` is a valid NUL-terminated jemalloc mallctl key,
            // caller guarantees `T` matches its C ABI type, and `len` is
            // initialized to `size_of::<T>()`.
            let rc = unsafe {
                mallctl(
                    name.as_ptr(),
                    std::ptr::from_mut(&mut value).cast::<std::ffi::c_void>(),
                    &mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            assert_eq!(rc, 0, "mallctl({name:?}) failed with errno {rc}");
            assert_eq!(len, std::mem::size_of::<T>());
            value
        }

        // Verify the exported static pointer itself is non-null and valid ASCII.
        assert!(!super::MALLOC_CONF.0.is_null());
        // SAFETY: `MALLOC_CONF.0` points to a `'static` NUL-terminated C string literal.
        let conf_str = unsafe { std::ffi::CStr::from_ptr(super::MALLOC_CONF.0) }
            .to_str()
            .expect("MALLOC_CONF must be valid UTF-8");
        assert!(conf_str.is_ascii(), "MALLOC_CONF must be ASCII");
        assert!(conf_str.contains("narenas:4"));
        assert!(conf_str.contains("dirty_decay_ms:2000"));
        assert!(conf_str.contains("muzzy_decay_ms:2000"));
        assert!(conf_str.contains("background_thread:true"));
        assert!(conf_str.contains("max_background_threads:1"));

        // If `MALLOC_CONF` is set in the caller's environment (e.g. `prof:true`
        // or empty string), re-exec this single test with `MALLOC_CONF` removed
        // so the compiled-in defaults are still strictly verified.
        if std::env::var_os("MALLOC_CONF").is_some() {
            let exe = std::env::current_exe().expect("resolve current test binary");
            let output = std::process::Command::new(exe)
                .env_remove("MALLOC_CONF")
                .args(["--exact", "tests::jemalloc_reads_exported_malloc_conf"])
                .output()
                .expect("spawn clean-env jemalloc test subprocess");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "clean-env jemalloc_reads_exported_malloc_conf subprocess failed \
                 (status={}):\nstdout:\n{stdout}\nstderr:\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        // Verify jemalloc actually loaded the exported `malloc_conf` symbol
        // (catches wrong symbol prefix or ABI mismatch; note that `#[used]` is
        // verified for non-test builds where nothing in Rust references
        // `MALLOC_CONF`).
        // SAFETY: C ABI types verified against jemalloc `src/ctl.c`.
        let narenas: std::ffi::c_uint = unsafe { read_mallctl(c"opt.narenas") };
        // SAFETY: `opt.dirty_decay_ms` is `ssize_t` (`isize`).
        let dirty_decay_ms: isize = unsafe { read_mallctl(c"opt.dirty_decay_ms") };
        // SAFETY: `opt.muzzy_decay_ms` is `ssize_t` (`isize`).
        let muzzy_decay_ms: isize = unsafe { read_mallctl(c"opt.muzzy_decay_ms") };
        // SAFETY: `opt.background_thread` is `bool`.
        let opt_bg: bool = unsafe { read_mallctl(c"opt.background_thread") };
        // SAFETY: `background_thread` is `bool`.
        let live_bg: bool = unsafe { read_mallctl(c"background_thread") };
        // SAFETY: `opt.max_background_threads` is `size_t` (`usize`).
        let max_bg: usize = unsafe { read_mallctl(c"opt.max_background_threads") };

        // Skip exact-value assertions only if the host installed a
        // `/etc/malloc.conf` symlink override (jemalloc reads `/etc/malloc.conf`
        // strictly via `readlink(2)`, often as a dangling symlink whose target
        // text is the config string).
        if std::fs::read_link("/etc/malloc.conf").is_err() {
            assert_eq!(narenas, 4, "jemalloc did not apply opt.narenas=4");
            assert_eq!(
                dirty_decay_ms, 2000,
                "jemalloc did not apply opt.dirty_decay_ms=2000"
            );
            assert_eq!(
                muzzy_decay_ms, 2000,
                "jemalloc did not apply opt.muzzy_decay_ms=2000"
            );
            assert!(opt_bg, "jemalloc did not apply opt.background_thread=true");
            assert!(
                live_bg,
                "jemalloc background_thread should be active at runtime"
            );
            assert_eq!(
                max_bg, 1,
                "jemalloc did not apply opt.max_background_threads=1"
            );
        }
    }

    /// The gauges must follow the heap: a large live buffer shows up, and goes
    /// away from the live count once freed. Uses 256 MiB so that other tests
    /// allocating in parallel do not hide it.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn allocator_stats_follow_a_large_allocation() {
        const BUF: u64 = 256 * 1024 * 1024;
        const SEEN: u64 = BUF / 2;
        let read = || {
            let stats = super::allocator_stats();
            (
                stats.allocated_bytes.expect("jemalloc allocated"),
                stats.active_bytes.expect("jemalloc active"),
                stats.resident_bytes.expect("jemalloc resident"),
            )
        };
        let (before, ..) = read();
        let buf = std::hint::black_box(vec![0x5Au8; BUF as usize]);
        let (allocated, active, resident) = read();
        drop(buf);
        let (after, ..) = read();

        assert!(allocated >= before + SEEN);
        assert!(allocated <= active && active <= resident);
        assert!(after + SEEN <= allocated);
    }

    /// Pin: without the registration, or with it after the node has run, the
    /// gauges are silently absent.
    #[test]
    fn main_registers_the_allocator_stats_source_before_the_node_runs() {
        let main = fn_body(include_str!("freenet.rs"), "fn main() {");
        let line = |statement: &str| {
            main.lines()
                .position(|l| l.trim() == statement)
                .unwrap_or_else(|| panic!("main has no line `{statement}`"))
        };
        assert!(
            line("freenet::set_allocator_stats_source(allocator_stats);")
                < line("match freenet_main() {")
        );
    }

    #[cfg(all(target_os = "linux", target_env = "musl"))]
    #[test]
    fn mimalloc_is_linked_and_handles_multithreaded_allocations() {
        // SAFETY: `mi_version` and `mi_is_in_heap_region` match the C ABI
        // exported by `libmimalloc-sys` / mimalloc v3 `include/mimalloc.h`.
        unsafe extern "C" {
            fn mi_version() -> std::ffi::c_int;
            fn mi_is_in_heap_region(p: *const std::ffi::c_void) -> bool;
        }
        // SAFETY: `mi_version` takes no arguments and returns an integer
        // encoding the linked mimalloc v3 version (e.g. 30302 for v3.3.2).
        let version = unsafe { mi_version() };
        assert!(
            version >= 30000,
            "expected linked mimalloc v3 version >= 30000, got {version}"
        );

        // Verify `#[global_allocator]` routes Rust heap allocations through
        // mimalloc (would return false if `#[global_allocator]` fell back to
        // musl `mallocng`).
        let main_buf = vec![0x5Au8; 4096];
        // SAFETY: `main_buf.as_ptr()` is a valid live heap pointer.
        let main_in_heap = unsafe { mi_is_in_heap_region(main_buf.as_ptr().cast()) };
        assert!(
            main_in_heap,
            "main-thread Vec allocation was not served by mimalloc"
        );
        drop(main_buf);

        // Verify startup THP disable sets PR_GET_THP_DISABLE.
        super::disable_transparent_huge_pages();
        const ZERO: libc::c_ulong = 0;
        // SAFETY: `prctl` is variadic; all four trailing arguments are passed
        // at `c_ulong` width. `PR_GET_THP_DISABLE` queries process THP state.
        let thp_disabled = unsafe { libc::prctl(libc::PR_GET_THP_DISABLE, ZERO, ZERO, ZERO, ZERO) };
        assert_eq!(
            thp_disabled, 1,
            "expected PR_GET_THP_DISABLE == 1 after disable_transparent_huge_pages()"
        );

        let handles: Vec<_> = (0..4)
            .map(|t| {
                std::thread::spawn(move || {
                    let mut bufs: Vec<Vec<u8>> = Vec::with_capacity(64);
                    for i in 0..64usize {
                        let mut v = vec![(t ^ i) as u8; 1024 + (i * 137)];
                        v.resize(4096 + i * 64, 0xA5);
                        // SAFETY: `v.as_ptr()` is a valid live heap pointer.
                        let worker_in_heap = unsafe { mi_is_in_heap_region(v.as_ptr().cast()) };
                        assert!(
                            worker_in_heap,
                            "worker-thread Vec allocation was not served by mimalloc"
                        );
                        bufs.push(v);
                    }
                    bufs.into_iter().map(|v| v.len()).sum::<usize>()
                })
            })
            .collect();
        for h in handles {
            assert!(h.join().expect("allocator thread panicked") > 0);
        }
    }

    #[test]
    fn run_node_wires_tokio_runtime_sizing_and_keep_alive() {
        /// Strip `//` line comments and nested `/* ... */` block comments from
        /// Rust source while preserving newlines and leaving string literals
        /// (normal, byte, c-string, raw `r#"..."#` / `br#"..."#` / `cr#"..."#`)
        /// and character/byte literals (`'"'`, `'\''`, `b'"'`) intact.
        fn strip_rust_comments(src: &str) -> String {
            let bytes = src.as_bytes();
            let mut out = String::with_capacity(src.len());
            let mut i = 0;
            while i < bytes.len() {
                // Line comment: preserve trailing newline.
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                // Nested block comment: preserve newlines so column-0 anchors stay intact.
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    let mut depth = 1usize;
                    i += 2;
                    while i < bytes.len() && depth > 0 {
                        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                            depth += 1;
                            i += 2;
                        } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                            depth -= 1;
                            i += 2;
                        } else {
                            if bytes[i] == b'\n' {
                                out.push('\n');
                            }
                            i += 1;
                        }
                    }
                    continue;
                }
                // Raw string literal: `r`, `br`, or `cr` (not preceded by ident char),
                // followed by zero or more `#` and `"`.
                let prev_is_ident =
                    i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                let raw_prefix_len = if !prev_is_ident && bytes[i] == b'r' {
                    Some(1)
                } else if !prev_is_ident
                    && i + 1 < bytes.len()
                    && (bytes[i] == b'b' || bytes[i] == b'c')
                    && bytes[i + 1] == b'r'
                {
                    Some(2)
                } else {
                    None
                };
                if let Some(plen) = raw_prefix_len {
                    let mut j = i + plen;
                    let mut hashes = 0usize;
                    while j < bytes.len() && bytes[j] == b'#' {
                        hashes += 1;
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j] == b'"' {
                        j += 1; // consume opening quote
                        while j < bytes.len() {
                            if bytes[j] == b'"'
                                && j + 1 + hashes <= bytes.len()
                                && bytes[j + 1..j + 1 + hashes].iter().all(|&b| b == b'#')
                            {
                                j += 1 + hashes;
                                break;
                            }
                            j += 1;
                        }
                        out.push_str(&src[i..j]);
                        i = j;
                        continue;
                    }
                }
                // Normal/byte/c string literal.
                if bytes[i] == b'"' {
                    let start = i;
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\\' && i + 1 < bytes.len() {
                            let next = src[i + 1..].chars().next().unwrap();
                            i += 1 + next.len_utf8();
                            continue;
                        }
                        if bytes[i] == b'"' {
                            i += 1;
                            break;
                        }
                        i += src[i..].chars().next().unwrap().len_utf8();
                    }
                    out.push_str(&src[start..i]);
                    continue;
                }
                // Char or byte literal (avoid consuming lifetime tokens like `'a` or `'static`):
                // a char literal is `'x'`, `'\n'`, `'\x7f'`, `'\u{...}'`, etc.
                if bytes[i] == b'\'' {
                    let mut j = i + 1;
                    let is_char_lit = if j < bytes.len() && bytes[j] == b'\\' {
                        j += 1;
                        if j < bytes.len() {
                            j += src[j..].chars().next().unwrap().len_utf8();
                            while j < bytes.len() && bytes[j] != b'\'' && bytes[j] != b'\n' {
                                j += src[j..].chars().next().unwrap().len_utf8();
                            }
                        }
                        j < bytes.len() && bytes[j] == b'\''
                    } else if j < bytes.len() && bytes[j] != b'\'' && bytes[j] != b'\n' {
                        j += src[j..].chars().next().unwrap().len_utf8();
                        j < bytes.len() && bytes[j] == b'\''
                    } else {
                        false
                    };
                    if is_char_lit {
                        out.push_str(&src[i..=j]);
                        i = j + 1;
                        continue;
                    }
                }

                let ch = src[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
            out
        }

        // Self-checks pinning the comment stripper against char literals, raw strings,
        // and nested block comments.
        assert_eq!(
            strip_rust_comments("let c = '\"'; // comment\n"),
            "let c = '\"'; \n"
        );
        assert_eq!(
            strip_rust_comments(
                "let s = r#\"a \"b\" // not comment\"#; /* /* nested */ */ let x = 1;"
            ),
            "let s = r#\"a \"b\" // not comment\"#;  let x = 1;"
        );
        assert_eq!(
            strip_rust_comments("let s = r\"foo\\\"; // comment\n"),
            "let s = r\"foo\\\"; \n"
        );

        // Strip comments BEFORE slicing `fn_body` so commented-out signatures or
        // column-0 closing braces cannot redirect or truncate the scanned region.
        let cleaned = strip_rust_comments(include_str!("freenet.rs"));
        let body = fn_body(&cleaned, "fn run_node(");
        let flat = squeeze(body);

        assert_eq!(
            flat.matches("letruntime_sizing=config_args.tokio_runtime_sizing();")
                .count(),
            1,
            "run_node must resolve runtime_sizing from config_args.tokio_runtime_sizing() once"
        );
        assert_eq!(
            flat.matches("letruntime_sizing").count(),
            1,
            "run_node must not shadow runtime_sizing"
        );
        assert_eq!(
            flat.matches("runtime_sizing=").count(),
            1,
            "run_node must not reassign runtime_sizing"
        );
        assert_eq!(
            flat.matches("letrt=tokio::runtime::Builder::new_multi_thread()")
                .count(),
            1,
            "run_node must bind rt from tokio::runtime::Builder::new_multi_thread() once"
        );
        assert_eq!(
            flat.matches("new_multi_thread(").count(),
            1,
            "run_node must not construct a second multi-thread Tokio runtime"
        );
        assert_eq!(
            flat.matches("new_current_thread(").count(),
            0,
            "run_node must not construct a current-thread Tokio runtime"
        );
        assert_eq!(
            flat.matches("Runtime::new(").count(),
            0,
            "run_node must not construct an unconfigured Tokio Runtime::new()"
        );
        let builder_call = flat
            .split_once("letrt=tokio::runtime::Builder::new_multi_thread()")
            .expect("run_node must construct a multi-thread Tokio runtime")
            .1;
        let builder_stmt = builder_call
            .split_once(".build()")
            .expect("runtime builder must end with .build()")
            .0;
        assert!(
            !builder_stmt.contains(';') && !builder_stmt.contains('{'),
            "runtime builder must be a single unconditional fluent statement"
        );

        for (method, expected) in [
            (
                ".worker_threads(",
                ".worker_threads(runtime_sizing.worker_threads)",
            ),
            (
                ".max_blocking_threads(",
                ".max_blocking_threads(runtime_sizing.max_blocking_threads)",
            ),
            (
                ".thread_keep_alive(",
                ".thread_keep_alive(runtime_sizing.thread_keep_alive)",
            ),
        ] {
            assert_eq!(
                builder_stmt.matches(method).count(),
                1,
                "runtime builder must call {method} exactly once (no duplicate override)"
            );
            assert!(
                builder_stmt.contains(expected),
                "runtime builder must wire {expected}"
            );
        }
    }

    #[test]
    fn build_info_subcommand_parses_and_does_not_clear_auto_update_opt_out() {
        use clap::{CommandFactory, Parser};
        use std::ffi::OsString;

        let parser = super::Cli::command();
        let build_info_cmd = parser
            .get_subcommands()
            .find(|c| c.get_name() == "build-info")
            .expect("hidden build-info subcommand must appear in parser.get_subcommands()");
        assert!(
            build_info_cmd.is_hide_set(),
            "build-info must stay hidden from everyday --help output"
        );
        let subcommands: Vec<String> = parser
            .get_subcommands()
            .flat_map(|c| std::iter::once(c.get_name()).chain(c.get_all_aliases()))
            .map(str::to_string)
            .collect();

        let argv: Vec<OsString> = ["freenet", "build-info"]
            .into_iter()
            .map(OsString::from)
            .collect();
        assert!(
            !super::commands::auto_update::is_node_start_without_opt_out(&argv, &subcommands),
            "freenet build-info must not clear the auto-update opt-out record"
        );

        let cli = super::Cli::try_parse_from(["freenet", "build-info"])
            .expect("freenet build-info must parse cleanly");
        assert!(matches!(cli.command, Some(super::Command::BuildInfo)));

        let out = super::format_build_info_output(
            "0.2.174",
            "abc123def456",
            "-dirty",
            "2026-12-09T00:00:00Z",
            freenet::TESTING_FEATURE,
            freenet::TESTING_FEATURE_MARKER,
        );
        assert!(out.lines().any(|l| l == "version=0.2.174"), "{out}");
        assert!(
            out.lines().any(|l| l == "git_commit=abc123def456-dirty"),
            "{out}"
        );
        assert!(
            out.lines()
                .any(|l| l == "build_timestamp=2026-12-09T00:00:00Z"),
            "{out}"
        );
        let expected_testing = format!("testing={}", cfg!(feature = "testing"));
        assert!(
            out.lines().any(|l| l == expected_testing),
            "build-info output missing `{expected_testing}`:\n{out}"
        );
        let expected_marker = format!("marker={}", freenet::TESTING_FEATURE_MARKER);
        assert!(
            out.lines().any(|l| l == expected_marker),
            "build-info output missing `{expected_marker}`:\n{out}"
        );
    }
}
