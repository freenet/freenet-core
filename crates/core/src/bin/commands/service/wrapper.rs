use anyhow::{Context, Result};
use freenet::simulation::{RealTime, TimeSource};
use std::path::Path;

#[cfg(target_os = "macos")]
use super::cli_symlinks::{launch_evidence, macos_ensure_cli_symlinks};
#[cfg(target_os = "macos")]
use super::launch_at_login::macos_launch_at_login_startup;
#[cfg(any(target_os = "windows", target_os = "macos"))]
use super::single_instance::{AcquireWrapperLockOutcome, acquire_wrapper_single_instance_lock};

#[cfg(any(target_os = "windows", target_os = "macos"))]
use super::single_instance::FIRST_RUN_OPENER_SPAWNED;

#[cfg(any(target_os = "windows", target_os = "macos"))]
use super::DASHBOARD_URL;
#[cfg(any(target_os = "windows", target_os = "macos"))]
use super::open_url_in_browser;
// First-run marker helpers + dashboard reachability probe live in the parent
// `service` module; the first-run onboarding opener below references them.
use super::{
    SENTINEL_RESTART, SENTINEL_STOP, WRAPPER_EXIT_ALREADY_RUNNING, WRAPPER_EXIT_PORT_IN_USE,
    WRAPPER_EXIT_UPDATE_NEEDED, WRAPPER_INITIAL_BACKOFF_SECS, WRAPPER_MAX_BACKOFF_SECS,
    WRAPPER_MAX_CONSECUTIVE_FAILURES, WRAPPER_MAX_PORT_CONFLICT_KILLS,
    WRAPPER_MIN_HEALTHY_RUNTIME_SECS,
};
#[cfg(any(target_os = "windows", target_os = "macos"))]
use super::{
    dashboard_port_is_listening, first_run_marker_path, is_first_run_at, mark_first_run_complete_at,
};

/// Set by the Unix SIGTERM/SIGINT handler when the wrapper process itself is
/// asked to stop (#5228). Distinguished from an unexpected child-only exit 0.
pub(super) static WRAPPER_SHUTDOWN_REQUESTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Grace period after forwarding SIGTERM to the child before escalating to
/// SIGKILL (#5228). Shorter than launchd's documented 20s default
/// `ExitTimeOut`, so the wrapper finishes the stop itself instead of being
/// SIGKILLed with the node still running. A node still draining client
/// operations by then (its own limit is 30s by default) is cut short.
#[cfg(unix)]
pub(super) const WRAPPER_CHILD_STOP_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(12);

/// Returns true once the wrapper process itself has received a shutdown signal.
pub(super) fn wrapper_shutdown_requested() -> bool {
    WRAPPER_SHUTDOWN_REQUESTED.load(std::sync::atomic::Ordering::Acquire)
}

#[cfg(unix)]
extern "C" fn handle_wrapper_shutdown_signal(_sig: libc::c_int) {
    WRAPPER_SHUTDOWN_REQUESTED.store(true, std::sync::atomic::Ordering::Release);
}

/// Install async-signal-safe SIGTERM/SIGINT handlers so the wrapper process
/// distinguishes its own shutdown from an unexpected child-only exit 0 and
/// cleanly stops its child before exiting (#5228).
#[cfg(unix)]
pub(super) fn install_wrapper_signal_handlers() {
    // SAFETY: `handle_wrapper_shutdown_signal` only performs a lock-free
    // atomic store (async-signal-safe). Zeroing `libc::sigaction`, clearing
    // `sa_mask`, and setting `SA_RESTART` is standard POSIX signal setup.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_wrapper_shutdown_signal as *const () as libc::sighandler_t;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
    }
}

#[cfg(not(unix))]
fn install_wrapper_signal_handlers() {}

#[cfg(unix)]
pub(super) fn stop_child_gracefully(child: &mut std::process::Child, log_dir: &Path) {
    stop_child_gracefully_with_timeout(child, log_dir, WRAPPER_CHILD_STOP_TIMEOUT);
}

#[cfg(not(unix))]
fn stop_child_gracefully(child: &mut std::process::Child, _log_dir: &Path) {
    child.kill().ok();
    child.wait().ok();
}

/// Forward SIGTERM to `child`, wait up to `timeout` for it to exit cleanly,
/// and escalate to SIGKILL if it is still running (#5228).
#[cfg(unix)]
pub(super) fn stop_child_gracefully_with_timeout(
    child: &mut std::process::Child,
    log_dir: &Path,
    timeout: std::time::Duration,
) {
    // If the child has already exited, reap it without signaling a potentially
    // recycled PID.
    if let Ok(Some(_)) = child.try_wait() {
        return;
    }

    let pid = child.id();
    if let Ok(raw_pid) = libc::pid_t::try_from(pid) {
        if raw_pid > 0 {
            // SAFETY: `child` has not been reaped yet (`try_wait` returned
            // `Ok(None)`), so `raw_pid` still refers to our direct child and
            // cannot have been recycled by the OS.
            unsafe {
                libc::kill(raw_pid, libc::SIGTERM);
            }
        }
    }

    let clock = RealTime::new();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) => {
                let remaining = timeout.saturating_sub(clock.now());
                if remaining.is_zero() {
                    break;
                }
                std::thread::sleep(remaining.min(std::time::Duration::from_millis(50)));
            }
            Err(_) => break,
        }
    }

    let timeout_desc = if timeout.subsec_nanos() == 0 {
        format!("{}s", timeout.as_secs())
    } else {
        format!("{:.2}s", timeout.as_secs_f64())
    };
    log_wrapper_event(
        log_dir,
        &format!(
            "Child pid={pid} did not exit within {timeout_desc} after SIGTERM; sending SIGKILL"
        ),
    );
    child.kill().ok();
    child.wait().ok();
}

/// Spawn a short-lived thread that waits for the dashboard HTTP server to
/// come up, then opens it in the browser and writes the first-run marker.
/// The thread gives up after a generous timeout. If the daemon is crashing
/// repeatedly we'd rather skip first-run and retry next launch than open
/// a "connection refused" page in the user's browser.
///
/// Caller is responsible for gating on `FIRST_RUN_OPENER_SPAWNED` so we
/// don't start more than one opener per process lifetime.
#[cfg(any(target_os = "windows", target_os = "macos"))]
fn spawn_first_run_dashboard_opener(log_dir: &Path) {
    // Import locally so we use the unqualified `Instant::now()` form. Wall-
    // clock time is correct here: this is tray/CLI onboarding, not sim-
    // reachable core code, and the deadline is about what the user's
    // patience will tolerate. See `crates/core/src/bin/freenet.rs` for
    // similar bin-side wall-clock usage.
    use std::time::{Duration, Instant};

    let log_dir = log_dir.to_path_buf();
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if dashboard_port_is_listening() {
                open_url_in_browser(DASHBOARD_URL);
                if let Some(marker) = first_run_marker_path() {
                    match mark_first_run_complete_at(&marker) {
                        Ok(()) => {
                            log_wrapper_event(&log_dir, "First-run onboarding: dashboard opened")
                        }
                        Err(e) => log_wrapper_event(
                            &log_dir,
                            &format!("Failed to write first-run marker: {e}"),
                        ),
                    }
                }
                return;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        log_wrapper_event(
            &log_dir,
            "First-run dashboard open skipped: dashboard never became reachable",
        );
    });
}

/// Number of consecutive *identical* failures (same exit code + same detected
/// cause, e.g. repeated exit 43 against a held port) before the wrapper
/// surfaces a "stuck" signal to the operator (#4382).
///
/// Rationale for N = 3: a single failure is noise (a transient port race, a
/// one-off crash), and two could still be an unlucky double. By the third
/// identical failure the wrapper is demonstrably looping on the *same* cause
/// rather than making progress — the signature of the #3967 stale-orphan wedge,
/// where the wrapper repeatedly loses the port to a detached old binary and
/// exits 43 every cycle. Three is low enough to surface the problem within a
/// couple of backoff intervals (tens of seconds, not the ~50-failure give-up
/// horizon) yet high enough to avoid crying wolf on transient blips.
pub(super) const WRAPPER_STUCK_NOTIFY_THRESHOLD: u32 = 3;

/// File name (under the log directory) where the wrapper records a stuck-loop
/// status (failure count + last error). This is groundwork: the homepage
/// banner reader is not yet wired (tracked as a follow-up to #4382), so the
/// operator-facing signals delivered today are the cross-platform log line and
/// the macOS osascript notification. The file lets a future banner surface the
/// stuck state even when the served node is a stale orphan (dovetails with the
/// #4289 version-mismatch banner).
pub(super) const STUCK_STATUS_FILE_NAME: &str = "wrapper-stuck-status.json";

/// File name (under the log directory) where the wrapper persists a
/// *cross-process* identical-failure streak (#4382). On Unix, exit 43
/// (`WRAPPER_EXIT_ALREADY_RUNNING`) now attempts a bounded in-process orphan
/// reap first (#5577), so in-process retries accumulate via the in-memory
/// streak. When exit 43 still terminates the wrapper process (`WrapperAction::Exit`,
/// e.g. on Windows or when a non-orphan holder is running and launchd relaunches
/// `service run-wrapper` fresh), disk persistence lets consecutive exit-43
/// relaunches accumulate across wrapper lifetimes.
pub(super) const STUCK_STREAK_FILE_NAME: &str = "wrapper-stuck-streak.json";

/// TTL for the persisted cross-process streak file (#4382). If the last update
/// is older than this, the streak is considered stale and reset to a fresh
/// episode rather than counting an ancient failure toward the threshold. This
/// honours the GC/TTL discipline (AGENTS.md "WHEN writing cleanup/GC logic"):
/// the persisted counter must not be able to trigger forever off a stale file.
/// One hour comfortably spans the exit-43 relaunch cadence (launchd relaunches
/// within seconds) while preventing a days-old file from instantly tripping the
/// detector after an unrelated later failure.
pub(super) const STUCK_STREAK_TTL_SECS: u64 = 3600;

/// Distinguishing signature of a wrapper failure: the child exit code plus
/// whether it was detected as a port conflict. Two failures with the same
/// signature are "identical" for the purpose of the stuck-loop detector
/// (#4382) — the wrapper is looping on the same cause rather than making
/// progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FailureSignature {
    pub(super) exit_code: i32,
    pub(super) is_port_conflict: bool,
}

/// State for the wrapper backoff state machine.
#[derive(Debug, Clone)]
pub(super) struct WrapperState {
    pub(super) backoff_secs: u64,
    pub(super) consecutive_failures: u32,
    pub(super) port_conflict_kills: u32,
    /// Separate bounded counter for exit-43 orphan reap attempts (#5577) so
    /// generic port-conflict retries cannot cause exit 43 to skip reaping or
    /// alter Windows exit-43 defer behavior.
    pub(super) exit_43_reap_attempts: u32,
    /// Signature of the most recent failure, used to count *identical*
    /// repeats (#4382). `None` before the first failure or after a success
    /// resets the streak.
    pub(super) last_failure_signature: Option<FailureSignature>,
    /// How many times in a row the same `last_failure_signature` has
    /// occurred (1 on first occurrence of a signature).
    pub(super) identical_failure_streak: u32,
    /// Set once the stuck notification has fired for the current streak so
    /// the wrapper surfaces the problem once per stuck episode, not on every
    /// subsequent identical failure.
    pub(super) stuck_notified: bool,
    /// Transient flag set by the most recent `next_wrapper_action` call when
    /// that call's failure pushed the identical-failure streak across
    /// `WRAPPER_STUCK_NOTIFY_THRESHOLD`. The loop reads it to fire the
    /// stuck notification + status-file write exactly once per episode.
    pub(super) stuck_just_crossed: bool,
    /// Transient flag set by the most recent `next_wrapper_action` call when
    /// that call's failure had a *different* signature than the previous one
    /// (a fresh episode started). The loop reads it to clear a stale status
    /// file written for the prior cause, so the homepage banner doesn't show
    /// the wrong recovery hint when the failure cause changes mid-loop (#4382
    /// review MINOR).
    pub(super) signature_changed: bool,
}

impl WrapperState {
    pub(super) fn new() -> Self {
        Self {
            backoff_secs: WRAPPER_INITIAL_BACKOFF_SECS,
            consecutive_failures: 0,
            port_conflict_kills: 0,
            exit_43_reap_attempts: 0,
            last_failure_signature: None,
            identical_failure_streak: 0,
            stuck_notified: false,
            stuck_just_crossed: false,
            signature_changed: false,
        }
    }

    /// Record a failure with the given signature and update the
    /// identical-failure streak. Returns `true` exactly once per stuck
    /// episode: on the failure that first reaches
    /// `WRAPPER_STUCK_NOTIFY_THRESHOLD` consecutive identical failures, so the
    /// caller can surface the stuck signal a single time rather than on every
    /// repeat.
    pub(super) fn record_failure_signature(&mut self, sig: FailureSignature) -> bool {
        if self.last_failure_signature == Some(sig) {
            self.identical_failure_streak = self.identical_failure_streak.saturating_add(1);
        } else {
            // A different failure cause starts a fresh episode. Flag it so the
            // loop clears any stale status file written for the prior cause
            // (#4382 review MINOR); only flag a *change*, not the very first
            // failure (None -> Some), where there is no stale file to clear.
            if self.last_failure_signature.is_some() {
                self.signature_changed = true;
            }
            self.last_failure_signature = Some(sig);
            self.identical_failure_streak = 1;
            self.stuck_notified = false;
        }
        if self.identical_failure_streak >= WRAPPER_STUCK_NOTIFY_THRESHOLD && !self.stuck_notified {
            self.stuck_notified = true;
            return true;
        }
        false
    }

    /// Reset the identical-failure streak after a clean run / successful
    /// update so a later failure starts a fresh episode.
    pub(super) fn reset_failure_streak(&mut self) {
        self.last_failure_signature = None;
        self.identical_failure_streak = 0;
        self.stuck_notified = false;
        self.stuck_just_crossed = false;
        self.signature_changed = false;
    }
}

/// Action the wrapper should take after the child process exits.
#[derive(Debug, PartialEq)]
pub(super) enum WrapperAction {
    /// Run update, then relaunch.
    Update,
    /// Exit the wrapper cleanly.
    Exit,
    /// Kill stale processes and retry immediately.
    KillAndRetry,
    /// An orphaned node was already reaped on exit 43; wait briefly and relaunch (#5577).
    RetryAfterOrphanReap,
    /// Wait (with jitter) then relaunch.
    BackoffAndRelaunch { secs: u64 },
}

/// When the child that just exited ran long enough to have been healthy, clear
/// the failure count toward `WRAPPER_MAX_CONSECUTIVE_FAILURES` (as the macOS
/// launchd script does), partial `port_conflict_kills`, and the backoff.
/// Without it the count only reset on a successful update, so a node that runs
/// for days and fails one update a day (a #3934 lockout retry, or an AV-locked
/// binary) walked to the limit and the wrapper gave up for good.
///
/// The identical-failure streak is deliberately LEFT ALONE: the same failure
/// after every healthy run (a version that dies after ten minutes, the same
/// install failing day after day) is exactly the "stuck" condition that
/// streak exists to report, and hiding it would hide a node stuck on an old
/// version.
///
/// `runtime_secs` must be the child's own runtime, measured when it exited,
/// not including the post-exit update: a quick crash followed by a slow failed
/// update is not a healthy run.
pub(super) fn note_child_runtime(state: &mut WrapperState, runtime_secs: u64) {
    if runtime_secs >= WRAPPER_MIN_HEALTHY_RUNTIME_SECS {
        state.consecutive_failures = 0;
        state.port_conflict_kills = 0;
        state.exit_43_reap_attempts = 0;
        state.backoff_secs = WRAPPER_INITIAL_BACKOFF_SECS;
    }
}

/// The first crash count at which the wrapper tries an update itself
/// ([`crash_update_due`], #6152).
const CRASH_UPDATE_FIRST_AT: u32 = 3;

/// Whether the wrapper tries `freenet update` itself after this many
/// consecutive failures: at 3, 6, 12, 24 and 48, so at most five attempts
/// before the wrapper gives up at [`WRAPPER_MAX_CONSECUTIVE_FAILURES`], each
/// inside one backoff wait. A crash loop whose every run dies before the
/// node's own update check otherwise never updates, so a release that fixes
/// the crash cannot reach it (#6152). The attempts do not reset the failure
/// count: the give-up limit still holds.
pub(super) fn crash_update_due(consecutive_failures: u32) -> bool {
    consecutive_failures >= CRASH_UPDATE_FIRST_AT
        && consecutive_failures % CRASH_UPDATE_FIRST_AT == 0
        && (consecutive_failures / CRASH_UPDATE_FIRST_AT).is_power_of_two()
}

/// What [`update_command`] puts in [`POST_STOP_EXIT_CODE_ENV_VAR`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PostStopEnv {
    /// Unset: manual / tray "Check for Updates" runs, which are not
    /// supervisor restarts (so `post_stop_status_present()` is false and
    /// `--disable-auto-update` / the supervised byte budget do not apply,
    /// and `post_stop_status_from_env()` is `None` so rollback is untouched).
    #[cfg_attr(
        not(any(target_os = "windows", target_os = "macos", test)),
        allow(dead_code)
    )]
    Unset,
    /// Set to `""` (empty string): a supervised periodic check during an
    /// "already in use" port-conflict loop (#6877; same precedent as
    /// `runit.rs` #6889 and `scripts/install.sh`). `post_stop_status_present()`
    /// is true (preserving `--disable-auto-update` #6664 and the supervised
    /// download budget #5799), while `post_stop_status_from_env()` is `None`
    /// (skipping `handle_post_stop`, so probation/rollback is never charged
    /// and the `PortInUse` early-return does not skip the release check).
    SupervisedNoCrash,
    /// Set to the child's exit code: post-stop auto-update (exit 42),
    /// probation exit 46, probation crash, or ordinary crash-loop update.
    ExitCode(i32),
}

/// Whether the backoff after this exit runs a crash-loop update attempt
/// ([`crash_update_due`]), and what [`PostStopEnv`] it passes to
/// `freenet update`.
///
/// Never after exit 0, exit 43 (already running), exit 42 (already ran its
/// update), exit 47 (a non-Freenet holder on the client API port, which an
/// update cannot dislodge), or a probation crash (already ran its rollback
/// check).
///
/// On an "already in use" port-conflict loop (`is_port_conflict`, #6877),
/// runs on the same bounded 3, 6, 12, 24, 48 schedule with
/// [`PostStopEnv::SupervisedNoCrash`] (`FREENET_POST_STOP_EXIT_CODE=""`),
/// keeping the supervised opt-out and download budget without counting a
/// probation crash (#3967, #4073). On an ordinary crash, forwards
/// [`PostStopEnv::ExitCode`].
pub(super) fn crash_update_wanted(
    exit_code: i32,
    is_port_conflict: bool,
    probation_crash: bool,
    consecutive_failures: u32,
) -> Option<PostStopEnv> {
    if exit_code == 0
        || exit_code == WRAPPER_EXIT_ALREADY_RUNNING
        || exit_code == WRAPPER_EXIT_UPDATE_NEEDED
        || exit_code == WRAPPER_EXIT_PORT_IN_USE
        || probation_crash
        || !crash_update_due(consecutive_failures)
    {
        return None;
    }
    if is_port_conflict {
        Some(PostStopEnv::SupervisedNoCrash)
    } else {
        Some(PostStopEnv::ExitCode(exit_code))
    }
}

/// The longest a crash-loop update attempt may hold the relaunch. Past it the
/// wrapper stops `freenet update` and relaunches the node: the attempt is an
/// extra chance to update, and must never keep the node down.
const CRASH_UPDATE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// What the wrapper does after a crash-loop update attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CrashLoopUpdateNext {
    /// The binary on disk was replaced: re-exec the wrapper from it.
    RestartWrapper,
    /// The macOS app's bundle updater was staged (exit 44). It waits for this
    /// process to exit before it swaps the bundle, so the wrapper exits, as the
    /// other wrapper update paths do. Relaunching instead would make the
    /// updater time out and delete the staged bundle.
    ExitForBundleUpdater,
    /// Nothing was installed (skipped, no release, failed or stopped at
    /// [`CRASH_UPDATE_TIMEOUT`]): go on with the backoff and relaunch.
    Relaunch,
}

/// [`CrashLoopUpdateNext`] after an attempt stopped at [`CRASH_UPDATE_TIMEOUT`].
/// `freenet update` replaces the binary before its slower last steps (the
/// service-file update, the fdev download), so a stop can come after a
/// successful install. The wrapper must then re-exec: on Windows the running
/// wrapper's image is the moved-aside `freenet.old`, and every update it ran
/// later would fail to remove that file and count toward the lockout.
pub(super) fn crash_loop_update_after_stop(replaced: bool) -> CrashLoopUpdateNext {
    if replaced {
        CrashLoopUpdateNext::RestartWrapper
    } else {
        crash_loop_update_next(None)
    }
}

/// [`CrashLoopUpdateNext`] for an attempt's outcome; `None` when the attempt
/// was skipped.
pub(super) fn crash_loop_update_next(
    outcome: Option<super::super::update::UpdateSubprocessOutcome>,
) -> CrashLoopUpdateNext {
    use super::super::update::UpdateSubprocessOutcome;
    match outcome {
        Some(UpdateSubprocessOutcome::BinaryReplaced) => CrashLoopUpdateNext::RestartWrapper,
        Some(UpdateSubprocessOutcome::BundleUpdateStaged) => {
            CrashLoopUpdateNext::ExitForBundleUpdater
        }
        Some(
            UpdateSubprocessOutcome::AlreadyUpToDate
            | UpdateSubprocessOutcome::OtherFailure
            | UpdateSubprocessOutcome::SpawnFailed,
        )
        | None => CrashLoopUpdateNext::Relaunch,
    }
}

/// One bounded loop update attempt ([`crash_update_due`]): claim the attempt
/// as the node does (a locked-out node spends its daily retry here, even when
/// no release is found, or skips if it is spent), run `freenet update` with
/// `post_stop_env` (the crash's exit code on a crash loop, or
/// [`PostStopEnv::SupervisedNoCrash`] on a port-conflict loop so probation is
/// not charged, #6877) for at most [`CRASH_UPDATE_TIMEOUT`], and drive the
/// failure counter as every other wrapper update path does. A failed, skipped
/// or stopped attempt changes nothing else: the wrapper goes on with its
/// backoff and relaunch. `updating` runs just before the update starts (the
/// tray's "updating" status); a skipped attempt does not call it.
pub(super) fn crash_loop_update(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
    failures: u32,
    updating: impl FnOnce(),
) -> BoundedUpdateRun {
    if let Err(reason) = super::super::auto_update::claim_update_attempt() {
        log_wrapper_event(
            log_dir,
            &format!("{failures} consecutive failures; update check skipped: {reason}"),
        );
        return BoundedUpdateRun {
            next: crash_loop_update_next(None),
            took: std::time::Duration::ZERO,
        };
    }
    log_wrapper_event(
        log_dir,
        &format!("{failures} consecutive failures; checking for an update before relaunching..."),
    );
    let after = match post_stop_env {
        PostStopEnv::SupervisedNoCrash => "a port-conflict loop",
        PostStopEnv::Unset | PostStopEnv::ExitCode(_) => "a crash loop",
    };
    run_bounded_update(exe_path, log_dir, post_stop_env, after, updating)
}

/// What a wrapper update run decided, and how long it took, which the caller
/// takes off its next backoff wait so the update does not lengthen it.
pub(super) struct BoundedUpdateRun {
    pub(super) next: CrashLoopUpdateNext,
    pub(super) took: std::time::Duration,
}

/// Run `freenet update` with `post_stop_env`, for at most
/// [`CRASH_UPDATE_TIMEOUT`], drive the failure counter as every other wrapper
/// update path does, and say what the wrapper does next. Shared by the
/// crash-loop / port-conflict attempt ([`crash_loop_update`]) and the exit-46
/// probation update ([`probation_update_after_task_end`]) so the two cannot
/// drift. `after` names the path in the log ("a crash loop", "the update task
/// ended").
///
/// `updating` runs first (the tray's "updating" status). The time the run
/// took is returned for the caller to take off its backoff wait.
fn run_bounded_update(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
    after: &str,
    updating: impl FnOnce(),
) -> BoundedUpdateRun {
    updating();
    let clock = RealTime::new();
    let next = bounded_update_next(exe_path, log_dir, post_stop_env, after);
    BoundedUpdateRun {
        next,
        took: clock.now(),
    }
}

/// The body of [`run_bounded_update`]: the bounded `freenet update`, the
/// failure counter, and the decision. A run stopped at the limit goes through
/// [`crash_loop_update_after_stop`], so an install that finished before the
/// stop still re-execs the wrapper.
fn bounded_update_next(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
    after: &str,
) -> CrashLoopUpdateNext {
    let result = match spawn_update_command_bounded(
        exe_path,
        log_dir,
        post_stop_env,
        CRASH_UPDATE_TIMEOUT,
    ) {
        BoundedUpdate::Finished(result) => result,
        BoundedUpdate::Stopped { replaced } => {
            if wrapper_shutdown_requested() {
                // The caller's next wait or respawn sees the flag and exits.
                log_wrapper_event(log_dir, "Wrapper shutdown requested, stopped the update");
                return CrashLoopUpdateNext::Relaunch;
            }
            log_wrapper_event(
                log_dir,
                &format!(
                    "Update did not finish within {}s; stopped it. {}",
                    CRASH_UPDATE_TIMEOUT.as_secs(),
                    if replaced {
                        "The binary had already been replaced, restarting wrapper..."
                    } else {
                        "Nothing installed, continuing the backoff"
                    }
                ),
            );
            return crash_loop_update_after_stop(replaced);
        }
    };
    let outcome = super::super::update::classify_update_subprocess(&result);
    match super::super::update::update_counter_action(outcome) {
        super::super::update::UpdateCounterAction::Clear => {
            super::super::auto_update::clear_update_failures();
        }
        super::super::update::UpdateCounterAction::Record => {
            super::super::auto_update::record_update_failure();
        }
        super::super::update::UpdateCounterAction::NoChange => {}
    }
    let next = crash_loop_update_next(Some(outcome));
    log_wrapper_event(
        log_dir,
        &match next {
            CrashLoopUpdateNext::RestartWrapper => {
                format!("Update installed after {after}, restarting wrapper...")
            }
            CrashLoopUpdateNext::ExitForBundleUpdater => {
                format!("Bundle update staged after {after}; exiting for updater")
            }
            CrashLoopUpdateNext::Relaunch => {
                "No update installed; continuing the backoff".to_string()
            }
        },
    );
    next
}

/// Whether a child exit takes the probation path: a non-graceful exit other
/// than "already running" (43), "update needed" (42, handled on its own) or a
/// port conflict, while an unexpired probation marker exists (#4073, #6667).
pub(super) fn is_probation_crash(
    exit_code: i32,
    is_port_conflict: bool,
    probation_live: bool,
) -> bool {
    exit_code != 0
        && exit_code != WRAPPER_EXIT_ALREADY_RUNNING
        && exit_code != WRAPPER_EXIT_PORT_IN_USE
        && exit_code != WRAPPER_EXIT_UPDATE_NEEDED
        && !is_port_conflict
        && probation_live
}

/// The wrapper-log line for a non-graceful exit during update probation.
/// Exit 46 (the update-check task died, #5974) is not a crash for the
/// rollback, so it is not logged as one.
pub(super) fn probation_stop_log_line(exit_code: i32) -> String {
    if exit_code == super::super::auto_update::EXIT_CODE_UPDATE_TASK_ENDED {
        format!(
            "Update task ended (exit {exit_code}) during update probation; not a crash, \
             checking for an update..."
        )
    } else {
        format!("Crash (exit {exit_code}) during update probation; checking crash-loop rollback...")
    }
}

/// The update run for exit 46 during probation: `freenet update` with the
/// exit code forwarded, which takes the ordinary update flow for it, through
/// [`run_bounded_update`] like a crash-loop attempt (bounded, since unlike a
/// crash it can download a release). It does not claim the daily retry: the
/// probation update path never has.
///
/// It runs after every exit 46 while an unexpired probation marker exists
/// ([`is_probation_crash`]). The run itself clears a marker for another
/// version (`rollback::handle_post_stop_at`, any stop status, #6667), and the
/// gate ignores one past `PROBATION_MAX_AGE_SECS`, so a release that exits 46
/// before it commits repeats this for about an hour after its install time. A
/// marker dated up to a day in the future (clock skew) stays live until the
/// clock reaches its install time plus that hour, so up to about 25 hours.
/// What bounds the
/// GitHub and download cost meanwhile is the updater's own limits: the install
/// poll bucket, the daily download budget (#5799) and the install cooldown.
fn probation_update_after_task_end(
    exe_path: &Path,
    log_dir: &Path,
    exit_code: i32,
    updating: impl FnOnce(),
) -> BoundedUpdateRun {
    run_bounded_update(
        exe_path,
        log_dir,
        PostStopEnv::ExitCode(exit_code),
        "the update task ended",
        updating,
    )
}

/// Outcome of attempting a Unix orphan reap on exit 43 (#5577).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// Only the Unix loop constructs the reap variants.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) enum Exit43ReapOutcome {
    /// At least one orphaned node was signaled and reaped.
    Reaped,
    /// Completed normally and no eligible orphan existed (supervised or user-run holder).
    NoOrphan,
    /// macOS `launchctl list` failed/timed out while a candidate existed (spared safely).
    GuardFailed,
    /// Reap was interrupted by tray Quit; wrapper must exit cleanly.
    Aborted,
}

/// Whether the Unix wrapper loop should attempt an orphan reap on exit 43
/// (`WRAPPER_EXIT_ALREADY_RUNNING`) before deciding to exit or back off
/// (#5577). Uses its own counter bounded by `WRAPPER_MAX_PORT_CONFLICT_KILLS`
/// so a perpetually respawning or unkillable orphan cannot spin without
/// backoff, while generic port-conflict kills never interfere with exit 43.
pub(super) fn should_reap_orphan_on_exit_43(state: &WrapperState) -> bool {
    state.exit_43_reap_attempts < WRAPPER_MAX_PORT_CONFLICT_KILLS
}

/// Pure state-machine transition for child exit 43 (`WRAPPER_EXIT_ALREADY_RUNNING`),
/// mirroring the macOS launchd wrapper (#3967, #5577):
/// - Records `FailureSignature { exit_code: 43, is_port_conflict: true }`.
/// - `Exit43ReapOutcome::Reaped` (below budget): increments `exit_43_reap_attempts`,
///   resets initial backoff when `consecutive_failures == 0`, and returns
///   [`WrapperAction::RetryAfterOrphanReap`].
/// - `Exit43ReapOutcome::GuardFailed`: spares candidates and backs off
///   exponentially via [`WrapperAction::BackoffAndRelaunch`] (never exits 0 on
///   a transient `launchctl` failure).
/// - Budget exhausted (`exit_43_reap_attempts >= WRAPPER_MAX_PORT_CONFLICT_KILLS`):
///   increments `consecutive_failures`, resets `exit_43_reap_attempts`, and backs
///   off exponentially via [`WrapperAction::BackoffAndRelaunch`].
/// - `Exit43ReapOutcome::NoOrphan` (below budget): defers cleanly via
///   [`WrapperAction::Exit`].
pub(super) fn next_wrapper_action_after_exit_43(
    state: &mut WrapperState,
    outcome: Exit43ReapOutcome,
) -> WrapperAction {
    state.stuck_just_crossed = false;
    state.signature_changed = false;
    let sig = FailureSignature {
        exit_code: WRAPPER_EXIT_ALREADY_RUNNING,
        is_port_conflict: true,
    };
    state.stuck_just_crossed = state.record_failure_signature(sig);

    let budget_available = state.exit_43_reap_attempts < WRAPPER_MAX_PORT_CONFLICT_KILLS;
    match (outcome, budget_available) {
        (Exit43ReapOutcome::Reaped, true) => {
            state.exit_43_reap_attempts += 1;
            if state.consecutive_failures == 0 {
                state.backoff_secs = WRAPPER_INITIAL_BACKOFF_SECS;
            }
            WrapperAction::RetryAfterOrphanReap
        }
        (Exit43ReapOutcome::GuardFailed, _) => {
            state.consecutive_failures += 1;
            let secs = state.backoff_secs;
            state.backoff_secs = (state.backoff_secs * 2).min(WRAPPER_MAX_BACKOFF_SECS);
            WrapperAction::BackoffAndRelaunch { secs }
        }
        (
            Exit43ReapOutcome::Reaped | Exit43ReapOutcome::NoOrphan | Exit43ReapOutcome::Aborted,
            false,
        ) => {
            state.consecutive_failures += 1;
            state.exit_43_reap_attempts = 0;
            let secs = state.backoff_secs;
            state.backoff_secs = (state.backoff_secs * 2).min(WRAPPER_MAX_BACKOFF_SECS);
            WrapperAction::BackoffAndRelaunch { secs }
        }
        // `resolve_exit_43_action` returns early on `Aborted`; listed for exhaustiveness.
        (Exit43ReapOutcome::NoOrphan | Exit43ReapOutcome::Aborted, true) => WrapperAction::Exit,
    }
}

/// Orchestrate exit-43 handling in `run_wrapper_loop`: calls `reap` only when
/// `should_reap_orphan_on_exit_43(state)` is true, returns `None` when the reap
/// was aborted by tray Quit, and otherwise advances the exit-43 state machine
/// (#5577). Extracted for direct regression testing of the loop wiring.
pub(super) fn resolve_exit_43_action(
    state: &mut WrapperState,
    reap: impl FnOnce() -> Exit43ReapOutcome,
) -> Option<WrapperAction> {
    if should_reap_orphan_on_exit_43(state) {
        let outcome = reap();
        if outcome == Exit43ReapOutcome::Aborted {
            return None;
        }
        Some(next_wrapper_action_after_exit_43(state, outcome))
    } else {
        Some(next_wrapper_action_after_exit_43(
            state,
            Exit43ReapOutcome::NoOrphan,
        ))
    }
}

/// Map a Unix [`super::purge::ReapSummary`] into an [`Exit43ReapOutcome`].
#[cfg(unix)]
pub(super) fn classify_exit_43_reap_summary(
    summary: &super::purge::ReapSummary,
) -> Exit43ReapOutcome {
    if summary.aborted {
        Exit43ReapOutcome::Aborted
    } else if summary.signaled > 0 {
        Exit43ReapOutcome::Reaped
    } else if summary.launchd_query_failed {
        Exit43ReapOutcome::GuardFailed
    } else {
        Exit43ReapOutcome::NoOrphan
    }
}

/// Whether the wrapper loop should persist a cross-process stuck-streak entry
/// on disk (#4382, #5577). Only runs when exit 43 is actually terminating the
/// wrapper (`WrapperAction::Exit`) AND the in-process stuck notification did
/// not already fire on this same exit (avoiding double-counting or double
/// notification).
pub(super) fn should_persist_exit_43_streak(
    exit_code: i32,
    action: &WrapperAction,
    stuck_just_crossed: bool,
) -> bool {
    exit_code == WRAPPER_EXIT_ALREADY_RUNNING
        && matches!(action, WrapperAction::Exit)
        && !stuck_just_crossed
}

/// Build the stuck-wrapper status record for an in-process threshold crossing.
/// Exit 43 (`WRAPPER_EXIT_ALREADY_RUNNING`) is always classified as a port
/// conflict even when child stderr did not contain `"already in use"`.
pub(super) fn stuck_status_for_exit(
    exit_code: i32,
    is_port_conflict: bool,
    streak: u32,
) -> StuckWrapperStatus {
    StuckWrapperStatus::new(
        exit_code,
        is_port_conflict || exit_code == WRAPPER_EXIT_ALREADY_RUNNING,
        streak,
    )
}

/// Pure state-machine transition for non-exit-43 child exits (and Windows
/// exit-43 fallback): given current state and exit info, returns the next
/// action and mutates state accordingly.
pub(super) fn next_wrapper_action(
    state: &mut WrapperState,
    exit_code: i32,
    is_port_conflict: bool,
    update_succeeded: Option<bool>, // None if not an update exit code
    wrapper_terminating: bool,
) -> WrapperAction {
    // Reset the per-call transients before recording this outcome; only a
    // failure that crosses the stuck threshold / changes signature sets them
    // back to true.
    state.stuck_just_crossed = false;
    state.signature_changed = false;

    // #5228: if the wrapper process itself was asked to stop (SIGTERM/SIGINT),
    // exit cleanly regardless of the child's exit code instead of relaunching,
    // running an update, or recording a crash streak.
    if wrapper_terminating {
        state.reset_failure_streak();
        return WrapperAction::Exit;
    }

    let sig = FailureSignature {
        exit_code,
        is_port_conflict,
    };
    match exit_code {
        code if code == WRAPPER_EXIT_UPDATE_NEEDED => {
            match update_succeeded {
                Some(true) => {
                    state.consecutive_failures = 0;
                    state.port_conflict_kills = 0;
                    state.exit_43_reap_attempts = 0;
                    state.backoff_secs = WRAPPER_INITIAL_BACKOFF_SECS;
                    state.reset_failure_streak();
                    WrapperAction::Update
                }
                Some(false) => {
                    state.consecutive_failures += 1;
                    state.stuck_just_crossed = state.record_failure_signature(sig);
                    let secs = state.backoff_secs;
                    state.backoff_secs = (state.backoff_secs * 2).min(WRAPPER_MAX_BACKOFF_SECS);
                    WrapperAction::BackoffAndRelaunch { secs }
                }
                None => WrapperAction::Update, // Will be called again with result
            }
        }
        code if code == WRAPPER_EXIT_ALREADY_RUNNING => {
            next_wrapper_action_after_exit_43(state, Exit43ReapOutcome::NoOrphan)
        }
        code if code == WRAPPER_EXIT_PORT_IN_USE => {
            // Another (non-Freenet) program holds the dashboard/client API port.
            // Never kill stale Freenet processes (the holder is not Freenet) and
            // never run freenet update; record the stuck signature and back off
            // so the node recovers if the user stops that program.
            let sig = FailureSignature {
                exit_code,
                is_port_conflict: true,
            };
            state.stuck_just_crossed = state.record_failure_signature(sig);
            state.consecutive_failures += 1;
            state.port_conflict_kills = 0;
            let secs = state.backoff_secs;
            state.backoff_secs = (state.backoff_secs * 2).min(WRAPPER_MAX_BACKOFF_SECS);
            WrapperAction::BackoffAndRelaunch { secs }
        }
        0 => {
            // #5228: the child exited 0 while the wrapper itself was NOT asked
            // to stop (for example, an external SIGTERM sent only to the child
            // daemon, or an unexpected clean exit). Do not exit the wrapper
            // permanently: reset any stuck-crash signature streak (exit 0 is
            // not a stuck crash), back off exponentially, and relaunch up to
            // the consecutive-failure cap. `crash_update_wanted` and
            // `is_probation_crash` both exclude exit 0 so no update/rollback
            // runs on this path.
            state.reset_failure_streak();
            state.consecutive_failures += 1;
            state.port_conflict_kills = 0;
            let secs = state.backoff_secs;
            state.backoff_secs = (state.backoff_secs * 2).min(WRAPPER_MAX_BACKOFF_SECS);
            WrapperAction::BackoffAndRelaunch { secs }
        }
        _ => {
            // Record the failure signature on EVERY crash path (including the
            // port-conflict kill-and-retry path): repeated identical port
            // conflicts are precisely the #3967 stale-orphan signature, so the
            // detector must see them even while we're still retrying.
            state.stuck_just_crossed = state.record_failure_signature(sig);
            if is_port_conflict {
                state.port_conflict_kills += 1;
                if state.port_conflict_kills <= WRAPPER_MAX_PORT_CONFLICT_KILLS {
                    // Only reset a stale backoff when no tight failure streak is
                    // active (e.g. after a tray Relaunch); once consecutive_failures > 0,
                    // preserve exponential backoff across 4-exit port-conflict cycles (#6877).
                    if state.consecutive_failures == 0 {
                        state.backoff_secs = WRAPPER_INITIAL_BACKOFF_SECS;
                    }
                    return WrapperAction::KillAndRetry;
                }
                // Fall through to normal crash backoff
            }
            state.consecutive_failures += 1;
            state.port_conflict_kills = 0;
            let secs = state.backoff_secs;
            state.backoff_secs = (state.backoff_secs * 2).min(WRAPPER_MAX_BACKOFF_SECS);
            WrapperAction::BackoffAndRelaunch { secs }
        }
    }
}

/// What the wrapper loop should do with the in-process stuck-status file after
/// a `next_wrapper_action` call (#4382).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StuckLoopAction {
    /// Threshold just crossed this iteration: write the status file + notify.
    Write,
    /// The wrapper recovered (clean exit / successful update) or the failure
    /// cause changed mid-episode: clear any stale status file so the homepage
    /// banner doesn't show the wrong recovery hint.
    Clear,
    /// Neither — leave the status file untouched.
    None,
}

/// Pure decision for the in-process stuck-status file based on the transient
/// flags `next_wrapper_action` set on the state (#4382). Extracted so the
/// three branches are unit-testable without spawning processes or touching the
/// filesystem (mirrors the pure-core + platform-binding pattern in this file).
///
/// - `stuck_just_crossed`: this iteration's failure first reached the
///   threshold → write the file (takes precedence).
/// - `streak` reset to 0: clean exit / successful update → clear.
/// - `signature_changed`: a different cause started mid-loop → clear the stale
///   file written for the prior cause (the #4382 review MINOR; without this the
///   streak==1 case fell through both old branches and left the banner stale).
pub(super) fn stuck_loop_action(
    stuck_just_crossed: bool,
    signature_changed: bool,
    streak: u32,
) -> StuckLoopAction {
    if stuck_just_crossed {
        StuckLoopAction::Write
    } else if streak == 0 || signature_changed {
        StuckLoopAction::Clear
    } else {
        StuckLoopAction::None
    }
}

/// Compute a jittered duration: `secs` ±20%.
fn jitter_secs(secs: u64) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    std::time::SystemTime::now().hash(&mut hasher);
    let hash = hasher.finish();
    let factor = 0.8 + (hash % 1000) as f64 / 2500.0;
    (secs as f64 * factor) as u64
}

/// Result of a backoff sleep that was interrupted by a tray action.
#[allow(dead_code)] // Variants are constructed only on platforms with tray support
pub(super) enum BackoffInterrupt {
    /// Sleep completed without interruption.
    Completed,
    /// User requested quit.
    Quit,
    /// User requested start/restart — break out of backoff and relaunch.
    Relaunch,
    /// User requested a check for updates.
    CheckUpdate,
}

/// Sleep for `secs` with ±20% jitter, interruptible via an optional action
/// channel. Handles `ViewLogs` and `OpenDashboard` inline. Returns the
/// action that interrupted the sleep so the caller can handle it.
/// Sleeps in 200ms slices to stay responsive to tray actions and to the wrapper
/// shutdown flag, which returns `Quit` (#5228).
pub(super) fn sleep_with_jitter_interruptible(
    secs: u64,
    action_rx: Option<&std::sync::mpsc::Receiver<super::super::tray::TrayAction>>,
) -> BackoffInterrupt {
    sleep_with_jitter_interruptible_with_shutdown(secs, action_rx, &WRAPPER_SHUTDOWN_REQUESTED)
}

pub(super) fn sleep_with_jitter_interruptible_with_shutdown(
    secs: u64,
    #[cfg(any(target_os = "windows", target_os = "macos"))] action_rx: Option<
        &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
    >,
    #[cfg(not(any(target_os = "windows", target_os = "macos")))] _action_rx: Option<
        &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
    >,
    shutdown_flag: &std::sync::atomic::AtomicBool,
) -> BackoffInterrupt {
    let jittered = jitter_secs(secs).max(1);
    let step = std::time::Duration::from_millis(200);
    let mut remaining = std::time::Duration::from_secs(jittered);
    while !remaining.is_zero() {
        if shutdown_flag.load(std::sync::atomic::Ordering::Acquire) {
            return BackoffInterrupt::Quit;
        }
        let nap = remaining.min(step);
        std::thread::sleep(nap);
        remaining = remaining.saturating_sub(nap);
        if shutdown_flag.load(std::sync::atomic::Ordering::Acquire) {
            return BackoffInterrupt::Quit;
        }

        #[cfg(any(target_os = "windows", target_os = "macos"))]
        if let Some(rx) = action_rx {
            if let Ok(action) = rx.try_recv() {
                match action {
                    super::super::tray::TrayAction::Quit => return BackoffInterrupt::Quit,
                    super::super::tray::TrayAction::ViewLogs => super::super::tray::open_log_file(),
                    super::super::tray::TrayAction::OpenDashboard => {
                        open_url_in_browser(DASHBOARD_URL);
                    }
                    super::super::tray::TrayAction::Start
                    | super::super::tray::TrayAction::Restart => {
                        return BackoffInterrupt::Relaunch;
                    }
                    super::super::tray::TrayAction::CheckUpdate => {
                        return BackoffInterrupt::CheckUpdate;
                    }
                    super::super::tray::TrayAction::Stop => {} // already stopped/backing off
                }
            }
        }
    }
    BackoffInterrupt::Completed
}

/// Run the wrapper loop that manages a `freenet network` child process.
/// On Windows and macOS, shows a system tray / menu bar icon.
/// On Linux, runs the wrapper loop directly (no tray).
pub(super) fn run_wrapper(version: &str) -> Result<()> {
    // On Windows, detach from the console so no terminal window is visible.
    // The wrapper runs as a background service — all output goes to log files.
    //
    // CRITICAL: after `FreeConsole()` (and in particular when this process
    // was launched by Windows autostart and never had a console at all),
    // the inherited standard handles are invalid. ANY `Command::spawn()`
    // reachable from this function MUST explicitly set
    // `.stdin/.stdout/.stderr` (to `Stdio::null()`, or to a file it opened)
    // — otherwise `spawn()` fails with "The handle is invalid" (os error 6)
    // and the child silently never starts. Known spawn sites downstream of
    // here:
    //   - `spawn_update_command`                   (this file; stdout/stderr
    //     to the wrapper log, #5799)
    //   - network child in `run_wrapper_loop`      (this file, ~line 1452)
    //   - `spawn_new_wrapper`                      (this file)
    //   - `open_log_file` notepad/open/xdg-open    (tray.rs)
    //   - `taskkill_pid` (nulls all three) and `list_freenet_processes`
    //     (`.output()` — fresh pipes, no stdin inherit), reached directly via
    //     `kill_stale_freenet_processes` (called in `run_wrapper_loop` after lock acquisition) and via
    //     `kill_freenet_service_processes` (the `update.rs` restart path)
    // Add any new child spawn in this module with null stdio by default.
    // See #3933 / #3934 and `.claude/rules/bug-prevention-patterns.md`
    // at the repo root for the rule + audit grep.
    #[cfg(target_os = "windows")]
    // SAFETY: FreeConsole has no preconditions.
    unsafe {
        winapi::um::wincon::FreeConsole();
    }

    install_wrapper_signal_handlers();

    use freenet::tracing::tracer::get_log_dir;
    use std::sync::mpsc;

    let log_dir = get_log_dir().unwrap_or_else(|| {
        let fallback = dirs::data_local_dir()
            .unwrap_or_else(|| std::path::PathBuf::from("."))
            .join("freenet")
            .join("logs");
        eprintln!(
            "Warning: could not determine log directory, using {}",
            fallback.display()
        );
        fallback
    });
    std::fs::create_dir_all(&log_dir)
        .with_context(|| format!("Failed to create log directory: {}", log_dir.display()))?;

    // Wrapper single-instance guard (macOS + Windows). MUST run before
    // `kill_stale_freenet_processes` and before anything user-visible.
    // On Windows, `taskkill` matches the CURRENTLY-RUNNING backend child of a
    // live wrapper, not just stale orphans; if we were to kill_stale before
    // the single-instance check, a second wrapper would kill the first
    // wrapper's backend and race a freshly spawned `freenet network` against
    // the first wrapper's own respawn, both reading and (pre-#5132-fix)
    // non-atomically rewriting config.toml. On macOS/Unix the orphan reaper
    // already restricts reaping to PPID==1 orphans (#6097), so keeping the
    // lock first is defense-in-depth and prevents duplicate trays. The guard
    // inspects wrapper-level state (a lockfile on macOS, a named kernel mutex
    // on Windows, held by the first wrapper process) rather than backend state.
    //
    // macOS: phase-1 smoke test on 2026-04-22 reproduced a duplicate
    // tray whenever launchd's RunAtLoad fired while the user's open-
    // launched wrapper was still alive; the flock guard prevents that
    // overlap without changing the LAL agent's `RunAtLoad=true`
    // semantics (login-time auto-start still works; only the in-
    // session overlap is suppressed).
    //
    // Windows: #5132 — every relaunch (the downloaded exe, or the
    // installed `%localappdata%\Freenet\bin\freenet.exe`) fell straight
    // through to `kill_stale_freenet_processes` with no guard at all,
    // so relaunching while Freenet was already running (e.g. via
    // autostart) killed the running node and started a new one on every
    // single launch. The mutex guard closes that gap the same way the
    // macOS flock does.
    //
    // Linux has no tray and no autostart mechanism that can spawn a
    // concurrent wrapper, so the overlap race does not apply there.
    //
    // A deliberate self-relaunch (auto-update, crash-loop rollback — see
    // spawn_new_wrapper's call sites below) spawns the new wrapper process
    // BEFORE the old one releases this lock: the old process's shutdown
    // sequencing runs on the tray's ~100ms status-poll loop and, on the
    // "UpdatedRestarting" terminal status, sleeps a further hard-coded 1s
    // before quitting (see tray.rs) so the "Updated! Restarting..." status
    // is visible — reliably longer than how fast the freshly-spawned new
    // process reaches this same acquire call. A single-shot acquire would
    // almost always lose that handoff, so self-relaunch would silently
    // fail to start a replacement wrapper every time. Retry for a few
    // seconds to ride out the old process's own bounded shutdown window
    // before concluding a second, genuinely unrelated wrapper is running
    // (in which case the extra few seconds before exiting are invisible —
    // the user is looking at the ALREADY-running instance either way).
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    let lock_outcome = {
        const RETRY_ATTEMPTS: u32 = 20;
        const RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);
        let mut outcome = acquire_wrapper_single_instance_lock();
        for _ in 1..RETRY_ATTEMPTS {
            if wrapper_shutdown_requested() {
                return Ok(());
            }
            if !matches!(outcome, AcquireWrapperLockOutcome::AnotherWrapperRunning) {
                break;
            }
            std::thread::sleep(RETRY_INTERVAL);
            outcome = acquire_wrapper_single_instance_lock();
        }
        outcome
    };
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    let _wrapper_lock = match lock_outcome {
        AcquireWrapperLockOutcome::Acquired(guard) => Some(guard),
        AcquireWrapperLockOutcome::AnotherWrapperRunning => {
            #[cfg(target_os = "macos")]
            let holder_detail = "lockfile at ~/Library/Caches/Freenet/wrapper.lock is held; \
                 try `lsof ~/Library/Caches/Freenet/wrapper.lock` to find the holder";
            #[cfg(target_os = "windows")]
            let holder_detail = format!(
                "named mutex \"{}\" is held by another process",
                super::single_instance::WRAPPER_MUTEX_NAME
            );
            log_wrapper_event(
                &log_dir,
                &format!(
                    "Wrapper pid={} exiting: another Freenet wrapper is already \
                     running ({holder_detail}). Expected if Freenet was launched \
                     while already running (e.g. via autostart), or double-launched. \
                     If Freenet's tray icon is not visible, another process may be \
                     holding the lock.",
                    std::process::id()
                ),
            );
            // LaunchServices may have launched this copy to deliver a
            // freenet:// link; open it rather than drop it (#5726).
            #[cfg(target_os = "macos")]
            super::super::tray::handle_links_sent_to_duplicate(std::time::Duration::from_secs(3));
            #[cfg(not(target_os = "macos"))]
            return Ok(());
        }
        AcquireWrapperLockOutcome::UnavailableSoProceed => {
            log_wrapper_event(
                &log_dir,
                "Wrapper single-instance lock unavailable; proceeding without guard. \
                 Dup-launch risk if another wrapper is started concurrently.",
            );
            None
        }
    };

    #[cfg(any(target_os = "windows", target_os = "macos"))]
    {
        use super::super::tray::{TrayAction, WrapperStatus};

        let (action_tx, action_rx) = mpsc::channel::<TrayAction>();
        let (status_tx, status_rx) = mpsc::channel::<WrapperStatus>();
        // Wrapper → tray cleanup-done signal. On macOS, `tao::EventLoop::run`
        // diverges (calls `process::exit` on `ControlFlow::Exit`), so the tray
        // must block long enough for the wrapper thread to kill its child
        // daemon before the process exits. The signal fires in the wrapper's
        // spawn thunk regardless of which code path returned, so every exit
        // route (Quit, auto-update restart, network-wait abort) is covered.
        let (cleanup_tx, cleanup_rx) = mpsc::channel::<()>();
        let version_owned = version.to_string();
        let log_dir_clone = log_dir.clone();

        // Read before anything below can write the first-run marker, or a new
        // install would look like an old one.
        #[cfg(target_os = "macos")]
        let launch = launch_evidence();

        // macOS: handle Launch at Login state BEFORE building the tray so
        // the menu item's check state reads the final filesystem truth.
        // Previously this ran on the wrapper thread, after the tray was
        // already built, so first-run users saw a stale-unchecked box
        // despite the agent being registered. Also rewrites a stale plist
        // when the user moved the .app, and warns if the legacy install.sh
        // launchd agent is still present.
        #[cfg(target_os = "macos")]
        macos_launch_at_login_startup(&log_dir);

        // macOS: one-shot CLI symlink setup (`freenet`/`fdev` on PATH via
        // /usr/local/bin). Runs on its OWN background thread, not inline
        // here: unlike Launch at Login above, on a new install this can pop
        // a blocking administrator-privileges password dialog (see
        // cli_symlinks.rs), and that must never delay the tray icon from
        // appearing.
        #[cfg(target_os = "macos")]
        {
            let log_dir_for_cli_symlinks = log_dir.clone();
            std::thread::spawn(move || {
                macos_ensure_cli_symlinks(&log_dir_for_cli_symlinks, launch);
            });
        }

        // Wrapper loop runs on a background thread
        let loop_handle = std::thread::spawn(move || {
            let result = run_wrapper_loop(&log_dir_clone, Some((&action_rx, &status_tx)));
            // Signal cleanup BEFORE dropping `status_tx` so when the tray sees
            // `status_rx` disconnect (`TrayLoopEvent::WrapperExited`) and waits
            // on `cleanup_done_rx`, cleanup is already complete (#5228).
            cleanup_tx.send(()).ok();
            drop(status_tx);
            result
        });

        // Tray icon runs on the main thread (platform message pump)
        super::super::tray::run_tray_event_loop(action_tx, status_rx, cleanup_rx, &version_owned);

        // Tray loop exited (user clicked Quit) — join the wrapper thread
        match loop_handle.join() {
            Ok(result) => result,
            Err(_) => anyhow::bail!("Wrapper loop thread panicked"),
        }
    }

    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        let _ = version;
        run_wrapper_loop(
            &log_dir,
            None::<(
                &mpsc::Receiver<super::super::tray::TrayAction>,
                &mpsc::Sender<super::super::tray::WrapperStatus>,
            )>,
        )
    }
}

/// Keep the tray up once the wrapper loop has nothing left to run, until the
/// user quits or the process is asked to stop.
///
/// Only for the two ends where no other process takes over from this one:
/// another instance is already running (exit 43), and the failure cap. The icon
/// must stay then, since "Open Dashboard" still reaches the other instance and a
/// vanished icon would be the only sign of giving up. SIGTERM no longer kills
/// the process outright, so the hold must answer it too (#5228).
///
/// Never hold after `spawn_new_wrapper`: this process owns the single-instance
/// lock, so the replacement would give up and leave no node running.
#[cfg(any(target_os = "windows", target_os = "macos", test))]
pub(super) fn hold_tray_until_quit(
    action_rx: &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
    shutdown_flag: &std::sync::atomic::AtomicBool,
) {
    use std::sync::mpsc::RecvTimeoutError;
    while !shutdown_flag.load(std::sync::atomic::Ordering::Acquire) {
        match action_rx.recv_timeout(std::time::Duration::from_millis(200)) {
            Ok(super::super::tray::TrayAction::Quit) | Err(RecvTimeoutError::Disconnected) => {
                return;
            }
            // No loop is left to act on anything else.
            Ok(_) | Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

/// Spawn `freenet update --quiet` and wait for it to complete.
/// On Windows, uses `CREATE_NO_WINDOW` to avoid flashing a console window
/// (the wrapper has already detached from the console via `FreeConsole`).
///
/// No standard handle is ever inherited. On Windows this is load-bearing:
/// the wrapper has already called `FreeConsole()` (and may never have had a
/// console at all when launched by autostart), so inheriting the parent's
/// invalid standard handles makes `spawn()` fail with "The handle is invalid"
/// (os error 6). The update subprocess then silently fails to start and the
/// wrapper falls into the exit-42 / update-failed / backoff-relaunch loop
/// documented in #3934 (which was also the root cause of "Check for Updates"
/// being broken in #3933). stdin is null; stdout and stderr are appended to
/// the wrapper log (see [`update_output_stdio`]), so the reason an update
/// failed is in that log instead of nowhere (#5244, #5799). Under systemd the
/// same output reaches the journal.
///
/// `post_stop_env` controls [`POST_STOP_EXIT_CODE_ENV_VAR`]:
/// - [`PostStopEnv::ExitCode`] when this update runs after a node exit whose
///   code should drive crash-loop auto-rollback (#4073).
/// - [`PostStopEnv::SupervisedNoCrash`] (`""`) for periodic port-conflict
///   update checks (#6877), keeping supervised opt-out (#6664) and download
///   budget (#5799) enforcement active without counting toward probation.
/// - [`PostStopEnv::Unset`] for tray / manual "Check for Updates" invocations,
///   which are operator-initiated and must never be counted toward a rollback.
pub(super) fn spawn_update_command(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
) -> std::io::Result<std::process::ExitStatus> {
    spawn_update_command_with_shutdown(
        exe_path,
        log_dir,
        post_stop_env,
        &WRAPPER_SHUTDOWN_REQUESTED,
    )
}

/// [`spawn_update_command`], ended early if the wrapper is asked to stop: the
/// signal handler only sets a flag, so an unbounded wait here would ignore the
/// stop for as long as the download takes (#5228). A stopped update is reported
/// as [`std::io::ErrorKind::Interrupted`], which `classify_update_subprocess`
/// does not count as an update failure. The caller carries on to its next
/// shutdown check.
pub(super) fn spawn_update_command_with_shutdown(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
    shutdown_flag: &std::sync::atomic::AtomicBool,
) -> std::io::Result<std::process::ExitStatus> {
    match spawn_update_command_until(exe_path, log_dir, post_stop_env, || {
        shutdown_flag.load(std::sync::atomic::Ordering::Acquire)
    }) {
        BoundedUpdate::Finished(result) => result,
        BoundedUpdate::Stopped { .. } => {
            log_wrapper_event(log_dir, "Wrapper shutdown requested, stopped the update");
            Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "update stopped by wrapper shutdown",
            ))
        }
    }
}

/// How a time-bounded `freenet update` ended ([`spawn_update_command_bounded`]).
#[derive(Debug)]
pub(super) enum BoundedUpdate {
    /// It exited, or could not be spawned.
    Finished(std::io::Result<std::process::ExitStatus>),
    /// It was stopped at the limit. `replaced`: the binary at the exe path
    /// differs from the one there before the attempt, so the install had
    /// already happened.
    Stopped { replaced: bool },
}

/// [`spawn_update_command`], waiting at most `limit`. Past it, or once the
/// wrapper is asked to stop, the child is stopped ([`wait_until`]). A stop can
/// land between the two renames of `replace_binary`, which leave no binary in
/// place, so the moved-aside binary is then put back
/// ([`restore_binary_after_stop`]); not when the child could not be reaped,
/// since it may still be running. Whether the binary changed is judged by
/// content ([`binary_identity`]), taken before and after.
///
/// Not everything a stop interrupts is restored. On macOS a kill can leave
/// the DMG mounted (it is mounted inside a fresh temporary directory, which
/// nothing detaches or removes later), a copy's staging directory behind, or a
/// detached bundle updater. That updater waits for this wrapper to exit: after
/// a timeout it gives up waiting, but after a wrapper shutdown it finishes the
/// swap and reopens the app.
pub(super) fn spawn_update_command_bounded(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
    limit: std::time::Duration,
) -> BoundedUpdate {
    // The limit is read through the crate's `TimeSource` (`RealTime`, whose
    // epoch is its creation), as the DST rule requires; this supervisor runs
    // outside any simulation, so real time is what it should measure.
    let clock = RealTime::new();
    spawn_update_command_until(exe_path, log_dir, post_stop_env, || {
        clock.now() >= limit || wrapper_shutdown_requested()
    })
}

/// [`spawn_update_command_bounded`] with the limit as a predicate, polled
/// while the child runs: once `stop_now` returns true the child is stopped.
pub(super) fn spawn_update_command_until(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
    stop_now: impl FnMut() -> bool,
) -> BoundedUpdate {
    let before = binary_identity(exe_path);
    let child = match update_command(exe_path, log_dir, post_stop_env).spawn() {
        Ok(child) => child,
        Err(e) => return BoundedUpdate::Finished(Err(e)),
    };
    match wait_until(child, stop_now) {
        BoundedWait::Finished(result) => BoundedUpdate::Finished(result),
        BoundedWait::Stopped => {
            restore_binary_after_stop(exe_path, log_dir, before);
            BoundedUpdate::Stopped {
                replaced: binary_changed(before, binary_identity(exe_path)),
            }
        }
        BoundedWait::Unreaped => {
            log_wrapper_event(
                log_dir,
                "Could not confirm the stopped update exited; leaving its files as they are",
            );
            BoundedUpdate::Stopped {
                replaced: binary_changed(before, binary_identity(exe_path)),
            }
        }
    }
}

/// A content hash of the binary at `path`, or `None` when it cannot be read.
pub(super) fn binary_identity(path: &Path) -> Option<blake3::Hash> {
    let mut file = std::fs::File::open(path).ok()?;
    let mut hasher = blake3::Hasher::new();
    std::io::copy(&mut file, &mut hasher).ok()?;
    Some(hasher.finalize())
}

/// Whether the binary changed between two [`binary_identity`] readings. An
/// unreadable reading is not evidence of a change.
pub(super) fn binary_changed(before: Option<blake3::Hash>, after: Option<blake3::Hash>) -> bool {
    matches!((before, after), (Some(before), Some(after)) if before != after)
}

/// How [`wait_until`] ended.
#[derive(Debug)]
pub(super) enum BoundedWait {
    /// The child exited within the limit (or its exit status could not be read).
    Finished(std::io::Result<std::process::ExitStatus>),
    /// The child was killed at the limit and reaped.
    Stopped,
    /// The child was killed at the limit, but reaping it failed, so it may
    /// still be running.
    Unreaped,
}

/// Wait for `child`, polling `stop_now` between checks. Once it returns true,
/// or when the child's state cannot be polled (waiting on it unbounded is what
/// this exists to avoid), kill and reap the child.
pub(super) fn wait_until(
    mut child: std::process::Child,
    mut stop_now: impl FnMut() -> bool,
) -> BoundedWait {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return BoundedWait::Finished(Ok(status)),
            Ok(None) => {}
            Err(_) => break,
        }
        if stop_now() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    // Best-effort: the child may have exited since the last poll, so a failed
    // kill is not itself a problem. Reaping is what says it is gone.
    #[allow(clippy::let_underscore_must_use)]
    let _ = child.kill();
    match child.wait() {
        Ok(_) => BoundedWait::Stopped,
        Err(_) => BoundedWait::Unreaped,
    }
}

/// After stopping `freenet update` mid-run: if it was stopped between
/// `replace_binary`'s two renames (Windows, or an older Unix binary), there is
/// no binary at `exe_path` and the replaced one sits at a backup path
/// (`freenet.old` or a rotated `freenet.old.<pid>`).
///
/// When `expected_before` is provided (the blake3 digest captured before
/// spawning `freenet update`), candidates matching that digest are tried first
/// so stale backups from earlier updates cannot shadow the just-moved binary.
pub(super) fn restore_binary_after_stop(
    exe_path: &Path,
    log_dir: &Path,
    expected_before: Option<blake3::Hash>,
) {
    if exe_path.exists() {
        return;
    }
    let mut candidates = super::super::update::find_binary_backup_candidates(exe_path);
    if candidates.is_empty() {
        return;
    }
    if let Some(target_hash) = expected_before {
        // Stable partition: hash-matching backups first, preserving mtime order.
        let mut matched = Vec::new();
        let mut rest = Vec::new();
        for path in candidates {
            if binary_identity(&path) == Some(target_hash) {
                matched.push(path);
            } else {
                rest.push(path);
            }
        }
        matched.extend(rest);
        candidates = matched;
    }
    let mut first_err = None;
    for backup in &candidates {
        match std::fs::rename(backup, exe_path) {
            Ok(()) => {
                log_wrapper_event(
                    log_dir,
                    "Stopped update had moved the binary aside; restored it",
                );
                return;
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some((backup, e));
                }
            }
        }
    }
    if let Some((backup, e)) = first_err {
        log_wrapper_event(
            log_dir,
            &format!(
                "CRITICAL: stopped update left no binary at {}; the previous one is at {}: {e}",
                exe_path.display(),
                backup.display()
            ),
        );
    }
}

/// The `freenet update` command every wrapper update path runs, with all three
/// standard handles set explicitly (see [`spawn_update_command`]).
pub(super) fn update_command(
    exe_path: &Path,
    log_dir: &Path,
    post_stop_env: PostStopEnv,
) -> std::process::Command {
    let (stdout, stderr) = update_output_stdio(log_dir);
    let mut cmd = std::process::Command::new(exe_path);
    cmd.args(["update", "--quiet"])
        .stdin(std::process::Stdio::null())
        .stdout(stdout)
        .stderr(stderr);

    match post_stop_env {
        PostStopEnv::Unset => {
            cmd.env_remove(super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR);
        }
        PostStopEnv::SupervisedNoCrash => {
            cmd.env(super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR, "");
        }
        PostStopEnv::ExitCode(code) => {
            cmd.env(
                super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR,
                code.to_string(),
            );
        }
    }

    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    cmd
}

/// The stdout and stderr for a `freenet update` child: today's wrapper log,
/// opened for append, or null when it cannot be opened. Never inherited (see
/// [`spawn_update_command`]): a file handle is as valid a standard handle for
/// a console-less child as null is.
pub(super) fn update_output_stdio(log_dir: &Path) -> (std::process::Stdio, std::process::Stdio) {
    let opened = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(wrapper_log_path(log_dir))
        .and_then(|file| Ok((file.try_clone()?, file)));
    match opened {
        Ok((stdout, stderr)) => (stdout.into(), stderr.into()),
        Err(_) => (std::process::Stdio::null(), std::process::Stdio::null()),
    }
}

/// Spawn a new wrapper process from the (possibly updated) binary on disk.
/// Used after a successful tray-initiated update to re-exec the wrapper
/// so the tray displays the correct new version.
///
/// Returns `true` if the new wrapper was spawned successfully (caller should
/// exit to avoid two wrappers). Returns `false` on failure (caller should
/// fall through to relaunch the child with the current wrapper instead of
/// leaving the user with no running node).
///
/// Also returns `true`, without spawning anything, if the wrapper was asked to
/// stop while the update ran: a replacement would outlive the stop (#5228).
fn spawn_new_wrapper(exe_path: &Path, log_dir: &Path) -> bool {
    spawn_new_wrapper_with_shutdown(exe_path, log_dir, &WRAPPER_SHUTDOWN_REQUESTED)
}

pub(super) fn spawn_new_wrapper_with_shutdown(
    exe_path: &Path,
    log_dir: &Path,
    shutdown_flag: &std::sync::atomic::AtomicBool,
) -> bool {
    if shutdown_flag.load(std::sync::atomic::Ordering::Acquire) {
        log_wrapper_event(
            log_dir,
            "Wrapper shutdown requested, not starting a new wrapper",
        );
        return true;
    }

    let mut cmd = std::process::Command::new(exe_path);
    cmd.args(["service", "run-wrapper"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());

    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x00000008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x00000200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }

    match cmd.spawn() {
        Ok(_) => {
            log_wrapper_event(log_dir, "New wrapper process spawned");
            true
        }
        Err(e) => {
            log_wrapper_event(
                log_dir,
                &format!("Failed to spawn new wrapper: {e}. Continuing with current wrapper."),
            );
            false
        }
    }
}

/// Maximum time to wait for network readiness at startup (seconds).
const NETWORK_READINESS_TIMEOUT_SECS: u64 = 60;
/// Interval between network readiness checks (seconds).
const NETWORK_READINESS_CHECK_INTERVAL_SECS: u64 = 2;
/// DNS probe target for network readiness checks.
const NETWORK_PROBE_ADDR: &str = "freenet.org:443";

/// Wait for network connectivity before spawning the node.
///
/// On Windows, the registry Run key fires at user logon, which can be before
/// the network stack is fully operational. Without this check, the node starts
/// with no connectivity — gateway fetches fail, CONNECT handshakes timeout,
/// and the node gets stuck with zombie transient connections. See #3716.
///
/// Returns `true` if network is ready or timed out (we start the node
/// either way). Returns `false` if the user requested Quit via the tray
/// during the wait.
///
/// We probe our own domain because if it's unreachable, the gateway fetch
/// will also fail — there's no point starting the node before we can reach
/// the gateway index.
///
/// Note: On platforms with tray support, Quit actions are handled during
/// the wait. Other tray actions (Start, ViewLogs, etc.) are deferred until
/// the wrapper loop starts.
fn wait_for_network_ready(
    log_dir: &Path,
    #[cfg(any(target_os = "windows", target_os = "macos"))] tray_inbox: Option<TrayInbox<'_>>,
    #[cfg(not(any(target_os = "windows", target_os = "macos")))] _tray_inbox: Option<()>,
) -> bool {
    wait_for_network_ready_inner(
        log_dir,
        NETWORK_PROBE_ADDR,
        #[cfg(any(target_os = "windows", target_os = "macos"))]
        tray_inbox,
        #[cfg(not(any(target_os = "windows", target_os = "macos")))]
        _tray_inbox,
    )
}

/// Inner implementation with configurable probe address for testing.
pub(super) fn wait_for_network_ready_inner(
    log_dir: &Path,
    probe_addr: &str,
    #[cfg(any(target_os = "windows", target_os = "macos"))] tray_inbox: Option<TrayInbox<'_>>,
    #[cfg(not(any(target_os = "windows", target_os = "macos")))] _tray_inbox: Option<()>,
) -> bool {
    wait_for_network_ready_inner_with_shutdown(
        log_dir,
        probe_addr,
        #[cfg(any(target_os = "windows", target_os = "macos"))]
        tray_inbox,
        #[cfg(not(any(target_os = "windows", target_os = "macos")))]
        _tray_inbox,
        &WRAPPER_SHUTDOWN_REQUESTED,
    )
}

pub(super) fn wait_for_network_ready_inner_with_shutdown(
    log_dir: &Path,
    probe_addr: &str,
    #[cfg(any(target_os = "windows", target_os = "macos"))] tray_inbox: Option<TrayInbox<'_>>,
    #[cfg(not(any(target_os = "windows", target_os = "macos")))] _tray_inbox: Option<()>,
    shutdown_flag: &std::sync::atomic::AtomicBool,
) -> bool {
    use std::net::ToSocketAddrs;

    if shutdown_flag.load(std::sync::atomic::Ordering::Acquire) {
        return false;
    }

    // Note: `to_socket_addrs()` is a blocking OS resolver call that can take
    // 15-30s on Windows when the network is down. The iteration count between
    // calls means the total wait may exceed NETWORK_READINESS_TIMEOUT_SECS
    // in pathological cases. This is acceptable for a pre-startup wait.

    // Quick check — if DNS works immediately, skip the wait
    if probe_addr.to_socket_addrs().is_ok() {
        return true;
    }

    log_wrapper_event(
        log_dir,
        "Network not ready yet, waiting for connectivity...",
    );

    let max_checks = NETWORK_READINESS_TIMEOUT_SECS / NETWORK_READINESS_CHECK_INTERVAL_SECS;

    for _ in 0..max_checks {
        let jittered = jitter_secs(NETWORK_READINESS_CHECK_INTERVAL_SECS);
        let sleep_dur = std::time::Duration::from_secs(jittered.max(1));

        // Allow the user to quit via the tray (or a wrapper shutdown signal)
        // during the network wait while preserving non-Quit actions (Stop,
        // Start, ViewLogs, etc.) in the shared pending buffer (#6097, #5228).
        #[cfg(any(target_os = "windows", target_os = "macos"))]
        let keep_going = sleep_interruptible_with_shutdown(sleep_dur, tray_inbox, shutdown_flag);
        #[cfg(not(any(target_os = "windows", target_os = "macos")))]
        let keep_going = sleep_interruptible_with_shutdown(sleep_dur, None, shutdown_flag);
        if !keep_going {
            return false;
        }

        if probe_addr.to_socket_addrs().is_ok() {
            log_wrapper_event(log_dir, "Network is ready");
            return true;
        }
    }

    log_wrapper_event(
        log_dir,
        "Network readiness timeout — starting node anyway (it will retry internally)",
    );
    true
}

/// The core wrapper loop. Spawns `freenet network`, handles exit codes,
/// and communicates with the tray icon (if present).
fn run_wrapper_loop(
    log_dir: &Path,
    #[cfg(any(target_os = "windows", target_os = "macos"))] tray: Option<(
        &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
        &std::sync::mpsc::Sender<super::super::tray::WrapperStatus>,
    )>,
    #[cfg(not(any(target_os = "windows", target_os = "macos")))] _tray: Option<(
        &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
        &std::sync::mpsc::Sender<super::super::tray::WrapperStatus>,
    )>,
) -> Result<()> {
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    use super::super::tray::WrapperStatus;

    let exe_path = std::env::current_exe().context("Failed to get current executable")?;

    let mut state = WrapperState::new();
    // Non-Quit tray actions clicked while waiting on orphan reaping are
    // buffered here so they are preserved across the reap wait (#6097).
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    let pending_tray_actions = std::cell::RefCell::new(std::collections::VecDeque::<
        super::super::tray::TrayAction,
    >::new());
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    let tray_inbox = tray.map(|(rx, _)| (rx, &pending_tray_actions));

    // Reap stale orphaned `freenet network` / `freenet-bin network` processes
    // from a previous wrapper instance. Runs AFTER the single-instance lock in
    // `run_wrapper` (so any live peer wrapper already caused us to exit before
    // spawning this loop) and inside this background thread so the tray UI
    // stays responsive and `TrayAction::Quit` can interrupt the wait (#6097).
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    if !kill_stale_freenet_processes(log_dir, tray_inbox) {
        return Ok(()); // User requested Quit during orphan reap wait
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    if !kill_stale_freenet_processes(log_dir, None) {
        return Ok(()); // Shutdown signal received during orphan reap wait
    }

    // On first launch, wait for network connectivity before spawning the node.
    // This prevents the node from starting in a degraded state when the wrapper
    // is auto-started at login before the network stack is ready (see #3716).
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    if !wait_for_network_ready(log_dir, tray_inbox) {
        return Ok(()); // User requested Quit or shutdown signal during network wait
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    if !wait_for_network_ready(log_dir, None) {
        return Ok(()); // Shutdown signal received during network wait
    }

    // First-run onboarding: if this user has never launched the tray wrapper
    // before, open the dashboard in their browser once the HTTP server comes
    // up, and (on macOS) register the app for launch-at-login so Freenet
    // behaves like the Windows-installed service: always on, starts at
    // boot, no extra action required from the user. Runs the dashboard
    // opener in a background thread so it doesn't delay the main loop.
    // `FIRST_RUN_OPENER_SPAWNED` ensures at most one opener thread per
    // wrapper process lifetime so a crash-looping daemon doesn't accumulate
    // pending openers that would all race to open tabs when the port
    // eventually binds.
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    if let Some(marker) = first_run_marker_path() {
        if is_first_run_at(&marker)
            && !FIRST_RUN_OPENER_SPAWNED.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            spawn_first_run_dashboard_opener(log_dir);
        }
    }

    #[cfg(target_os = "macos")]
    let quic_stop_note = log_dir.join(freenet::QUIC_BREAKER_STOP_NOTE_FILE);
    loop {
        if wrapper_shutdown_requested() {
            log_wrapper_event(log_dir, "Wrapper shutdown requested, exiting cleanly");
            return Ok(());
        }

        // Honor any tray actions buffered during orphan reaping before spawning
        // the node (so Quit exits immediately, Stop enters the stopped state
        // even if preceded by Start/Restart, and redundant pre-spawn Restart is
        // consumed without killing the freshly launched node).
        #[cfg(any(target_os = "windows", target_os = "macos"))]
        let skip_spawn_for_stop = {
            let plan = drain_pre_spawn_tray_actions(&mut pending_tray_actions.borrow_mut());
            if plan.open_logs {
                super::super::tray::open_log_file();
            }
            match plan.outcome {
                PreSpawnTrayOutcome::Quit => return Ok(()),
                PreSpawnTrayOutcome::Stop => true,
                PreSpawnTrayOutcome::Proceed => false,
            }
        };
        #[cfg(not(any(target_os = "windows", target_os = "macos")))]
        let skip_spawn_for_stop = false;

        if skip_spawn_for_stop {
            #[cfg(any(target_os = "windows", target_os = "macos"))]
            if let Some((action_rx, status_tx)) = tray {
                if !wait_while_stopped(
                    log_dir,
                    &exe_path,
                    action_rx,
                    &pending_tray_actions,
                    status_tx,
                ) {
                    return Ok(());
                }
            }
            continue;
        }

        // Notify tray that we're starting
        #[cfg(any(target_os = "windows", target_os = "macos"))]
        if let Some((_, status_tx)) = tray {
            status_tx.send(WrapperStatus::Running).ok();
        }

        let stderr_path = log_dir.join("freenet.error.log.last");
        let stderr_file = std::fs::File::create(&stderr_path).ok();

        let mut cmd = std::process::Command::new(&exe_path);
        cmd.arg("network");
        // Mark the child as supervised so it knows exit code 42 will actually be
        // caught and applied (issue #4580). Without this, the node can only fall
        // back to systemd's INVOCATION_ID, which the in-process wrapper path does
        // not set.
        cmd.env(super::super::auto_update::SUPERVISED_ENV_VAR, "1");
        // macOS: where this wrapper notes the child's pid before stopping it
        // with a hard kill (tray Restart, Stop, Quit, update), so the QUIC
        // crash-loop breaker does not read that kill as a crash (#5940).
        #[cfg(target_os = "macos")]
        cmd.env(freenet::QUIC_BREAKER_STOP_NOTE_ENV_VAR, &quic_stop_note);

        // On Windows, prevent a console window from appearing for the child process.
        // The wrapper has already detached from the console via FreeConsole(),
        // which invalidates the standard handles. We must explicitly set
        // stdin/stdout to null to avoid inheriting the invalid handles
        // (otherwise spawn fails with "The handle is invalid" os error 6).
        #[cfg(target_os = "windows")]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x08000000;
            cmd.creation_flags(CREATE_NO_WINDOW);
            cmd.stdin(std::process::Stdio::null());
            cmd.stdout(std::process::Stdio::null());
        }

        // Redirect stderr to a file for port-conflict detection.
        // On Windows, stderr must also be explicitly set to avoid
        // inheriting the invalid handle after FreeConsole().
        if let Some(stderr_file) = stderr_file {
            cmd.stderr(stderr_file);
        } else {
            #[cfg(target_os = "windows")]
            cmd.stderr(std::process::Stdio::null());
        }

        // Wall-clock time is right here: this measures how long a real child
        // process ran, in bin-side supervisor code no simulation reaches.
        let child_started = {
            use std::time::Instant;
            Instant::now()
        };
        // Use spawn + polling so we can handle tray actions while child runs
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                log_wrapper_event(log_dir, &format!("Failed to spawn freenet network: {e}"));
                return Err(e).context("Failed to spawn freenet network");
            }
        };

        // Poll child + tray actions until child exits or a tray action kills it
        let exit_code = loop {
            // Check if child has exited
            match child.try_wait() {
                Ok(Some(status)) => break status.code().unwrap_or(1),
                Ok(None) => {} // still running
                Err(e) => {
                    log_wrapper_event(log_dir, &format!("Error waiting for child: {e}"));
                    break 1;
                }
            }

            // If the wrapper itself received SIGTERM/SIGINT, forward SIGTERM
            // to the child with a grace period before escalating to SIGKILL,
            // recording the macOS QUIC stop note first so deliberate shutdown
            // is never misread as a crash (#5228, #5940).
            if wrapper_shutdown_requested() {
                log_wrapper_event(
                    log_dir,
                    "Shutdown signal received, stopping freenet child gracefully...",
                );
                #[cfg(target_os = "macos")]
                freenet::record_quic_breaker_deliberate_stop(&quic_stop_note, child.id());
                stop_child_gracefully(&mut child, log_dir);
                return Ok(());
            }

            // Process tray actions while child is running
            #[cfg(any(target_os = "windows", target_os = "macos"))]
            if let Some((action_rx, status_tx)) = tray {
                if let Some(action) = next_tray_action(action_rx, &pending_tray_actions) {
                    match action {
                        super::super::tray::TrayAction::Quit => {
                            #[cfg(target_os = "macos")]
                            freenet::record_quic_breaker_deliberate_stop(
                                &quic_stop_note,
                                child.id(),
                            );
                            drop(child.kill());
                            drop(child.wait());
                            return Ok(());
                        }
                        super::super::tray::TrayAction::Restart => {
                            log_wrapper_event(log_dir, "Restart requested via tray");
                            #[cfg(target_os = "macos")]
                            freenet::record_quic_breaker_deliberate_stop(
                                &quic_stop_note,
                                child.id(),
                            );
                            drop(child.kill());
                            drop(child.wait());
                            break SENTINEL_RESTART;
                        }
                        super::super::tray::TrayAction::Stop => {
                            log_wrapper_event(log_dir, "Stop requested via tray");
                            #[cfg(target_os = "macos")]
                            freenet::record_quic_breaker_deliberate_stop(
                                &quic_stop_note,
                                child.id(),
                            );
                            drop(child.kill());
                            drop(child.wait());
                            break SENTINEL_STOP;
                        }
                        super::super::tray::TrayAction::Start => {
                            // Ignored while child is running — Start is only
                            // meaningful from the stopped state (handled below).
                        }
                        super::super::tray::TrayAction::ViewLogs => {
                            super::super::tray::open_log_file()
                        }
                        super::super::tray::TrayAction::CheckUpdate => {
                            // Run the actual update (not just --check). If it
                            // succeeds (exit 0), kill the child and re-exec the
                            // wrapper so the tray shows the correct new version.
                            // Exit 2 means already up to date — no restart needed.
                            status_tx.send(WrapperStatus::Updating).ok();
                            // Manual tray check: not a crash, so no post-stop code.
                            let result =
                                spawn_update_command(&exe_path, log_dir, PostStopEnv::Unset);
                            match result {
                                Ok(s) if s.success() => {
                                    log_wrapper_event(
                                        log_dir,
                                        "Update installed via tray, restarting wrapper...",
                                    );
                                    status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                                    #[cfg(target_os = "macos")]
                                    freenet::record_quic_breaker_deliberate_stop(
                                        &quic_stop_note,
                                        child.id(),
                                    );
                                    drop(child.kill());
                                    drop(child.wait());
                                    if spawn_new_wrapper(&exe_path, log_dir) {
                                        return Ok(());
                                    }
                                    // Spawn failed. Fall through to relaunch child
                                    // with the current (old) wrapper rather than
                                    // leaving no node running.
                                    break SENTINEL_RESTART;
                                }
                                Ok(s)
                                    if s.code()
                                        == Some(
                                            super::super::update::EXIT_CODE_BUNDLE_UPDATE_STAGED,
                                        ) =>
                                {
                                    // macOS DMG-swap: the detached updater
                                    // will swap /Applications/Freenet.app
                                    // after this process exits and relaunch
                                    // the new bundle. Do NOT re-exec.
                                    log_wrapper_event(
                                        log_dir,
                                        "Bundle update staged; exiting for updater to take over",
                                    );
                                    status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                                    #[cfg(target_os = "macos")]
                                    freenet::record_quic_breaker_deliberate_stop(
                                        &quic_stop_note,
                                        child.id(),
                                    );
                                    drop(child.kill());
                                    drop(child.wait());
                                    return Ok(());
                                }
                                Ok(_) => {
                                    // Exit code 2 = already up to date, or other
                                    // non-zero = update failed. Either way, no restart.
                                    log_wrapper_event(log_dir, "No update available");
                                    status_tx.send(WrapperStatus::UpToDate).ok();
                                }
                                Err(e) => {
                                    log_wrapper_event(
                                        log_dir,
                                        &format!("Update check failed: {e}"),
                                    );
                                    status_tx.send(WrapperStatus::Running).ok();
                                }
                            }
                        }
                        super::super::tray::TrayAction::OpenDashboard => {
                            open_url_in_browser(DASHBOARD_URL);
                        }
                    }
                }
            }

            // Sleep briefly before polling again
            std::thread::sleep(std::time::Duration::from_millis(250));
        };

        // The child's own runtime, taken as it exits and before any update
        // runs, so the updater's time is never counted as a healthy run.
        // Applied here, before the tray Restart/Stop sentinels `continue`, so
        // a healthy run ended from the tray also starts a fresh count.
        let child_runtime_secs = child_started.elapsed().as_secs();
        note_child_runtime(&mut state, child_runtime_secs);

        // Restart sentinel from tray Restart action — skip exit code handling
        if exit_code == SENTINEL_RESTART {
            continue;
        }

        // Stop sentinel — enter stopped state, wait for Start/Quit/Restart
        if exit_code == SENTINEL_STOP {
            #[cfg(any(target_os = "windows", target_os = "macos"))]
            if let Some((action_rx, status_tx)) = tray {
                if !wait_while_stopped(
                    log_dir,
                    &exe_path,
                    action_rx,
                    &pending_tray_actions,
                    status_tx,
                ) {
                    return Ok(());
                }
            }
            continue;
        }

        // Determine if this is a port conflict (for the state machine)
        let is_port_conflict = stderr_path
            .exists()
            .then(|| std::fs::read_to_string(&stderr_path).unwrap_or_default())
            .map(|s| s.contains("already in use"))
            .unwrap_or(false);

        // Sample whether the wrapper itself received a shutdown signal before
        // running any post-exit update, probation check, or relaunch (#5228).
        let wrapper_terminating = wrapper_shutdown_requested();

        // #4073 crash-loop auto-rollback (in-process). The exit-42 path below
        // handles the voluntary-update code. Here we catch the OTHER non-graceful
        // crash exits the watchdog never produces — panics (101), signal deaths
        // (surfaced as exit code 1 here), and early-startup errors (1) — so a
        // freshly-installed version that crash-loops on one of those still rolls
        // back. Gated on an unexpired probation marker so an ordinary crash of
        // a committed version never spawns an updater subprocess (an expired
        // one is ignored here, #6667; one for another version is cleared by
        // the `freenet update` this starts). Forwarding the
        // exit code lets `freenet update` classify and count the crash locally
        // (no GitHub call); if it rolled the binary back, re-exec the wrapper so
        // the restored binary runs.
        //
        // NOTE: intentional, benign difference from the macOS launchd wrapper
        // script — that script does NOT pre-gate on a probation marker (it can't
        // cheaply read one from shell), so a committed-version crash there spawns
        // `freenet update` (which finds no marker -> Proceed). Both are safe; the
        // in-process gate just avoids an unnecessary subprocess in the common
        // committed-crash case where we have the marker check in hand.
        let probation_crash = !wrapper_terminating
            && is_probation_crash(
                exit_code,
                is_port_conflict,
                super::super::rollback::read_unexpired_probation().is_some(),
            );
        //
        // Exit 46 (the update-check task died, #5974) also reaches this block,
        // but `freenet update` does not count it as a crash: it takes the
        // ordinary update flow, which can install a newer release or, in the
        // macOS app, stage a bundle. That is the only update this wrapper
        // runs for a 46 outside its crash-loop attempts, so it is kept, and
        // handled like those attempts: bounded, and a staged bundle exits the
        // wrapper for the updater.
        // Time a probation update for exit 46 took, taken off the backoff
        // below as the crash-loop update does with its own.
        let mut probation_update_took = std::time::Duration::ZERO;
        if probation_crash && exit_code == super::super::auto_update::EXIT_CODE_UPDATE_TASK_ENDED {
            log_wrapper_event(log_dir, &probation_stop_log_line(exit_code));
            let run = probation_update_after_task_end(&exe_path, log_dir, exit_code, || {
                #[cfg(any(target_os = "windows", target_os = "macos"))]
                if let Some((_, status_tx)) = tray {
                    status_tx.send(WrapperStatus::Updating).ok();
                }
            });
            probation_update_took = run.took;
            match run.next {
                CrashLoopUpdateNext::RestartWrapper => {
                    #[cfg(any(target_os = "windows", target_os = "macos"))]
                    if let Some((_, status_tx)) = tray {
                        status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                    }
                    if spawn_new_wrapper(&exe_path, log_dir) {
                        return Ok(());
                    }
                    // Re-exec failed: relaunch the child with the new
                    // on-disk binary rather than leaving no node running.
                    continue;
                }
                CrashLoopUpdateNext::ExitForBundleUpdater => {
                    #[cfg(any(target_os = "windows", target_os = "macos"))]
                    if let Some((_, status_tx)) = tray {
                        status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                    }
                    return Ok(());
                }
                // Nothing installed: the normal backoff below.
                CrashLoopUpdateNext::Relaunch => {}
            }
        } else if probation_crash {
            log_wrapper_event(log_dir, &probation_stop_log_line(exit_code));
            let result = spawn_update_command(&exe_path, log_dir, PostStopEnv::ExitCode(exit_code));
            if matches!(
                super::super::update::classify_update_subprocess(&result),
                super::super::update::UpdateSubprocessOutcome::BinaryReplaced
            ) {
                log_wrapper_event(
                    log_dir,
                    "Crash-loop auto-rollback restored the previous binary; restarting wrapper",
                );
                if spawn_new_wrapper(&exe_path, log_dir) {
                    return Ok(());
                }
                // Re-exec failed: relaunch the child with the (now restored)
                // on-disk binary rather than leaving no node running.
                continue;
            }
            // Crash recorded / rollback unavailable: fall through to the normal
            // crash backoff via the state machine below.
        }

        // For exit code 42, run the update first and pass result to state machine.
        // On Windows, this works because replace_binary() renames the running exe
        // (freenet.exe → freenet.exe.old) rather than deleting it. Windows allows
        // renaming a running executable. The new binary is placed at the original
        // path, so the next child launch uses it. The .old file is cleaned up on
        // the subsequent update.
        let update_succeeded = if !wrapper_terminating && exit_code == WRAPPER_EXIT_UPDATE_NEEDED {
            log_wrapper_event(log_dir, "Update needed, running freenet update...");

            #[cfg(any(target_os = "windows", target_os = "macos"))]
            if let Some((_, status_tx)) = tray {
                status_tx.send(WrapperStatus::Updating).ok();
            }

            // Post-stop auto-update: pass the node's exit code so `freenet
            // update` can drive crash-loop auto-rollback (#4073).
            let result = spawn_update_command(&exe_path, log_dir, PostStopEnv::ExitCode(exit_code));
            let outcome = super::super::update::classify_update_subprocess(&result);

            // Drive the persistent auto-update failure counter used by
            // `check_if_update_available` to break the exit-42 restart loop
            // (#3934). The split between `SpawnFailed` (records) and
            // `OtherFailure` (no change) is deliberate: transient GitHub/
            // network errors must NOT accumulate toward the lockout
            // (Codex P1 review on PR #3941), only environmental failures
            // (exe missing/locked) should. Install-stage failures (AV
            // holding freenet.exe) are recorded inside the subprocess
            // itself at `update.rs` on `replace_binary` error, so those
            // still lock out after MAX_UPDATE_FAILURES.
            match super::super::update::update_counter_action(outcome) {
                super::super::update::UpdateCounterAction::Clear => {
                    super::super::auto_update::clear_update_failures();
                }
                super::super::update::UpdateCounterAction::Record => {
                    super::super::auto_update::record_update_failure();
                }
                super::super::update::UpdateCounterAction::NoChange => {}
            }

            // macOS DMG-swap: if the update subprocess exits with the
            // bundle-staged code, the detached updater takes over after
            // this process exits. We must not re-exec or retry; just
            // return Ok so the wrapper exits cleanly and the updater can
            // swap /Applications/Freenet.app.
            if outcome == super::super::update::UpdateSubprocessOutcome::BundleUpdateStaged {
                log_wrapper_event(
                    log_dir,
                    "Bundle update staged during auto-update; exiting for updater",
                );
                #[cfg(any(target_os = "windows", target_os = "macos"))]
                if let Some((_, status_tx)) = tray {
                    status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                }
                return Ok(());
            }

            let ok = outcome == super::super::update::UpdateSubprocessOutcome::BinaryReplaced;
            if ok {
                log_wrapper_event(log_dir, "Update successful, restarting...");
            } else {
                log_wrapper_event(log_dir, "Update failed");
            }
            Some(ok)
        } else {
            None
        };

        // Use the tested state machine to determine next action. On Unix, exit
        // 43 attempts a bounded version-blind orphan reap (#5577) before
        // deciding whether to relaunch, back off, or defer cleanly.
        let action = if !wrapper_terminating && exit_code == WRAPPER_EXIT_ALREADY_RUNNING {
            let Some(action) = resolve_exit_43_action(&mut state, || {
                #[cfg(unix)]
                {
                    #[cfg(target_os = "macos")]
                    let should_abort = || {
                        wrapper_shutdown_requested() || tray_inbox.is_some_and(tray_quit_requested)
                    };
                    #[cfg(not(target_os = "macos"))]
                    let should_abort = wrapper_shutdown_requested;
                    let summary = super::purge::reap_orphan_freenet_processes(
                        log_dir,
                        "wrapper exit 43",
                        &should_abort,
                    );
                    classify_exit_43_reap_summary(&summary)
                }
                #[cfg(not(unix))]
                {
                    Exit43ReapOutcome::NoOrphan
                }
            }) else {
                return Ok(());
            };
            action
        } else {
            next_wrapper_action(
                &mut state,
                exit_code,
                is_port_conflict,
                update_succeeded,
                wrapper_terminating,
            )
        };

        // #4382 (cross-process): when exit 43 terminates this wrapper process,
        // the in-memory streak resets on relaunch, so persist the streak to
        // disk. In-process exit-43 retries/backoffs are tracked by the
        // in-process streak below instead of double-counting.
        if !wrapper_terminating
            && should_persist_exit_43_streak(exit_code, &action, state.stuck_just_crossed)
        {
            handle_persistent_stuck_relaunch(log_dir, exit_code, /* is_port_conflict */ true);
        }

        // #4382 (in-process): when the same failure has repeated
        // WRAPPER_STUCK_NOTIFY_THRESHOLD times in a row within a single wrapper
        // process (repeated non-43 crashes, or the bind-conflict KillAndRetry
        // window), surface it once. The pure `stuck_loop_action` decides Write
        // (threshold crossed), Clear (recovered, or the cause changed mid-loop
        // leaving a stale file), or None.
        match stuck_loop_action(
            state.stuck_just_crossed,
            state.signature_changed,
            state.identical_failure_streak,
        ) {
            StuckLoopAction::Write => {
                let status = stuck_status_for_exit(
                    exit_code,
                    is_port_conflict,
                    state.identical_failure_streak,
                );
                log_wrapper_event(log_dir, &status.log_line());
                write_stuck_status_file(log_dir, &status);
                notify_stuck_wrapper(&status);
            }
            StuckLoopAction::Clear => {
                // The wrapper is making progress again (or switched cause), so
                // clear any stale stuck-status file so the homepage banner
                // doesn't linger / show the wrong recovery hint. On a clean
                // exit / successful update also clear the persisted
                // cross-process streak so a later unrelated failure starts from
                // zero (GC discipline).
                clear_stuck_status_file(log_dir);
                if state.identical_failure_streak == 0 {
                    clear_stuck_streak_file(log_dir);
                }
            }
            StuckLoopAction::None => {}
        }

        match action {
            WrapperAction::Update => {
                // Update succeeded — re-exec the wrapper so the tray shows
                // the correct new version (compiled-in to the new binary).
                #[cfg(any(target_os = "windows", target_os = "macos"))]
                if let Some((_, status_tx)) = tray {
                    status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                    // Brief pause so the tray can display the message
                    std::thread::sleep(std::time::Duration::from_secs(2));
                }
                if spawn_new_wrapper(&exe_path, log_dir) {
                    return Ok(());
                }
                // Spawn failed — fall through to relaunch child with current wrapper.
            }
            WrapperAction::Exit => {
                let reason = if wrapper_terminating {
                    "Wrapper shutdown requested, exiting cleanly"
                } else if exit_code == WRAPPER_EXIT_ALREADY_RUNNING {
                    "Another instance is already running, exiting cleanly"
                } else {
                    "Exiting"
                };
                log_wrapper_event(log_dir, reason);
                #[cfg(any(target_os = "windows", target_os = "macos"))]
                if let Some((action_rx, _)) = tray {
                    hold_tray_until_quit(action_rx, &WRAPPER_SHUTDOWN_REQUESTED);
                }
                return Ok(());
            }
            WrapperAction::KillAndRetry => {
                log_wrapper_event(
                    log_dir,
                    &format!(
                        "Port conflict detected (attempt {}/{WRAPPER_MAX_PORT_CONFLICT_KILLS}) — reaping orphaned process and retrying...",
                        state.port_conflict_kills,
                    ),
                );
                #[cfg(any(target_os = "windows", target_os = "macos"))]
                {
                    if !kill_stale_freenet_processes(log_dir, tray_inbox) {
                        return Ok(());
                    }
                    if !sleep_interruptible(std::time::Duration::from_secs(2), tray_inbox) {
                        return Ok(());
                    }
                }
                #[cfg(not(any(target_os = "windows", target_os = "macos")))]
                {
                    if !kill_stale_freenet_processes(log_dir, None) {
                        return Ok(());
                    }
                    if !sleep_interruptible(std::time::Duration::from_secs(2), None) {
                        return Ok(());
                    }
                }
            }
            WrapperAction::RetryAfterOrphanReap => {
                log_wrapper_event(
                    log_dir,
                    &format!(
                        "Reaped orphaned freenet node holding the port on exit 43 (attempt {}/{WRAPPER_MAX_PORT_CONFLICT_KILLS}), relaunching...",
                        state.exit_43_reap_attempts,
                    ),
                );
                #[cfg(any(target_os = "windows", target_os = "macos"))]
                if !sleep_interruptible(std::time::Duration::from_secs(2), tray_inbox) {
                    return Ok(());
                }
                #[cfg(not(any(target_os = "windows", target_os = "macos")))]
                if !sleep_interruptible(std::time::Duration::from_secs(2), None) {
                    return Ok(());
                }
            }
            WrapperAction::BackoffAndRelaunch { secs } => {
                if state.consecutive_failures >= WRAPPER_MAX_CONSECUTIVE_FAILURES {
                    log_wrapper_event(
                        log_dir,
                        &format!(
                            "Giving up after {} consecutive failures. \
                             Run 'freenet network' manually to diagnose.",
                            state.consecutive_failures,
                        ),
                    );
                    #[cfg(any(target_os = "windows", target_os = "macos"))]
                    if let Some((action_rx, _)) = tray {
                        hold_tray_until_quit(action_rx, &WRAPPER_SHUTDOWN_REQUESTED);
                    }
                    return Ok(());
                }

                // #6152: a crash loop never reaches the node's own update
                // check if every run dies first, so at a few crash counts
                // (`crash_update_due`) the wrapper tries `freenet update`
                // itself, inside the backoff wait it was going to sleep
                // anyway (`crash_update_wanted` says when not to).
                let mut secs = secs.saturating_sub(probation_update_took.as_secs());
                if let Some(post_stop_env) = crash_update_wanted(
                    exit_code,
                    is_port_conflict,
                    probation_crash,
                    state.consecutive_failures,
                ) {
                    let run = crash_loop_update(
                        &exe_path,
                        log_dir,
                        post_stop_env,
                        state.consecutive_failures,
                        || {
                            #[cfg(any(target_os = "windows", target_os = "macos"))]
                            if let Some((_, status_tx)) = tray {
                                status_tx.send(WrapperStatus::Updating).ok();
                            }
                        },
                    );
                    match run.next {
                        CrashLoopUpdateNext::RestartWrapper => {
                            clear_stuck_status_file(log_dir);
                            clear_stuck_streak_file(log_dir);
                            #[cfg(any(target_os = "windows", target_os = "macos"))]
                            if let Some((_, status_tx)) = tray {
                                status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                            }
                            if spawn_new_wrapper(&exe_path, log_dir) {
                                return Ok(());
                            }
                            state = WrapperState::new();
                            continue;
                        }
                        CrashLoopUpdateNext::ExitForBundleUpdater => {
                            clear_stuck_status_file(log_dir);
                            clear_stuck_streak_file(log_dir);
                            #[cfg(any(target_os = "windows", target_os = "macos"))]
                            if let Some((_, status_tx)) = tray {
                                status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                            }
                            return Ok(());
                        }
                        CrashLoopUpdateNext::Relaunch => {}
                    }
                    secs = secs.saturating_sub(run.took.as_secs());
                }

                #[cfg(any(target_os = "windows", target_os = "macos"))]
                if let Some((_, status_tx)) = tray {
                    status_tx.send(WrapperStatus::Stopped).ok();
                }

                let msg = if exit_code == 0 {
                    format!(
                        "Child exited unexpectedly with code 0 (wrapper was not asked to stop), restarting after {secs}s backoff..."
                    )
                } else {
                    format!("Exited with code {exit_code}, restarting after {secs}s backoff...")
                };
                log_wrapper_event(log_dir, &msg);
                // Loop: CheckUpdate resumes backoff; Relaunch/Quit/Completed break out.
                loop {
                    #[cfg(any(target_os = "windows", target_os = "macos"))]
                    let interrupt = sleep_with_jitter_interruptible(secs, tray.map(|(rx, _)| rx));
                    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
                    let interrupt = sleep_with_jitter_interruptible(secs, None);
                    match interrupt {
                        BackoffInterrupt::Quit => return Ok(()),
                        BackoffInterrupt::Relaunch => {
                            log_wrapper_event(log_dir, "Relaunch requested during backoff");
                            state.consecutive_failures = 0;
                            break; // relaunch
                        }
                        BackoffInterrupt::CheckUpdate => {
                            // Run the update check. Only relaunch if an update
                            // was actually installed; otherwise resume backoff.
                            // This prevents users from defeating the crash
                            // backoff by repeatedly clicking "Check for Updates".
                            log_wrapper_event(log_dir, "Update check requested during backoff");
                            #[cfg(any(target_os = "windows", target_os = "macos"))]
                            if let Some((_, status_tx)) = tray {
                                status_tx.send(WrapperStatus::Updating).ok();
                                // Manual "Check for Updates" during backoff: not
                                // a crash, so no post-stop code (#4073).
                                let result =
                                    spawn_update_command(&exe_path, log_dir, PostStopEnv::Unset);
                                let outcome =
                                    super::super::update::classify_update_subprocess(&result);

                                // Drive the persistent failure counter for
                                // the user-initiated check path identically
                                // to the auto-update path above — see the
                                // long comment there for the SpawnFailed vs.
                                // OtherFailure rationale (#3934 / Codex P1).
                                match super::super::update::update_counter_action(outcome) {
                                    super::super::update::UpdateCounterAction::Clear => {
                                        super::super::auto_update::clear_update_failures();
                                    }
                                    super::super::update::UpdateCounterAction::Record => {
                                        super::super::auto_update::record_update_failure();
                                    }
                                    super::super::update::UpdateCounterAction::NoChange => {}
                                }

                                match outcome {
                                    super::super::update::UpdateSubprocessOutcome::BinaryReplaced => {
                                        log_wrapper_event(
                                            log_dir,
                                            "Update installed during backoff, restarting wrapper...",
                                        );
                                        status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                                        if spawn_new_wrapper(&exe_path, log_dir) {
                                            return Ok(());
                                        }
                                        // Spawn failed. Relaunch with current wrapper.
                                        state.consecutive_failures = 0;
                                        break;
                                    }
                                    super::super::update::UpdateSubprocessOutcome::BundleUpdateStaged => {
                                        log_wrapper_event(
                                            log_dir,
                                            "Bundle update staged during backoff; exiting for updater",
                                        );
                                        status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                                        return Ok(());
                                    }
                                    super::super::update::UpdateSubprocessOutcome::AlreadyUpToDate => {
                                        log_wrapper_event(log_dir, "No update available");
                                        status_tx.send(WrapperStatus::UpToDate).ok();
                                    }
                                    super::super::update::UpdateSubprocessOutcome::SpawnFailed => {
                                        let msg = match &result {
                                            Err(e) => {
                                                format!("Update subprocess failed to spawn: {e}")
                                            }
                                            Ok(_) => {
                                                // Unreachable: classify only returns
                                                // SpawnFailed for Err results.
                                                "Update subprocess failed to spawn".to_string()
                                            }
                                        };
                                        log_wrapper_event(log_dir, &msg);
                                        status_tx.send(WrapperStatus::Stopped).ok();
                                    }
                                    super::super::update::UpdateSubprocessOutcome::OtherFailure => {
                                        let msg = if let Ok(s) = &result {
                                            format!(
                                                "Update check failed with exit code {:?}",
                                                s.code()
                                            )
                                        } else {
                                            // Stopped by a wrapper shutdown.
                                            "Update check failed".to_string()
                                        };
                                        log_wrapper_event(log_dir, &msg);
                                        status_tx.send(WrapperStatus::Stopped).ok();
                                    }
                                }
                            }
                            // No update installed — resume backoff
                            continue;
                        }
                        BackoffInterrupt::Completed => break, // normal backoff done
                    }
                }
            }
        }
    }
}

/// Maximum number of wrapper log files to keep (one per day).
const WRAPPER_LOG_RETENTION_DAYS: usize = 7;

/// Append a timestamped message to a date-based wrapper log file.
/// Files are named `freenet-wrapper.YYYY-MM-DD.log` with automatic rotation.
/// Old files beyond `WRAPPER_LOG_RETENTION_DAYS` are deleted.
pub(super) fn log_wrapper_event(log_dir: &Path, message: &str) {
    use std::io::Write;

    // One clock read, so the line's time and the file's date agree.
    let now = chrono::Local::now();
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(wrapper_log_path_on(log_dir, now))
    {
        let timestamp = now.format("%H:%M:%S");
        drop(writeln!(file, "{timestamp}: {message}"));
    }
    // Also print to stderr for debugging when run manually
    eprintln!("{message}");

    // Clean up old log files (best-effort, don't let cleanup failure block anything)
    cleanup_old_wrapper_logs(log_dir);
}

/// Today's wrapper log file.
fn wrapper_log_path(log_dir: &Path) -> std::path::PathBuf {
    wrapper_log_path_on(log_dir, chrono::Local::now())
}

/// The wrapper log file for the day `now` falls on.
fn wrapper_log_path_on(log_dir: &Path, now: chrono::DateTime<chrono::Local>) -> std::path::PathBuf {
    log_dir.join(format!("freenet-wrapper.{}.log", now.format("%Y-%m-%d")))
}

/// Status the wrapper writes to `STUCK_STATUS_FILE_NAME` once a repeated,
/// identical failure has crossed `WRAPPER_STUCK_NOTIFY_THRESHOLD` (#4382).
///
/// Serialized as JSON so a future homepage reader can render an operator
/// banner even when the served node is a stale orphan answering on the port.
/// The reader is not yet wired (follow-up to #4382); today's delivered signals
/// are the log line and the macOS osascript notification.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct StuckWrapperStatus {
    /// Child exit code that keeps repeating.
    pub(super) exit_code: i32,
    /// Whether the repeated failure was detected as a port conflict.
    pub(super) is_port_conflict: bool,
    /// How many consecutive identical failures have occurred.
    pub(super) failure_count: u32,
    /// Human-readable last-error summary (exit code + cause).
    pub(super) last_error: String,
    /// One-line recovery hint for the operator.
    pub(super) recovery_hint: String,
}

impl StuckWrapperStatus {
    pub(super) fn new(exit_code: i32, is_port_conflict: bool, failure_count: u32) -> Self {
        let cause = if exit_code == WRAPPER_EXIT_PORT_IN_USE {
            format!("exit {exit_code}: the dashboard port is held by another (non-Freenet) program")
        } else if is_port_conflict {
            // exit 43 / "address already in use" against a held port is the
            // #3967 stale-orphan signature.
            format!("exit {exit_code} — the dashboard port is held by another process")
        } else {
            format!("exit {exit_code}")
        };
        let last_error =
            format!("Node failed {failure_count} times in a row with the same cause: {cause}.");
        let recovery_hint = if exit_code == WRAPPER_EXIT_PORT_IN_USE {
            "Another program is using Freenet's dashboard port. \
             Stop that program or configure Freenet to use a different port with --ws-api-port."
                .to_string()
        } else if is_port_conflict {
            "The background service looks stuck on an old process holding the port. \
             Recover with: freenet service stop && freenet service start \
             (or kill the stale 'freenet network' process holding the dashboard port)."
                .to_string()
        } else {
            "The background service is repeatedly crashing on startup. \
             Recover with: freenet service stop && freenet service start, \
             then check the wrapper logs for the underlying error."
                .to_string()
        };
        Self {
            exit_code,
            is_port_conflict: is_port_conflict || exit_code == WRAPPER_EXIT_PORT_IN_USE,
            failure_count,
            last_error,
            recovery_hint,
        }
    }

    /// Single log line summarizing the stuck condition.
    pub(super) fn log_line(&self) -> String {
        format!(
            "Wrapper appears stuck: {} {}",
            self.last_error, self.recovery_hint
        )
    }
}

/// Write the stuck status to `STUCK_STATUS_FILE_NAME` under the log directory.
/// Best-effort: a write failure must never block the wrapper loop.
pub(super) fn write_stuck_status_file(log_dir: &Path, status: &StuckWrapperStatus) {
    let path = log_dir.join(STUCK_STATUS_FILE_NAME);
    match serde_json::to_string_pretty(status) {
        Ok(json) => {
            if let Err(e) = std::fs::write(&path, json) {
                eprintln!("Failed to write stuck-status file {}: {e}", path.display());
            }
        }
        Err(e) => eprintln!("Failed to serialize stuck-status: {e}"),
    }
}

/// Remove the stuck status file (best-effort) once the wrapper recovers, so a
/// stale banner doesn't linger. A missing file is not an error.
pub(super) fn clear_stuck_status_file(log_dir: &Path) {
    let path = log_dir.join(STUCK_STATUS_FILE_NAME);
    if path.exists() {
        drop(std::fs::remove_file(&path));
    }
}

/// Persisted, *cross-process* identical-failure streak (#4382).
///
/// The dominant #3967 wedge makes the child exit 43 against a stale orphan on
/// the port; the wrapper then exits and launchd relaunches it fresh, so the
/// in-memory streak resets every cycle and the in-process detector never fires.
/// This record, written to `STUCK_STREAK_FILE_NAME` under the log dir, lets the
/// count survive across relaunches.
///
/// GC/TTL discipline (AGENTS.md "WHEN writing cleanup/GC logic"): the streak is
/// reset (not accumulated) whenever the cause changes, the binary `version`
/// changes, or the record is older than `STUCK_STREAK_TTL_SECS`. A stale file
/// can therefore never trip the detector forever.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct PersistentStuckStreak {
    pub(super) exit_code: i32,
    pub(super) is_port_conflict: bool,
    /// Compiled binary version that observed this streak. A version change
    /// means a different binary — a fresh episode, not a continuation.
    pub(super) version: String,
    /// Consecutive identical cross-process failures so far.
    pub(super) count: u32,
    /// Unix seconds of the last update, for TTL-based staleness reset.
    pub(super) updated_unix_secs: u64,
}

/// Pure decision for the cross-process streak (#4382): given the previously
/// persisted record (if any), the new failure signature, the current binary
/// `version`, and the current time, compute the record to persist and whether
/// this update crosses `WRAPPER_STUCK_NOTIFY_THRESHOLD` for the first time.
///
/// The streak resets to 1 (a fresh episode) when the signature differs, the
/// version differs, or the prior record is older than `STUCK_STREAK_TTL_SECS`.
/// It fires exactly once — on the relaunch whose `count` first reaches the
/// threshold — so a long stale loop doesn't re-notify on every cycle.
///
/// Kept pure (no filesystem/clock access) so the three branches — accumulate,
/// reset-on-cause/version-change, reset-on-TTL — are unit-testable.
pub(super) fn persistent_streak_action(
    prior: Option<&PersistentStuckStreak>,
    exit_code: i32,
    is_port_conflict: bool,
    version: &str,
    now_unix_secs: u64,
) -> (PersistentStuckStreak, bool) {
    let continues = prior.is_some_and(|p| {
        p.exit_code == exit_code
            && p.is_port_conflict == is_port_conflict
            && p.version == version
            && now_unix_secs.saturating_sub(p.updated_unix_secs) <= STUCK_STREAK_TTL_SECS
    });
    let count = if continues {
        // Safe: `continues` implies `prior` is Some.
        prior.map(|p| p.count).unwrap_or(0).saturating_add(1)
    } else {
        1
    };
    // Fire exactly on the transition into the threshold, not on every later
    // identical relaunch.
    let just_crossed = count == WRAPPER_STUCK_NOTIFY_THRESHOLD;
    let record = PersistentStuckStreak {
        exit_code,
        is_port_conflict,
        version: version.to_string(),
        count,
        updated_unix_secs: now_unix_secs,
    };
    (record, just_crossed)
}

/// Read the persisted cross-process streak record, if present and parseable.
/// A missing or malformed file is treated as "no prior streak".
pub(super) fn read_stuck_streak_file(log_dir: &Path) -> Option<PersistentStuckStreak> {
    let path = log_dir.join(STUCK_STREAK_FILE_NAME);
    let json = std::fs::read_to_string(&path).ok()?;
    serde_json::from_str(&json).ok()
}

/// Write the persisted cross-process streak record (best-effort).
pub(super) fn write_stuck_streak_file(log_dir: &Path, record: &PersistentStuckStreak) {
    let path = log_dir.join(STUCK_STREAK_FILE_NAME);
    match serde_json::to_string_pretty(record) {
        Ok(json) => {
            if let Err(e) = std::fs::write(&path, json) {
                eprintln!("Failed to write stuck-streak file {}: {e}", path.display());
            }
        }
        Err(e) => eprintln!("Failed to serialize stuck-streak: {e}"),
    }
}

/// Remove the persisted cross-process streak file (best-effort) once the
/// wrapper makes progress, so a later unrelated failure starts from zero.
pub(super) fn clear_stuck_streak_file(log_dir: &Path) {
    let path = log_dir.join(STUCK_STREAK_FILE_NAME);
    if path.exists() {
        drop(std::fs::remove_file(&path));
    }
}

/// Current wall-clock time in Unix seconds (real time is correct here: this is
/// operator-facing staleness bookkeeping on disk across OS process restarts,
/// not simulated node logic, and lives in the `src/bin` CLI rather than the
/// `crates/core` library subject to the `TimeSource` rule).
fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Record an exit-43-style relaunch (stale orphan on the port) against the
/// persisted cross-process streak and, if it first crosses the threshold,
/// surface the stuck signal. Called on the `WRAPPER_EXIT_ALREADY_RUNNING` path
/// in the loop, since that path exits the process before the in-memory streak
/// can ever accumulate.
fn handle_persistent_stuck_relaunch(log_dir: &Path, exit_code: i32, is_port_conflict: bool) {
    let prior = read_stuck_streak_file(log_dir);
    let (record, just_crossed) = persistent_streak_action(
        prior.as_ref(),
        exit_code,
        is_port_conflict,
        env!("CARGO_PKG_VERSION"),
        now_unix_secs(),
    );
    write_stuck_streak_file(log_dir, &record);
    if just_crossed {
        let status = StuckWrapperStatus::new(exit_code, is_port_conflict, record.count);
        log_wrapper_event(log_dir, &status.log_line());
        write_stuck_status_file(log_dir, &status);
        notify_stuck_wrapper(&status);
    }
}

/// Surface the stuck condition as a desktop notification. macOS uses
/// `osascript display notification`; other platforms rely on the status file +
/// log line (the banner half of #4382), so this is a no-op there.
fn notify_stuck_wrapper(status: &StuckWrapperStatus) {
    #[cfg(target_os = "macos")]
    {
        // AppleScript string-literal escaping: backslash and double-quote.
        let body = applescript_escape(&status.last_error);
        let title = applescript_escape("Freenet service may be stuck");
        let script = format!("display notification \"{body}\" with title \"{title}\"");
        // Best-effort: a notification failure must never block the wrapper.
        if let Err(e) = std::process::Command::new("osascript")
            .arg("-e")
            .arg(&script)
            // Null all three handles: the wrapper has detached from its
            // console (see the FreeConsole cross-reference in run_wrapper).
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            eprintln!("Failed to post stuck-wrapper notification: {e}");
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = status;
    }
}

/// Escape a string for safe interpolation into an AppleScript string literal
/// (backslash first, then double-quote). Kept as a pure function so it can be
/// unit-tested on non-macOS CI.
#[allow(dead_code)] // Only called on macOS, but tested everywhere.
pub(super) fn applescript_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Delete wrapper log files older than the retention period.
fn cleanup_old_wrapper_logs(log_dir: &Path) {
    let entries = match std::fs::read_dir(log_dir) {
        Ok(e) => e,
        Err(_) => return,
    };

    let mut wrapper_logs: Vec<std::path::PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.starts_with("freenet-wrapper.") && n.ends_with(".log"))
                .unwrap_or(false)
        })
        .collect();

    if wrapper_logs.len() <= WRAPPER_LOG_RETENTION_DAYS {
        return;
    }

    // Sort by name (date is embedded, so lexicographic = chronological)
    wrapper_logs.sort();

    // Remove oldest files beyond retention
    let to_remove = wrapper_logs.len() - WRAPPER_LOG_RETENTION_DAYS;
    for path in &wrapper_logs[..to_remove] {
        drop(std::fs::remove_file(path));
    }
}

/// Borrowed tray action channel plus a local buffer preserving non-Quit actions
/// received during orphan reaping waits.
#[cfg(any(target_os = "windows", target_os = "macos", test))]
pub(super) type TrayInbox<'a> = (
    &'a std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
    &'a std::cell::RefCell<std::collections::VecDeque<super::super::tray::TrayAction>>,
);

/// Decision produced by [`drain_pre_spawn_tray_actions`] from tray actions
/// buffered while the wrapper waited on startup or port-conflict reaping.
#[cfg(any(target_os = "windows", target_os = "macos", test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreSpawnTrayOutcome {
    Proceed,
    Stop,
    Quit,
}

#[cfg(any(target_os = "windows", target_os = "macos", test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PreSpawnTrayPlan {
    pub(super) outcome: PreSpawnTrayOutcome,
    pub(super) open_logs: bool,
}

/// Resolve buffered tray actions before spawning the node.
///
/// - `Quit` takes immediate precedence and exits the wrapper.
/// - `Start` / `Restart` vs `Stop` are resolved in click order (last wins),
///   dropping pre-spawn `Start`/`Restart` so a `[Start, Stop]` sequence stays
///   stopped and a pre-spawn `Restart` does not immediately kill the freshly
///   launched node.
/// - `ViewLogs` is reported via `open_logs`.
/// - `CheckUpdate` is preserved in FIFO order in `pending`.
/// - `OpenDashboard` is preserved in `pending` when proceeding (so it opens
///   once the node starts) and cleared when stopping.
#[cfg(any(target_os = "windows", target_os = "macos", test))]
pub(super) fn drain_pre_spawn_tray_actions(
    pending: &mut std::collections::VecDeque<super::super::tray::TrayAction>,
) -> PreSpawnTrayPlan {
    use super::super::tray::TrayAction;

    let mut stop_requested = false;
    let mut open_logs = false;
    let mut open_dashboard = false;
    let mut deferred = std::collections::VecDeque::new();

    while let Some(action) = pending.pop_front() {
        match action {
            TrayAction::Quit => {
                pending.clear();
                return PreSpawnTrayPlan {
                    outcome: PreSpawnTrayOutcome::Quit,
                    open_logs: false,
                };
            }
            TrayAction::Stop => {
                stop_requested = true;
                open_dashboard = false;
            }
            TrayAction::Start | TrayAction::Restart => {
                stop_requested = false;
            }
            TrayAction::ViewLogs => {
                open_logs = true;
            }
            TrayAction::OpenDashboard => {
                open_dashboard = true;
            }
            TrayAction::CheckUpdate => {
                deferred.push_back(TrayAction::CheckUpdate);
            }
        }
    }

    if !stop_requested && open_dashboard {
        deferred.push_back(TrayAction::OpenDashboard);
    }
    *pending = deferred;

    PreSpawnTrayPlan {
        outcome: if stop_requested {
            PreSpawnTrayOutcome::Stop
        } else {
            PreSpawnTrayOutcome::Proceed
        },
        open_logs,
    }
}

/// Pop the next buffered tray action, or poll `rx` without treating a
/// disconnected channel as Quit (a tray-less wrapper keeps running headless).
#[cfg(any(target_os = "windows", target_os = "macos", test))]
pub(super) fn next_tray_action(
    rx: &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
    pending: &std::cell::RefCell<std::collections::VecDeque<super::super::tray::TrayAction>>,
) -> Option<super::super::tray::TrayAction> {
    if let Some(action) = pending.borrow_mut().pop_front() {
        return Some(action);
    }
    rx.try_recv().ok()
}

/// Wait in the tray-stopped state until Start/Restart (returns `true`) or
/// Quit / staged bundle update / wrapper relaunch (returns `false`).
#[cfg(any(target_os = "windows", target_os = "macos"))]
fn wait_while_stopped(
    log_dir: &Path,
    exe_path: &Path,
    action_rx: &std::sync::mpsc::Receiver<super::super::tray::TrayAction>,
    pending: &std::cell::RefCell<std::collections::VecDeque<super::super::tray::TrayAction>>,
    status_tx: &std::sync::mpsc::Sender<super::super::tray::WrapperStatus>,
) -> bool {
    use super::super::tray::WrapperStatus;
    let exe_path = exe_path.to_path_buf();
    status_tx.send(WrapperStatus::Stopped).ok();
    loop {
        if wrapper_shutdown_requested() {
            log_wrapper_event(log_dir, "Wrapper shutdown requested while stopped, exiting");
            return false;
        }
        if let Some(action) = next_tray_action(action_rx, pending) {
            match action {
                super::super::tray::TrayAction::Start | super::super::tray::TrayAction::Restart => {
                    log_wrapper_event(log_dir, "Start requested via tray");
                    return true;
                }
                super::super::tray::TrayAction::Quit => {
                    return false;
                }
                super::super::tray::TrayAction::ViewLogs => {
                    super::super::tray::open_log_file();
                }
                super::super::tray::TrayAction::CheckUpdate => {
                    status_tx.send(WrapperStatus::Updating).ok();
                    let result = spawn_update_command(&exe_path, log_dir, PostStopEnv::Unset);
                    match result {
                        Ok(s) if s.success() => {
                            log_wrapper_event(
                                log_dir,
                                "Update installed while stopped, restarting wrapper...",
                            );
                            status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                            if spawn_new_wrapper(&exe_path, log_dir) {
                                return false;
                            }
                            return true;
                        }
                        Ok(s)
                            if s.code()
                                == Some(super::super::update::EXIT_CODE_BUNDLE_UPDATE_STAGED) =>
                        {
                            log_wrapper_event(
                                log_dir,
                                "Bundle update staged while stopped; exiting for updater",
                            );
                            status_tx.send(WrapperStatus::UpdatedRestarting).ok();
                            return false;
                        }
                        Ok(_) => {
                            log_wrapper_event(log_dir, "No update available");
                            status_tx.send(WrapperStatus::UpToDate).ok();
                        }
                        Err(e) => {
                            log_wrapper_event(log_dir, &format!("Update check failed: {e}"));
                        }
                    }
                }
                super::super::tray::TrayAction::OpenDashboard
                | super::super::tray::TrayAction::Stop => {}
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
}

/// Check whether `TrayAction::Quit` arrived while preserving all other tray
/// actions in `pending`.
///
/// A disconnected tray channel returns `false`: if tray startup fails,
/// `tray.rs` drops `action_tx` so the wrapper continues running headless
/// (rather than exiting 0 and causing launchd's `KeepAlive.SuccessfulExit=false`
/// to leave the user with no node).
#[cfg(any(target_os = "windows", target_os = "macos", test))]
pub(super) fn tray_quit_requested((rx, pending): TrayInbox<'_>) -> bool {
    if pending
        .borrow()
        .iter()
        .any(|a| matches!(a, super::super::tray::TrayAction::Quit))
    {
        return true;
    }
    loop {
        match rx.try_recv() {
            Ok(super::super::tray::TrayAction::Quit) => return true,
            Ok(other) => pending.borrow_mut().push_back(other),
            Err(
                std::sync::mpsc::TryRecvError::Empty | std::sync::mpsc::TryRecvError::Disconnected,
            ) => return false,
        }
    }
}

/// Sleep for `duration` in 200ms slices, returning `false` immediately if the
/// wrapper receives a shutdown signal or the tray requests Quit (while
/// preserving other tray actions in `pending`).
pub(super) fn sleep_interruptible(
    duration: std::time::Duration,
    #[cfg(any(target_os = "windows", target_os = "macos", test))] tray_inbox: Option<TrayInbox<'_>>,
    #[cfg(not(any(target_os = "windows", target_os = "macos", test)))] _tray_inbox: Option<()>,
) -> bool {
    sleep_interruptible_with_shutdown(
        duration,
        #[cfg(any(target_os = "windows", target_os = "macos", test))]
        tray_inbox,
        #[cfg(not(any(target_os = "windows", target_os = "macos", test)))]
        _tray_inbox,
        &WRAPPER_SHUTDOWN_REQUESTED,
    )
}

pub(super) fn sleep_interruptible_with_shutdown(
    duration: std::time::Duration,
    #[cfg(any(target_os = "windows", target_os = "macos", test))] tray_inbox: Option<TrayInbox<'_>>,
    #[cfg(not(any(target_os = "windows", target_os = "macos", test)))] _tray_inbox: Option<()>,
    shutdown_flag: &std::sync::atomic::AtomicBool,
) -> bool {
    let step = std::time::Duration::from_millis(200);
    let mut remaining = duration;
    while !remaining.is_zero() {
        if shutdown_flag.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        #[cfg(any(target_os = "windows", target_os = "macos", test))]
        if tray_inbox.is_some_and(tray_quit_requested) {
            return false;
        }
        let nap = remaining.min(step);
        std::thread::sleep(nap);
        remaining = remaining.saturating_sub(nap);
    }
    let stopped = shutdown_flag.load(std::sync::atomic::Ordering::Acquire);
    #[cfg(any(target_os = "windows", target_os = "macos", test))]
    let stopped = stopped || tray_inbox.is_some_and(tray_quit_requested);
    !stopped
}

/// Reap stale orphaned `freenet network` / `freenet-bin network` processes
/// from a previous wrapper instance. Called at wrapper loop startup and on
/// port-conflict retry (#6097).
///
/// Returns `true` to continue, or `false` if the user requested Quit via the
/// tray while waiting for orphans to exit.
pub(super) fn kill_stale_freenet_processes(
    log_dir: &Path,
    #[cfg(any(target_os = "windows", target_os = "macos"))] tray_inbox: Option<TrayInbox<'_>>,
    #[cfg(not(any(target_os = "windows", target_os = "macos")))] _tray_inbox: Option<()>,
) -> bool {
    #[cfg(unix)]
    {
        #[cfg(target_os = "macos")]
        let should_abort =
            || wrapper_shutdown_requested() || tray_inbox.is_some_and(tray_quit_requested);
        #[cfg(not(target_os = "macos"))]
        let should_abort = || wrapper_shutdown_requested();

        let summary =
            super::purge::reap_orphan_freenet_processes(log_dir, "wrapper", &should_abort);
        if summary.aborted {
            return false;
        }
        if summary.signaled > 0 && summary.escalated == 0 {
            #[cfg(target_os = "macos")]
            if !sleep_interruptible(std::time::Duration::from_secs(2), tray_inbox) {
                return false;
            }
            #[cfg(not(target_os = "macos"))]
            if !sleep_interruptible(std::time::Duration::from_secs(2), None) {
                return false;
            }
        }
        true
    }

    #[cfg(target_os = "windows")]
    {
        use super::windows::{FreenetServiceProcess, kill_freenet_processes_matching};
        if kill_freenet_processes_matching(FreenetServiceProcess::Node) > 0 {
            log_wrapper_event(
                log_dir,
                "Killed stale freenet network process(es) on startup",
            );
            sleep_interruptible(std::time::Duration::from_secs(2), tray_inbox)
        } else {
            true
        }
    }
}
