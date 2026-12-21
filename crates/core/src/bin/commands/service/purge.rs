use anyhow::{Context, Result};
use directories::ProjectDirs;
use freenet::tracing::tracer::get_log_dir;
use std::path::{Path, PathBuf};

#[cfg(unix)]
use super::wrapper::log_wrapper_event;

/// Per-platform directory the wrapper writes its lifecycle log to. Mirrors the
/// path `service_logs` tails, so `doctor`'s reap events land in the same place a
/// user would already be looking.
pub(super) fn doctor_log_dir() -> PathBuf {
    let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
    #[cfg(target_os = "macos")]
    {
        home.join("Library/Logs/freenet")
    }
    #[cfg(not(target_os = "macos"))]
    {
        home.join(".local/state/freenet")
    }
}

/// Maximum time to wait after SIGTERM for orphaned nodes to drain before
/// escalating to SIGKILL (#3967, #6097).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) const ORPHAN_REAP_SIGTERM_GRACE: std::time::Duration =
    std::time::Duration::from_secs(12);

/// Maximum time to wait after SIGKILL for the kernel to reap the process and
/// release its sockets before restarting.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) const ORPHAN_REAP_SIGKILL_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Polling interval while waiting for signaled orphans to exit. Short enough
/// that tray Quit interrupts the wait promptly.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) const ORPHAN_REAP_POLL_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(200);

/// One row parsed from `ps -A -ww -o uid=,pid=,ppid=,command=`.
#[cfg_attr(not(unix), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PsRow {
    pub uid: u32,
    pub pid: u32,
    pub ppid: u32,
    pub command: String,
}

/// Per-PID verification snapshot parsed from `ps -o uid=,ppid=,stat=,comm= -p <pid>`.
#[cfg_attr(not(unix), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PsProcessInfo {
    pub uid: u32,
    pub ppid: u32,
    pub stat: String,
    pub comm: String,
}

/// Result of a Unix orphan-reap pass.
#[cfg_attr(not(unix), allow(dead_code))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ReapSummary {
    /// Number of verified orphan processes sent SIGTERM.
    pub signaled: usize,
    /// Number of survivors that remained live after the grace window and were
    /// sent SIGKILL after identity re-verification.
    pub escalated: usize,
    /// True if `should_abort` fired before the reap finished (e.g. tray Quit).
    pub aborted: bool,
}

#[cfg_attr(not(unix), allow(dead_code))]
fn split_next_ws_token(s: &str) -> Option<(&str, &str)> {
    let s = s.trim_start_matches(|c: char| c.is_ascii_whitespace());
    if s.is_empty() {
        return None;
    }
    match s.find(|c: char| c.is_ascii_whitespace()) {
        Some(idx) => Some((&s[..idx], &s[idx..])),
        None => Some((s, "")),
    }
}

/// Parse lines emitted by `ps -A -ww -o uid=,pid=,ppid=,command=`.
///
/// Placing the three fixed numeric columns before the single trailing
/// free-form `command=` column preserves spaces inside install paths such as
/// `/Users/Some User/Freenet.app/Contents/MacOS/freenet-bin network`.
/// Unparseable lines are skipped (fail open).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn parse_ps_table(output: &str) -> Vec<PsRow> {
    let mut rows = Vec::new();
    for line in output.lines() {
        let Some((uid_s, rest)) = split_next_ws_token(line) else {
            continue;
        };
        let Some((pid_s, rest)) = split_next_ws_token(rest) else {
            continue;
        };
        let Some((ppid_s, rest)) = split_next_ws_token(rest) else {
            continue;
        };
        let (Ok(uid), Ok(pid), Ok(ppid)) = (
            uid_s.parse::<u32>(),
            pid_s.parse::<u32>(),
            ppid_s.parse::<u32>(),
        ) else {
            continue;
        };
        let command = rest.trim_start_matches(|c: char| c.is_ascii_whitespace());
        if command.is_empty() {
            continue;
        }
        rows.push(PsRow {
            uid,
            pid,
            ppid,
            command: command.to_string(),
        });
    }
    rows
}

/// Parse the output of `ps -o uid=,ppid=,stat=,comm= -p <pid>`.
///
/// The first three columns (`uid`, `ppid`, `stat`) never contain whitespace, so
/// the trailing `comm=` column is preserved intact even when macOS reports a
/// full executable path containing spaces.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn parse_ps_verify_output(output: &str) -> Option<PsProcessInfo> {
    let line = output.lines().find(|l| !l.trim().is_empty())?;
    let (uid_s, rest) = split_next_ws_token(line)?;
    let (ppid_s, rest) = split_next_ws_token(rest)?;
    let (stat_s, rest) = split_next_ws_token(rest)?;
    let uid = uid_s.parse::<u32>().ok()?;
    let ppid = ppid_s.parse::<u32>().ok()?;
    let comm = rest.trim();
    if stat_s.is_empty() || comm.is_empty() {
        return None;
    }
    Some(PsProcessInfo {
        uid,
        ppid,
        stat: stat_s.to_string(),
        comm: comm.to_string(),
    })
}

/// True iff `raw_comm`'s basename is exactly `freenet` or `freenet-bin`.
///
/// Handles both Linux `ps -o comm=` (basename) and macOS `ps -o comm=` (full
/// executable path, potentially containing spaces in parent directories).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn is_freenet_comm(raw_comm: &str) -> bool {
    let base = raw_comm.trim().rsplit('/').next().unwrap_or("");
    matches!(base, "freenet" | "freenet-bin")
}

/// True iff a `ps -o stat=` string denotes a zombie process (`Z*`).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn is_zombie_stat(stat: &str) -> bool {
    stat.trim().starts_with('Z')
}

/// True iff the command line sets a custom WS port, config dir, or data dir,
/// marking a deliberately separate node instance (such as a hosted server or a
/// developer's second peer) that the default service reaper must not touch.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn has_custom_instance_flag(command: &str) -> bool {
    command.split_ascii_whitespace().any(|tok| {
        matches!(tok, "--ws-api-port" | "--config-dir" | "--data-dir")
            || tok.starts_with("--ws-api-port=")
            || tok.starts_with("--config-dir=")
            || tok.starts_with("--data-dir=")
    })
}

/// True iff `command` invokes `freenet network` or `freenet-bin network`
/// (with optional trailing flags and optional path prefix, including spaces in
/// parent directories).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn is_freenet_network_command(command: &str) -> bool {
    let bytes = command.as_bytes();
    let needle = "network";
    let mut search_from = 0;
    while let Some(rel) = command[search_from..].find(needle) {
        let idx = search_from + rel;
        let end = idx + needle.len();
        search_from = end;

        let preceded_by_ws = idx > 0 && bytes[idx - 1].is_ascii_whitespace();
        let followed_by_boundary = end == bytes.len() || bytes[end].is_ascii_whitespace();
        if !preceded_by_ws || !followed_by_boundary {
            continue;
        }

        let prefix = command[..idx].trim_end_matches(|c: char| c.is_ascii_whitespace());
        if prefix.is_empty() {
            continue;
        }
        let base = prefix.rsplit('/').next().unwrap_or(prefix);
        if !matches!(base, "freenet" | "freenet-bin") {
            continue;
        }
        let prefix_has_ws = prefix.bytes().any(|b| b.is_ascii_whitespace());
        if prefix_has_ws
            && !(prefix.starts_with('/') || prefix.starts_with("./") || prefix.starts_with("../"))
        {
            continue;
        }
        return true;
    }
    false
}

/// Select orphan candidate PIDs from a `ps` snapshot:
/// - owned by `self_uid`
/// - neither `self_pid` nor PID 1
/// - `ppid == 1` (init/launchd-adopted orphan, never a user-supervised shell child)
/// - `freenet network` or `freenet-bin network` command line
/// - no custom `--ws-api-port` / `--config-dir` / `--data-dir` flag
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn select_orphan_candidates(rows: &[PsRow], self_uid: u32, self_pid: u32) -> Vec<u32> {
    let mut pids = Vec::new();
    for row in rows {
        if row.uid == self_uid
            && row.pid != self_pid
            && row.pid != 1
            && row.ppid == 1
            && is_freenet_network_command(&row.command)
            && !has_custom_instance_flag(&row.command)
            && !pids.contains(&row.pid)
        {
            pids.push(row.pid);
        }
    }
    pids
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn is_verified_live_orphan(info: &PsProcessInfo, self_uid: u32) -> bool {
    info.uid == self_uid
        && info.ppid == 1
        && !is_zombie_stat(&info.stat)
        && is_freenet_comm(&info.comm)
}

#[cfg_attr(not(unix), allow(dead_code))]
fn poll_steps(total: std::time::Duration, step: std::time::Duration) -> usize {
    if total.is_zero() {
        return 0;
    }
    let step_ms = step.as_millis().max(1);
    total.as_millis().div_ceil(step_ms) as usize
}

/// Process-table and signaling operations for [`reap_orphan_freenet_processes_with_ops`],
/// abstracted so every safety invariant (PPID==1, comm check, PID-reuse guard,
/// SIGTERM -> SIGKILL escalation, Quit interruption, QUIC stop note, fail-open
/// on `ps` error) is deterministically unit-testable without touching host PIDs.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) trait OrphanReapOps {
    fn list_processes(&self) -> Option<Vec<PsRow>>;
    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo>;
    fn send_sigterm(&self, pid: u32) -> bool;
    fn send_sigkill(&self, pid: u32) -> bool;
    fn record_deliberate_stop(&self, pid: u32);
    fn sleep_step(&self, duration: std::time::Duration);
    fn should_abort(&self) -> bool;
}

/// Core shared orphan-reaping state machine (#6097):
/// 1. Enumerate processes via `ps` (fail open if `ps` fails).
/// 2. Filter to current-UID, `PPID==1`, `freenet`/`freenet-bin network` orphans
///    without custom instance flags.
/// 3. Per-PID verify `uid`, `ppid == 1`, non-zombie `stat`, and `comm` basename
///    in `{freenet, freenet-bin}`, record deliberate stop note (macOS QUIC
///    breaker), and send `SIGTERM`.
/// 4. Poll in `poll_interval` steps up to `grace` (aborting promptly if
///    `should_abort` fires, e.g. tray Quit).
/// 5. Re-verify `uid`, `ppid == 1`, non-zombie `stat`, and `comm` before
///    sending `SIGKILL` to survivors (preventing PID-reuse kills).
/// 6. Wait up to `post_kill_wait` for survivors to leave the process table.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn reap_orphan_freenet_processes_with_ops<O: OrphanReapOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
    grace: std::time::Duration,
    post_kill_wait: std::time::Duration,
    poll_interval: std::time::Duration,
) -> ReapSummary {
    if ops.should_abort() {
        return ReapSummary {
            aborted: true,
            ..Default::default()
        };
    }

    let Some(rows) = ops.list_processes() else {
        return ReapSummary::default();
    };
    let candidates = select_orphan_candidates(&rows, self_uid, self_pid);
    if candidates.is_empty() {
        return ReapSummary::default();
    }

    let mut signaled_pids = Vec::new();
    for pid in candidates {
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_pids.len(),
                escalated: 0,
                aborted: true,
            };
        }
        let Some(info) = ops.inspect_pid(pid) else {
            continue;
        };
        if !is_verified_live_orphan(&info, self_uid) {
            continue;
        }
        ops.record_deliberate_stop(pid);
        if ops.send_sigterm(pid) {
            signaled_pids.push(pid);
        }
    }

    if signaled_pids.is_empty() {
        return ReapSummary::default();
    }

    let mut alive = signaled_pids.clone();
    let grace_steps = poll_steps(grace, poll_interval);
    for _ in 0..grace_steps {
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_pids.len(),
                escalated: 0,
                aborted: true,
            };
        }
        ops.sleep_step(poll_interval);
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_pids.len(),
                escalated: 0,
                aborted: true,
            };
        }
        alive.retain(|&pid| {
            ops.inspect_pid(pid)
                .is_some_and(|info| is_verified_live_orphan(&info, self_uid))
        });
        if alive.is_empty() {
            break;
        }
    }

    let mut killed_pids = Vec::new();
    for pid in alive {
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_pids.len(),
                escalated: killed_pids.len(),
                aborted: true,
            };
        }
        let Some(info) = ops.inspect_pid(pid) else {
            continue;
        };
        if !is_verified_live_orphan(&info, self_uid) {
            continue;
        }
        if ops.send_sigkill(pid) {
            killed_pids.push(pid);
        }
    }

    if !killed_pids.is_empty() {
        let mut lingering = killed_pids.clone();
        let post_steps = poll_steps(post_kill_wait, poll_interval);
        for _ in 0..post_steps {
            if ops.should_abort() {
                return ReapSummary {
                    signaled: signaled_pids.len(),
                    escalated: killed_pids.len(),
                    aborted: true,
                };
            }
            ops.sleep_step(poll_interval);
            if ops.should_abort() {
                return ReapSummary {
                    signaled: signaled_pids.len(),
                    escalated: killed_pids.len(),
                    aborted: true,
                };
            }
            lingering.retain(|&pid| {
                ops.inspect_pid(pid)
                    .is_some_and(|info| is_verified_live_orphan(&info, self_uid))
            });
            if lingering.is_empty() {
                break;
            }
        }
    }

    ReapSummary {
        signaled: signaled_pids.len(),
        escalated: killed_pids.len(),
        aborted: false,
    }
}

#[cfg(unix)]
struct UnixOrphanReapOps<'a> {
    #[cfg(target_os = "macos")]
    quic_stop_note: PathBuf,
    should_abort: &'a dyn Fn() -> bool,
}

#[cfg(unix)]
pub(super) fn send_unix_signal(pid: u32, signal: libc::c_int) -> bool {
    let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if raw_pid <= 1 {
        return false;
    }
    // SAFETY: `raw_pid > 1` guarantees we target one specific non-init process
    // (never 0, -1, or a negative process group).
    unsafe { libc::kill(raw_pid, signal) == 0 }
}

#[cfg(unix)]
impl OrphanReapOps for UnixOrphanReapOps<'_> {
    fn list_processes(&self) -> Option<Vec<PsRow>> {
        let output = std::process::Command::new("ps")
            .args(["-A", "-ww", "-o", "uid=,pid=,ppid=,command="])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let stdout = String::from_utf8(output.stdout).ok()?;
        Some(parse_ps_table(&stdout))
    }

    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
        let output = std::process::Command::new("ps")
            .args(["-o", "uid=,ppid=,stat=,comm=", "-p", &pid.to_string()])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let stdout = String::from_utf8(output.stdout).ok()?;
        parse_ps_verify_output(&stdout)
    }

    fn send_sigterm(&self, pid: u32) -> bool {
        send_unix_signal(pid, libc::SIGTERM)
    }

    fn send_sigkill(&self, pid: u32) -> bool {
        send_unix_signal(pid, libc::SIGKILL)
    }

    fn record_deliberate_stop(&self, pid: u32) {
        #[cfg(target_os = "macos")]
        freenet::record_quic_breaker_deliberate_stop(&self.quic_stop_note, pid);
        #[cfg(not(target_os = "macos"))]
        let _ = pid;
    }

    fn sleep_step(&self, duration: std::time::Duration) {
        std::thread::sleep(duration);
    }

    fn should_abort(&self) -> bool {
        (self.should_abort)()
    }
}

/// Shared Unix orphan reaper used by both `wrapper.rs` (startup and
/// port-conflict recovery) and `service_doctor` (#6097).
#[cfg(unix)]
pub(super) fn reap_orphan_freenet_processes(
    log_dir: &Path,
    context: &str,
    should_abort: &dyn Fn() -> bool,
) -> ReapSummary {
    // SAFETY: `libc::getuid` is always safe and returns the current real UID.
    let self_uid = unsafe { libc::getuid() };
    let self_pid = std::process::id();
    let ops = UnixOrphanReapOps {
        #[cfg(target_os = "macos")]
        quic_stop_note: log_dir.join(freenet::QUIC_BREAKER_STOP_NOTE_FILE),
        should_abort,
    };
    let summary = reap_orphan_freenet_processes_with_ops(
        &ops,
        self_uid,
        self_pid,
        ORPHAN_REAP_SIGTERM_GRACE,
        ORPHAN_REAP_SIGKILL_WAIT,
        ORPHAN_REAP_POLL_INTERVAL,
    );
    if summary.signaled > 0 {
        if summary.escalated > 0 {
            log_wrapper_event(
                log_dir,
                &format!(
                    "{context}: reaped {} orphaned freenet network process(es) ({} ignored SIGTERM and required SIGKILL)",
                    summary.signaled, summary.escalated
                ),
            );
        } else if summary.aborted {
            log_wrapper_event(
                log_dir,
                &format!(
                    "{context}: aborted orphan reap wait after signaling {} process(es)",
                    summary.signaled
                ),
            );
        } else {
            log_wrapper_event(
                log_dir,
                &format!(
                    "{context}: reaped {} orphaned freenet network process(es)",
                    summary.signaled
                ),
            );
        }
    }
    summary
}

/// Reap stale orphaned `freenet network` / `freenet-bin network` processes for
/// `freenet service doctor`, escalating SIGTERM -> SIGKILL for holdouts.
#[cfg(unix)]
fn reap_stale_freenet_processes_escalating(log_dir: &Path) -> usize {
    reap_orphan_freenet_processes(log_dir, "doctor", &|| false).escalated
}

/// Recover a wedged service install (issue #3967). Orchestrates the manual
/// recovery that `restart` cannot do:
///
///   1. Re-template the wrapper/unit to the CURRENT binary via the install
///      path. This closes the bootstrap gap: the self-heal wrapper (#4408) can
///      only reach disk through `freenet update`, which a node wedged on a
///      stale orphan never runs — so an already-wedged install never adopts the
///      fix on its own. Idempotent on a healthy install.
///   2. Stop the managed service so launchd/systemd releases its child cleanly.
///   3. Reap stale orphaned `freenet network` processes (PPID=1, holding the
///      port on an old binary), escalating SIGTERM -> SIGKILL for holdouts.
///   4. Start the service so the freshly-templated wrapper launches on a clean
///      port.
///
/// Cross-platform: it calls the cfg-gated install/stop/start helpers and the
/// unix reaper, so it compiles on every target.
pub(super) fn service_doctor(system: bool) -> Result<()> {
    println!("freenet service doctor: recovering service install...");

    // 1. Re-template wrapper/unit to the current binary.
    //    no_linger=false: preserve the default linger behaviour when
    //    re-templating a user service so a recovered headless install keeps
    //    auto-updating across logout (linger enabling is idempotent).
    println!("  - Re-templating service wrapper/unit to the current binary...");
    super::install_service(system, false)?;

    // 2. Stop the managed service (best-effort: a wedged install may show the
    //    agent as not-running, in which case stop is a no-op we don't want to
    //    abort on).
    println!("  - Stopping the managed service...");
    if let Err(e) = super::stop_service(system) {
        println!("    (stop reported: {e} — continuing; the service may already be down)");
    }

    // 3. Reap stale orphans (the step `restart` lacks).
    #[cfg(unix)]
    {
        let log_dir = doctor_log_dir();
        println!("  - Reaping stale 'freenet network' processes...");
        let escalated = reap_stale_freenet_processes_escalating(&log_dir);
        if escalated > 0 {
            println!("    ({escalated} process(es) ignored SIGTERM and were force-killed)");
        }
    }
    #[cfg(target_os = "windows")]
    {
        println!("  - Reaping stale 'freenet network' processes...");
        super::wrapper::kill_stale_freenet_processes(&doctor_log_dir(), None);
    }

    // 4. Start fresh so the new wrapper text loads on a clean port.
    println!("  - Starting the service...");
    super::start_service(system)?;

    println!("freenet service doctor: done. The service has been re-templated and restarted.");
    println!(
        "If the dashboard still shows an old version, hard-refresh the page to clear cached assets."
    );
    Ok(())
}

/// Determine whether the user wants to purge data directories.
///
/// - `--purge` → true
/// - `--keep-data` → false
/// - Neither → prompt interactively (defaults to false if stdin is not a TTY)
pub fn should_purge(purge: bool, keep_data: bool) -> Result<bool> {
    if purge {
        return Ok(true);
    }
    if keep_data {
        return Ok(false);
    }

    use std::io::{self, BufRead, IsTerminal, Write};

    // Check if stdin is a TTY for interactive prompting
    if io::stdin().is_terminal() {
        print!("Also remove all Freenet data, config, and logs? [y/N] ");
        io::stdout().flush()?;
        let mut line = String::new();
        io::stdin().lock().read_line(&mut line)?;
        let answer = line.trim().to_ascii_lowercase();
        Ok(answer == "y" || answer == "yes")
    } else {
        println!(
            "Non-interactive mode: keeping data. Use --purge to also remove data, config, and logs."
        );
        Ok(false)
    }
}

/// Remove a directory if it exists, printing what is being removed.
pub(super) fn remove_if_exists(label: &str, path: &Path) -> Result<()> {
    if path.exists() {
        println!("Removing {label}: {}", path.display());
        std::fs::remove_dir_all(path)
            .with_context(|| format!("Failed to remove {label} directory: {}", path.display()))?;
    }
    Ok(())
}

/// Re-export for callers outside this module (e.g. `uninstall::run`) that
/// also need to collapse empty parent folders after their own cleanup
/// passes. Runtime use is Windows-only (see `uninstall::collapse_windows_bin_tree`)
/// but the function is exposed on every platform so that tests for the
/// caller-side helper can run under Linux CI too.
pub fn remove_dir_if_empty_pub(path: &Path) {
    remove_dir_if_empty(path)
}

/// Remove a directory only if it is empty. Unlike `remove_if_exists`, this
/// never recursively deletes — it is intended for cleaning up empty parent
/// folders after their children have been removed (e.g. collapsing an empty
/// `%APPDATA%\The Freenet Project Inc\Freenet\` once its `config` subfolder
/// is gone). Any error other than "not empty" is swallowed; the parent is
/// expendable and we should not fail the uninstall over it.
pub(super) fn remove_dir_if_empty(path: &Path) {
    if !path.is_dir() {
        return;
    }
    let Ok(mut entries) = std::fs::read_dir(path) else {
        return;
    };
    if entries.next().is_some() {
        return;
    }
    match std::fs::remove_dir(path) {
        Ok(()) => println!("Removing empty dir: {}", path.display()),
        Err(err) => {
            // Best-effort: the parent may have been re-populated by a
            // concurrent process, or the user lacks permission. Either
            // way, don't abort the uninstall.
            eprintln!("Note: could not remove empty dir {}: {err}", path.display());
        }
    }
}

/// Public wrapper for use by the `uninstall` command.
pub fn purge_data(home_override: Option<&Path>) -> Result<()> {
    purge_data_dirs(home_override)
}

/// Remove Freenet data, config, cache, and log directories.
///
/// `home_override` is the Linux system-service user's home, whose XDG dirs are
/// removed instead of the invoking user's (root's, under `sudo`). Linux callers
/// get it from `UninstallTarget::purge_home`, resolved before the unit file was
/// removed; `None` (always, off Linux) purges the invoking user's
/// `ProjectDirs`.
pub(super) fn purge_data_dirs(home_override: Option<&Path>) -> Result<()> {
    // If we have a home override (system mode on Linux), purge the service
    // user's XDG dirs via the manually-constructed paths. Otherwise use
    // ProjectDirs, which resolves from the current user.
    if let Some(home) = home_override {
        for (label, dir) in linux_system_purge_dirs(home) {
            remove_if_exists(label, &dir)?;
        }
    } else {
        let leaves = DataLeaves::from_project_dirs();
        purge_leaves_and_collapse(&leaves)?;
    }

    Ok(())
}

/// Home directory whose XDG dirs a Linux purge must target, or `None` to purge
/// the invoking user's own `ProjectDirs`. In system mode the service user's
/// home from the unit wins, then the `SUDO_USER` fallback. Known gap, unchanged
/// by the #6852 fix: a unit with `User=root` (rejected as a service user) or no
/// `User=` line also falls back to `SUDO_USER`, although such a node ran as
/// root and kept its data under `/root`. Pure so the
/// decision is testable without touching process env or a real unit file.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn linux_purge_home(
    system_mode: bool,
    service_home: Option<&Path>,
    sudo_user_home: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    if !system_mode {
        return None;
    }
    service_home.map(Path::to_path_buf).or_else(sudo_user_home)
}

/// XDG leaf directories that `--system` mode must purge for the service user.
///
/// These MUST match the paths the running node actually creates. On Linux the
/// `directories` crate lowercases the application name when building
/// `ProjectDirs` (`ProjectDirs::from("", "The Freenet Project Inc", "Freenet")`
/// yields `~/.local/share/freenet`, not `~/.local/share/Freenet`), and
/// `get_log_dir` uses `~/.local/state/freenet`. The previous hardcoded
/// uppercase `Freenet` paths matched nothing on disk, so
/// `sudo freenet uninstall --purge --system` reported success while silently
/// leaving all of the user's contracts, delegates, and database behind (#3907).
///
/// Extracted as a pure function (parameterised on `home`) so the path logic is
/// unit-testable without mutating process-level `SUDO_USER`/home state. This is
/// only reached in `--system` mode, which only resolves a `home_override` on
/// Linux; the `cfg_attr` suppresses the dead-code lint on macOS/Windows, where
/// `home_override` is always `None` so the function is never called.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn linux_system_purge_dirs(home: &Path) -> [(&'static str, PathBuf); 4] {
    [
        ("data", home.join(".local/share/freenet")),
        ("config", home.join(".config/freenet")),
        ("cache", home.join(".cache/freenet")),
        ("logs", home.join(".local/state/freenet")),
    ]
}

/// The full set of leaf directories `purge_data_dirs` needs to touch in
/// non-system mode. Grouping these into a value type makes the purge logic
/// testable without mocking `ProjectDirs` (a tricky proposition given it
/// reads process-level env vars).
#[derive(Debug, Default, Clone)]
pub(super) struct DataLeaves {
    /// `data_local_dir` — on Windows this is `%LOCALAPPDATA%\...\data`.
    pub(super) data_local: Option<PathBuf>,
    /// Pre-#3739 Roaming data path, only populated on Windows where it
    /// differs from `data_local`.
    pub(super) data_roaming: Option<PathBuf>,
    /// `config_dir` (Roaming on Windows, e.g.
    /// `%APPDATA%\...\Freenet\config`). Only populated when it differs
    /// from both data paths (matches the macOS case where
    /// `config_dir == data_dir`). On Windows the running node does
    /// not write here — it writes to `config_local` — but several
    /// other call sites (`config.rs:1661` id-set fallback, `report.rs`
    /// config-file scan) still resolve through `config_dir()`, and an
    /// older install may have written to it before the live node
    /// switched to Local AppData. Cleaning both is correct.
    pub(super) config: Option<PathBuf>,
    /// `config_local_dir` (Local on Windows, e.g.
    /// `%LOCALAPPDATA%\...\Freenet\config`). This is what the running
    /// node actually writes to (`Config::build` in config.rs uses
    /// `defaults.config_local_dir()`), which is *not* the same as
    /// `config_dir` on Windows. Without this, `freenet uninstall
    /// --purge` left the live config folder behind. Only populated
    /// when distinct from `data_local`, `data_roaming`, and `config`
    /// to avoid double removal — on Linux/macOS the `directories`
    /// crate aliases `config_local_dir` to `config_dir`, so this
    /// stays `None` and the existing leaves cover those platforms.
    pub(super) config_local: Option<PathBuf>,
    /// `cache_dir` for the uppercase project bundle.
    pub(super) cache: Option<PathBuf>,
    /// Lowercase-variant cache used by the webapp cache on case-sensitive
    /// filesystems.
    pub(super) cache_lowercase: Option<PathBuf>,
    /// Log dir (as returned by `tracing::get_log_dir`).
    pub(super) log: Option<PathBuf>,
    /// Whether the parents of our leaves are Freenet-owned and therefore
    /// safe to collapse if empty.
    ///
    /// True on Windows — `ProjectDirs` there builds
    /// `%LOCALAPPDATA%\The Freenet Project Inc\Freenet\{data,config,cache}`
    /// and `get_log_dir` returns `%LOCALAPPDATA%\freenet\logs`; the
    /// immediate parents (`...\Freenet`, `...\freenet`) exist only for us.
    ///
    /// False on Linux/macOS. On Linux the `directories` crate lowercases the
    /// application name, so `ProjectDirs` builds `~/.local/share/freenet`,
    /// `~/.config/freenet`, `~/.cache/freenet` (note the lowercase `freenet`,
    /// not `Freenet`); macOS uses its own `~/Library/...` scheme. The parents
    /// of those leaves are shared XDG/OS hierarchies used by every other app
    /// on the system — collapsing them would at best no-op (by luck) and at
    /// worst delete an otherwise-empty shared root on a fresh account. The
    /// safety must be enforced at the type level, not left to
    /// `remove_dir_if_empty`'s runtime check.
    pub(super) collapse_parents: bool,
}

impl DataLeaves {
    pub(super) fn from_project_dirs() -> Self {
        let mut leaves = DataLeaves::default();

        if let Some(dirs) = ProjectDirs::from("", "The Freenet Project Inc", "Freenet") {
            let data_dir = dirs.data_local_dir().to_path_buf();
            leaves.data_local = Some(data_dir.clone());

            let roaming = dirs.data_dir().to_path_buf();
            if roaming != data_dir {
                leaves.data_roaming = Some(roaming.clone());
            }

            let config_dir = dirs.config_dir().to_path_buf();
            if config_dir != data_dir && Some(&config_dir) != leaves.data_roaming.as_ref() {
                leaves.config = Some(config_dir);
            }

            let config_local_dir = dirs.config_local_dir().to_path_buf();
            if config_local_dir != data_dir
                && Some(&config_local_dir) != leaves.data_roaming.as_ref()
                && Some(&config_local_dir) != leaves.config.as_ref()
            {
                leaves.config_local = Some(config_local_dir);
            }

            leaves.cache = Some(dirs.cache_dir().to_path_buf());
        } else {
            eprintln!(
                "Warning: Could not determine Freenet directories. Data and config may not have been removed."
            );
        }

        if let Some(dirs) = ProjectDirs::from("", "The Freenet Project Inc", "freenet") {
            let cache_lower = dirs.cache_dir().to_path_buf();
            if cache_lower.exists() {
                leaves.cache_lowercase = Some(cache_lower);
            }
        }

        leaves.log = get_log_dir();
        leaves.collapse_parents = cfg!(target_os = "windows");

        leaves
    }
}

/// Remove every populated leaf directory and then collapse any Freenet-owned
/// parent folder that the removal left empty. This is the #3904 fix: on
/// Windows the per-leaf calls removed `...\Freenet\config` but not its now-
/// empty `...\Freenet\` parent. By collecting parents, deduping, and visiting
/// them deepest-first, we tidy up without ever attempting to remove a parent
/// that still holds a sibling app's data.
pub(super) fn purge_leaves_and_collapse(leaves: &DataLeaves) -> Result<()> {
    let mut parents: Vec<PathBuf> = Vec::new();
    let collect = |leaf: &Path, acc: &mut Vec<PathBuf>| {
        if leaves.collapse_parents {
            push_parent(leaf, acc);
        }
    };

    if let Some(ref data_local) = leaves.data_local {
        remove_if_exists("data", data_local)?;
        collect(data_local, &mut parents);
    }
    if let Some(ref roaming) = leaves.data_roaming {
        remove_if_exists("data (legacy roaming)", roaming)?;
        collect(roaming, &mut parents);
    }
    if let Some(ref config) = leaves.config {
        remove_if_exists("config (legacy roaming)", config)?;
        collect(config, &mut parents);
    }
    if let Some(ref config_local) = leaves.config_local {
        remove_if_exists("config", config_local)?;
        collect(config_local, &mut parents);
    }
    if let Some(ref cache) = leaves.cache {
        remove_if_exists("cache", cache)?;
        collect(cache, &mut parents);
    }
    if let Some(ref cache_lower) = leaves.cache_lowercase {
        remove_if_exists("cache", cache_lower)?;
        collect(cache_lower, &mut parents);
    }
    if let Some(ref log) = leaves.log {
        remove_if_exists("logs", log)?;
        collect(log, &mut parents);
    }

    // Sort ascending, dedup consecutive duplicates, then reverse so that
    // deepest paths are processed first. If a hypothetical future caller
    // ever adds a grandparent alongside its parent, this ordering ensures
    // the grandparent is only evaluated after its child has been collapsed.
    parents.sort();
    parents.dedup();
    for parent in parents.into_iter().rev() {
        remove_dir_if_empty(&parent);
    }

    Ok(())
}

fn push_parent(leaf: &Path, acc: &mut Vec<PathBuf>) {
    if let Some(parent) = leaf.parent() {
        acc.push(parent.to_path_buf());
    }
}
