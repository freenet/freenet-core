use anyhow::{Context, Result};
use directories::ProjectDirs;
use freenet::tracing::tracer::get_log_dir;
use std::fs::TryLockError;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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
/// escalating to SIGKILL (#3967, #5577, #6097).
///
/// Matches `linux.rs` (`TimeoutStopSec=45`) and `macos.rs`
/// (`ORPHAN_REAP_SIGTERM_GRACE_SECS=45`), giving a live node's 30s
/// `default_shutdown_drain_secs()` 15s of headroom so in-flight client
/// operations finish draining instead of being aborted mid-drain. Idle orphans
/// still exit within 1-3s, and tray Quit interrupts the wait within one
/// `ORPHAN_REAP_POLL_INTERVAL` slice.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) const ORPHAN_REAP_SIGTERM_GRACE: std::time::Duration =
    std::time::Duration::from_secs(45);

/// Maximum time to wait after SIGKILL for the kernel to reap the process and
/// release its sockets before restarting.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) const ORPHAN_REAP_SIGKILL_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Polling interval while waiting for signaled orphans to exit. Short enough
/// that tray Quit interrupts the wait promptly.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) const ORPHAN_REAP_POLL_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(200);

/// One row parsed from `ps -A -ww -o uid= -o pid= -o ppid= -o command=`.
#[cfg_attr(not(unix), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PsRow {
    pub uid: u32,
    pub pid: u32,
    pub ppid: u32,
    pub command: String,
}

/// Per-PID verification snapshot parsed from targeted `ps -p <pid>` queries.
#[cfg_attr(not(unix), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PsProcessInfo {
    pub uid: u32,
    pub ppid: u32,
    pub stat: String,
    pub comm: String,
    pub command: String,
    pub lstart: Option<String>,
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
    /// True if the macOS `launchctl list` guard failed/timed out while at
    /// least one candidate existed so callers (e.g. exit 43) can back off
    /// rather than mistaking an indeterminate check for a legitimate holder.
    pub launchd_query_failed: bool,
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

/// Parse lines emitted by `ps -A -ww -o uid= -o pid= -o ppid= -o command=`.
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

/// Parse the output of `ps -ww -o uid= -o ppid= -o stat= -o comm= -p <pid>`
/// combined with the separately queried `command` and optional `lstart`.
///
/// The first three columns (`uid`, `ppid`, `stat`) never contain whitespace, so
/// the trailing `comm=` column is preserved intact even when macOS reports a
/// full executable path containing spaces.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn parse_ps_verify_output(
    output: &str,
    command: &str,
    lstart: Option<String>,
) -> Option<PsProcessInfo> {
    let line = output.lines().find(|l| !l.trim().is_empty())?;
    let (uid_s, rest) = split_next_ws_token(line)?;
    let (ppid_s, rest) = split_next_ws_token(rest)?;
    let (stat_s, rest) = split_next_ws_token(rest)?;
    let uid = uid_s.parse::<u32>().ok()?;
    let ppid = ppid_s.parse::<u32>().ok()?;
    let comm = rest.trim();
    let command = command.trim();
    if stat_s.is_empty() || comm.is_empty() || command.is_empty() {
        return None;
    }
    Some(PsProcessInfo {
        uid,
        ppid,
        stat: stat_s.to_string(),
        comm: comm.to_string(),
        command: command.to_string(),
        lstart: lstart
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
    })
}

/// True iff `raw_comm`'s basename is exactly `freenet` or `freenet-bin`.
///
/// Handles both Linux procps `ps -o comm=` (15-byte kernel task name basename,
/// which resists `argv[0]` spoofing) and macOS BSD `ps -ww -o comm=` (per
/// macOS `ps(1)`, `comm` outputs the command path / `argv[0]`, potentially
/// containing spaces in parent directories).
/// On both platforms this rejects shell wrappers and search tools (e.g.
/// `/bin/sh -c ... freenet network`, `grep`) whose executable basename is
/// neither `freenet` nor `freenet-bin`.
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

/// Strip trailing macOS LaunchServices-injected flags (`-psn_*`, or
/// `-Apple* <val>` / `-NS* <val>`) from the command prefix before `network`,
/// matching `service::is_macos_app_launch`. Returns `None` if the prefix ends
/// with an unconsumed `-Apple*` / `-NS*` flag (which means `network` itself was
/// that flag's value, not the subcommand).
#[cfg_attr(not(unix), allow(dead_code))]
fn strip_trailing_macos_injected_args(mut prefix: &str) -> Option<&str> {
    fn rsplit_last_ws_token(s: &str) -> Option<(&str, &str)> {
        let s = s.trim_end_matches(|c: char| c.is_ascii_whitespace());
        if s.is_empty() {
            return None;
        }
        match s.rfind(|c: char| c.is_ascii_whitespace()) {
            Some(idx) => Some((
                s[..idx].trim_end_matches(|c: char| c.is_ascii_whitespace()),
                &s[idx + 1..],
            )),
            None => Some(("", s)),
        }
    }

    loop {
        let (before_last, last) = rsplit_last_ws_token(prefix)?;
        if last.starts_with("-Apple") || last.starts_with("-NS") {
            return None;
        }
        if last.starts_with("-psn_") {
            if before_last.is_empty() {
                return None;
            }
            prefix = before_last;
            continue;
        }
        if let Some((before_flag, prev)) = rsplit_last_ws_token(before_last) {
            if (prev.starts_with("-Apple") || prev.starts_with("-NS")) && !before_flag.is_empty() {
                prefix = before_flag;
                continue;
            }
        }
        return Some(prefix);
    }
}

/// True iff `command` invokes `freenet network` or `freenet-bin network`
/// (with optional trailing flags, optional macOS LaunchServices flags like
/// `-psn_*` / `-AppleLanguages (en)`, and optional path prefix including spaces
/// in parent directories).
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

        let raw_prefix = command[..idx].trim_end_matches(|c: char| c.is_ascii_whitespace());
        let Some(prefix) = strip_trailing_macos_injected_args(raw_prefix) else {
            continue;
        };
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
/// - `ppid == 1` (init/launchd-adopted orphan; Linux additionally checks `/proc` environ and systemd `MainPID`)
/// - `freenet network` or `freenet-bin network` command line
/// - no custom `--ws-api-port` / `--config-dir` / `--data-dir` flag
///
/// Known macOS limitation: `launchd` is PID 1, so a custom same-user
/// LaunchAgent that invokes `freenet network` directly without CLI flags
/// (configured solely via plist `EnvironmentVariables`) also has `ppid == 1`
/// and is not distinguished from an orphan here. This is still strictly safer
/// than the previous broad `pkill -f`.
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

/// Verify that `info` describes a live, non-zombie, same-UID, `PPID == 1`
/// default-instance `freenet`/`freenet-bin network` orphan. When
/// `expected_lstart` is `Some`, also requires the process start timestamp to
/// match so a recycled PID is never signaled with `SIGKILL`.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn is_same_verified_orphan(
    info: &PsProcessInfo,
    self_uid: u32,
    expected_lstart: Option<&str>,
) -> bool {
    let lstart_ok = match expected_lstart {
        Some(expected) => info.lstart.as_deref() == Some(expected),
        None => true,
    };
    info.uid == self_uid
        && info.ppid == 1
        && !is_zombie_stat(&info.stat)
        && is_freenet_comm(&info.comm)
        && is_freenet_network_command(&info.command)
        && !has_custom_instance_flag(&info.command)
        && lstart_ok
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn is_verified_live_orphan(info: &PsProcessInfo, self_uid: u32) -> bool {
    is_same_verified_orphan(info, self_uid, None)
}

/// True iff raw NUL-delimited `/proc/<pid>/environ` bytes set a non-empty
/// `WS_API_PORT`, `CONFIG_DIR`, or `DATA_DIR` so hosted or custom
/// env-configured nodes are never reaped.
///
/// Compared to `linux::ORPHAN_REAP_PREFLIGHT`, this helper requires non-empty
/// values (ignoring `WS_API_PORT=`), also spares `DATA_DIR` / `--data-dir`,
/// and pairs with exact `comm` basename matching.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn environ_has_custom_instance_var(environ: &[u8]) -> bool {
    environ.split(|&b| b == 0).any(|entry| {
        let Ok(s) = std::str::from_utf8(entry) else {
            return false;
        };
        let Some((key, val)) = s.split_once('=') else {
            return false;
        };
        !val.is_empty() && matches!(key, "WS_API_PORT" | "CONFIG_DIR" | "DATA_DIR")
    })
}

/// Extract unique systemd `*.service` unit names from `/proc/<pid>/cgroup`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn cgroup_service_units(cgroup: &str) -> Vec<String> {
    let mut units = Vec::new();
    for line in cgroup.lines() {
        let path = line.rsplit(':').next().unwrap_or(line);
        for seg in path.split('/') {
            if seg.ends_with(".service") && !units.iter().any(|u| u == seg) {
                units.push(seg.to_string());
            }
        }
    }
    units
}

/// Parse `MainPID=<n>` from `systemctl show -p MainPID <unit>`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn parse_systemctl_main_pid(output: &str) -> Option<u32> {
    for line in output.lines() {
        if let Some(rest) = line.trim().strip_prefix("MainPID=") {
            return rest.trim().parse::<u32>().ok();
        }
    }
    None
}

/// Pure decision function for [`is_linux_protected_process`].
///
/// Returns `true` (protected, do not signal) when:
/// - `/proc/<pid>/environ` is unreadable (`None`) or sets `WS_API_PORT`,
///   `CONFIG_DIR`, or `DATA_DIR`;
/// - `/proc/<pid>/cgroup` is unreadable (`None`) or empty;
/// - `pid` is in a different cgroup from `my_cgroup` and any `*.service` unit
///   in its cgroup either reports `MainPID == pid` or fails to resolve
///   (`Err(())` or `Ok(None)`).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn linux_protection_decision<F>(
    pid: u32,
    environ: Option<&[u8]>,
    cgroup: Option<&str>,
    my_cgroup: &str,
    mut query_unit_main_pid: F,
) -> bool
where
    F: FnMut(&str) -> Result<Option<u32>, ()>,
{
    let Some(environ) = environ else {
        return true;
    };
    if environ_has_custom_instance_var(environ) {
        return true;
    }

    let Some(cg) = cgroup else {
        return true;
    };
    if cg.is_empty() {
        return true;
    }
    if cg != my_cgroup {
        for unit in cgroup_service_units(cg) {
            match query_unit_main_pid(&unit) {
                Ok(Some(main_pid)) if main_pid == pid => return true,
                Ok(Some(_)) => {}
                Ok(None) | Err(()) => return true,
            }
        }
    }
    false
}

#[cfg_attr(not(unix), allow(dead_code))]
fn poll_steps(total: std::time::Duration, step: std::time::Duration) -> usize {
    if total.is_zero() {
        return 0;
    }
    let step_ms = step.as_millis().max(1);
    total.as_millis().div_ceil(step_ms) as usize
}

/// Outcome of polling an already-signaled orphan during a grace or post-kill
/// wait. Distinguishing `TransientError` from `Gone` prevents a single failed
/// `ps` spawn from falsely concluding the orphan exited while it still holds
/// the port (#6097).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) enum PidPollStatus {
    Alive(PsProcessInfo),
    Gone,
    TransientError,
}

/// Process-table and signaling operations for [`reap_orphan_freenet_processes_with_ops`],
/// abstracted so every safety invariant (PPID==1, comm check, PID-reuse guard,
/// SIGTERM -> SIGKILL escalation, Quit interruption, QUIC stop note, fail-open
/// on `ps` error) is deterministically unit-testable without touching host PIDs.
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) trait OrphanReapOps {
    fn list_processes(&self) -> Option<Vec<PsRow>>;
    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo>;
    /// Lightweight liveness poll used during grace/post-kill waits (skips slow
    /// Linux `systemctl` protection checks that already ran pre-SIGTERM and
    /// will run again pre-SIGKILL, and distinguishes `Gone` from transient
    /// `ps` errors).
    fn poll_pid(&self, pid: u32) -> PidPollStatus {
        match self.inspect_pid(pid) {
            Some(info) => PidPollStatus::Alive(info),
            None => PidPollStatus::Gone,
        }
    }
    fn send_sigterm(&self, pid: u32) -> bool;
    fn send_sigkill(&self, pid: u32) -> bool;
    fn record_deliberate_stop(&self, pid: u32);
    fn sleep_step(&self, duration: std::time::Duration);
    fn should_abort(&self) -> bool;
    /// Refresh any per-phase OS supervisor snapshot (e.g. macOS `launchctl list`)
    /// once before candidate inspection and once before SIGKILL escalation.
    fn begin_reap_phase(&self) {}
    /// Whether the supervisor guard failed during candidate inspection.
    fn launchd_query_failed(&self) -> bool {
        false
    }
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

    ops.begin_reap_phase();

    let mut signaled_victims: Vec<(u32, Option<String>)> = Vec::new();
    for pid in candidates {
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_victims.len(),
                escalated: 0,
                aborted: true,
                launchd_query_failed: ops.launchd_query_failed(),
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
            signaled_victims.push((pid, info.lstart));
        }
    }

    if signaled_victims.is_empty() {
        return ReapSummary {
            launchd_query_failed: ops.launchd_query_failed(),
            ..Default::default()
        };
    }

    // Wall-clock time is required here: this is CLI/service-wrapper OS process
    // reaping outside DST simulation, bounding real-time grace waits even when
    // `ps`/`systemctl` polls are slow.
    use std::time::Instant as WallClockInstant;

    let mut alive = signaled_victims.clone();
    let grace_steps = poll_steps(grace, poll_interval);
    let grace_start = WallClockInstant::now();
    for _ in 0..grace_steps {
        if grace_start.elapsed() >= grace {
            break;
        }
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_victims.len(),
                escalated: 0,
                aborted: true,
                launchd_query_failed: ops.launchd_query_failed(),
            };
        }
        ops.sleep_step(poll_interval);
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_victims.len(),
                escalated: 0,
                aborted: true,
                launchd_query_failed: ops.launchd_query_failed(),
            };
        }
        alive.retain(|(pid, expected_lstart)| match ops.poll_pid(*pid) {
            PidPollStatus::Alive(info) => {
                is_same_verified_orphan(&info, self_uid, expected_lstart.as_deref())
            }
            PidPollStatus::Gone => false,
            PidPollStatus::TransientError => true,
        });
        if alive.is_empty() {
            break;
        }
    }

    if !alive.is_empty() {
        ops.begin_reap_phase();
    }

    let mut killed_victims: Vec<(u32, Option<String>)> = Vec::new();
    for (pid, expected_lstart) in alive {
        if ops.should_abort() {
            return ReapSummary {
                signaled: signaled_victims.len(),
                escalated: killed_victims.len(),
                aborted: true,
                launchd_query_failed: ops.launchd_query_failed(),
            };
        }
        let Some(expected) = expected_lstart.as_deref() else {
            // Without an initial `lstart` timestamp we cannot rule out PID reuse
            // across the grace window, so fail safe and skip SIGKILL.
            continue;
        };
        let Some(info) = ops.inspect_pid(pid) else {
            continue;
        };
        if !is_same_verified_orphan(&info, self_uid, Some(expected)) {
            continue;
        }
        if ops.send_sigkill(pid) {
            killed_victims.push((pid, expected_lstart));
        }
    }

    if !killed_victims.is_empty() {
        let mut lingering = killed_victims.clone();
        let post_steps = poll_steps(post_kill_wait, poll_interval);
        let post_start = WallClockInstant::now();
        for _ in 0..post_steps {
            if post_start.elapsed() >= post_kill_wait {
                break;
            }
            if ops.should_abort() {
                return ReapSummary {
                    signaled: signaled_victims.len(),
                    escalated: killed_victims.len(),
                    aborted: true,
                    launchd_query_failed: ops.launchd_query_failed(),
                };
            }
            ops.sleep_step(poll_interval);
            if ops.should_abort() {
                return ReapSummary {
                    signaled: signaled_victims.len(),
                    escalated: killed_victims.len(),
                    aborted: true,
                    launchd_query_failed: ops.launchd_query_failed(),
                };
            }
            lingering.retain(|(pid, expected_lstart)| match ops.poll_pid(*pid) {
                PidPollStatus::Alive(info) => {
                    is_same_verified_orphan(&info, self_uid, expected_lstart.as_deref())
                }
                PidPollStatus::Gone => false,
                PidPollStatus::TransientError => true,
            });
            if lingering.is_empty() {
                break;
            }
        }
    }

    ReapSummary {
        signaled: signaled_victims.len(),
        escalated: killed_victims.len(),
        aborted: false,
        launchd_query_failed: ops.launchd_query_failed(),
    }
}

/// Query `<cmd> show -p MainPID <unit>` with a bounded timeout so a wedged
/// D-Bus or systemd daemon cannot hang `freenet service doctor` or the wrapper.
#[cfg(unix)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn query_systemd_unit_main_pid_with(
    cmd: &std::ffi::OsStr,
    unit: &str,
    timeout: std::time::Duration,
) -> Result<Option<u32>, ()> {
    use std::io::Read;
    use std::process::Stdio;

    let mut child = std::process::Command::new(cmd)
        .args(["show", "-p", "MainPID", unit])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| ())?;

    // Wall-clock time is required here: bounds the real `systemctl` subprocess
    // timeout in CLI/service-wrapper code outside DST simulation.
    use std::time::Instant as WallClockInstant;

    let deadline = WallClockInstant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return Err(());
                }
                let mut buf = Vec::new();
                if let Some(mut stdout) = child.stdout.take() {
                    stdout.read_to_end(&mut buf).map_err(|_| ())?;
                }
                let stdout = String::from_utf8_lossy(&buf);
                return Ok(parse_systemctl_main_pid(&stdout));
            }
            Ok(None) => {
                if WallClockInstant::now() >= deadline {
                    drop(child.kill());
                    drop(child.wait());
                    return Err(());
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(_) => {
                drop(child.kill());
                drop(child.wait());
                return Err(());
            }
        }
    }
}

/// Linux-specific extra safety guard matching `linux::ORPHAN_REAP_PREFLIGHT`:
/// spares processes whose `/proc/<pid>/environ` configures a custom instance
/// (`WS_API_PORT`, `CONFIG_DIR`, `DATA_DIR`) or that are the live `MainPID` of
/// another systemd `.service` unit (under systemd system mode, every service's
/// `MainPID` has `PPID == 1`). Fails safe (returns `true` = protected) if
/// `/proc` or `systemctl` cannot be inspected or times out.
#[cfg(target_os = "linux")]
fn is_linux_protected_process(pid: u32) -> bool {
    let environ = std::fs::read(format!("/proc/{pid}/environ")).ok();
    let cg = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok();
    let my_cg = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    linux_protection_decision(pid, environ.as_deref(), cg.as_deref(), &my_cg, |unit| {
        query_systemd_unit_main_pid_with(
            std::ffi::OsStr::new("systemctl"),
            unit,
            std::time::Duration::from_secs(5),
        )
    })
}

/// Parse live PIDs from column 1 of macOS `launchctl list` output
/// (`PID\tStatus\tLabel`), ignoring `-` (not running) and PID <= 1 (#5577).
/// Returns `Err(())` if stdout is empty or does not start with the `PID`
/// header (fail-closed: legacy `launchctl` can exit 0 after printing an error
/// to stderr).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn parse_launchctl_list_pids(stdout: &str) -> Result<Vec<u32>, ()> {
    let mut lines = stdout.lines().filter(|l| !l.trim().is_empty());
    let header = lines.next().ok_or(())?;
    if header.split_whitespace().next() != Some("PID") {
        return Err(());
    }
    let pids = lines
        .filter_map(|line| {
            let first = line.split_whitespace().next()?;
            let pid = first.parse::<u32>().ok()?;
            (pid > 1).then_some(pid)
        })
        .collect();
    Ok(pids)
}

/// Query `<cmd> list` (macOS `launchctl list`) with a bounded wall-clock
/// deadline and background stdout drain so neither large job tables nor a
/// descendant holding stdout open can block past `timeout` (#5577).
#[cfg(unix)]
pub(super) fn query_launchctl_list_pids_with(
    cmd: &std::ffi::OsStr,
    timeout: std::time::Duration,
) -> Result<Vec<u32>, ()> {
    use std::io::Read;
    use std::process::Stdio;

    let mut child = std::process::Command::new(cmd)
        .arg("list")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| ())?;

    let mut stdout_pipe = child.stdout.take().ok_or(())?;
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let res = stdout_pipe.read_to_end(&mut buf).map(|_| buf);
        drop(tx.send(res));
    });

    // Wall-clock time is required here: bounds the real `launchctl` subprocess
    // timeout in CLI/service-wrapper code outside DST simulation.
    use std::time::Instant as WallClockInstant;

    let deadline = WallClockInstant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return Err(());
                }
                let remaining = deadline.saturating_duration_since(WallClockInstant::now());
                let buf = rx
                    .recv_timeout(remaining)
                    .map_err(|_| ())?
                    .map_err(|_| ())?;
                let stdout = String::from_utf8_lossy(&buf);
                return parse_launchctl_list_pids(&stdout);
            }
            Ok(None) => {
                if WallClockInstant::now() >= deadline {
                    drop(child.kill());
                    drop(child.wait());
                    return Err(());
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(_) => {
                drop(child.kill());
                drop(child.wait());
                return Err(());
            }
        }
    }
}

/// Decide whether `pid` is protected on macOS because it is a live direct
/// LaunchAgent job in `launchctl list` (#5577). Fails safe (returns `true` =
/// protected) when `launchd_pids` is `None` (`launchctl list` failed, timed
/// out, or returned headerless output).
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) fn macos_protection_decision(pid: u32, launchd_pids: Option<&[u32]>) -> bool {
    match launchd_pids {
        Some(pids) => pids.contains(&pid),
        None => true,
    }
}

#[cfg(unix)]
pub(super) struct UnixOrphanReapOps<'a> {
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    pub(super) log_dir: &'a Path,
    #[cfg(target_os = "macos")]
    pub(super) quic_stop_note: PathBuf,
    pub(super) should_abort: &'a dyn Fn() -> bool,
    /// macOS `launchctl` command for direct LaunchAgent protection (`Some("launchctl")`
    /// on macOS; `None` on non-macOS unless injected by a test).
    macos_launchctl_cmd: Option<&'a std::ffi::OsStr>,
    /// Snapshot of live PIDs from `launchctl list` for the current reap phase
    /// (`Some(Ok(pids))` = succeeded, `Some(Err(()))` = query failed, `None` = not yet queried).
    launchd_snapshot: std::cell::RefCell<Option<Result<Vec<u32>, ()>>>,
    /// Latched to `true` if `launchctl list` failed while checking a candidate.
    launchd_failed: std::cell::Cell<bool>,
}

#[cfg(unix)]
impl<'a> UnixOrphanReapOps<'a> {
    pub(super) fn new(log_dir: &'a Path, should_abort: &'a dyn Fn() -> bool) -> Self {
        Self {
            log_dir,
            #[cfg(target_os = "macos")]
            quic_stop_note: log_dir.join(freenet::QUIC_BREAKER_STOP_NOTE_FILE),
            should_abort,
            #[cfg(target_os = "macos")]
            macos_launchctl_cmd: Some(std::ffi::OsStr::new("launchctl")),
            #[cfg(not(target_os = "macos"))]
            macos_launchctl_cmd: None,
            launchd_snapshot: std::cell::RefCell::new(None),
            launchd_failed: std::cell::Cell::new(false),
        }
    }

    #[cfg(test)]
    pub(super) fn with_macos_launchctl_cmd(
        log_dir: &'a Path,
        should_abort: &'a dyn Fn() -> bool,
        cmd: &'a std::ffi::OsStr,
    ) -> Self {
        Self {
            log_dir,
            #[cfg(target_os = "macos")]
            quic_stop_note: log_dir.join(freenet::QUIC_BREAKER_STOP_NOTE_FILE),
            should_abort,
            macos_launchctl_cmd: Some(cmd),
            launchd_snapshot: std::cell::RefCell::new(None),
            launchd_failed: std::cell::Cell::new(false),
        }
    }

    fn refresh_launchd_snapshot(&self) {
        if let Some(cmd) = self.macos_launchctl_cmd {
            let res = query_launchctl_list_pids_with(cmd, std::time::Duration::from_secs(5));
            *self.launchd_snapshot.borrow_mut() = Some(res);
        }
    }

    /// Check whether `pid` is protected by the macOS `launchctl list` guard.
    /// Compiled on all Unix targets so Linux CI type-checks and unit-tests the
    /// exact production wiring (#5577).
    fn is_macos_launchd_protected(&self, pid: u32) -> bool {
        let Some(cmd) = self.macos_launchctl_cmd else {
            return false;
        };
        if self.launchd_snapshot.borrow().is_none() {
            let res = query_launchctl_list_pids_with(cmd, std::time::Duration::from_secs(5));
            *self.launchd_snapshot.borrow_mut() = Some(res);
        }
        let guard = self.launchd_snapshot.borrow();
        let pids_opt = guard.as_ref().and_then(|r| r.as_deref().ok());
        if pids_opt.is_none() {
            self.launchd_failed.set(true);
        }
        macos_protection_decision(pid, pids_opt)
    }
}

#[cfg(unix)]
impl UnixOrphanReapOps<'_> {
    /// Query `ps` for a single PID without applying the Linux `/proc` guard.
    pub(super) fn inspect_pid_ps(&self, pid: u32) -> Option<PsProcessInfo> {
        let pid_str = pid.to_string();
        // Capture `lstart` BEFORE querying identity columns so if the PID is
        // recycled between queries, the recorded `lstart` belongs to the older
        // process and will mismatch on the pre-SIGKILL re-verification.
        let lstart = std::process::Command::new("ps")
            .env("LC_ALL", "C")
            .args(["-o", "lstart=", "-p", &pid_str])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|s| !s.is_empty());
        let meta = std::process::Command::new("ps")
            .args([
                "-ww", "-o", "uid=", "-o", "ppid=", "-o", "stat=", "-o", "comm=", "-p", &pid_str,
            ])
            .output()
            .ok()?;
        if !meta.status.success() {
            return None;
        }
        let cmd_out = std::process::Command::new("ps")
            .args(["-ww", "-o", "command=", "-p", &pid_str])
            .output()
            .ok()?;
        if !cmd_out.status.success() {
            return None;
        }

        let meta_stdout = String::from_utf8_lossy(&meta.stdout);
        let cmd_stdout = String::from_utf8_lossy(&cmd_out.stdout);
        parse_ps_verify_output(&meta_stdout, &cmd_stdout, lstart)
    }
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

/// Returns `true` if `pid` still exists in the kernel process table (`kill(pid, 0)`
/// returns 0 or `EPERM`), or `false` if the kernel reports `ESRCH`.
#[cfg(unix)]
fn unix_pid_exists(pid: u32) -> bool {
    let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if raw_pid <= 1 {
        return false;
    }
    // SAFETY: `raw_pid > 1` and signal 0 performs only an existence/permission check.
    if unsafe { libc::kill(raw_pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(unix)]
impl OrphanReapOps for UnixOrphanReapOps<'_> {
    fn list_processes(&self) -> Option<Vec<PsRow>> {
        // Use separate `-o` arguments (POSIX and BSD unambiguous) and lossy
        // UTF-8 decoding so one unrelated process with non-UTF-8 argv never
        // disables reaping.
        let output = match std::process::Command::new("ps")
            .args([
                "-A", "-ww", "-o", "uid=", "-o", "pid=", "-o", "ppid=", "-o", "command=",
            ])
            .output()
        {
            Ok(out) => out,
            Err(e) => {
                log_wrapper_event(
                    self.log_dir,
                    &format!("orphan reaper: failed to invoke ps: {e}"),
                );
                return None;
            }
        };
        if !output.status.success() {
            log_wrapper_event(
                self.log_dir,
                &format!(
                    "orphan reaper: ps process listing exited with status {}",
                    output.status
                ),
            );
            return None;
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        Some(parse_ps_table(&stdout))
    }

    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
        // Run the slower OS supervisor guard BEFORE taking the `ps` identity
        // snapshot so a slow D-Bus / launchd query cannot widen the window
        // between verifying `ps` identity and sending SIGTERM.
        #[cfg(target_os = "linux")]
        if is_linux_protected_process(pid) {
            return None;
        }

        if self.is_macos_launchd_protected(pid) {
            return None;
        }

        self.inspect_pid_ps(pid)
    }

    fn poll_pid(&self, pid: u32) -> PidPollStatus {
        match self.inspect_pid_ps(pid) {
            Some(info) => PidPollStatus::Alive(info),
            None if unix_pid_exists(pid) => PidPollStatus::TransientError,
            None => PidPollStatus::Gone,
        }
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

    fn begin_reap_phase(&self) {
        self.refresh_launchd_snapshot();
    }

    fn launchd_query_failed(&self) -> bool {
        self.launchd_failed.get()
    }
}

/// Shared Unix orphan reaper used by `wrapper.rs` (startup, exit-43
/// port-holder recovery, and generic port-conflict recovery) and
/// `service_doctor` (#5577, #6097).
#[cfg(unix)]
pub(super) fn reap_orphan_freenet_processes(
    log_dir: &Path,
    context: &str,
    should_abort: &dyn Fn() -> bool,
) -> ReapSummary {
    // SAFETY: `libc::getuid` is always safe and returns the current real UID.
    let self_uid = unsafe { libc::getuid() };
    let self_pid = std::process::id();
    let ops = UnixOrphanReapOps::new(log_dir, should_abort);
    let summary = reap_orphan_freenet_processes_with_ops(
        &ops,
        self_uid,
        self_pid,
        ORPHAN_REAP_SIGTERM_GRACE,
        ORPHAN_REAP_SIGKILL_WAIT,
        ORPHAN_REAP_POLL_INTERVAL,
    );
    if summary.signaled > 0 {
        if summary.aborted && summary.escalated > 0 {
            log_wrapper_event(
                log_dir,
                &format!(
                    "{context}: aborted orphan reap wait after signaling {} process(es) ({} ignored SIGTERM and required SIGKILL)",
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
        } else if summary.escalated > 0 {
            log_wrapper_event(
                log_dir,
                &format!(
                    "{context}: reaped {} orphaned freenet network process(es) ({} ignored SIGTERM and required SIGKILL)",
                    summary.signaled, summary.escalated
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
fn reap_stale_freenet_processes_escalating(log_dir: &Path) -> ReapSummary {
    reap_orphan_freenet_processes(log_dir, "doctor", &|| false)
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
///   3. Reap stale orphaned default-instance `freenet`/`freenet-bin network`
///      processes (PPID=1, sparing custom-flag instances, on Linux live
///      systemd `MainPID` services and custom-env nodes, and on macOS live
///      direct LaunchAgents reported by `launchctl list` in the caller's
///      domain), waiting up to 45s for graceful drain before escalating to
///      SIGKILL for holdouts (#5577). Note that on Linux desktops where
///      `systemd --user` acts as a child subreaper, manually spawned nodes
///      adopted by the user manager have `PPID != 1` and are intentionally
///      spared here (matching `linux::ORPHAN_REAP_PREFLIGHT`), while detached
///      `nohup`/`disown` default-instance nodes adopted by PID 1 are reaped.
///   4. Start the service so the freshly-templated wrapper launches on a clean
///      port.
///
/// Cross-platform: it calls the cfg-gated install/stop/start helpers and the
/// unix reaper, so it compiles on every target.
pub(super) fn service_doctor(system: bool) -> Result<()> {
    println!("freenet service doctor: recovering service install...");
    // Every step must act on the same service.
    #[cfg(target_os = "linux")]
    let system = super::linux::use_system_mode(system);

    // 1. Re-template wrapper/unit to the current binary.
    //    Not for a Mac that runs Freenet.app: installing the agent there would
    //    add a second Freenet competing for the same port at every login.
    #[cfg(target_os = "macos")]
    let app_only = super::macos::is_app_only_install()?;
    #[cfg(not(target_os = "macos"))]
    let app_only = false;
    if !app_only {
        println!("  - Re-templating service wrapper/unit to the current binary...");
        #[cfg(target_os = "linux")]
        super::linux::retemplate_service(system)?;
        #[cfg(not(target_os = "linux"))]
        super::install_service(system, false)?;
    }

    stop_reap_and_start(
        // Elsewhere a stop can fail just because the service is not running.
        cfg!(target_os = "macos"),
        || super::stop_service(system),
        reap_for_doctor,
        || super::start_service(system),
    )?;

    if app_only {
        println!("freenet service doctor: done. Freenet.app has been restarted.");
    } else {
        println!("freenet service doctor: done. The service has been re-templated and restarted.");
    }
    println!(
        "If the dashboard still shows an old version, hard-refresh the page to clear cached assets."
    );
    Ok(())
}

/// Steps 2 to 4 of [`service_doctor`]. With `must_stop`, a stop that fails is
/// tried again after the reap, and nothing is started if it fails again.
pub(super) fn stop_reap_and_start(
    must_stop: bool,
    stop: impl Fn() -> Result<()>,
    reap: impl FnOnce(),
    start: impl FnOnce() -> Result<()>,
) -> Result<()> {
    // 2. Stop the managed service (best-effort at first: a wedged install may
    //    show the agent as not-running, in which case stop is a no-op we don't
    //    want to abort on).
    println!("  - Stopping the managed service...");
    let stopped = stop();
    if let Err(e) = &stopped {
        println!("    (stop reported: {e} — continuing; the service may already be down)");
    }

    // 3. Reap stale orphans (the step `restart` lacks).
    reap();

    // Starting would find a Freenet that is still running and call that a
    // restart. An orphan can be what stopped the first try.
    if must_stop && stopped.is_err() {
        stop().map_err(|e| {
            anyhow::anyhow!(
                "{e}\nFreenet was not restarted. If it is stopped now, start it with \
                 `freenet service start`."
            )
        })?;
    }

    // 4. Start fresh so the new wrapper text loads on a clean port.
    println!("  - Starting the service...");
    start()
}

fn reap_for_doctor() {
    #[cfg(unix)]
    {
        let log_dir = doctor_log_dir();
        println!(
            "  - Reaping stale 'freenet network' processes (waiting up to {}s for graceful drain)...",
            ORPHAN_REAP_SIGTERM_GRACE.as_secs()
        );
        let summary = reap_stale_freenet_processes_escalating(&log_dir);
        if summary.escalated > 0 {
            println!(
                "    (signaled {} orphaned process(es); {} ignored SIGTERM and were force-killed)",
                summary.signaled, summary.escalated
            );
        } else if summary.signaled > 0 {
            println!("    (signaled {} orphaned process(es))", summary.signaled);
        }
    }
    #[cfg(target_os = "windows")]
    {
        println!("  - Reaping stale 'freenet network' processes...");
        super::wrapper::kill_stale_freenet_processes(&doctor_log_dir(), None);
    }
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
    // Checked here, right before deleting, because the user may have answered
    // the purge prompt long after the service was stopped.
    #[cfg(target_os = "macos")]
    super::macos::ensure_data_unused()?;

    // If we have a home override (system mode on Linux), purge the service
    // user's XDG dirs via the manually-constructed paths. Otherwise use
    // ProjectDirs, which resolves from the current user.
    if let Some(home) = home_override {
        let dirs = linux_system_purge_dirs(home);
        // Not "run this again": the service that led to this home is removed by
        // now, so the same command would purge another user's directories.
        let listed: Vec<_> = dirs.iter().map(|(_, d)| d.display().to_string()).collect();
        let after_stopping = format!(
            "delete these directories yourself: {}. Do not run this purge again: with the \
             service gone, it would look in another user's directories. To remove the \
             program, run `freenet uninstall --keep-data`.",
            listed.join(", ")
        );
        ensure_no_node_uses(
            dirs.iter().map(|(_, dir)| dir),
            &after_stopping,
            DATABASE_CLOSE_WAIT,
        )?;
        for (label, dir) in dirs {
            remove_if_exists(label, &dir)?;
        }
    } else {
        let leaves = DataLeaves::from_project_dirs();
        purge_leaves_and_collapse(&leaves)?;
    }

    Ok(())
}

/// How long a node that is shutting down gets to close its database.
const DATABASE_CLOSE_WAIT: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(5)
};

/// Fail if a node still has its database open in one of `data_dirs` after
/// `wait`. `after_stopping` tells the user what to do once it is stopped.
///
/// This does not see a node that keeps its data elsewhere (`--data-dir`) but its
/// config, logs or cache in the directories being purged.
fn ensure_no_node_uses<'a>(
    data_dirs: impl Iterator<Item = &'a PathBuf>,
    after_stopping: &str,
    wait: Duration,
) -> Result<()> {
    let deadline = Instant::now() + wait;
    for dir in data_dirs {
        // A network node's database, and that of `freenet local`.
        let db_dir = dir.join("db");
        for database in [db_dir.join("db"), db_dir.join("local").join("db")] {
            while database_is_open(&database).with_context(|| {
                format!(
                    "Freenet's data was not removed. Could not check whether a node is using {}. \
                     If one is, stop it, then {after_stopping}",
                    database.display()
                )
            })? {
                anyhow::ensure!(
                    Instant::now() < deadline,
                    "Freenet's data was not removed. A running Freenet node is using {}{}\
                     Stop it, then {after_stopping}",
                    dir.display(),
                    name_processes_using(&database)
                );
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
    Ok(())
}

/// The end of the sentence that says a node uses `file`: a line for each process
/// that has it open, or just a full stop if none can be named, such as a node of
/// another user.
fn name_processes_using(file: &Path) -> String {
    #[cfg(target_os = "linux")]
    {
        let lines: String = processes_using(file)
            .into_iter()
            .map(|(pid, command)| format!("\n  pid {pid}: {command}"))
            .collect();
        if !lines.is_empty() {
            return format!(":{lines}\n");
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
    ". ".into()
}

/// The pid and command line of each process that has `file` open, as far as this
/// user may see.
#[cfg(target_os = "linux")]
fn processes_using(file: &Path) -> Vec<(u32, String)> {
    use std::os::unix::fs::MetadataExt;
    let Ok(file) = std::fs::metadata(file) else {
        return Vec::new();
    };
    let is_file = |fd: std::fs::DirEntry| {
        std::fs::metadata(fd.path())
            .is_ok_and(|open| (open.dev(), open.ino()) == (file.dev(), file.ino()))
    };
    let mut found = Vec::new();
    for process in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let Some(pid) = process.file_name().to_str().and_then(|n| n.parse().ok()) else {
            continue;
        };
        let Ok(fds) = std::fs::read_dir(process.path().join("fd")) else {
            continue;
        };
        if fds.flatten().any(is_file) {
            let command = std::fs::read(process.path().join("cmdline")).unwrap_or_default();
            let command = String::from_utf8_lossy(&command).replace('\0', " ");
            found.push((pid, command.trim_end().to_owned()));
        }
    }
    found
}

/// Whether a process has the redb database at `path` open.
///
/// redb locks the file while it is open, and the system releases the lock when
/// the process ends, however it ends. This asks for the lock directly: opening
/// the database with redb can panic if it is damaged, and on Windows waits for as
/// long as a node with redb older than 4.3 runs.
fn database_is_open(path: &Path) -> std::io::Result<bool> {
    use std::io::ErrorKind;
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(false);
        }
        Err(e) => return Err(e),
    };
    match file.try_lock_shared() {
        Err(TryLockError::WouldBlock) => Ok(true),
        // An error is a file system without locks, where a purge goes ahead as it
        // did before this check.
        Ok(()) | Err(TryLockError::Error(_)) => Ok(false),
    }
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
        ("config", linux_config_dir(home)),
        ("cache", home.join(".cache/freenet")),
        ("logs", home.join(".local/state/freenet")),
    ]
}

/// The config directory of a Linux node whose `HOME` is `home`, for when that is
/// not this process's own user. Must match `ProjectDirs` as described on
/// [`linux_system_purge_dirs`].
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn linux_config_dir(home: &Path) -> PathBuf {
    home.join(".config/freenet")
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
    /// `config_dir == data_dir`). Nothing writes here any more: the node
    /// and the CLI both use `config_local`. Until #5133 the CLI resolved
    /// this directory instead, so an older `service disable` or
    /// `set-telemetry-preference` may have left files in it. Cleaning
    /// both is correct.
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
///
/// Nothing is removed if a node has a database open in the data directory.
pub(super) fn purge_leaves_and_collapse(leaves: &DataLeaves) -> Result<()> {
    ensure_no_node_uses(
        leaves.data_local.iter().chain(&leaves.data_roaming),
        "run this again.",
        DATABASE_CLOSE_WAIT,
    )?;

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

#[cfg(all(test, feature = "redb"))]
mod database_lock_tests {
    use super::*;
    use freenet::dev_tool::Storage;

    /// Data, config and logs under `base`, as a purge of the user's own
    /// directories sees them, with the node's database directory made.
    fn seeded_leaves(base: &Path) -> DataLeaves {
        let [data, config, log] = ["data", "config", "logs"].map(|name| base.join(name));
        for dir in [&data.join("db/local"), &config, &log] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(config.join("config.toml"), b"x").unwrap();
        DataLeaves {
            data_local: Some(data),
            config: Some(config),
            log: Some(log),
            ..DataLeaves::default()
        }
    }

    #[track_caller]
    fn assert_refused(result: Result<()>, base: &Path) {
        let error = result.unwrap_err().to_string();
        assert!(error.contains("was not removed"), "{error}");
        for kept in ["data/db", "config/config.toml", "logs"] {
            assert!(base.join(kept).exists(), "{kept} was deleted");
        }
    }

    #[track_caller]
    fn assert_purged(result: Result<()>, base: &Path) {
        result.unwrap();
        for gone in ["data", "config", "logs"] {
            assert!(!base.join(gone).exists(), "{gone} was left");
        }
    }

    /// `db` is a network node's database directory, `db/local` that of `freenet
    /// local`. Opened as the node does, so this fails if a redb upgrade or a new
    /// file name hides a running node from `database_is_open`. On Linux that would
    /// also hide it from `flock` in `scripts/uninstall.sh`.
    #[tokio::test]
    async fn purge_is_refused_while_a_node_has_its_database_open() {
        for db in ["data/db", "data/db/local"] {
            for legacy_roaming in [false, true] {
                let tmp = tempfile::tempdir().unwrap();
                let mut leaves = seeded_leaves(tmp.path());
                if legacy_roaming {
                    leaves.data_roaming = leaves.data_local.take();
                }
                let node = Storage::new(&tmp.path().join(db)).await.unwrap();

                assert_refused(purge_leaves_and_collapse(&leaves), tmp.path());

                drop(node);
                assert_purged(purge_leaves_and_collapse(&leaves), tmp.path());
            }
        }
    }

    /// Releases before 0.2.141 (redb before 4.3) lock the whole file, not ranges of it.
    #[test]
    fn purge_is_refused_while_an_older_node_has_its_database_open() {
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seeded_leaves(tmp.path());
        let node = std::fs::File::create(tmp.path().join("data/db/db")).unwrap();
        node.try_lock().unwrap();

        assert_refused(purge_leaves_and_collapse(&leaves), tmp.path());

        // Not just dropped: a process another test is starting may share the file.
        node.unlock().unwrap();
        drop(node);
        assert_purged(purge_leaves_and_collapse(&leaves), tmp.path());
    }

    /// Runs itself in a child process, which opens the database and is killed.
    #[tokio::test]
    async fn a_database_left_by_a_killed_node_is_purged() {
        const CHILD_BASE: &str = "FREENET_TEST_KILLED_NODE_BASE";
        if let Some(base) = std::env::var_os(CHILD_BASE).map(PathBuf::from) {
            let _node = Storage::new(&base.join("data/db")).await.unwrap();
            std::fs::write(base.join("opened"), b"").unwrap();
            std::thread::sleep(Duration::from_secs(120));
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seeded_leaves(tmp.path());
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--nocapture"])
            .arg("commands::service::purge::database_lock_tests::a_database_left_by_a_killed_node_is_purged")
            .env(CHILD_BASE, tmp.path())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        while !tmp.path().join("opened").exists() {
            assert!(child.try_wait().unwrap().is_none(), "the child exited");
            std::thread::sleep(Duration::from_millis(20));
        }

        let while_running = purge_leaves_and_collapse(&leaves);
        child.kill().unwrap();
        child.wait().unwrap();

        assert_refused(while_running, tmp.path());
        assert_purged(purge_leaves_and_collapse(&leaves), tmp.path());
    }

    #[test]
    fn a_node_that_is_shutting_down_is_waited_for() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        std::fs::create_dir_all(data.join("db")).unwrap();
        let node = std::fs::File::create(data.join("db/db")).unwrap();
        node.try_lock().unwrap();
        let started = Instant::now();
        let stopping = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            drop(node);
        });
        ensure_no_node_uses([&data].into_iter(), "", Duration::from_secs(60)).unwrap();
        assert!(started.elapsed() >= Duration::from_millis(300));
        stopping.join().unwrap();
    }

    #[test]
    fn a_damaged_database_is_purged() {
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seeded_leaves(tmp.path());
        std::fs::write(tmp.path().join("data/db/db"), b"not a database").unwrap();
        assert_purged(purge_leaves_and_collapse(&leaves), tmp.path());
    }

    #[cfg(unix)]
    #[test]
    fn purge_is_refused_if_the_database_may_not_be_read() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seeded_leaves(tmp.path());
        let db = tmp.path().join("data/db/db");
        std::fs::write(&db, b"x").unwrap();
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::File::open(&db).is_ok() {
            return; // root may read anything
        }
        assert_refused(purge_leaves_and_collapse(&leaves), tmp.path());
    }

    /// The user has to know what to stop. Here the "node" is this test's process.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_refused_purge_names_the_process_that_uses_the_database() {
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seeded_leaves(tmp.path());
        let _node = redb::Database::create(tmp.path().join("data/db/db")).unwrap();

        let error = purge_leaves_and_collapse(&leaves).unwrap_err().to_string();

        let program = std::env::args().next().unwrap();
        let named = format!("\n  pid {}: {program}", std::process::id());
        assert!(error.contains(&named), "{error}");
        assert!(
            error.ends_with("\nStop it, then run this again."),
            "{error}"
        );
    }

    /// `sudo freenet uninstall --purge` for a system service. Its unit is gone by
    /// now, so a second run would purge the wrong user's directories: the message
    /// must name the right ones instead.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn system_purge_is_refused_while_a_node_has_its_database_open() {
        let home = tempfile::tempdir().unwrap();
        let dirs = linux_system_purge_dirs(home.path());
        for (_, dir) in &dirs {
            std::fs::create_dir_all(dir).unwrap();
        }
        let db = dirs[0].1.join("db");
        std::fs::create_dir(&db).unwrap();
        let node = Storage::new(&db).await.unwrap();

        let error = purge_data_dirs(Some(home.path())).unwrap_err().to_string();
        assert!(error.contains("Do not run this purge again"), "{error}");
        for (_, dir) in &dirs {
            assert!(dir.exists(), "{} was deleted", dir.display());
            assert!(error.contains(&dir.display().to_string()), "{error}");
        }

        drop(node);
        // The same advice if the check itself fails (root may read anything).
        use std::os::unix::fs::PermissionsExt;
        let file = db.join("db");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::File::open(&file).is_err() {
            let error = purge_data_dirs(Some(home.path())).unwrap_err().to_string();
            assert!(error.contains("Do not run this purge again"), "{error}");
        }
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();

        purge_data_dirs(Some(home.path())).unwrap();
        for (_, dir) in &dirs {
            assert!(!dir.exists(), "{} was left", dir.display());
        }
    }
}
