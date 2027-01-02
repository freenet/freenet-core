#[cfg(target_os = "macos")]
use super::mac_service::{self, StartTarget, UnixMacServiceOps};
#[cfg(any(target_os = "macos", all(test, unix)))]
use anyhow::{Context, Result};
#[cfg(any(target_os = "macos", all(test, unix)))]
use std::path::{Path, PathBuf};

// macOS implementation using launchd
// --system flag is not supported on macOS (launchd daemons need different setup)
#[cfg(target_os = "macos")]
pub(super) fn install_service(system: bool) -> Result<()> {
    if system {
        anyhow::bail!(
            "The --system flag is only supported on Linux.\n\
             On macOS, use the default user agent: freenet service install"
        );
    }
    install_macos_service()
}

/// Derive the path of the macOS auto-update wrapper script from a home
/// directory. Single source of truth shared by the install path (which
/// writes the script), the update path, and the uninstall path (which
/// removes it). Keep this in sync with `update.rs`'s wrapper derivation.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(super) fn wrapper_script_path(home_dir: &Path) -> PathBuf {
    home_dir.join(".local/bin/freenet-service-wrapper.sh")
}

/// Remove the wrapper script and its sidecar/backup files written by the
/// install (`*.sh`, `*.sh.hash`) and update (`*.sh.bak`) paths.
///
/// Idempotent: a missing file is not an error, so uninstalling twice (or
/// uninstalling an install that never ran an update) succeeds cleanly.
/// Returns an error only if a present file cannot be removed.
///
/// Regression target for #4290: install wrote three files, uninstall
/// removed zero, leaving stale wrapper artifacts in `~/.local/bin`.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(super) fn remove_wrapper_files(wrapper_path: &Path) -> Result<()> {
    use std::fs;

    // `.sh` itself, plus the `.sh.hash` sidecar (#4286) and any `.sh.bak`
    // backup left by `freenet update`. Derived via `with_extension` so they
    // track the wrapper path rather than being independently hardcoded.
    let targets = [
        wrapper_path.to_path_buf(),
        wrapper_path.with_extension("sh.hash"),
        wrapper_path.with_extension("sh.bak"),
    ];

    for target in &targets {
        match fs::remove_file(target) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("Failed to remove wrapper file {}", target.display())
                });
            }
        }
    }

    Ok(())
}

#[cfg(target_os = "macos")]
fn install_macos_service() -> Result<()> {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let exe_path = std::env::current_exe().context("Failed to get current executable path")?;
    let home_dir = dirs::home_dir().context("Failed to get home directory")?;

    let launch_agents_dir = home_dir.join("Library/LaunchAgents");
    fs::create_dir_all(&launch_agents_dir).context("Failed to create LaunchAgents directory")?;

    // Create log directory in proper macOS location
    let log_dir = home_dir.join("Library/Logs/freenet");
    fs::create_dir_all(&log_dir).context("Failed to create log directory")?;

    // Create wrapper script for auto-update support.
    // launchd doesn't have ExecStopPost like systemd, so we use a wrapper
    // that checks exit code 42 (update needed) and runs update before restart.
    let wrapper_path = wrapper_script_path(&home_dir);
    let wrapper_dir = wrapper_path
        .parent()
        .context("wrapper path has no parent directory")?;
    fs::create_dir_all(wrapper_dir).context("Failed to create wrapper directory")?;
    let wrapper_content = generate_wrapper_script(&exe_path);
    fs::write(&wrapper_path, &wrapper_content).context("Failed to write wrapper script")?;
    fs::set_permissions(&wrapper_path, fs::Permissions::from_mode(0o755))
        .context("Failed to make wrapper script executable")?;

    // Sidecar records the wrapper's SHA-256 so a later `freenet update`
    // can distinguish "Freenet's wrapper" from a hand-edited one before
    // overwriting (#3967). A failed sidecar write only weakens future
    // user-modification protection — warn and continue.
    let wrapper_hash_path = wrapper_path.with_extension("sh.hash");
    let wrapper_hash = super::super::update::wrapper_content_hash(&wrapper_content);
    if let Err(e) =
        super::super::update::write_wrapper_hash_sidecar(&wrapper_hash_path, &wrapper_hash)
    {
        eprintln!(
            "Warning: failed to write wrapper hash sidecar at {}: {}.",
            wrapper_hash_path.display(),
            e
        );
    }

    let plist_content = generate_plist(&wrapper_path, &log_dir);
    let plist_path = launch_agents_dir.join("org.freenet.node.plist");

    fs::write(&plist_path, plist_content).context("Failed to write plist file")?;

    println!("Freenet service installed successfully.");
    println!();
    println!("To start the service now:");
    println!("  freenet service start");
    println!();
    println!("The service will start automatically on login.");
    println!("Logs will be written to: {}", log_dir.display());

    Ok(())
}

// Compiled everywhere (a pure string builder) so the script's behaviour can be
// tested on every CI platform, not only where launchd exists.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub fn generate_wrapper_script(binary_path: &std::path::Path) -> String {
    format!(
        r#"#!/bin/bash
# Freenet service wrapper for auto-update support.
# This wrapper monitors exit code 42 (update needed) and runs update before restart.
# Includes exponential backoff to prevent rapid restart loops on repeated failures.
# On startup, kills any stale 'freenet network' processes to avoid port conflicts.

# Mark the node child as supervised (issue #4580). This tells `freenet network`
# that exit code 42 (update needed) will actually be caught and applied by this
# wrapper, so it logs an informational message rather than a loud "no supervisor,
# update will not be applied" error on exit.
export {supervised_env}=1
# Advertise that this wrapper handles the fast-crash exit code 45 (#4551).
# Sub-60s fatal listener, QUIC bind, and redb-poison aborts then emit exit 45
# instead of 42 so they route through the post-crash branch below (running
# `freenet update` with exit 45 for self-heal and #4073 probation rollback,
# then applying exponential backoff and counting toward MAX_CONSECUTIVE_FAILURES)
# rather than spinning on exit 42 + already-up-to-date.
export {fast_crash_marker}=1

BACKOFF=10       # Initial backoff in seconds
MAX_BACKOFF=300  # Maximum backoff (5 minutes)
CONSECUTIVE_FAILURES=0
# Give up (exit the wrapper) after this many consecutive failures, so a
# persistently-failing node — a committed version that crash-loops, or an update
# that never succeeds — does not thrash and poll GitHub forever. Mirrors the
# in-process run-wrapper's WRAPPER_MAX_CONSECUTIVE_FAILURES cap (service.rs) and
# stays well above the #4073 crash-loop rollback threshold (3) so rollback always
# fires first. The give-up path exits 0 (NOT non-zero): the plist sets
# KeepAlive.SuccessfulExit=false, so launchd RESPAWNS on a non-zero exit and only
# treats a clean exit 0 as an intentional terminal stop (same reasoning as the
# exit-0/exit-43 paths below). A non-zero exit here would just relaunch a fresh
# wrapper with CONSECUTIVE_FAILURES reset to 0, defeating the cap entirely.
MAX_CONSECUTIVE_FAILURES=50
# Minimum child runtime (seconds) for an exit-42 + already-up-to-date cycle to
# be treated as a benign no-op. Sub-60s exit-42 loops (for example under an
# older binary that does not emit exit 45, or a repeated startup check against a
# rate-limited/pinned release) still count toward backoff and the give-up cap.
# Matches p2p_impl::MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT (60s).
MIN_FAST_CRASH_RUNTIME=60
# A child that ran healthily for at least this long before exiting is treated as
# "made progress": its failure does NOT count toward the consecutive cap. This
# keeps the cap aimed at a tight CRASH LOOP (repeated fast failures) rather than
# at a node that runs fine for a long time and then crashes occasionally — the
# latter must keep being restarted, not eventually give up. Comfortably past the
# #4073 60s commit window and the 300s max backoff.
MIN_HEALTHY_RUNTIME=300
PORT_CONFLICT_KILLS=0
EXIT_43_REAP_ATTEMPTS=0
MAX_PORT_CONFLICT_KILLS=3  # Give up after this many kill attempts
WRAPPER_CHILD_PID=""
WRAPPER_SLEEP_PID=""
# Set when THIS wrapper receives TERM/INT, so an intentional stop (launchctl
# stop / reboot / Ctrl-C) can be told from a SIGTERM sent only to the node.
# Both make the node exit 0 (#5227), but only the first ends the wrapper (#5228).
STOP_REQUESTED=0
# Grace period (seconds) after SIGTERM before escalating to SIGKILL when reaping
# an init-adopted orphan node (#5577). Matches linux.rs TimeoutStopSec=45 and
# leaves 15s of headroom past default_shutdown_drain_secs() (30s) so a live
# orphan finishes draining in-flight operations cleanly.
ORPHAN_REAP_SIGTERM_GRACE_SECS="${{ORPHAN_REAP_SIGTERM_GRACE_SECS:-45}}"

# Lifecycle messages route through `logger`, which writes to macOS unified
# logging (auto-rotated, queryable via `log show --predicate 'process ==
# "logger"' --info`). Previously these were appended to a fixed
# ~/Library/Logs/freenet/freenet.log that the cleanup pass never touched
# (its mtime stayed fresh while being written), so the file grew without
# bound on long-running nodes (issue #4251). The transient
# freenet.error.log.last scratch file below is overwritten on every launch
# and so does not accumulate.
log_event() {{
    logger -t freenet "$1"
}}

# Run the post-stop `freenet update`, forwarding the node's exit code (#4073).
# Its stderr, where it says why an update failed (#5799), goes to the unified
# log through `logger`: the plist sends this script's own output to /dev/null,
# so without this the reason would be lost.
run_update() {{
    POST_STOP_STATUS="$EXIT_CODE"
    if [ $# -gt 0 ]; then
        POST_STOP_STATUS="$1"
    fi
    UPDATE_ERR="$(mktemp "${{TMPDIR:-/tmp}}/freenet-update.XXXXXX" 2>/dev/null)" || UPDATE_ERR=""
    if [ -n "$UPDATE_ERR" ]; then
        {post_stop_env}="$POST_STOP_STATUS" "{binary}" update --quiet 2>"$UPDATE_ERR"
    else
        {post_stop_env}="$POST_STOP_STATUS" "{binary}" update --quiet
    fi
    RUN_UPDATE_RC=$?
    if [ -n "$UPDATE_ERR" ]; then
        [ -s "$UPDATE_ERR" ] && logger -t freenet -f "$UPDATE_ERR"
        rm -f "$UPDATE_ERR"
    fi
    return $RUN_UPDATE_RC
}}

# Exit the wrapper loop once consecutive failures hit the cap, so a node that
# never comes up healthy stops restarting (and stops polling GitHub) instead of
# looping forever. Called right after each failure increment. Exits 0 so launchd
# (KeepAlive.SuccessfulExit=false) treats it as an intentional stop and does NOT
# respawn — a non-zero exit would be respawned and reset the counter.
give_up_if_failing() {{
    if [ "$CONSECUTIVE_FAILURES" -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
        log_event "Giving up after $CONSECUTIVE_FAILURES consecutive failures; stopping wrapper for operator intervention (clean exit so launchd does not respawn)."
        exit 0
    fi
}}

# Enumerate PIDs of `freenet network` / `freenet-bin network` processes owned
# by the current user (#6097).
holder_pids() {{
    pgrep -f -u "$(id -u)" '(^|/)freenet(-bin)? network($|[[:space:]])' 2>/dev/null
}}

# Run `launchctl list` with a hard 5-second timeout that works on stock macOS
# (which does not ship GNU `timeout` in LaunchAgent's default PATH) (#5577).
run_launchctl_list_bounded() {{
    if command -v timeout >/dev/null 2>&1; then
        timeout 5 launchctl list 2>/dev/null
        return $?
    elif command -v perl >/dev/null 2>&1; then
        perl -e '
            my $p = fork();
            defined($p) or exit 1;
            if ($p == 0) {{ exec @ARGV; exit 127; }}
            $SIG{{ALRM}} = sub {{ kill 9, $p; exit 124; }};
            alarm 5;
            waitpid($p, 0);
            exit($? & 127 ? 128 + ($? & 127) : $? >> 8);
        ' launchctl list 2>/dev/null
        return $?
    else
        local tmp_out pid waited=0 rc
        tmp_out="$(mktemp "${{TMPDIR:-/tmp}}/freenet-launchctl.XXXXXX" 2>/dev/null)" || return 1
        launchctl list > "$tmp_out" 2>/dev/null &
        pid=$!
        while kill -0 "$pid" 2>/dev/null; do
            if [ "$waited" -ge 5 ]; then
                kill -TERM "$pid" 2>/dev/null || true
                kill -KILL "$pid" 2>/dev/null || true
                wait "$pid" 2>/dev/null || true
                rm -f "$tmp_out"
                return 124
            fi
            sleep 1
            waited=$((waited + 1))
        done
        wait "$pid" 2>/dev/null
        rc=$?
        if [ "$rc" -eq 0 ]; then
            cat "$tmp_out"
        fi
        rm -f "$tmp_out"
        return "$rc"
    fi
}}

# Snapshot live PIDs from column 1 of `launchctl list` once per reap phase
# (#5577). Sets `LAUNCHD_SNAPSHOT_STATE` to:
#   - `absent`: `launchctl` is not installed (e.g. non-macOS test host)
#   - `ok`: `launchctl list` succeeded and started with the `PID` header;
#     `LAUNCHD_SNAPSHOT_PIDS` holds space-delimited numeric PIDs > 1
#   - `failed`: `launchctl list` failed, timed out, or returned empty /
#     headerless stdout (fail-safe: callers spare all candidates)
# Scope note: `launchctl list` reports the caller's launchd domain (typically
# `gui/<uid>` under a LaunchAgent). A system LaunchDaemon using `UserName=<user>`
# in another domain is outside `launchctl list`, and detached `nohup`/`disown`
# default-instance nodes whose shell exited also have PPID==1 (matching Linux
# `linux.rs`).
snapshot_launchd_pids() {{
    local out pids
    LAUNCHD_SNAPSHOT_PIDS=""
    if ! command -v launchctl >/dev/null 2>&1; then
        LAUNCHD_SNAPSHOT_STATE="absent"
        return 0
    fi
    if ! out="$(run_launchctl_list_bounded)"; then
        LAUNCHD_SNAPSHOT_STATE="failed"
        return 1
    fi
    # Valid `launchctl list` output always starts with `PID\tStatus\tLabel`.
    # Treat empty or headerless stdout as a query failure (fail-closed) because
    # legacy `launchctl` can exit 0 after printing an error to stderr.
    if ! printf '%s\n' "$out" | awk 'NF > 0 {{ ok = ($1 == "PID"); exit }} END {{ exit !ok }}'; then
        LAUNCHD_SNAPSHOT_STATE="failed"
        return 1
    fi
    pids="$(printf '%s\n' "$out" | awk '$1 ~ /^[0-9]+$/ && $1 > 1 {{ printf " %s", $1 }}')"
    LAUNCHD_SNAPSHOT_PIDS="${{pids}} "
    LAUNCHD_SNAPSHOT_STATE="ok"
    return 0
}}

# Return 0 if PID is protected according to the current `snapshot_launchd_pids`
# result (listed in column 1 of `launchctl list`, OR snapshot failed).
# Return 1 if `launchctl` is absent or the snapshot succeeded without PID.
is_direct_launchd_job_in_snapshot() {{
    case "$LAUNCHD_SNAPSHOT_STATE" in
        absent) return 1 ;;
        ok)
            case "$LAUNCHD_SNAPSHOT_PIDS" in
                *" $1 "*) return 0 ;;
                *) return 1 ;;
            esac
            ;;
        *) return 0 ;;
    esac
}}

# Return 0 if PID's `ps -ww -o comm=` basename is `freenet` or `freenet-bin`.
# `-ww` prevents BSD `ps` from truncating long macOS bundle or AppTranslocation
# paths when stdin is /dev/null under launchd. Per macOS `ps(1)`, BSD `comm=`
# outputs the command path / argv[0] (unlike Linux procps's 15-byte task name),
# rejecting shell wrappers and search tools whose executable basename is not
# `freenet` or `freenet-bin`. Handles both full paths (including spaces in
# directories) and bare basenames. Direct LaunchAgent jobs that run
# `freenet network` without a wrapper also have PPID==1 and are spared via
# `snapshot_launchd_pids` / `launchctl list` (#5577).
is_freenet_comm() {{
    local comm base
    comm="$(ps -ww -o comm= -p "$1" 2>/dev/null | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')"
    base="${{comm##*/}}"
    [ "$base" = "freenet" ] || [ "$base" = "freenet-bin" ]
}}

# Return 0 if PID is a zombie (`Z*` in `ps -o stat=`), 1 otherwise.
pid_is_zombie() {{
    case "$(ps -o stat= -p "$1" 2>/dev/null | tr -d '[:space:]')" in
        Z*) return 0 ;;
        *) return 1 ;;
    esac
}}

# Return 0 if the command line specifies a custom instance flag (`--ws-api-port`,
# `--config-dir`, or `--data-dir`) on token boundaries, matching the Rust reaper.
has_custom_instance_flag() {{
    case " $1 " in
        *" --ws-api-port "*|*" --ws-api-port="*|*" --config-dir "*|*" --config-dir="*|*" --data-dir "*|*" --data-dir="*)
            return 0 ;;
        *) return 1 ;;
    esac
}}

# Read the locale-invariant process start timestamp (`lstart`) for PID reuse checks.
pid_lstart() {{
    LC_ALL=C ps -o lstart= -p "$1" 2>/dev/null | sed 's/^[[:space:]]*//;s/[[:space:]]*$//'
}}

# Return 0 if PID is a live, non-zombie, same-UID, PPID==1 default-instance
# `freenet`/`freenet-bin network` orphan. When $3 (expected_lstart) is non-empty,
# also requires `pid_lstart` to match so a recycled PID is never signaled.
is_verified_orphan_pid() {{
    local pid="$1" my_uid="$2" expected_lstart="$3" cur_uid cur_ppid cur_args cur_lstart
    cur_uid="$(ps -o uid= -p "$pid" 2>/dev/null | tr -d '[:space:]')"
    [ "$cur_uid" = "$my_uid" ] || return 1
    cur_ppid="$(ps -o ppid= -p "$pid" 2>/dev/null | tr -d '[:space:]')"
    [ "$cur_ppid" = "1" ] || return 1
    is_freenet_comm "$pid" || return 1
    pid_is_zombie "$pid" && return 1
    cur_args="$(ps -ww -o command= -p "$pid" 2>/dev/null)"
    [ -n "$cur_args" ] || return 1
    printf '%s\n' "$cur_args" | grep -qE '(^|/)freenet(-bin)? network($|[[:space:]])' || return 1
    has_custom_instance_flag "$cur_args" && return 1
    if [ -n "$expected_lstart" ]; then
        cur_lstart="$(pid_lstart "$pid")"
        [ "$cur_lstart" = "$expected_lstart" ] || return 1
    fi
    return 0
}}

# Record a PID in the QUIC breaker deliberate-stop note before signaling it, so
# the next node start does not misread an intentional orphan reap as a QUIC
# crash (#5940, #6097). Best effort, atomic rename, bounded to 32 PIDs.
# Note format: newline-separated numeric PIDs (Rust's `record_deliberate_stop`
# writes `lines.join("\n")` without a trailing newline, so we always insert a
# newline after reading any existing file before appending).
record_quic_stop_note() {{
    local note_dir="$HOME/Library/Logs/freenet"
    local note="$note_dir/{quic_stop_note_file}"
    local tmp="$note.tmp.$$"
    mkdir -p "$note_dir" 2>/dev/null || return 0
    {{ if [ -s "$note" ]; then cat "$note" 2>/dev/null; printf '\n'; fi; printf '%s\n' "$1"; }} \
        | grep -E '^[0-9]+$' | tail -n 32 > "$tmp" 2>/dev/null \
        && mv -f "$tmp" "$note" 2>/dev/null || rm -f "$tmp" 2>/dev/null
}}

# Reap orphaned `freenet network` / `freenet-bin network` processes owned by the
# current user (#3967, #5577, #6097), regardless of version (a same-version
# init-adopted orphan is still unsupervised). Only targets init-adopted orphans
# (PPID==1, NOT a direct LaunchAgent in `launchctl list`) verified by executable
# basename (`freenet` or `freenet-bin`) and command line, excluding custom
# `--ws-api-port` / `--config-dir` / `--data-dir` instances. Records each PID in
# the QUIC breaker stop note, sends SIGTERM, waits up to
# `ORPHAN_REAP_SIGTERM_GRACE_SECS` (45s, giving the node's 30s shutdown drain
# room to complete cleanly), re-verifies `launchctl list`, UID, PPID==1, comm,
# command, and process start time (`lstart`) before escalating to SIGKILL, then
# waits up to 2s for port release.
# Return codes:
#   0 = at least one orphan was signaled
#   1 = completed normally, no eligible orphan found (legitimate holder or none)
#   2 = `launchctl list` failed while a verified candidate existed (spared safely)
#   3 = aborted cleanly because `STOP_REQUESTED=1` (launchd sent SIGTERM)
reap_orphan_nodes() {{
    local my_uid pid lstart expected_lstart candidates victims="" all_victims="" survivors="" alive waited kw
    local grace_secs="${{ORPHAN_REAP_SIGTERM_GRACE_SECS:-45}}"
    local spared_by_launchd_err=0
    [ "${{STOP_REQUESTED:-0}}" -eq 1 ] && return 3
    my_uid="$(id -u 2>/dev/null)" || return 1
    [ -n "$my_uid" ] || return 1

    candidates="$(holder_pids)"
    [ -n "$candidates" ] || return 1

    # Snapshot `launchctl list` once before the pre-SIGTERM loop so the
    # subprocess runs at most once per phase and does not sit inside the
    # per-PID lstart -> SIGTERM TOCTOU window.
    snapshot_launchd_pids >/dev/null 2>&1 || true

    for pid in $candidates; do
        [ "${{STOP_REQUESTED:-0}}" -eq 1 ] && break
        case "$pid" in ''|*[!0-9]*) continue ;; esac
        [ "$pid" = "$$" ] && continue
        [ "$pid" = "1" ] && continue
        [ -n "$WRAPPER_CHILD_PID" ] && [ "$pid" = "$WRAPPER_CHILD_PID" ] && continue
        if is_direct_launchd_job_in_snapshot "$pid"; then
            if [ "$LAUNCHD_SNAPSHOT_STATE" = "failed" ] && is_verified_orphan_pid "$pid" "$my_uid" ""; then
                spared_by_launchd_err=1
            fi
            continue
        fi
        # Capture `lstart` before identity verification and re-verify `lstart`
        # after recording the QUIC stop note so a recycled PID is not signaled.
        lstart="$(pid_lstart "$pid")"
        is_verified_orphan_pid "$pid" "$my_uid" "$lstart" || continue
        record_quic_stop_note "$pid"
        if [ -n "$lstart" ] && [ "$(pid_lstart "$pid")" != "$lstart" ]; then
            continue
        fi
        log_event "Reaping orphaned freenet node PID $pid (PPID=1)"
        if kill -TERM "$pid" 2>/dev/null; then
            eval "victim_lstart_${{pid}}=\$lstart"
            victims="$victims $pid"
            all_victims="$all_victims $pid"
        fi
    done

    if [ "${{STOP_REQUESTED:-0}}" -eq 1 ]; then
        for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
        return 3
    fi

    if [ -z "$victims" ]; then
        [ "$spared_by_launchd_err" -eq 1 ] && return 2
        return 1
    fi

    waited=0
    while [ "$waited" -lt "$grace_secs" ]; do
        if [ "${{STOP_REQUESTED:-0}}" -eq 1 ]; then
            for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
            return 3
        fi
        alive=""
        for pid in $victims; do
            eval "expected_lstart=\$victim_lstart_${{pid}}"
            if kill -0 "$pid" 2>/dev/null && is_verified_orphan_pid "$pid" "$my_uid" "$expected_lstart"; then
                alive="$alive $pid"
            fi
        done
        if [ -z "$alive" ]; then
            for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
            return 0
        fi
        victims="$alive"
        sleep 1
        waited=$((waited + 1))
    done

    if [ "${{STOP_REQUESTED:-0}}" -eq 1 ]; then
        for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
        return 3
    fi

    # Refresh `launchctl list` once before escalating survivors to SIGKILL.
    snapshot_launchd_pids >/dev/null 2>&1 || true

    for pid in $victims; do
        [ "${{STOP_REQUESTED:-0}}" -eq 1 ] && break
        eval "expected_lstart=\$victim_lstart_${{pid}}"
        if [ -n "$expected_lstart" ] && kill -0 "$pid" 2>/dev/null && ! is_direct_launchd_job_in_snapshot "$pid" && is_verified_orphan_pid "$pid" "$my_uid" "$expected_lstart"; then
            log_event "Orphaned freenet node PID $pid ignored SIGTERM after ${{waited}}s, sending SIGKILL"
            if kill -KILL "$pid" 2>/dev/null; then
                survivors="$survivors $pid"
            fi
        fi
    done

    if [ "${{STOP_REQUESTED:-0}}" -eq 1 ]; then
        for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
        return 3
    fi

    if [ -n "$survivors" ]; then
        kw=0
        while [ "$kw" -lt 2 ]; do
            if [ "${{STOP_REQUESTED:-0}}" -eq 1 ]; then
                for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
                return 3
            fi
            alive=""
            for pid in $survivors; do
                eval "expected_lstart=\$victim_lstart_${{pid}}"
                if kill -0 "$pid" 2>/dev/null && is_verified_orphan_pid "$pid" "$my_uid" "$expected_lstart"; then
                    alive="$alive $pid"
                fi
            done
            [ -n "$alive" ] || break
            survivors="$alive"
            sleep 1
            kw=$((kw + 1))
        done
    fi
    for pid in $all_victims; do unset "victim_lstart_${{pid}}"; done
    return 0
}}

# Leave cleanly if a stop was requested (#5228, #5577).
exit_if_terminating() {{
    if [ "$STOP_REQUESTED" -eq 1 ]; then
        [ -n "$WRAPPER_SLEEP_PID" ] && kill -TERM "$WRAPPER_SLEEP_PID" 2>/dev/null
        log_event "Normal shutdown"
        exit 0
    fi
}}

# Sleep in the background so forward_term can end the wait at once instead of
# hanging until launchd's ExitTimeOut SIGKILLs us (#5228).
sleep_interruptible() {{
    exit_if_terminating
    sleep "$1" &
    WRAPPER_SLEEP_PID=$!
    # Skip the wait if a stop arrived before the PID was recorded.
    [ "$STOP_REQUESTED" -eq 1 ] || wait "$WRAPPER_SLEEP_PID" 2>/dev/null || true
    exit_if_terminating
    WRAPPER_SLEEP_PID=""
}}

# Sleep $BACKOFF with +/-20% jitter; a stop interrupts the wait.
sleep_backoff_jittered() {{
    sleep_interruptible "$((BACKOFF * (80 + RANDOM % 41) / 100))"
}}

# Forward a SIGTERM/SIGINT (sent by launchd on stop / restart, or interactive
# interrupt) to the node so it can run its graceful drain, and wake any active
# backoff sleep. STOP_REQUESTED makes an in-progress orphan reap or the wrapper
# loop exit cleanly instead of launching another node (#5228, #5577). Harmless
# if launchd already group-signals: the child just receives a (deduplicated)
# TERM either way.
forward_term() {{
    STOP_REQUESTED=1
    [ -n "$WRAPPER_CHILD_PID" ] && kill -TERM "$WRAPPER_CHILD_PID" 2>/dev/null || true
    [ -n "$WRAPPER_SLEEP_PID" ] && kill -TERM "$WRAPPER_SLEEP_PID" 2>/dev/null || true
}}
trap forward_term TERM INT

# Kill any stale freenet network processes before starting.
# This handles the case where a previous launch daemon restart left a child
# process still holding the port (e.g. port 7509).
# Only targets PPID==1 orphans verified by executable basename, scoped to the current user.
if reap_orphan_nodes; then
    log_event "Reaped orphaned freenet network process(es) on startup"
    sleep_interruptible 2
fi
exit_if_terminating

while true; do
    exit_if_terminating
    # Launch in the background so we know our own child's PID, which lets the
    # TERM/INT trap above forward stop signals to the node for a graceful drain.
    CHILD_START=$(date +%s)
    "{binary}" network 2>"$HOME/Library/Logs/freenet/freenet.error.log.last" &
    WRAPPER_CHILD_PID=$!
    # A stop that arrived before the PID was known has not reached the node.
    # macOS bash 3.2 loses a TERM sent before the child has exec'd, so wait first.
    if [ "$STOP_REQUESTED" -eq 1 ]; then
        /bin/sleep 1
        kill -TERM "$WRAPPER_CHILD_PID" 2>/dev/null || true
    fi
    # `wait` is interrupted by the trapped TERM/INT; re-wait so we collect the
    # child's real exit status after it finishes draining.
    wait $WRAPPER_CHILD_PID
    EXIT_CODE=$?
    while kill -0 "$WRAPPER_CHILD_PID" 2>/dev/null; do
        wait $WRAPPER_CHILD_PID
        EXIT_CODE=$?
    done
    WRAPPER_CHILD_PID=""

    # If the wrapper itself received TERM/INT, stop cleanly right here without
    # running freenet update, reaping orphans, counting failures, or relaunching
    # regardless of what exit code the child returned while draining (#5228).
    exit_if_terminating

    # How long the child ran this cycle. A long healthy run before a later
    # unexpected exit clears the consecutive-failure streak and backoff (see
    # give_up_if_failing / MIN_HEALTHY_RUNTIME) so only a tight loop trips the cap.
    CHILD_RUNTIME=$(( $(date +%s) - CHILD_START ))
    if [ "$CHILD_RUNTIME" -ge "$MIN_HEALTHY_RUNTIME" ]; then
        CONSECUTIVE_FAILURES=0
        PORT_CONFLICT_KILLS=0
        EXIT_43_REAP_ATTEMPTS=0
        BACKOFF=10
    fi

    if [ $EXIT_CODE -eq 42 ]; then
        log_event "Update needed, running freenet update..."
        # Pass the node's exit code so crash-loop auto-rollback (#4073) can tell
        # a post-stop restart from a manual update and count crashes of a
        # probationary version.
        if run_update; then
            log_event "Update successful, restarting..."
            exit_if_terminating
            CONSECUTIVE_FAILURES=0
            PORT_CONFLICT_KILLS=0
            EXIT_43_REAP_ATTEMPTS=0
            BACKOFF=10
            sleep_interruptible 2
        else
            UPDATE_RC=$?
            exit_if_terminating
            if [ "$UPDATE_RC" -eq {already_up_to_date} ]; then
                if [ "$CHILD_RUNTIME" -ge "$MIN_FAST_CRASH_RUNTIME" ]; then
                    # Benign no-op after a healthy run: `freenet update` exited
                    # "already up to date" (already current, rate-limited,
                    # pinned known-bad, or install-gated, #4073). Not a failure,
                    # so do not count toward the give-up cap; restart promptly.
                    log_event "Update reported nothing to do (exit $UPDATE_RC); restarting without counting a failure."
                    PORT_CONFLICT_KILLS=0
                    EXIT_43_REAP_ATTEMPTS=0
                    BACKOFF=10
                    sleep_interruptible 2
                    continue
                fi
                CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
                give_up_if_failing
                log_event "Rapid exit 42 (${{CHILD_RUNTIME}}s < ${{MIN_FAST_CRASH_RUNTIME}}s) with nothing to update (exit $UPDATE_RC, attempt $CONSECUTIVE_FAILURES); backing off $BACKOFF seconds..."
            else
                CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
                give_up_if_failing
                log_event "Update failed (attempt $CONSECUTIVE_FAILURES), backing off $BACKOFF seconds..."
            fi
            sleep_interruptible "$BACKOFF"
            BACKOFF=$((BACKOFF * 2))
            [ $BACKOFF -gt $MAX_BACKOFF ] && BACKOFF=$MAX_BACKOFF
        fi
        continue
    elif [ $EXIT_CODE -eq 43 ]; then
        # Another instance holds the port. Reap any init-adopted orphan
        # (PPID==1, not a direct launchd job) regardless of version (#3967,
        # #5577), using a dedicated counter bounded by MAX_PORT_CONFLICT_KILLS
        # so an unkillable or respawning holder cannot spin without backoff and
        # generic port-conflict retries cannot mask exit 43.
        if [ "$EXIT_43_REAP_ATTEMPTS" -lt "$MAX_PORT_CONFLICT_KILLS" ]; then
            reap_orphan_nodes
            REAP_RC=$?
            exit_if_terminating
            if [ "$REAP_RC" -eq 0 ]; then
                EXIT_43_REAP_ATTEMPTS=$((EXIT_43_REAP_ATTEMPTS + 1))
                log_event "Reaped orphaned freenet node holding the port on exit 43 (attempt $EXIT_43_REAP_ATTEMPTS/$MAX_PORT_CONFLICT_KILLS), relaunching"
                [ "$CONSECUTIVE_FAILURES" -eq 0 ] && BACKOFF=10
                sleep_interruptible 2
                continue
            elif [ "$REAP_RC" -eq 2 ]; then
                CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
                give_up_if_failing
                log_event "launchctl list failed while checking port holder on exit 43 (attempt $CONSECUTIVE_FAILURES); sparing candidate and backing off $BACKOFF seconds..."
                sleep_backoff_jittered
                BACKOFF=$((BACKOFF * 2))
                [ $BACKOFF -gt $MAX_BACKOFF ] && BACKOFF=$MAX_BACKOFF
                continue
            fi
            log_event "Another supervised or user-run instance is already running, exiting cleanly"
            exit 0
        fi
        CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
        give_up_if_failing
        EXIT_43_REAP_ATTEMPTS=0
        log_event "Exit 43 persists after $MAX_PORT_CONFLICT_KILLS orphan reap attempts (attempt $CONSECUTIVE_FAILURES); backing off $BACKOFF seconds..."
        sleep_backoff_jittered
        BACKOFF=$((BACKOFF * 2))
        [ $BACKOFF -gt $MAX_BACKOFF ] && BACKOFF=$MAX_BACKOFF
        continue
    elif [ $EXIT_CODE -eq {port_in_use} ]; then
        # Another (non-Freenet) process holds the dashboard/client API port.
        # Do NOT pkill Freenet or run freenet update (neither can dislodge an
        # unrelated program); back off so the node recovers if the user stops
        # that program, and give up after MAX_CONSECUTIVE_FAILURES.
        CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
        give_up_if_failing
        PORT_CONFLICT_KILLS=0
        log_event "Dashboard port is already in use by another process (exit $EXIT_CODE); stop that process or configure --ws-api-port. Backing off $BACKOFF seconds..."
        sleep_interruptible "$BACKOFF"
        BACKOFF=$((BACKOFF * 2))
        [ $BACKOFF -gt $MAX_BACKOFF ] && BACKOFF=$MAX_BACKOFF
    elif [ $EXIT_CODE -eq 0 ]; then
        # Reaching this branch means STOP_REQUESTED is 0 (exit_if_terminating
        # already handled intentional wrapper shutdown above): the node child
        # exited 0 on its own (e.g. an external `kill -TERM <node-pid>`).
        # Relaunch with exponential backoff and the give-up cap, without running
        # `freenet update`, charging probation, or reaping orphans (#5228).
        CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
        give_up_if_failing
        PORT_CONFLICT_KILLS=0
        log_event "Node exited cleanly (exit 0) without wrapper shutdown signal (attempt $CONSECUTIVE_FAILURES); restarting after ${{BACKOFF}}s backoff..."
        sleep_interruptible "$BACKOFF"
        BACKOFF=$((BACKOFF * 2))
        [ $BACKOFF -gt $MAX_BACKOFF ] && BACKOFF=$MAX_BACKOFF
    else
        IS_PORT_CONFLICT=0
        # Check if this looks like a port-already-in-use failure.
        if grep -q "already in use" "$HOME/Library/Logs/freenet/freenet.error.log.last" 2>/dev/null; then
            IS_PORT_CONFLICT=1
            PORT_CONFLICT_KILLS=$((PORT_CONFLICT_KILLS + 1))
            if [ $PORT_CONFLICT_KILLS -le $MAX_PORT_CONFLICT_KILLS ]; then
                log_event "Port conflict detected (attempt $PORT_CONFLICT_KILLS/$MAX_PORT_CONFLICT_KILLS) — reaping orphaned freenet process and retrying..."
                reap_orphan_nodes || true
                sleep_interruptible 2
                # Preserve exponential backoff across 4-exit port-conflict cycles
                # once CONSECUTIVE_FAILURES > 0 (#6877).
                [ "$CONSECUTIVE_FAILURES" -eq 0 ] && BACKOFF=10
                continue
            else
                log_event "Port conflict persists after $MAX_PORT_CONFLICT_KILLS reap attempts (another supervised or non-orphan process may hold the port). Manual intervention may be required ('freenet service doctor' or stop the other node). Backing off..."
            fi
        else
            # #4073 crash-loop rollback / self-heal: a genuine non-graceful crash
            # (panic, SIGSEGV/SIGABRT, early-startup error — NOT a port conflict).
            # Run the post-stop updater with the exit code forwarded: if a
            # freshly-installed version on probation keeps crashing it rolls back
            # to the previous binary, and a genuine newer release self-heals
            # forward. Exit 0 => binary changed (rolled back or updated) =>
            # restart immediately; any other status => fall through to backoff.
            if run_update; then
                log_event "Post-crash update/rollback applied (exit $EXIT_CODE); restarting..."
                exit_if_terminating
                CONSECUTIVE_FAILURES=0
                PORT_CONFLICT_KILLS=0
                EXIT_43_REAP_ATTEMPTS=0
                BACKOFF=10
                sleep_interruptible 2
                continue
            fi
            exit_if_terminating
        fi
        CONSECUTIVE_FAILURES=$((CONSECUTIVE_FAILURES + 1))
        give_up_if_failing
        PORT_CONFLICT_KILLS=0
        if [ "$IS_PORT_CONFLICT" -eq 1 ]; then
            # #6877: check for a release update on the same bounded 3, 6, 12,
            # 24, 48 schedule as the in-process wrapper, passing "" so
            # FREENET_POST_STOP_EXIT_CODE is present (preserving --disable-auto-update
            # and the supervised download budget) but empty (never counting a
            # probation crash or triggering rollback).
            case "$CONSECUTIVE_FAILURES" in
                3|6|12|24|48)
                    log_event "$CONSECUTIVE_FAILURES consecutive port-conflict failures; checking for an update before backing off..."
                    if run_update ""; then
                        exit_if_terminating
                        log_event "Update installed during port-conflict loop; restarting..."
                        CONSECUTIVE_FAILURES=0
                        PORT_CONFLICT_KILLS=0
                        EXIT_43_REAP_ATTEMPTS=0
                        BACKOFF=10
                        sleep_interruptible 2
                        continue
                    fi
                    exit_if_terminating
                    ;;
            esac
        fi
        log_event "Exited with code $EXIT_CODE, restarting after backoff..."
        sleep_interruptible "$BACKOFF"
        BACKOFF=$((BACKOFF * 2))
        [ $BACKOFF -gt $MAX_BACKOFF ] && BACKOFF=$MAX_BACKOFF
    fi
done
"#,
        binary = binary_path.display(),
        port_in_use = super::super::auto_update::EXIT_CODE_PORT_IN_USE,
        supervised_env = super::super::auto_update::SUPERVISED_ENV_VAR,
        fast_crash_marker = super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR,
        post_stop_env = super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR,
        already_up_to_date = super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE,
        quic_stop_note_file = freenet::QUIC_BREAKER_STOP_NOTE_FILE,
    )
}

#[cfg(target_os = "macos")]
pub(crate) fn generate_plist(wrapper_path: &Path, log_dir: &Path) -> String {
    // Note: wrapper_path is the auto-update wrapper script, not the freenet binary directly.
    // The wrapper handles the loop: run freenet, check exit code, update if needed.
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>org.freenet.node</string>
    <key>ProgramArguments</key>
    <array>
        <string>{wrapper}</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <dict>
        <key>SuccessfulExit</key>
        <false/>
    </dict>
    <!--
        Logging
        - The node's tracing layer writes its own size-capped, hourly-
          rotated logs to {log_dir}/freenet.YYYY-MM-DD-HH.log
          (LOG_RETENTION_HOURS + LOG_DIR_MAX_BYTES; see
          crates/core/src/tracing.rs).
        - launchd previously appended to fixed freenet.log / freenet.error.log
          that the time-based cleanup never pruned, so they grew without
          bound (issue #4251). macOS does not offer a journal target for
          launchd, so the cleanest option is /dev/null — diagnostics
          remain available via `freenet service report`, which collects
          the rotated tracing logs.
    -->
    <key>StandardOutPath</key>
    <string>/dev/null</string>
    <key>StandardErrorPath</key>
    <string>/dev/null</string>
    <key>SoftResourceLimits</key>
    <dict>
        <key>NumberOfFiles</key>
        <integer>65536</integer>
    </dict>
    <key>HardResourceLimits</key>
    <dict>
        <key>NumberOfFiles</key>
        <integer>65536</integer>
    </dict>
</dict>
</plist>
"#,
        wrapper = wrapper_path.display(),
        log_dir = log_dir.display()
    )
}

/// Bail with "--system not supported on macOS" for commands that don't apply.
#[cfg(target_os = "macos")]
fn check_no_system_flag(system: bool) -> Result<()> {
    if system {
        anyhow::bail!(
            "The --system flag is only supported on Linux.\n\
             On macOS, use the default user agent commands without --system."
        );
    }
    Ok(())
}

/// The operating system, and this process's uid and pid, for [`mac_service`].
#[cfg(target_os = "macos")]
fn with_mac_ops<T>(run: impl FnOnce(&UnixMacServiceOps<'_>, u32, u32) -> T) -> T {
    let log_dir = super::purge::doctor_log_dir();
    let never_abort = || false;
    let ops = UnixMacServiceOps {
        processes: super::purge::UnixOrphanReapOps::new(&log_dir, &never_abort),
        launchctl: std::ffi::OsStr::new("launchctl"),
    };
    // SAFETY: libc::getuid is always safe; it touches no memory.
    let uid = unsafe { libc::getuid() };
    run(&ops, uid, std::process::id())
}

#[cfg(target_os = "macos")]
pub(super) fn refuse_root() -> Result<()> {
    with_mac_ops(|_, uid, _| mac_service::refuse_root(uid))
}

#[cfg(target_os = "macos")]
fn stop_everything() -> Result<bool> {
    with_mac_ops(|ops, uid, pid| mac_service::stop_everything(ops, uid, pid))
}

/// If this fails, what it did stop stays stopped, so say so.
#[cfg(target_os = "macos")]
fn stop_for_restart() -> Result<()> {
    stop_everything().map(|_| ()).map_err(|e| {
        anyhow::anyhow!(
            "{e}\nFreenet was not restarted. If it is stopped now, start it with \
             `freenet service start`."
        )
    })
}

/// Refuse to continue with a purge while a node may be using the data.
#[cfg(target_os = "macos")]
pub(super) fn ensure_data_unused() -> Result<()> {
    with_mac_ops(|ops, uid, pid| mac_service::ensure_data_unused(ops, uid, pid))
}

/// Stop Freenet and remove both launchd agents. Does not purge data. Fails if a
/// node is still running afterwards.
/// Returns true if a service was found and removed.
#[cfg(target_os = "macos")]
pub fn stop_and_remove_service(system: bool) -> Result<bool> {
    check_no_system_flag(system)?;
    let home_dir = dirs::home_dir().context("Failed to get home directory")?;
    with_mac_ops(|ops, uid, pid| {
        mac_service::stop_and_remove(ops, uid, pid, || remove_service_files_at(&home_dir))
    })
}

/// Remove both launchd agents' plists and the `install.sh` wrapper script.
/// Returns whether either plist existed. Touches only files, so it can be
/// tested without `launchctl`.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(super) fn remove_service_files_at(home_dir: &Path) -> Result<bool> {
    // Remove the auto-update wrapper script and its sidecar/backup files
    // (#4290). install writes `*.sh` + `*.sh.hash`; `freenet update` may
    // leave a `*.sh.bak`. A partial or repeated uninstall can leave them
    // behind with the plist already gone, so this does not depend on it.
    remove_wrapper_files(&wrapper_script_path(home_dir))?;

    let mut found = false;
    for label in super::mac_service::AGENT_LABELS {
        let plist = home_dir.join(format!("Library/LaunchAgents/{label}.plist"));
        found |= plist.exists();
        super::launch_at_login::remove_launch_agent_plist_at(&plist)
            .with_context(|| format!("Failed to remove {}", plist.display()))?;
    }
    Ok(found)
}

#[cfg(target_os = "macos")]
pub(super) fn uninstall_service(system: bool, purge: bool, keep_data: bool) -> Result<()> {
    check_no_system_flag(system)?;

    if stop_and_remove_service(system)? {
        println!("Freenet service uninstalled.");
    } else {
        println!("No Freenet service was installed or running.");
    }
    if let Some(app) = installed_app() {
        println!(
            "{} is still installed, and opening it starts Freenet again. To remove Freenet \
             completely, run `freenet uninstall`.",
            app.display()
        );
    }

    if super::purge::should_purge(purge, keep_data)? {
        super::purge::purge_data_dirs(None)?;
        println!("All Freenet data, config, and logs removed.");
    }

    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) fn service_status(system: bool) -> Result<()> {
    check_no_system_flag(system)?;

    let legacy = with_mac_ops(|ops, _, _| mac_service::legacy_agent(ops));
    let processes = with_mac_ops(|ops, uid, pid| mac_service::running_processes(ops, uid, pid))?;
    let report = mac_service::status_report(legacy, &processes);

    for line in &report.lines {
        println!("{line}");
    }
    if legacy != mac_service::LegacyAgent::NotLoaded {
        // Details only: this also succeeds for an agent that is stopped.
        let output = std::process::Command::new("launchctl")
            .args(["list", "org.freenet.node"])
            .output()
            .context("Failed to check service status")?;
        if !output.stdout.is_empty() {
            println!("{}", String::from_utf8_lossy(&output.stdout));
        }
    }
    if !report.running {
        std::process::exit(3); // Standard exit code for "not running"
    }

    Ok(())
}

/// Outcome of a `launchctl bootout`/`bootstrap` invocation, classified from
/// the exit status and stderr.
///
/// Pure so the classification is unit-testable on every CI platform without
/// shelling out to `launchctl` (which only exists on macOS). See the
/// "extract the platform-independent decision logic into a pure function"
/// rule in `.claude/rules/deployment.md`.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum LaunchctlOutcome {
    /// The agent reached the requested state.
    Ok,
    /// The agent was already in the requested state (not loaded when booting
    /// out, already loaded when bootstrapping). Idempotent success.
    AlreadyInState,
    /// The invocation genuinely failed; the payload is a human-readable reason.
    Failed(String),
}

/// Whether the requested end state already held, given a `launchctl` invocation
/// that reported failure. `desired_loaded` is what the caller was aiming for:
/// `true` for `bootstrap` (want it loaded), `false` for `bootout` (want it gone).
/// `still_loaded` is the observed state *after* the call.
///
/// This is the load-bearing half of the classification, and it deliberately
/// does NOT try to read meaning out of launchd's errno. On macOS 15 both
/// idempotent no-ops collapse onto the same opaque message:
///
/// ```text
/// $ launchctl bootout gui/501 …   # when not loaded
/// Boot-out failed: 5: Input/output error
/// $ launchctl bootstrap gui/501 … # when already loaded
/// Bootstrap failed: 5: Input/output error
/// ```
///
/// errno 5 is also what a genuine failure returns, so no amount of string or
/// exit-code matching can separate "already in that state" from "actually
/// broke" — the only reliable signal is to observe the end state and ask
/// whether it is the one we wanted.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(super) fn reconcile_launchctl_failure(
    desired_loaded: bool,
    still_loaded: bool,
) -> LaunchctlOutcome {
    if desired_loaded == still_loaded {
        // The call complained, but the world is how we wanted it. Treat the
        // complaint as noise: a `stop` of an already-stopped service, or a
        // `start` of an already-running one, must succeed idempotently.
        LaunchctlOutcome::AlreadyInState
    } else if desired_loaded {
        LaunchctlOutcome::Failed("service did not come up".to_string())
    } else {
        LaunchctlOutcome::Failed("service is still loaded".to_string())
    }
}

/// Strip launchd's boilerplate "Try re-running as root" advice from stderr so
/// it doesn't get echoed alongside our own, more actionable hint.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(super) fn clean_launchctl_stderr(stderr: &str) -> String {
    stderr
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.to_ascii_lowercase().starts_with("try re-running"))
        .collect::<Vec<_>>()
        .join("; ")
}

/// Classify a `launchctl` invocation from its raw exit code and stderr, without
/// consulting the end state.
///
/// A clean exit 0 with nothing on stderr is the only unambiguous success:
/// launchd's legacy `load`/`unload` subcommands print `Unload failed: 5:
/// Input/output error` while *still exiting 0*, which is precisely how #4900's
/// `service disable` came to report "Freenet service stopped." for a stop that
/// never happened. Every other combination is provisional — the caller must
/// resolve it against the observed end state via
/// [`reconcile_launchctl_failure`].
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(super) fn classify_launchctl(code: Option<i32>, stderr: &str) -> LaunchctlOutcome {
    let cleaned = clean_launchctl_stderr(stderr);

    match code {
        Some(0) if cleaned.is_empty() => LaunchctlOutcome::Ok,
        // Exit 0 *with* a diagnostic: launchd lied about succeeding.
        Some(0) => LaunchctlOutcome::Failed(cleaned),
        Some(c) if cleaned.is_empty() => LaunchctlOutcome::Failed(format!("exit code {c}")),
        Some(c) => LaunchctlOutcome::Failed(format!("exit code {c}: {cleaned}")),
        // Killed by a signal.
        None if cleaned.is_empty() => LaunchctlOutcome::Failed("terminated by signal".to_string()),
        None => LaunchctlOutcome::Failed(format!("terminated by signal: {cleaned}")),
    }
}

/// The launchd domain target for the current user's GUI session, e.g. `gui/501`.
#[cfg(target_os = "macos")]
fn gui_domain_target() -> String {
    // SAFETY: libc::getuid is always safe; it returns the current user ID
    // without touching user-provided pointers.
    let uid = unsafe { libc::getuid() };
    format!("gui/{uid}")
}

/// The pid of an agent's process in the output of `launchctl print <service>`,
/// which has a `pid = <n>` line only while the agent runs.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(super) fn running_agent_pid(print_output: &str) -> Option<u32> {
    print_output
        .lines()
        .find_map(|line| line.trim().strip_prefix("pid = ")?.trim().parse().ok())
}

/// How long a loaded agent must keep its process before `start` believes that it
/// is running rather than shutting down.
#[cfg(any(target_os = "macos", all(test, unix)))]
const AGENT_SETTLE_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// Whether `launchctl print` names a state other than `running` for the agent,
/// as it can while the agent's process starts or stops.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn agent_in_transition(print_output: &str) -> bool {
    // Nested entries have a state too; the agent's own comes first.
    print_output
        .lines()
        .find_map(|line| line.trim().strip_prefix("state = "))
        .is_some_and(|state| state.trim() != "running")
}

/// Load the agent in `plist_path` into `domain` (such as `gui/501`) and make
/// sure that it runs.
///
/// `bootstrap` starts an agent that was not loaded (`RunAtLoad`) but fails
/// without touching one that was. Such an agent can be stopped: launchd does not
/// restart it after a clean exit (`KeepAlive.SuccessfulExit=false`), as after
/// `launchctl stop` or when the wrapper script gives up on a failing node. So a
/// loaded agent without a process gets a `kickstart`.
///
/// An agent that was just told to stop keeps its process until its node has shut
/// down, and launchd then leaves it stopped. So a process only counts once it has
/// stayed for [`AGENT_SETTLE_WAIT`]; if it ends, the agent is kickstarted.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(super) fn start_agent(
    launchctl: &std::ffi::OsStr,
    domain: &str,
    plist_path: &Path,
    sleep: impl Fn(std::time::Duration),
) -> Result<()> {
    use super::purge::ORPHAN_REAP_POLL_INTERVAL as POLL;
    use std::time::Duration;

    let run = |args: &[&std::ffi::OsStr]| {
        std::process::Command::new(launchctl)
            .args(args)
            .output()
            .with_context(|| format!("Failed to run `launchctl {}`", args[0].to_string_lossy()))
    };
    let classify = |output: &std::process::Output| {
        classify_launchctl(
            output.status.code(),
            &String::from_utf8_lossy(&output.stderr),
        )
    };
    let service = format!("{domain}/org.freenet.node");
    // `launchctl print` exits 0 when the service exists in the domain and
    // non-zero when it does not. This is the ground truth that disambiguates
    // launchd's opaque errno 5: see `reconcile_launchctl_failure`.
    let print = || {
        run(&["print".as_ref(), service.as_ref()])
            .ok()
            .filter(|output| output.status.success())
            .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
    };

    // `bootstrap`, not the deprecated `load`: against a live agent, `load` and
    // `unload` print an error while still exiting 0 (#4900).
    let bootstrap = || run(&["bootstrap".as_ref(), domain.as_ref(), plist_path.as_ref()]);
    let not_loaded = |reason: String| {
        anyhow::anyhow!(
            "Failed to start service: {reason}\n\
             Try `launchctl bootstrap gui/$(id -u) {}` for richer errors.",
            plist_path.display()
        )
    };
    // Only a clean exit is trusted outright; anything else is checked against
    // reality before being reported to the operator as an error.
    let LaunchctlOutcome::Failed(reason) = classify(&bootstrap()?) else {
        return Ok(());
    };
    let mut agent = print();
    if let LaunchctlOutcome::Failed(_) = reconcile_launchctl_failure(true, agent.is_some()) {
        // Keep launchd's own message, which is more specific than our
        // end-state summary.
        return Err(not_loaded(reason));
    }

    let (mut waited, mut steady) = (Duration::ZERO, Duration::ZERO);
    while let Some(output) = agent
        .as_deref()
        .filter(|output| running_agent_pid(output).is_some())
    {
        if agent_in_transition(output) {
            steady = Duration::ZERO;
        } else if steady >= AGENT_SETTLE_WAIT {
            return Ok(());
        } else {
            steady += POLL;
        }
        anyhow::ensure!(
            waited < super::mac_service::AGENT_STOP_WAIT,
            "Failed to start service: it is still shutting down. Try again in a minute, or run \
             `freenet service restart`."
        );
        sleep(POLL);
        waited += POLL;
        agent = print();
    }
    if agent.is_none() {
        // It was not only stopping: something unloaded it, such as `service stop`.
        return match classify(&bootstrap()?) {
            LaunchctlOutcome::Failed(reason) => Err(not_loaded(reason)),
            LaunchctlOutcome::Ok | LaunchctlOutcome::AlreadyInState => Ok(()),
        };
    }

    let LaunchctlOutcome::Failed(reason) =
        classify(&run(&["kickstart".as_ref(), service.as_ref()])?)
    else {
        return Ok(());
    };
    // Being loaded does not excuse this failure, but a running process does.
    let running = print().is_some_and(|output| running_agent_pid(&output).is_some());
    anyhow::ensure!(
        running,
        "Failed to start service: it is loaded but stopped, and launchd did not start it: \
         {reason}\nTry `freenet service restart`."
    );
    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) fn start_service(system: bool) -> Result<()> {
    check_no_system_flag(system)?;
    start_service_quiet(system)?;
    print_started();
    Ok(())
}

#[cfg(target_os = "macos")]
fn print_started() {
    // Neither the agent nor the app passes the node a `--config-dir`, so the
    // default directory is the one it reads. Looked up without creating it.
    let config_dir = crate::commands::open_link::default_config_dir();
    println!("{}", started_message(config_dir.as_deref()));
}

/// What to say once the service runs. A node disabled in `config_dir` idles, so
/// it serves no dashboard.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(super) fn started_message(config_dir: Option<&Path>) -> &'static str {
    if config_dir.is_some_and(crate::commands::daemon_control::is_daemon_disabled) {
        "Freenet service started, but the node is disabled: it stays idle and off the network.\n\
         Run `freenet service enable` to turn it back on."
    } else {
        "Freenet service started.\n\
         Open http://127.0.0.1:7509/ in your browser to view your Freenet dashboard."
    }
}

/// `start_service` without the user-facing success banner, so callers that
/// know the node will not actually come up (e.g. `service disable`, which
/// restarts the agent only so it re-reads the disable marker and parks idle)
/// don't print "started" and a dashboard URL that nothing is listening on.
#[cfg(target_os = "macos")]
pub(super) fn start_service_quiet(system: bool) -> Result<()> {
    check_no_system_flag(system)?;
    start(mac_service::start_target(
        legacy_plist_path()?.exists(),
        installed_app(),
    )?)
}

#[cfg(target_os = "macos")]
fn legacy_plist_path() -> Result<PathBuf> {
    Ok(dirs::home_dir()
        .context("Failed to get home directory")?
        .join("Library/LaunchAgents/org.freenet.node.plist"))
}

/// Whether this Mac runs Freenet from Freenet.app, without the agent
/// `freenet service install` registers.
#[cfg(target_os = "macos")]
pub(super) fn is_app_only_install() -> Result<bool> {
    Ok(!legacy_plist_path()?.exists() && installed_app().is_some())
}

/// The installed Freenet.app, if there is one.
#[cfg(target_os = "macos")]
pub(crate) fn installed_app() -> Option<PathBuf> {
    let mut folders = vec![PathBuf::from("/Applications")];
    folders.extend(dirs::home_dir().map(|home| home.join("Applications")));
    mac_service::installed_app(std::env::current_exe().ok().as_deref(), &folders)
}

#[cfg(target_os = "macos")]
fn start(target: StartTarget) -> Result<()> {
    with_mac_ops(|ops, uid, pid| mac_service::start(ops, uid, pid, target, start_legacy_agent))
}

#[cfg(target_os = "macos")]
fn start_legacy_agent() -> Result<()> {
    start_agent(
        std::ffi::OsStr::new("launchctl"),
        &gui_domain_target(),
        &legacy_plist_path()?,
        std::thread::sleep,
    )
}

/// Whether launchd has the `install.sh` agent loaded, running or not.
#[cfg(target_os = "macos")]
pub(crate) fn legacy_agent_loaded() -> bool {
    with_mac_ops(|ops, _, _| {
        mac_service::MacServiceOps::agent_loaded(ops, mac_service::AGENT_LABELS[0])
    })
}

/// Restart the loaded `install.sh` agent, so that it runs the program
/// `freenet update` just installed.
#[cfg(target_os = "macos")]
pub(crate) fn restart_legacy_agent() -> Result<()> {
    let plist_exists = legacy_plist_path()?.exists();
    with_mac_ops(|ops, _, _| {
        mac_service::restart_legacy_agent(ops, plist_exists, start_legacy_agent)
    })
}

#[cfg(target_os = "macos")]
pub(super) fn stop_service(system: bool) -> Result<()> {
    check_no_system_flag(system)?;
    if stop_everything()? {
        println!("Freenet service stopped.");
    } else {
        println!("Freenet was not running.");
    }
    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) fn restart_service(system: bool) -> Result<()> {
    check_no_system_flag(system)?;
    let processes = with_mac_ops(|ops, uid, pid| mac_service::running_processes(ops, uid, pid))?;
    let target =
        mac_service::restart_target(&processes, legacy_plist_path()?.exists(), installed_app())?;
    stop_for_restart()?;
    start(target)?;
    print_started();
    Ok(())
}

/// `restart_service` that does not claim the node came up. Used by
/// `service disable`, where the restart exists purely so the node re-reads
/// the disable marker and parks in its idle state. Does not open an app that
/// was not running.
#[cfg(target_os = "macos")]
pub(super) fn restart_service_quiet(system: bool) -> Result<()> {
    check_no_system_flag(system)?;
    let processes = with_mac_ops(|ops, uid, pid| mac_service::running_processes(ops, uid, pid))?;
    let legacy_installed = legacy_plist_path()?.exists();
    anyhow::ensure!(
        legacy_installed || mac_service::app_is_running(&processes),
        "neither Freenet.app nor the Freenet service is running"
    );
    let target = mac_service::restart_target(&processes, legacy_installed, installed_app())?;
    stop_for_restart()?;
    start(target)
}

#[cfg(target_os = "macos")]
pub(super) fn service_logs(error_only: bool) -> Result<()> {
    let log_dir = dirs::home_dir()
        .context("Failed to get home directory")?
        .join("Library/Logs/freenet");

    let base_name = if error_only {
        "freenet.error"
    } else {
        "freenet"
    };

    super::log_utils::tail_with_rotation(&log_dir, base_name)
}

#[cfg(test)]
mod tests {
    use super::{
        LaunchctlOutcome, classify_launchctl, clean_launchctl_stderr, reconcile_launchctl_failure,
    };

    /// Regression pin for the #4900 report: `launchctl unload` against a live
    /// agent printed `Unload failed: 5: Input/output error` on stderr but
    /// still exited 0, so the CLI reported "Freenet service stopped." for a
    /// service that was still running. Exit code alone is not a valid signal.
    #[test]
    fn zero_exit_with_stderr_diagnostic_is_a_failure() {
        assert_eq!(
            classify_launchctl(Some(0), "Unload failed: 5: Input/output error\n"),
            LaunchctlOutcome::Failed("Unload failed: 5: Input/output error".to_string()),
            "a launchctl diagnostic on stderr must not be reported as success"
        );
    }

    #[test]
    fn clean_zero_exit_is_ok() {
        assert_eq!(classify_launchctl(Some(0), ""), LaunchctlOutcome::Ok);
        // Whitespace-only stderr, and launchd's boilerplate root advice, both
        // count as "no diagnostic".
        assert_eq!(classify_launchctl(Some(0), "  \n\t "), LaunchctlOutcome::Ok);
        assert_eq!(
            classify_launchctl(
                Some(0),
                "Try re-running the command as root for richer errors."
            ),
            LaunchctlOutcome::Ok
        );
    }

    #[test]
    fn nonzero_exit_carries_code_and_cleaned_reason() {
        assert_eq!(
            classify_launchctl(Some(5), "Boot-out failed: 5: Input/output error"),
            LaunchctlOutcome::Failed("exit code 5: Boot-out failed: 5: Input/output error".into())
        );
        assert_eq!(
            classify_launchctl(Some(1), ""),
            LaunchctlOutcome::Failed("exit code 1".to_string())
        );
    }

    /// `None` means killed by a signal — never success.
    #[test]
    fn signal_termination_is_a_failure() {
        assert_eq!(
            classify_launchctl(None, ""),
            LaunchctlOutcome::Failed("terminated by signal".to_string())
        );
        assert_eq!(
            classify_launchctl(None, "partial output"),
            LaunchctlOutcome::Failed("terminated by signal: partial output".to_string())
        );
    }

    /// launchd's "Try re-running the command as root" line is boilerplate that
    /// appears on every failure; echoing it would crowd out our own, more
    /// actionable `launchctl bootout gui/$(id -u) <plist>` hint.
    #[test]
    fn root_advice_boilerplate_is_stripped() {
        assert_eq!(
            clean_launchctl_stderr(
                "Boot-out failed: 5: Input/output error\n\
                 Try re-running the command as root for richer errors.\n"
            ),
            "Boot-out failed: 5: Input/output error"
        );
        // Matching is case-insensitive and survives leading whitespace.
        assert_eq!(clean_launchctl_stderr("   TRY RE-RUNNING as root\n"), "");
        // Multiple real diagnostics are preserved, joined readably.
        assert_eq!(
            clean_launchctl_stderr("first problem\nsecond problem\n"),
            "first problem; second problem"
        );
    }

    /// The core of the fix. On macOS 15 an idempotent no-op and a genuine
    /// failure are indistinguishable by errno — `bootout` when not loaded and
    /// `bootstrap` when already loaded BOTH return `5: Input/output error`,
    /// the same code a real failure returns. Only the observed end state can
    /// tell them apart.
    #[test]
    fn end_state_matching_desire_is_an_idempotent_no_op() {
        // `stop` (want unloaded) on an already-stopped service.
        assert_eq!(
            reconcile_launchctl_failure(false, false),
            LaunchctlOutcome::AlreadyInState
        );
        // `start` (want loaded) on an already-running service.
        assert_eq!(
            reconcile_launchctl_failure(true, true),
            LaunchctlOutcome::AlreadyInState
        );
    }

    #[test]
    fn end_state_contradicting_desire_is_a_real_failure() {
        // Wanted it gone, it is still there.
        assert_eq!(
            reconcile_launchctl_failure(false, true),
            LaunchctlOutcome::Failed("service is still loaded".to_string())
        );
        // Wanted it up, it did not come up.
        assert_eq!(
            reconcile_launchctl_failure(true, false),
            LaunchctlOutcome::Failed("service did not come up".to_string())
        );
    }

    /// Guard against a tempting "simplification": reading errno 5 as
    /// already-in-state. That would silently convert a genuine stop failure
    /// (service still running) into a reported success — reintroducing the
    /// exact #4900 symptom through a different door.
    #[test]
    fn errno_five_alone_must_not_imply_already_in_state() {
        let stderr = "Boot-out failed: 5: Input/output error";
        // Same stderr, same exit code, opposite verdicts — driven purely by
        // the end state. Any classifier keying on the message would be wrong
        // for one of these two cases.
        assert_eq!(
            reconcile_launchctl_failure(false, false),
            LaunchctlOutcome::AlreadyInState,
            "not loaded after bootout: {stderr} is noise"
        );
        assert_eq!(
            reconcile_launchctl_failure(false, true),
            LaunchctlOutcome::Failed("service is still loaded".to_string()),
            "still loaded after bootout: {stderr} is a real failure"
        );
    }

    /// Helper for executing the real generated `freenet-service-wrapper.sh`
    /// under `bash` with deterministic stubs for `pkill`, `pgrep`, `logger`,
    /// `sleep`, and `date` on `PATH` so tests never touch host processes,
    /// wall-clock time, or real sleeps.
    #[cfg(unix)]
    struct WrapperHarness {
        _tmp: tempfile::TempDir,
        home: std::path::PathBuf,
        bin_dir: std::path::PathBuf,
        wrapper_path: std::path::PathBuf,
        clock_file: std::path::PathBuf,
        sleeps_log: std::path::PathBuf,
        events_log: std::path::PathBuf,
        runs_log: std::path::PathBuf,
        updates_log: std::path::PathBuf,
    }

    #[cfg(unix)]
    impl WrapperHarness {
        fn new(fake_freenet_body: &str, child_runtime_secs: u64) -> Self {
            use std::os::unix::fs::PermissionsExt;

            let tmp = tempfile::tempdir().unwrap();
            let home = tmp.path().join("home");
            let bin_dir = tmp.path().join("stub-bin");
            std::fs::create_dir_all(home.join("Library/Logs/freenet")).unwrap();
            std::fs::create_dir_all(&bin_dir).unwrap();

            let clock_file = tmp.path().join("fake-clock");
            let sleeps_log = tmp.path().join("sleeps.log");
            let events_log = tmp.path().join("events.log");
            let runs_log = tmp.path().join("runs.log");
            let updates_log = tmp.path().join("updates.log");

            let write_exe = |path: &std::path::Path, body: &str| {
                std::fs::write(path, body).unwrap();
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
            };

            // Stub `pkill`, `pgrep`, and `launchctl` so startup cleanup and
            // exit-43 helpers never touch real host processes or host launchd.
            write_exe(&bin_dir.join("pkill"), "#!/bin/sh\nexit 1\n");
            write_exe(&bin_dir.join("pgrep"), "#!/bin/sh\nexit 1\n");
            write_exe(
                &bin_dir.join("launchctl"),
                "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n'\nexit 0\n",
            );
            // Stub `sleep` to record requested durations without waiting.
            write_exe(
                &bin_dir.join("sleep"),
                "#!/bin/sh\necho \"$1\" >> \"$TEST_SLEEPS_LOG\"\n",
            );
            // Stub `logger` to capture lifecycle events (supports `-t tag msg`
            // and `-t tag -f file`).
            write_exe(
                &bin_dir.join("logger"),
                "#!/bin/sh\nshift 2\nif [ \"$1\" = -f ]; then cat \"$2\" >> \"$TEST_EVENTS_LOG\"; else echo \"$*\" >> \"$TEST_EVENTS_LOG\"; fi\n",
            );
            // Deterministic `date +%s` stub: advances by `child_runtime_secs`
            // on each `+%s` invocation so every child cycle observes exact
            // elapsed seconds independent of wall-clock/NTP jumps.
            write_exe(
                &bin_dir.join("date"),
                &format!(
                    "#!/bin/sh\n\
                     if [ \"$1\" != \"+%s\" ]; then echo 1000; exit 0; fi\n\
                     now=$(cat \"$TEST_CLOCK_FILE\" 2>/dev/null || echo 1000)\n\
                     echo \"$now\"\n\
                     echo $((now + {child_runtime_secs})) > \"$TEST_CLOCK_FILE\"\n"
                ),
            );

            let fake_freenet = tmp.path().join("freenet");
            write_exe(&fake_freenet, fake_freenet_body);

            let script = super::generate_wrapper_script(&fake_freenet);
            let wrapper_path = tmp.path().join("freenet-service-wrapper.sh");
            write_exe(&wrapper_path, &script);

            Self {
                _tmp: tmp,
                home,
                bin_dir,
                wrapper_path,
                clock_file,
                sleeps_log,
                events_log,
                runs_log,
                updates_log,
            }
        }

        fn run(&self) -> std::process::ExitStatus {
            let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
            let test_path = format!("{}:{sys_path}", self.bin_dir.display());
            // Verify syntax first with `bash -n`.
            let syntax = std::process::Command::new("bash")
                .arg("-n")
                .arg(&self.wrapper_path)
                .status()
                .expect("bash -n");
            assert!(syntax.success(), "generated wrapper script failed bash -n");

            // Fail closed before running the wrapper if `TMPDIR` is `noexec`
            // so `bash` can never skip our stub `pkill` and invoke host `pkill`.
            let pkill_check = std::process::Command::new("bash")
                .args(["-c", "command -v pkill"])
                .env("PATH", &test_path)
                .env_remove("BASH_ENV")
                .output()
                .expect("check stub pkill resolution");
            let resolved_pkill = String::from_utf8_lossy(&pkill_check.stdout)
                .trim()
                .to_string();
            assert_eq!(
                resolved_pkill,
                self.bin_dir.join("pkill").to_string_lossy(),
                "stub pkill must shadow host pkill (is TMPDIR mounted noexec?)"
            );
            let pkill_exec = std::process::Command::new(self.bin_dir.join("pkill"))
                .status()
                .expect("execute stub pkill");
            assert_eq!(
                pkill_exec.code(),
                Some(1),
                "stub pkill must be executable and exit 1"
            );
            let pgrep_check = std::process::Command::new("bash")
                .args(["-c", "command -v pgrep"])
                .env("PATH", &test_path)
                .env_remove("BASH_ENV")
                .output()
                .expect("check stub pgrep resolution");
            let resolved_pgrep = String::from_utf8_lossy(&pgrep_check.stdout)
                .trim()
                .to_string();
            assert_eq!(
                resolved_pgrep,
                self.bin_dir.join("pgrep").to_string_lossy(),
                "stub pgrep must shadow host pgrep (is TMPDIR mounted noexec?)"
            );

            std::process::Command::new("bash")
                .arg(&self.wrapper_path)
                .env("HOME", &self.home)
                .env("PATH", test_path)
                .env("TMPDIR", self._tmp.path())
                .env("TEST_CLOCK_FILE", &self.clock_file)
                .env("TEST_SLEEPS_LOG", &self.sleeps_log)
                .env("TEST_EVENTS_LOG", &self.events_log)
                .env("TEST_RUNS_LOG", &self.runs_log)
                .env("TEST_UPDATES_LOG", &self.updates_log)
                .env_remove("BASH_ENV")
                .env_remove(super::super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR)
                .status()
                .expect("run wrapper script")
        }

        fn sleeps(&self) -> Vec<u64> {
            std::fs::read_to_string(&self.sleeps_log)
                .unwrap_or_default()
                .lines()
                .filter_map(|l| l.trim().parse::<u64>().ok())
                .collect()
        }

        fn run_lines(&self) -> Vec<String> {
            std::fs::read_to_string(&self.runs_log)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        fn update_lines(&self) -> Vec<String> {
            std::fs::read_to_string(&self.updates_log)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        fn events(&self) -> String {
            std::fs::read_to_string(&self.events_log).unwrap_or_default()
        }

        fn spawn_with_options(
            &self,
            use_real_sleep: bool,
            extra_env: &[(&str, &std::path::Path)],
        ) -> std::process::Child {
            let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
            if use_real_sleep {
                std::fs::remove_file(self.bin_dir.join("sleep")).ok();
            }
            let test_path = format!("{}:{sys_path}", self.bin_dir.display());
            let syntax = std::process::Command::new("bash")
                .arg("-n")
                .arg(&self.wrapper_path)
                .status()
                .expect("bash -n");
            assert!(syntax.success(), "generated wrapper script failed bash -n");

            let mut cmd = std::process::Command::new("bash");
            cmd.arg(&self.wrapper_path)
                .env("HOME", &self.home)
                .env("PATH", test_path)
                .env("TMPDIR", self._tmp.path())
                .env("TEST_CLOCK_FILE", &self.clock_file)
                .env("TEST_SLEEPS_LOG", &self.sleeps_log)
                .env("TEST_EVENTS_LOG", &self.events_log)
                .env("TEST_RUNS_LOG", &self.runs_log)
                .env("TEST_UPDATES_LOG", &self.updates_log)
                .env_remove("BASH_ENV")
                .env_remove(super::super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR);
            for (k, v) in extra_env {
                cmd.env(k, v);
            }
            // A shell cannot trap a signal that was ignored when it started, so
            // a test runner launched with SIGINT ignored (e.g. from a shell
            // background job over ssh) would make the wrapper deaf to SIGINT.
            // launchd starts jobs with default dispositions; do the same here.
            // SAFETY: `signal` is async-signal-safe, and the closure touches no
            // other state between fork and exec.
            unsafe {
                use std::os::unix::process::CommandExt;
                cmd.pre_exec(|| {
                    for sig in [libc::SIGINT, libc::SIGTERM] {
                        if libc::signal(sig, libc::SIG_DFL) == libc::SIG_ERR {
                            return Err(std::io::Error::last_os_error());
                        }
                    }
                    Ok(())
                });
            }
            cmd.spawn().expect("spawn wrapper script")
        }
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_bounds_fast_fatal_exit_with_fast_crash_code_backoff_and_give_up() {
        let fast_var = super::super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR;
        let post_var = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        let already = super::super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE;

        // Models a node hitting a fast fatal error (<60s uptime): emits 45 when
        // the supervisor exports FREENET_SYSTEMD_FAST_CRASH, otherwise 42.
        // Safety cap at 55 runs prevents an infinite loop if the fix regresses.
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 count=$(wc -l < \"$TEST_RUNS_LOG\" 2>/dev/null || echo 0)\n\
                 if [ \"$count\" -ge 55 ]; then exit 0; fi\n\
                 echo \"fast=${{{fast_var}:-unset}}\" >> \"$TEST_RUNS_LOG\"\n\
                 if [ -n \"${{{fast_var}:-}}\" ]; then exit 45; else exit 42; fi\n\
             elif [ \"$1\" = update ]; then\n\
                 echo \"post_stop=${{{post_var}:-unset}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 exit {already}\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 5);
        let status = h.run();
        assert!(
            status.success(),
            "wrapper must exit 0 on give-up so launchd does not respawn"
        );

        let runs = h.run_lines();
        assert_eq!(
            runs.len(),
            50,
            "wrapper must give up at MAX_CONSECUTIVE_FAILURES=50, not loop past cap"
        );
        assert!(
            runs.iter().all(|r| r == "fast=1"),
            "wrapper must export {fast_var}=1 to node child; saw {:?}",
            runs.first()
        );

        let updates = h.update_lines();
        assert_eq!(updates.len(), 50);
        assert!(
            updates.iter().all(|u| u == "post_stop=45"),
            "post-stop update must receive exit 45 for probation rollback; saw {:?}",
            updates.first()
        );

        let sleeps = h.sleeps();
        assert_eq!(
            sleeps.len(),
            49,
            "50th failure gives up before sleeping, yielding 49 backoff sleeps: {sleeps:?}"
        );
        assert_eq!(
            &sleeps[..6],
            &[10, 20, 40, 80, 160, 300],
            "fast fatal loop must apply exponential backoff up to 300s, not sleep 2s forever: {sleeps:?}"
        );
        assert!(
            h.events()
                .contains("Giving up after 50 consecutive failures"),
            "wrapper must log give-up event: {}",
            h.events()
        );
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_bounds_rapid_exit_42_already_up_to_date_loop() {
        let already = super::super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE;

        // Models a rapid exit-42 loop at the exact 59s boundary (< 60s) even if
        // the binary does not emit 45 (e.g. an older binary or a repeated
        // startup-check exit 42 while `freenet update` returns already_up_to_date).
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 count=$(wc -l < \"$TEST_RUNS_LOG\" 2>/dev/null || echo 0)\n\
                 if [ \"$count\" -ge 55 ]; then exit 0; fi\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 exit 42\n\
             elif [ \"$1\" = update ]; then\n\
                 echo update >> \"$TEST_UPDATES_LOG\"\n\
                 exit {already}\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 59);
        let status = h.run();
        assert!(status.success());

        assert_eq!(
            h.run_lines().len(),
            50,
            "rapid exit-42 + already_up_to_date loop (59s < 60s) must stop at 50 failures"
        );
        let sleeps = h.sleeps();
        assert_eq!(sleeps.len(), 49);
        assert_eq!(
            &sleeps[..6],
            &[10, 20, 40, 80, 160, 300],
            "rapid exit-42 + already_up_to_date loop must back off exponentially: {sleeps:?}"
        );
        let events = h.events();
        assert!(
            events.contains("Rapid exit 42 (59s < 60s) with nothing to update"),
            "expected rapid exit-42 log line: {events}"
        );
        assert!(
            !events.contains("Update failed"),
            "rapid exit-42 + already_up_to_date must not emit misleading 'Update failed': {events}"
        );
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_keeps_healthy_exit_42_already_up_to_date_as_benign_noop() {
        let already = super::super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE;

        // Run at the exact 60s boundary (== MIN_FAST_CRASH_RUNTIME, < 300s
        // MIN_HEALTHY_RUNTIME) for 52 cycles (> MAX_CONSECUTIVE_FAILURES=50)
        // to pin `-ge 60` and prove benign no-ops never trip the 50-failure cap.
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 count=$(wc -l < \"$TEST_RUNS_LOG\" 2>/dev/null || echo 0)\n\
                 if [ \"$count\" -ge 52 ]; then kill -TERM $PPID; exit 0; fi\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 exit 42\n\
             elif [ \"$1\" = update ]; then\n\
                 exit {already}\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 60);
        let status = h.run();
        assert!(status.success());
        assert_eq!(
            h.run_lines().len(),
            52,
            "52 benign exit-42 + already_up_to_date cycles at 60s must not trip the 50-failure cap"
        );
        assert_eq!(
            h.sleeps(),
            vec![2; 52],
            "exit 42 at >=60s runtime with already_up_to_date must stay a 2s benign restart"
        );
        let events = h.events();
        assert!(
            events.contains("restarting without counting a failure"),
            "expected benign no-op log event: {events}"
        );
        assert!(
            !events.contains("Giving up"),
            "benign no-op cycles must never give up: {events}"
        );
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_exit_45_still_self_heals_when_update_or_rollback_succeeds() {
        let post_var = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;

        // Run 1 exits 45, update succeeds (exit 0: updated or rolled back),
        // Run 2 exits 0 cleanly.
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 count=$(wc -l < \"$TEST_RUNS_LOG\" 2>/dev/null || echo 0)\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 if [ \"$count\" -eq 0 ]; then exit 45; else kill -TERM $PPID; exit 0; fi\n\
             elif [ \"$1\" = update ]; then\n\
                 echo \"post_stop=${{{post_var}:-unset}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 5);
        let status = h.run();
        assert!(status.success());
        assert_eq!(h.run_lines().len(), 2);
        assert_eq!(h.update_lines(), vec!["post_stop=45"]);
        assert_eq!(
            h.sleeps(),
            vec![2],
            "successful update/rollback on exit 45 must restart promptly after 2s"
        );
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_exit_47_backs_off_without_pkill_or_update() {
        let port_in_use = super::super::super::auto_update::EXIT_CODE_PORT_IN_USE;
        // Emit "already in use" to stderr so that if exit 47 ever fell through
        // to the generic `else` arm, the wrapper would hit the pkill branch.
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 echo 'Error: Port 7509 (127.0.0.1:7509) is already in use by another process.' >&2\n\
                 exit {port_in_use}\n\
             elif [ \"$1\" = update ]; then\n\
                 echo update >> \"$TEST_UPDATES_LOG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 1);
        let status = h.run();
        assert!(
            status.success(),
            "wrapper gives up cleanly after max failures"
        );
        assert_eq!(
            h.run_lines().len(),
            50,
            "wrapper must stop after MAX_CONSECUTIVE_FAILURES (50) on repeated exit 47"
        );
        assert!(
            h.update_lines().is_empty(),
            "exit 47 must never invoke freenet update"
        );
        let sleeps = h.sleeps();
        assert_eq!(sleeps.len(), 49);
        assert_eq!(
            &sleeps[..3],
            &[10, 20, 40],
            "exit 47 must back off exponentially"
        );
        assert!(
            !sleeps.contains(&2),
            "exit 47 must never enter the 2s pkill retry branch: {sleeps:?}"
        );
        let events = h.events();
        assert!(
            events.contains("Dashboard port is already in use by another process"),
            "expected non-Freenet port conflict log event: {events}"
        );
        assert!(
            !events.contains("killing stale freenet process")
                && !events.contains("reaping orphaned freenet process"),
            "exit 47 must never reap freenet: {events}"
        );
        assert!(
            events.contains("Giving up after 50 consecutive failures"),
            "wrapper must log give-up event: {events}"
        );
    }

    /// Regression test for live self-updates: an already-running pre-PR launchd
    /// wrapper script keeps executing its old in-memory loop (without the
    /// `elif [ $EXIT_CODE -eq 47 ]` arm) until launchd restarts it. Its generic
    /// `else` arm greps stderr for `"already in use"` and runs `pkill -f`.
    /// Verify that a new child's exit-47 stderr (`PortInUseError`, which says
    /// `"occupied by another process"`) does NOT trigger `pkill` in an older
    /// wrapper loop.
    #[test]
    #[cfg(unix)]
    fn pre_pr_macos_wrapper_does_not_pkill_on_new_port_in_use_stderr() {
        let port_in_use = super::super::super::auto_update::EXIT_CODE_PORT_IN_USE;
        let already_up_to_date = crate::commands::update::EXIT_CODE_ALREADY_UP_TO_DATE;
        let post_var = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 echo 'Error: Port 7509 (127.0.0.1:7509) is occupied by another process (nginx, PID 42). Stop that process or start Freenet on a different port with --ws-api-port.' >&2\n\
                 exit {port_in_use}\n\
             elif [ \"$1\" = update ]; then\n\
                 echo \"update:${{{post_var}:-unset}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 if [ \"${{{post_var}:-}}\" = \"{port_in_use}\" ]; then\n\
                     exit {already_up_to_date}\n\
                 fi\n\
                 exit 0\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 1);
        // Strip the new `elif [ $EXIT_CODE -eq 47 ]` arm from the generated
        // wrapper script to simulate an older already-running launchd wrapper.
        let script = std::fs::read_to_string(&h.wrapper_path).unwrap();
        let start = script
            .find(&format!("    elif [ $EXIT_CODE -eq {port_in_use} ]; then"))
            .expect("generated wrapper must contain exit-47 arm");
        let end = script[start..]
            .find("    elif [ $EXIT_CODE -eq 0 ]; then")
            .map(|rel| start + rel)
            .expect("generated wrapper must contain exit-0 arm");
        let old_script = format!("{}{}", &script[..start], &script[end..]);
        std::fs::write(&h.wrapper_path, old_script).unwrap();

        let status = h.run();
        assert!(
            status.success(),
            "older wrapper gives up after max failures"
        );
        let events = h.events();
        assert!(
            !events.contains("killing stale freenet process")
                && !events.contains("reaping orphaned freenet process"),
            "older wrapper must NOT reap freenet on new PortInUseError stderr: {events}"
        );
        assert!(
            !events.contains("Post-crash update/rollback applied"),
            "older wrapper must NOT treat exit-47 post-stop update skip (EXIT_CODE_ALREADY_UP_TO_DATE) as an applied update: {events}"
        );
    }

    #[test]
    fn macos_wrapper_script_reaps_orphans_without_pkill_f_6097() {
        let script = super::generate_wrapper_script(std::path::Path::new(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
        ));
        assert!(
            !script.contains("pkill -f"),
            "wrapper must not use broad pkill -f (#6097): matches arbitrary processes and misses freenet-bin"
        );
        assert!(
            script.contains("freenet(-bin)? network"),
            "holder_pids must match both freenet and freenet-bin network (#6097)"
        );
        assert!(
            script.contains("is_freenet_comm()"),
            "wrapper must verify process comm basename is freenet or freenet-bin (#6097)"
        );
        assert!(
            script.contains("record_quic_stop_note()"),
            "wrapper must record QUIC breaker stop note before signaling orphans (#6097)"
        );
        assert!(
            script.contains("reap_orphan_nodes()"),
            "wrapper must define reap_orphan_nodes (#6097)"
        );
        assert!(
            script.contains("if reap_orphan_nodes; then"),
            "wrapper startup path must call reap_orphan_nodes (#6097)"
        );
        assert!(
            script.contains("reap_orphan_nodes || true"),
            "wrapper port-conflict path must call reap_orphan_nodes (#6097)"
        );
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_holder_pids_regex_matches_expected_commands_6097() {
        let script = super::generate_wrapper_script(std::path::Path::new(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
        ));
        // Extract the exact regex passed to `pgrep -f` in `holder_pids()`.
        let start = script
            .find("holder_pids() {")
            .expect("wrapper must define holder_pids");
        let end = script[start..]
            .find("\n}")
            .map(|rel| start + rel)
            .expect("holder_pids must close");
        let body = &script[start..end];
        let pattern_prefix = "pgrep -f -u \"$(id -u)\" '";
        let pat_start = body
            .find(pattern_prefix)
            .expect("holder_pids must invoke pgrep -f -u \"$(id -u)\" '...'")
            + pattern_prefix.len();
        let pat_end = body[pat_start..]
            .find('\'')
            .map(|rel| pat_start + rel)
            .expect("holder_pids regex must end with single quote");
        let regex = &body[pat_start..pat_end];

        let grep_matches = |line: &str| -> bool {
            let mut child = std::process::Command::new("grep")
                .args(["-qE", regex])
                .stdin(std::process::Stdio::piped())
                .spawn()
                .expect("spawn grep -qE");
            {
                use std::io::Write;
                let stdin = child.stdin.as_mut().unwrap();
                writeln!(stdin, "{line}").unwrap();
            }
            child.wait().unwrap().success()
        };

        for should_match in [
            "freenet network",
            "/usr/local/bin/freenet network",
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin network",
            "/Users/Jane Doe/Freenet.app/Contents/MacOS/freenet-bin network --foo bar",
        ] {
            assert!(
                grep_matches(should_match),
                "holder_pids regex `{regex}` must match `{should_match}`"
            );
        }
        for should_not_match in [
            "/usr/local/bin/freenet-helper network",
            "/usr/local/bin/freenet network-tools",
            "/usr/local/bin/freenet service run-wrapper",
            "/usr/local/bin/myfreenet network",
        ] {
            assert!(
                !grep_matches(should_not_match),
                "holder_pids regex `{regex}` must NOT match `{should_not_match}`"
            );
        }

        // Also validate the regex is accepted by the real `pgrep -f` binary on
        // this host (exit 0 = match, exit 1 = no match; exit 2 = syntax error).
        let pgrep_out = std::process::Command::new("pgrep")
            .args(["-f", regex])
            .output()
            .expect("run real pgrep -f");
        assert!(
            matches!(pgrep_out.status.code(), Some(0 | 1)),
            "real pgrep -f rejected regex `{regex}`: status={:?} stderr={}",
            pgrep_out.status,
            String::from_utf8_lossy(&pgrep_out.stderr)
        );
    }

    #[test]
    #[cfg(unix)]
    fn macos_wrapper_reap_orphan_nodes_behavior_6097() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let log_dir = home.join("Library/Logs/freenet");
        std::fs::create_dir_all(&log_dir).unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        // Pre-seed the QUIC breaker stop note WITHOUT a trailing newline,
        // matching Rust's `record_deliberate_stop` (`lines.join("\n")`).
        // Regression test: shell `cat "$note"` without an intervening newline
        // previously glued the last existing PID to the newly appended PID.
        let note_path = log_dir.join(freenet::QUIC_BREAKER_STOP_NOTE_FILE);
        std::fs::write(&note_path, "4001\n4002").unwrap();

        let write_exe = |path: &std::path::Path, body: &str| {
            std::fs::write(path, body).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        };

        let fake_bin = dir.path().join("freenet-bin");
        write_exe(&fake_bin, "#!/bin/sh\nexit 0\n");

        let script = super::generate_wrapper_script(&fake_bin);
        let start = script
            .find("holder_pids() {")
            .expect("wrapper must define holder_pids");
        let end = script
            .find("# Kill any stale freenet network processes before starting.")
            .expect("wrapper must contain startup reap header");
        let helpers = &script[start..end];

        let signals_log = dir.path().join("signals.log");
        let state_dir = dir.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();

        // Mock harness (executed under `sh` / dash on Linux CI, which is
        // stricter than macOS `#!/bin/bash`):
        // - PID 5001: PPID=1, comm=.../freenet-bin, dies on SIGTERM -> TERM only
        // - PID 5002: PPID=1, comm=.../freenet-bin, ignores SIGTERM -> TERM + KILL
        // - PID 5003: PPID=1, comm=freenet, PID reused by python3 after SIGTERM -> TERM only
        // - PID 5004: PPID=4242 (user shell), comm=freenet-bin -> SPARED
        // - PID 5005: PPID=1, comm=/bin/sh (shell mentioning freenet network) -> SPARED
        // - PID 5006: PPID=1, comm=freenet, args have --ws-api-port 7530 -> SPARED
        // - PID 5007: PPID=1, comm=.../freenet-bin, PID reused by a NEW freenet-bin
        //             with a different `lstart` after SIGTERM -> TERM only (no KILL!)
        // - PID 5008: PPID=1, comm=freenet, args have --data-dir=/tmp/hosted -> SPARED
        let harness = format!(
            r#"#!/bin/sh
HOME="{home}"
log_event() {{ :; }}
sleep() {{ :; }}
kill() {{
  sig=""
  case "$1" in -*) sig="$1"; shift;; esac
  pid="$1"
  case "$sig" in
    -0)
      [ -f "{state}/dead.$pid" ] && return 1
      return 0
      ;;
    -TERM|-15)
      echo "TERM $pid" >> "{signals}"
      if [ "$pid" = "5001" ]; then
        : > "{state}/dead.$pid"
      elif [ "$pid" = "5003" ] || [ "$pid" = "5007" ]; then
        : > "{state}/reused.$pid"
      fi
      return 0
      ;;
    -KILL|-9)
      echo "KILL $pid" >> "{signals}"
      : > "{state}/dead.$pid"
      return 0
      ;;
    *) return 0 ;;
  esac
}}
{helpers}
WRAPPER_CHILD_PID=999999
reap_orphan_nodes
echo "RC=$?"
"#,
            home = home.display(),
            state = state_dir.display(),
            signals = signals_log.display(),
        );
        let harness_path = dir.path().join("reap_harness.sh");
        write_exe(&harness_path, &harness);

        write_exe(&bin_dir.join("id"), "#!/bin/sh\necho 501\n");
        write_exe(
            &bin_dir.join("launchctl"),
            "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n5009\\t0\\tcom.user.custom-freenet\\n'\nexit 0\n",
        );
        write_exe(
            &bin_dir.join("pgrep"),
            "#!/bin/sh\nprintf '5001\\n5002\\n5003\\n5004\\n5005\\n5006\\n5007\\n5008\\n5009\\n'\n",
        );
        write_exe(
            &bin_dir.join("ps"),
            &format!(
                r#"#!/bin/sh
field=""
pid=""
prev=""
for a in "$@"; do
  if [ "$prev" = "-o" ]; then field="$a"; prev=""; continue; fi
  if [ "$prev" = "-p" ]; then pid="$a"; prev=""; continue; fi
  case "$a" in -o|-p) prev="$a" ;; esac
done
[ -f "{state}/dead.$pid" ] && exit 1
case "$field" in
  uid=) echo "501" ;;
  ppid=)
    case "$pid" in
      5004) echo "4242" ;;
      *) echo "1" ;;
    esac
    ;;
  stat=) echo "S" ;;
  lstart=)
    if [ "$pid" = "5007" ] && [ -f "{state}/reused.5007" ]; then
      echo "Mon Dec 21 12:05:00 2026"
    else
      echo "Mon Dec 21 12:00:00 2026"
    fi
    ;;
  comm=)
    if [ "$pid" = "5003" ] && [ -f "{state}/reused.5003" ]; then
      echo "/usr/bin/python3"
    else
      case "$pid" in
        5001|5002|5004|5007) echo "/Applications/Freenet.app/Contents/MacOS/freenet-bin" ;;
        5003|5006|5008|5009) echo "freenet" ;;
        5005) echo "/bin/sh" ;;
      esac
    fi
    ;;
  command=)
    case "$pid" in
      5001|5002|5004|5007) echo "/Applications/Freenet.app/Contents/MacOS/freenet-bin network" ;;
      5003|5009) echo "/usr/local/bin/freenet network" ;;
      5005) echo "/bin/sh -c 'echo freenet network'" ;;
      5006) echo "/usr/local/bin/freenet network --ws-api-port 7530" ;;
      5008) echo "/usr/local/bin/freenet network --data-dir=/tmp/hosted" ;;
    esac
    ;;
esac
"#,
                state = state_dir.display(),
            ),
        );

        let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
        let test_path = format!("{}:{sys_path}", bin_dir.display());
        let out = std::process::Command::new("sh")
            .arg(&harness_path)
            .env("PATH", test_path)
            .output()
            .expect("run reap harness");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        let signals = std::fs::read_to_string(&signals_log).unwrap_or_default();

        assert!(
            stdout.contains("RC=0"),
            "expected reap_orphan_nodes RC=0; stdout={stdout} stderr={stderr} signals={signals}"
        );
        let sig_lines: Vec<&str> = signals.lines().collect();
        assert!(sig_lines.contains(&"TERM 5001"), "5001 TERM: {sig_lines:?}");
        assert!(
            !sig_lines.contains(&"KILL 5001"),
            "5001 no KILL: {sig_lines:?}"
        );
        assert!(sig_lines.contains(&"TERM 5002"), "5002 TERM: {sig_lines:?}");
        assert!(sig_lines.contains(&"KILL 5002"), "5002 KILL: {sig_lines:?}");
        assert!(sig_lines.contains(&"TERM 5003"), "5003 TERM: {sig_lines:?}");
        assert!(
            !sig_lines.contains(&"KILL 5003"),
            "5003 reused no KILL: {sig_lines:?}"
        );
        assert!(sig_lines.contains(&"TERM 5007"), "5007 TERM: {sig_lines:?}");
        assert!(
            !sig_lines.contains(&"KILL 5007"),
            "5007 PID reused with new lstart must NOT get KILL: {sig_lines:?}"
        );
        assert!(
            !signals.contains("5004"),
            "user-supervised 5004 spared: {sig_lines:?}"
        );
        assert!(
            !signals.contains("5005"),
            "non-freenet comm 5005 spared: {sig_lines:?}"
        );
        assert!(
            !signals.contains("5006"),
            "custom --ws-api-port 5006 spared: {sig_lines:?}"
        );
        assert!(
            !signals.contains("5008"),
            "custom --data-dir= 5008 spared: {sig_lines:?}"
        );
        assert!(
            !signals.contains("5009"),
            "direct LaunchAgent 5009 listed in launchctl list spared (#5577): {sig_lines:?}"
        );

        let stop_note = std::fs::read_to_string(&note_path).unwrap_or_default();
        let noted: Vec<&str> = stop_note.lines().collect();
        assert_eq!(
            noted,
            vec!["4001", "4002", "5001", "5002", "5003", "5007"],
            "stop note must preserve prior Rust-written PIDs without concatenating onto the last line: {noted:?}"
        );
    }

    /// #6877: an "already in use" port-conflict loop (e.g. a regression or
    /// stale holder that survives the 3 reap retries) must check for a release
    /// update on the bounded 3, 6, 12, 24, 48 consecutive-failure schedule
    /// rather than wedging until give-up with zero update checks, and must pass
    /// FREENET_POST_STOP_EXIT_CODE="" (present in env for #6664 opt-out and
    /// #5799 byte budget, empty so #4073 probation/rollback never counts a
    /// crash).
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_port_conflict_loop_checks_update_on_bounded_schedule_with_empty_post_stop() {
        let already_up_to_date = crate::commands::update::EXIT_CODE_ALREADY_UP_TO_DATE;
        let post_var = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 echo 'Error: Address already in use (os error 48)' >&2\n\
                 exit 1\n\
             elif [ \"$1\" = update ]; then\n\
                 runs=$(wc -l < \"$TEST_RUNS_LOG\" | tr -d ' ')\n\
                 if [ \"${{{post_var}+present}}\" = present ]; then\n\
                     echo \"runs=$runs:present=1:val=${{{post_var}}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 else\n\
                     echo \"runs=$runs:present=0\" >> \"$TEST_UPDATES_LOG\"\n\
                 fi\n\
                 exit {already_up_to_date}\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 1);
        let status = h.run();
        assert!(
            status.success(),
            "wrapper must still give up cleanly at MAX_CONSECUTIVE_FAILURES (50)"
        );
        assert_eq!(
            h.run_lines().len(),
            200,
            "each consecutive failure in a persistent port-conflict loop takes 3 reap retries + 1 backoff exit (50 * 4 = 200 runs)"
        );
        assert_eq!(
            h.update_lines(),
            vec![
                "runs=12:present=1:val=",
                "runs=24:present=1:val=",
                "runs=48:present=1:val=",
                "runs=96:present=1:val=",
                "runs=192:present=1:val=",
            ],
            "port-conflict loop must check for updates at consecutive failures 3, 6, 12, 24, 48 with empty-string post-stop env"
        );
        let backoff_sleeps: Vec<u64> = h.sleeps().into_iter().filter(|&s| s >= 10).collect();
        assert_eq!(backoff_sleeps.len(), 49);
        assert_eq!(
            &backoff_sleeps[..6],
            &[10, 20, 40, 80, 160, 300],
            "persistent port-conflict cycles on macOS must double BACKOFF across 4-run cycles rather than resetting to 10s"
        );
        assert!(
            backoff_sleeps[6..].iter().all(|&s| s == 300),
            "later macOS port-conflict cycles must stay capped at MAX_BACKOFF=300"
        );
    }

    /// #6877: when a periodic update check during an "already in use" loop
    /// installs a release (exit 0), the macOS wrapper restarts immediately after
    /// 2s with reset failure/kill/backoff counters so the fixed binary comes up.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_port_conflict_update_success_restarts_and_recovers() {
        let post_var = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        // After the update installs at run 12, run 13 emits four fast port
        // conflicts (3 KillAndRetry sleeps of 2s + 1 backoff of 10s, proving
        // CONSECUTIVE_FAILURES, PORT_CONFLICT_KILLS, and BACKOFF all reset from
        // 3 / 0 / 40 back to 0 / 0 / 10) before run 17 exits 0 cleanly.
        let fake = format!(
            "#!/bin/sh\n\
             FIXED_FLAG=\"$(dirname \"$TEST_UPDATES_LOG\")/fixed\"\n\
             POST_FIX_LOG=\"$(dirname \"$TEST_UPDATES_LOG\")/post_fix_runs\"\n\
             if [ \"$1\" = network ]; then\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 if [ -f \"$FIXED_FLAG\" ]; then\n\
                     echo post >> \"$POST_FIX_LOG\"\n\
                     post_count=$(wc -l < \"$POST_FIX_LOG\" | tr -d ' ')\n\
                     if [ \"$post_count\" -le 4 ]; then\n\
                         echo 'Error: Address already in use (os error 48)' >&2\n\
                         exit 1\n\
                     fi\n\
                     kill -TERM $PPID; exit 0\n\
                 fi\n\
                 echo 'Error: Address already in use (os error 48)' >&2\n\
                 exit 1\n\
             elif [ \"$1\" = update ]; then\n\
                 echo \"present=${{{post_var}+1}}:val=${{{post_var}-unset}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 touch \"$FIXED_FLAG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n"
        );
        let h = WrapperHarness::new(&fake, 1);
        let status = h.run();
        assert!(status.success());
        assert_eq!(
            h.update_lines(),
            vec!["present=1:val="],
            "first due port-conflict update check (at consecutive_failures=3, run 12) installs fix with empty post-stop env, and post-update failure 1 does not trigger another check"
        );
        assert_eq!(
            h.run_lines().len(),
            17,
            "12 pre-update runs + 4 post-update port-conflict runs + 1 clean exit"
        );
        assert_eq!(
            h.sleeps(),
            vec![
                2, 2, 2, 10, // cycle 1 (failure 1, backoff 10 -> 20)
                2, 2, 2, 20, // cycle 2 (failure 2, backoff 20 -> 40)
                2, 2, 2,
                2, // cycle 3 (failure 3 -> update installed -> sleep 2 instead of backoff 40)
                2, 2, 2,
                10, // post-update cycle 1: proves BACKOFF reset to 10 (not 40/80) and PORT_CONFLICT_KILLS had all 3 retries
            ],
            "successful port-conflict update must sleep 2s (skipping 40s backoff) and reset BACKOFF/PORT_CONFLICT_KILLS/CONSECUTIVE_FAILURES"
        );
        let events = h.events();
        assert!(
            events.contains(
                "3 consecutive port-conflict failures; checking for an update before backing off..."
            ),
            "missing pre-update port-conflict check event in:\n{events}"
        );
        assert!(
            events.contains("Update installed during port-conflict loop; restarting..."),
            "missing post-update restart event in:\n{events}"
        );
    }

    /// #6877: verifies two state transitions on macOS launchd:
    /// 1. Two port-conflict kills followed by a healthy runtime (>= 300s) reset
    ///    `PORT_CONFLICT_KILLS=0`, so a later port-conflict episode gets a full
    ///    3 `KillAndRetry` attempts before falling through.
    /// 2. Two port-conflict kills followed immediately by a genuine non-port-conflict
    ///    crash (`exit 7`) reset `IS_PORT_CONFLICT=0` and forward `7` (not `""`)
    ///    in `FREENET_POST_STOP_EXIT_CODE` to `run_update`.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_healthy_runtime_resets_port_kills_and_mixed_crash_forwards_exit_code() {
        let already_up_to_date = crate::commands::update::EXIT_CODE_ALREADY_UP_TO_DATE;
        let post_var = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        // Run sequence:
        // Runs 1..=2: fast port conflict (1s) -> 2 KillAndRetry (PORT_CONFLICT_KILLS=2)
        // Run 3: healthy run (305s >= MIN_HEALTHY_RUNTIME) ending in port conflict ->
        //        healthy runtime resets PORT_CONFLICT_KILLS=0 first, so run 3 is attempt 1/3!
        // Runs 4..=5: fast port conflict (1s) -> attempts 2/3 and 3/3 (not fallthrough!)
        // Run 6: fast genuine crash (`exit 7` without "already in use") ->
        //        IS_PORT_CONFLICT=0, runs `run_update` with FREENET_POST_STOP_EXIT_CODE=7!
        // Run 7: clean exit 0.
        let fake = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 n=$(wc -l < \"$TEST_RUNS_LOG\" | tr -d ' ')\n\
                 now=$(cat \"$TEST_CLOCK_FILE\")\n\
                 if [ \"$n\" -eq 3 ]; then\n\
                     echo $((now + 305)) > \"$TEST_CLOCK_FILE\"\n\
                 else\n\
                     echo $((now + 1)) > \"$TEST_CLOCK_FILE\"\n\
                 fi\n\
                 if [ \"$n\" -le 5 ]; then\n\
                     echo 'Error: Address already in use (os error 48)' >&2\n\
                     exit 1\n\
                 elif [ \"$n\" -eq 6 ]; then\n\
                     echo 'thread main panicked at boom' >&2\n\
                     exit 7\n\
                 fi\n\
                 kill -TERM $PPID; exit 0\n\
             elif [ \"$1\" = update ]; then\n\
                 echo \"present=${{{post_var}+1}}:val=${{{post_var}-unset}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 exit {already_up_to_date}\n\
             fi\n\
             exit 0\n"
        );
        // Pass step=0 so the script itself controls clock advancement per run.
        let h = WrapperHarness::new(&fake, 0);
        let status = h.run();
        assert!(status.success());
        assert_eq!(h.run_lines().len(), 7);
        assert_eq!(
            h.update_lines(),
            vec!["present=1:val=7"],
            "genuine crash immediately after port-conflict retries must forward exit code 7 (not empty string)"
        );
        assert_eq!(
            h.sleeps(),
            vec![
                2, 2, // runs 1..=2: attempts 1/3, 2/3
                2, 2,
                2, // runs 3..=5: healthy runtime on run 3 reset PORT_CONFLICT_KILLS=0, granting all 3 retries (1/3, 2/3, 3/3) with zero backoff fallthrough!
                10, // run 6: genuine crash falls through to 10s backoff
            ]
        );
    }

    /// #6877 three-generation transition on macOS launchd (`v0.2.178` ->
    /// `v0.2.179` with active probation `crash_count == 2` hitting an
    /// "already in use" loop -> `v0.2.180` replacing the binary on disk at the
    /// first periodic check):
    /// - `v0.2.179` is never rolled back during the port-conflict loop because
    ///   the wrapper passes `FREENET_POST_STOP_EXIT_CODE=""` (`post_stop_status_from`
    ///   is `None`).
    /// - The on-disk binary is atomically replaced with `v0.2.180` during run
    ///   12's update check, and run 13 executes `v0.2.180` cleanly.
    /// - Chained in-probation install (`prepare_known_good_for_install_at` +
    ///   `begin_probation_at`) preserves `v0.2.178` as the committed known-good
    ///   rollback target rather than snapshotting the unproven `v0.2.179`.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_three_generation_transition_preserves_committed_known_good() {
        use super::super::super::rollback;

        let post_var = rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        // v0.2.179 hits "Address already in use" on `network`. On `update`, it
        // records the exact FREENET_POST_STOP_EXIT_CODE passed by the wrapper,
        // then atomically replaces itself on disk with v0.2.180.
        let v179_script = format!(
            "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo v0.2.179 >> \"$TEST_RUNS_LOG\"\n\
                 echo 'Error: Address already in use (os error 48)' >&2\n\
                 exit 1\n\
             elif [ \"$1\" = update ]; then\n\
                 if [ \"${{{post_var}+present}}\" = present ]; then\n\
                     echo \"present=1:val=${{{post_var}}}\" >> \"$TEST_UPDATES_LOG\"\n\
                 else\n\
                     echo \"present=0\" >> \"$TEST_UPDATES_LOG\"\n\
                 fi\n\
                 cat > \"$0.new\" <<'EOF'\n\
#!/bin/sh\n\
if [ \"$1\" = network ]; then\n\
    echo v0.2.180 >> \"$TEST_RUNS_LOG\"\n\
    kill -TERM $PPID\n\
    exit 0\n\
fi\n\
exit 0\n\
EOF\n\
                 chmod +x \"$0.new\"\n\
                 mv \"$0.new\" \"$0\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n"
        );

        let h = WrapperHarness::new(&v179_script, 1);
        let state_dir = h.home.join(".local/state/freenet");
        let binary_path = h._tmp.path().join("freenet");

        // Generation 1 (v0.2.178): committed known-good binary captured before
        // installing v0.2.179.
        let v178_src = h._tmp.path().join("freenet-v0.2.178");
        let v178_bytes = b"#!/bin/sh\necho v0.2.178\n";
        std::fs::write(&v178_src, v178_bytes).unwrap();
        let (meta_178, prev_178) =
            rollback::prepare_known_good_for_install_at(&state_dir, "0.2.178", &v178_src).unwrap();
        assert_eq!(prev_178, "0.2.178");

        // Generation 2 (v0.2.179): under active probation with 2 prior crashes
        // (one crash below the 3-crash rollback threshold).
        rollback::begin_probation_at(&state_dir, "0.2.179", &prev_178, &binary_path, &meta_178)
            .unwrap();
        assert!(matches!(
            rollback::handle_post_stop_at(&state_dir, "1", "0.2.179", None),
            rollback::PostStopOutcome::CrashRecorded { crash_count: 1 }
        ));
        assert!(matches!(
            rollback::handle_post_stop_at(&state_dir, "1", "0.2.179", None),
            rollback::PostStopOutcome::CrashRecorded { crash_count: 2 }
        ));

        // Run the macOS launchd wrapper through the v0.2.179 port-conflict loop
        // into the v0.2.180 forward update.
        let status = h.run();
        assert!(status.success());
        let updates = h.update_lines();
        assert_eq!(updates, vec!["present=1:val="]);
        let runs = h.run_lines();
        assert_eq!(runs.len(), 13);
        assert!(runs[..12].iter().all(|r| r == "v0.2.179"));
        assert_eq!(runs[12], "v0.2.180");

        // Causally feed the exact FREENET_POST_STOP_EXIT_CODE value captured
        // from the wrapper subprocess into rollback::post_stop_status_from +
        // handle_post_stop_at: if the wrapper had exported "1" instead of "",
        // this call would trip 3/3 rollback and clear probation here.
        let captured_raw = updates[0]
            .strip_prefix("present=1:val=")
            .expect("FREENET_POST_STOP_EXIT_CODE must be present in updater env");
        if let Some(exit_status) = rollback::post_stop_status_from(Some(captured_raw)) {
            let _ = rollback::handle_post_stop_at(&state_dir, &exit_status, "0.2.179", None);
        }
        let active = rollback::read_unexpired_probation_at(&state_dir).expect("probation intact");
        assert_eq!(active.new_version, "0.2.179");
        assert_eq!(active.crash_count, 2);
        assert_eq!(rollback::read_known_bad_at(&state_dir), None);

        // Generation 3 (v0.2.180) chained install preserves v0.2.178.
        let (meta_for_180, prev_for_180) =
            rollback::prepare_known_good_for_install_at(&state_dir, "0.2.179", &binary_path)
                .unwrap();
        assert_eq!(
            prev_for_180, "0.2.178",
            "chained install during v0.2.179 probation must keep committed v0.2.178 as rollback target"
        );
        rollback::begin_probation_at(
            &state_dir,
            "0.2.180",
            &prev_for_180,
            &binary_path,
            &meta_for_180,
        )
        .unwrap();

        // If v0.2.180 later crashes 3 times, rollback restores v0.2.178 directly.
        let _ = rollback::handle_post_stop_at(&state_dir, "1", "0.2.180", None);
        let _ = rollback::handle_post_stop_at(&state_dir, "1", "0.2.180", None);
        let third = rollback::handle_post_stop_at(&state_dir, "1", "0.2.180", None);
        assert!(
            matches!(
                third,
                rollback::PostStopOutcome::RolledBack {
                    ref restored_version,
                    ref bad_version,
                } if restored_version == "0.2.178" && bad_version == "0.2.180"
            ),
            "expected rollback from v0.2.180 to committed v0.2.178, got {third:?}"
        );
        assert_eq!(std::fs::read(&binary_path).unwrap(), v178_bytes);
    }
    #[cfg(unix)]
    fn wait_for_pid_lines(path: &std::path::Path, expected_len: usize) -> Vec<u32> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let pids: Vec<u32> = std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .filter_map(|l| l.trim().parse::<u32>().ok())
                .collect();
            if pids.len() >= expected_len {
                return pids;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {expected_len} pid(s) in {}: saw {pids:?}",
                path.display()
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }

    #[cfg(unix)]
    fn wait_for_child_exit_timeout(
        child: &mut std::process::Child,
        timeout: std::time::Duration,
    ) -> std::process::ExitStatus {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return status;
            }
            if std::time::Instant::now() >= deadline {
                child.kill().ok();
                child.wait().ok();
                panic!("wrapper process did not exit within {timeout:?}");
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }

    #[cfg(unix)]
    fn pid_is_alive(pid: u32) -> bool {
        let Ok(raw) = libc::pid_t::try_from(pid) else {
            return false;
        };
        if raw <= 1 {
            return false;
        }
        // SAFETY: signal 0 checks whether `raw` exists and is signalable without delivering a signal.
        unsafe { libc::kill(raw, 0) == 0 }
    }

    /// Regression for #5228: when the child exits 0 without the wrapper itself
    /// receiving SIGTERM/SIGINT (e.g. an external `pkill -f "freenet network"`),
    /// the macOS launchd wrapper must NOT exit 0 on the first cycle; it must
    /// relaunch with exponential backoff, never run `freenet update`, and give
    /// up cleanly at MAX_CONSECUTIVE_FAILURES=50.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_relaunches_on_unexpected_child_exit_0_with_backoff_and_cap_5228() {
        let fake = "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo run >> \"$TEST_RUNS_LOG\"\n\
                 exit 0\n\
             elif [ \"$1\" = update ]; then\n\
                 echo update >> \"$TEST_UPDATES_LOG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n";
        let h = WrapperHarness::new(fake, 5);
        let status = h.run();
        assert!(
            status.success(),
            "wrapper must exit 0 on give-up so launchd does not respawn"
        );
        assert_eq!(
            h.run_lines().len(),
            50,
            "unexpected child exit 0 must relaunch up to MAX_CONSECUTIVE_FAILURES=50"
        );
        assert!(
            h.update_lines().is_empty(),
            "unexpected child exit 0 must never invoke freenet update"
        );
        let sleeps = h.sleeps();
        assert_eq!(
            sleeps.len(),
            49,
            "50th unexpected exit 0 gives up before sleeping, yielding 49 backoff sleeps: {sleeps:?}"
        );
        assert_eq!(
            &sleeps[..6],
            &[10, 20, 40, 80, 160, 300],
            "unexpected child exit 0 must back off exponentially up to 300s: {sleeps:?}"
        );
        assert!(
            !sleeps.contains(&2),
            "unexpected child exit 0 must not enter the 2s orphan-reap retry branch: {sleeps:?}"
        );
        let events = h.events();
        assert!(
            events.contains("Giving up after 50 consecutive failures"),
            "wrapper must log give-up event: {events}"
        );
    }

    /// Regression for #5228: sending SIGTERM only to the node child causes it to
    /// exit 0, and the wrapper MUST relaunch a second child (no update); sending
    /// SIGTERM to the wrapper itself MUST forward SIGTERM to child #2, wait for
    /// it to exit, leave no orphan, and exit 0 cleanly.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_child_only_sigterm_relaunches_while_wrapper_sigterm_exits_cleanly_5228() {
        let fake = "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 SLEEP_PID=\"\"\n\
                 on_term() {\n\
                     echo \"term:$$\" >> \"$TEST_RUNS_LOG\"\n\
                     [ -n \"$SLEEP_PID\" ] && kill \"$SLEEP_PID\" 2>/dev/null || true\n\
                     exit 0\n\
                 }\n\
                 trap on_term TERM\n\
                 echo \"$$\" >> \"$TEST_PIDS_LOG\"\n\
                 /bin/sleep 30 &\n\
                 SLEEP_PID=$!\n\
                 wait \"$SLEEP_PID\"\n\
                 exit 0\n\
             elif [ \"$1\" = update ]; then\n\
                 echo update >> \"$TEST_UPDATES_LOG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n";
        let h = WrapperHarness::new(fake, 5);
        let pids_log = h._tmp.path().join("pids.log");
        let mut wrapper = h.spawn_with_options(false, &[("TEST_PIDS_LOG", &pids_log)]);

        // Step 1: SIGTERM child #1 only -> wrapper must relaunch child #2.
        let pids1 = wait_for_pid_lines(&pids_log, 1);
        let child1_pid = pids1[0];
        assert!(
            super::super::purge::send_unix_signal(child1_pid, libc::SIGTERM),
            "must signal child #1"
        );

        let pids2 = wait_for_pid_lines(&pids_log, 2);
        let child2_pid = pids2[1];
        assert_ne!(
            child1_pid, child2_pid,
            "wrapper must spawn a fresh child #2"
        );
        assert!(
            h.update_lines().is_empty(),
            "child-only SIGTERM must not invoke freenet update"
        );

        // Step 2: SIGTERM the wrapper itself -> forwards SIGTERM to child #2 and exits 0 cleanly.
        assert!(
            super::super::purge::send_unix_signal(wrapper.id(), libc::SIGTERM),
            "must signal wrapper"
        );
        let status = wait_for_child_exit_timeout(&mut wrapper, std::time::Duration::from_secs(10));
        assert!(
            status.success(),
            "wrapper must exit 0 on SIGTERM: {status:?}"
        );
        assert!(
            !pid_is_alive(child2_pid),
            "child #2 (pid {child2_pid}) must be stopped, not orphaned"
        );
        assert_eq!(
            wait_for_pid_lines(&pids_log, 2).len(),
            2,
            "wrapper must not spawn a 3rd child after receiving SIGTERM"
        );
        assert!(
            h.events().contains("Normal shutdown"),
            "wrapper must log Normal shutdown: {}",
            h.events()
        );
    }

    /// Regression for #5228: if SIGTERM arrives at the wrapper while the child
    /// exits 42 (update needed), the wrapper must NOT run `freenet update` or
    /// relaunch; it must exit 0 cleanly.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_sigterm_during_exit_42_does_not_update_or_relaunch_5228() {
        let fake = "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 SLEEP_PID=\"\"\n\
                 on_term() {\n\
                     [ -n \"$SLEEP_PID\" ] && kill \"$SLEEP_PID\" 2>/dev/null || true\n\
                     exit 42\n\
                 }\n\
                 trap on_term TERM\n\
                 echo \"$$\" >> \"$TEST_PIDS_LOG\"\n\
                 /bin/sleep 30 &\n\
                 SLEEP_PID=$!\n\
                 wait \"$SLEEP_PID\"\n\
                 exit 42\n\
             elif [ \"$1\" = update ]; then\n\
                 echo update >> \"$TEST_UPDATES_LOG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n";
        let h = WrapperHarness::new(fake, 5);
        let pids_log = h._tmp.path().join("pids.log");
        let mut wrapper = h.spawn_with_options(false, &[("TEST_PIDS_LOG", &pids_log)]);

        let _ = wait_for_pid_lines(&pids_log, 1);
        assert!(super::super::purge::send_unix_signal(
            wrapper.id(),
            libc::SIGTERM
        ));
        let status = wait_for_child_exit_timeout(&mut wrapper, std::time::Duration::from_secs(10));
        assert!(
            status.success(),
            "wrapper must exit 0 on SIGTERM: {status:?}"
        );
        assert!(
            h.update_lines().is_empty(),
            "wrapper must NOT run freenet update when stopping on SIGTERM"
        );
        assert_eq!(
            wait_for_pid_lines(&pids_log, 1).len(),
            1,
            "wrapper must NOT relaunch after SIGTERM"
        );
        assert!(
            h.events().contains("Normal shutdown"),
            "wrapper must log Normal shutdown: {}",
            h.events()
        );
    }

    /// Regression for #5228: SIGTERM arriving while the wrapper is in backoff
    /// sleep must wake promptly and exit 0 without waiting for the full sleep or
    /// spawning another child.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_sigterm_during_backoff_sleep_exits_promptly_5228() {
        let fake = "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 echo \"$$\" >> \"$TEST_PIDS_LOG\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n";
        let h = WrapperHarness::new(fake, 5);
        let pids_log = h._tmp.path().join("pids.log");
        let mut wrapper = h.spawn_with_options(true, &[("TEST_PIDS_LOG", &pids_log)]);

        let _ = wait_for_pid_lines(&pids_log, 1);
        // Wait briefly so the wrapper enters its 10s backoff sleep.
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(
            wrapper.try_wait().expect("try_wait").is_none(),
            "wrapper must still be alive in backoff sleep after unexpected child exit 0"
        );

        let started = std::time::Instant::now();
        assert!(super::super::purge::send_unix_signal(
            wrapper.id(),
            libc::SIGTERM
        ));
        let status = wait_for_child_exit_timeout(&mut wrapper, std::time::Duration::from_secs(4));
        assert!(
            status.success(),
            "wrapper must exit 0 on SIGTERM: {status:?}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(4),
            "SIGTERM during 10s backoff sleep must exit promptly, took {:?}",
            started.elapsed()
        );
        assert_eq!(
            wait_for_pid_lines(&pids_log, 1).len(),
            1,
            "wrapper must not spawn child #2 after SIGTERM during backoff"
        );
        assert!(
            h.events().contains("Normal shutdown"),
            "wrapper must log Normal shutdown: {}",
            h.events()
        );
    }

    /// Regression for #5228: SIGINT sent to the wrapper must also trigger a
    /// clean shutdown (forwarding SIGTERM to the child, waiting for it, leaving
    /// no orphan, and exiting 0).
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_sigint_stops_cleanly_without_orphan_5228() {
        let fake = "#!/bin/sh\n\
             if [ \"$1\" = network ]; then\n\
                 SLEEP_PID=\"\"\n\
                 on_term() {\n\
                     echo \"term:$$\" >> \"$TEST_RUNS_LOG\"\n\
                     [ -n \"$SLEEP_PID\" ] && kill \"$SLEEP_PID\" 2>/dev/null || true\n\
                     exit 0\n\
                 }\n\
                 trap on_term TERM\n\
                 trap '' INT\n\
                 echo \"$$\" >> \"$TEST_PIDS_LOG\"\n\
                 /bin/sleep 30 &\n\
                 SLEEP_PID=$!\n\
                 wait \"$SLEEP_PID\"\n\
                 exit 0\n\
             fi\n\
             exit 0\n";
        let h = WrapperHarness::new(fake, 5);
        let pids_log = h._tmp.path().join("pids.log");
        let mut wrapper = h.spawn_with_options(false, &[("TEST_PIDS_LOG", &pids_log)]);

        let pids = wait_for_pid_lines(&pids_log, 1);
        let child_pid = pids[0];
        assert!(super::super::purge::send_unix_signal(
            wrapper.id(),
            libc::SIGINT
        ));
        let status = wait_for_child_exit_timeout(&mut wrapper, std::time::Duration::from_secs(10));
        assert!(
            status.success(),
            "wrapper must exit 0 on SIGINT: {status:?}"
        );
        assert!(
            !pid_is_alive(child_pid),
            "child (pid {child_pid}) must be stopped, not orphaned"
        );
        assert_eq!(
            h.run_lines(),
            vec![format!("term:{child_pid}")],
            "wrapper SIGINT handler must forward SIGTERM to the child"
        );
        assert!(
            h.events().contains("Normal shutdown"),
            "wrapper must log Normal shutdown: {}",
            h.events()
        );
    }

    /// #5577 / #3967: macOS wrapper exit-43 must unify onto version-blind
    /// `reap_orphan_nodes` with a `launchctl list` direct-LaunchAgent guard,
    /// a 45s SIGTERM drain grace, and `MAX_PORT_CONFLICT_KILLS` bounded
    /// retries + exponential backoff + give-up.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_exit43_reaps_same_version_orphan_spares_launchd_and_bounds_retries_5577() {
        use std::os::unix::fs::PermissionsExt;

        let write_exe = |path: &std::path::Path, body: &str| {
            std::fs::write(path, body).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        };

        // Helper that runs the EXACT generated wrapper script end-to-end with
        // stubbed `pgrep`/`ps`/`id`/`launchctl`/`sleep`/`logger`/`date` and a
        // bash `kill()` function override that records signals on fake PIDs
        // without touching any real host process.
        struct Exit43Scenario<'a> {
            launchctl_body: &'a str,
            ignore_term: bool,
            perpetual_orphan: bool,
            // This many "already in use" crashes happen before the orphan
            // appears and the node starts exiting 43.
            port_conflicts_first: usize,
            // Send the wrapper a real SIGTERM partway through the drain grace.
            stop_during_wait: bool,
            // Send SIGTERM just before the node launches, before its PID is known.
            stop_at_launch: bool,
            // Send SIGTERM while the wrapper is in an exit-43 backoff.
            stop_in_backoff: bool,
        }

        let run_scenario = |sc: Exit43Scenario<'_>| {
            let tmp = tempfile::tempdir().unwrap();
            let home = tmp.path().join("home");
            let bin_dir = tmp.path().join("stub-bin");
            let state_dir = tmp.path().join("state");
            std::fs::create_dir_all(home.join("Library/Logs/freenet")).unwrap();
            std::fs::create_dir_all(&bin_dir).unwrap();
            std::fs::create_dir_all(&state_dir).unwrap();

            let clock_file = tmp.path().join("fake-clock");
            let sleeps_log = tmp.path().join("sleeps.log");
            let events_log = tmp.path().join("events.log");
            let runs_log = tmp.path().join("runs.log");
            let updates_log = tmp.path().join("updates.log");
            let signals_log = tmp.path().join("signals.log");

            let fake_freenet = tmp.path().join("freenet");
            // Same-version binary! `--version` prints the exact same version
            // for both the on-disk binary and the orphan holder.
            let fake_body = format!(
                r#"#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "Freenet version: 0.2.179 (same)"
    exit 0
elif [ "$1" = "network" ]; then
    echo run >> "$TEST_RUNS_LOG"
    if [ "{stop_at_launch}" = "1" ]; then
        i=0
        while [ $i -lt 100 ]; do /bin/sleep 0.1; i=$((i + 1)); done
        echo ran-out >> "$TEST_RUNS_LOG"
        exit 0
    fi
    if [ "$(wc -l < "$TEST_RUNS_LOG")" -le {conflicts} ]; then
        echo "Address already in use" >&2
        exit 1
    fi
    if [ "{perpetual}" = "1" ]; then
        rm -f "{state}/dead.5001"
        exit 43
    fi
    if [ ! -f "{state}/dead.5001" ]; then
        exit 43
    fi
    # The relaunched node came up: stop the wrapper to end the scenario.
    kill -TERM "$PPID"
    exit 0
elif [ "$1" = "update" ]; then
    echo update >> "$TEST_UPDATES_LOG"
    exit 0
fi
exit 0
"#,
                perpetual = if sc.perpetual_orphan { "1" } else { "0" },
                state = state_dir.display(),
                conflicts = sc.port_conflicts_first,
                stop_at_launch = u8::from(sc.stop_at_launch),
            );
            write_exe(&fake_freenet, &fake_body);

            // Delay orphan appearance until after startup reap so we
            // specifically exercise the exit-43 path inside the main loop!
            // Startup reap sees no pgrep match (runs_log does not exist yet);
            // once the first `freenet network` runs (creating runs_log), PID
            // 5001 appears as a same-version PPID==1 orphan.
            write_exe(&bin_dir.join("id"), "#!/bin/sh\necho 501\n");
            write_exe(&bin_dir.join("pkill"), "#!/bin/sh\nexit 1\n");
            write_exe(
                &bin_dir.join("pgrep"),
                &format!(
                    "#!/bin/sh\n\
                     if [ -f \"$TEST_RUNS_LOG\" ] && [ \"$(wc -l < \"$TEST_RUNS_LOG\")\" -gt {conflicts} ] && [ ! -f \"{state}/dead.5001\" ]; then\n\
                         echo 5001\n\
                         exit 0\n\
                     fi\n\
                     exit 1\n",
                    state = state_dir.display(),
                    conflicts = sc.port_conflicts_first,
                ),
            );
            write_exe(
                &bin_dir.join("ps"),
                &format!(
                    r#"#!/bin/sh
field=""
pid=""
prev=""
for a in "$@"; do
  if [ "$prev" = "-o" ]; then field="$a"; prev=""; continue; fi
  if [ "$prev" = "-p" ]; then pid="$a"; prev=""; continue; fi
  case "$a" in -o|-p) prev="$a" ;; esac
done
if [ "$pid" != "5001" ]; then exit 1; fi
if [ -f "{state}/dead.5001" ]; then exit 1; fi
case "$field" in
  uid=) echo 501 ;;
  ppid=) echo 1 ;;
  stat=) echo S ;;
  lstart=) echo "Mon Dec 21 12:00:00 2026" ;;
  comm=) echo "{freenet}" ;;
  command=) echo "{freenet} network" ;;
  *) exit 1 ;;
esac
"#,
                    state = state_dir.display(),
                    freenet = fake_freenet.display(),
                ),
            );
            write_exe(&bin_dir.join("launchctl"), sc.launchctl_body);
            write_exe(
                &bin_dir.join("sleep"),
                &format!(
                    "#!/bin/sh\necho \"$1\" >> \"$TEST_SLEEPS_LOG\"\n\
                     if [ {stop} = 1 ] && [ \"$(grep -cx 1 \"$TEST_SLEEPS_LOG\")\" = 5 ]; then kill -TERM \"$PPID\"; fi\n\
                     if [ {backoff} = 1 ] && [ \"$1\" -ge 8 ]; then /bin/sleep 1; kill -TERM \"$PPID\"; /bin/sleep 5; : > \"$TEST_SLEEPS_LOG.done\"; fi\n",
                    stop = u8::from(sc.stop_during_wait),
                    backoff = u8::from(sc.stop_in_backoff),
                ),
            );
            write_exe(
                &bin_dir.join("logger"),
                "#!/bin/sh\nshift 2\nif [ \"$1\" = -f ]; then cat \"$2\" >> \"$TEST_EVENTS_LOG\"; else echo \"$*\" >> \"$TEST_EVENTS_LOG\"; fi\n",
            );
            write_exe(
                &bin_dir.join("date"),
                "#!/bin/sh\n\
                 if [ \"$1\" != \"+%s\" ]; then echo 1000; exit 0; fi\n\
                 if [ -n \"${TEST_STOP_AT_LAUNCH:-}\" ]; then kill -TERM \"$TEST_WRAPPER_PID\"; fi\n\
                 now=$(cat \"$TEST_CLOCK_FILE\" 2>/dev/null || echo 1000)\n\
                 echo \"$now\"\n\
                 echo $((now + 1)) > \"$TEST_CLOCK_FILE\"\n",
            );

            let script = super::generate_wrapper_script(&fake_freenet);
            let wrapper_path = tmp.path().join("freenet-service-wrapper.sh");
            write_exe(&wrapper_path, &script);

            let runner = format!(
                r#"#!/bin/bash
kill() {{
  local sig="" pid=""
  case "$1" in -*) sig="$1"; shift ;; esac
  pid="$1"
  if [ "$pid" != "5001" ]; then
    builtin kill ${{sig:+"$sig"}} "$pid"
    return $?
  fi
  case "$sig" in
    -0)
      if [ -f "{state}/dead.5001" ]; then return 1; fi
      return 0
      ;;
    -TERM|-15)
      echo "TERM $pid" >> "{signals}"
      if [ "{ignore_term}" != "1" ]; then
        : > "{state}/dead.5001"
      fi
      return 0
      ;;
    -KILL|-9)
      echo "KILL $pid" >> "{signals}"
      : > "{state}/dead.5001"
      return 0
      ;;
    *) return 0 ;;
  esac
}}
export TEST_WRAPPER_PID=$$
source "{wrapper}"
"#,
                ignore_term = if sc.ignore_term { "1" } else { "0" },
                state = state_dir.display(),
                signals = signals_log.display(),
                wrapper = wrapper_path.display(),
            );
            let runner_path = tmp.path().join("runner.sh");
            write_exe(&runner_path, &runner);

            let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
            let test_path = format!("{}:{sys_path}", bin_dir.display());

            let status = std::process::Command::new("bash")
                .arg(&runner_path)
                .env("HOME", &home)
                .env("PATH", &test_path)
                .env("TMPDIR", tmp.path())
                .env("TEST_CLOCK_FILE", &clock_file)
                .env("TEST_SLEEPS_LOG", &sleeps_log)
                .env("TEST_EVENTS_LOG", &events_log)
                .env("TEST_RUNS_LOG", &runs_log)
                .env("TEST_UPDATES_LOG", &updates_log)
                .env_remove("BASH_ENV")
                .env(
                    "TEST_STOP_AT_LAUNCH",
                    if sc.stop_at_launch { "1" } else { "" },
                )
                .env_remove(super::super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR)
                .status()
                .expect("run exit-43 scenario");

            let read_lines = |p: &std::path::Path| -> Vec<String> {
                std::fs::read_to_string(p)
                    .unwrap_or_default()
                    .lines()
                    .map(str::to_string)
                    .collect()
            };
            let sleeps: Vec<u64> = read_lines(&sleeps_log)
                .into_iter()
                .filter_map(|l| l.trim().parse::<u64>().ok())
                .collect();

            assert!(
                !tmp.path().join("sleeps.log.done").exists(),
                "a stop must interrupt the backoff instead of waiting it out"
            );

            (
                status,
                read_lines(&runs_log),
                read_lines(&signals_log),
                read_lines(&updates_log),
                sleeps,
                read_lines(&events_log),
            )
        };

        // Backoffs double from 10s to the 300s cap, each with +/-20% jitter.
        let assert_jittered = |got: &[u64]| {
            for (&s, base) in got.iter().zip([10u64, 20, 40, 80, 160, 300]) {
                assert!(
                    (base * 8 / 10..=base * 12 / 10).contains(&s),
                    "backoff {s}s outside {base}s +/-20%: {got:?}"
                );
            }
        };

        // (1) Same-version PPID==1 orphan (not listed in `launchctl list`)
        // ignoring SIGTERM: wrapper must reap it (TERM -> 45s drain grace ->
        // KILL) and relaunch cleanly instead of deferring with exit 0.
        let (st1, runs1, sigs1, upd1, sleeps1, events1) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n9999\\t0\\torg.freenet.node\\n'\nexit 0\n",
            ignore_term: true,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(st1.success(), "scenario 1 must exit cleanly after recovery");
        assert_eq!(
            runs1.len(),
            2,
            "same-version PPID==1 orphan must be reaped and node relaunched: events={events1:?}"
        );
        assert_eq!(
            sigs1,
            vec!["TERM 5001", "KILL 5001"],
            "same-version orphan ignoring SIGTERM must escalate TERM -> KILL"
        );
        let one_sec_sleeps = sleeps1.iter().filter(|&&s| s == 1).count();
        assert_eq!(
            one_sec_sleeps, 45,
            "reap_orphan_nodes must wait 45s (matching 30s drain + margin) before SIGKILL, got {one_sec_sleeps}s: {sleeps1:?}"
        );
        assert!(upd1.is_empty(), "exit 43 must never run crash-loop update");

        // (2) Direct LaunchAgent (PPID==1 AND listed in column 1 of
        // `launchctl list`): must be spared and wrapper must exit 0 cleanly.
        let (st2, runs2, sigs2, upd2, _sleeps2, events2) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n5001\\t0\\tcom.user.custom-freenet\\n'\nexit 0\n",
            ignore_term: false,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(st2.success(), "scenario 2 must exit 0 cleanly");
        assert_eq!(
            runs2.len(),
            1,
            "direct LaunchAgent must be deferred to without relaunch: events={events2:?}"
        );
        assert!(
            sigs2.is_empty(),
            "direct LaunchAgent listed in launchctl list must receive zero signals: {sigs2:?}"
        );
        assert!(upd2.is_empty());

        // (3) `launchctl list` fails (non-zero exit): fail-safe spares the
        // candidate (zero signals) AND takes bounded exponential backoff
        // instead of permanently exiting 0 on a single transient failure (#5577).
        let (st3, runs3, sigs3, upd3, sleeps3, events3) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nexit 1\n",
            ignore_term: false,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(
            st3.success(),
            "persistent launchctl list failure must eventually give up cleanly (exit 0): events={events3:?}"
        );
        assert_eq!(
            runs3.len(),
            50,
            "failed launchctl list must retry with backoff up to MAX_CONSECUTIVE_FAILURES (50), not exit 0 on the first failure: events={events3:?}"
        );
        assert!(
            sigs3.is_empty(),
            "failed launchctl list must send zero signals (fail-safe): {sigs3:?}"
        );
        assert!(upd3.is_empty(), "exit 43 must never run crash-loop update");
        let sc3_backoffs: Vec<u64> = sleeps3.into_iter().filter(|&s| s >= 8).collect();
        assert_eq!(sc3_backoffs.len(), 49);
        assert_jittered(&sc3_backoffs[..6]);
        assert!(
            events3
                .iter()
                .any(|e| e.contains("launchctl list failed while checking port holder on exit 43")),
            "failed launchctl list must log the failure reason instead of claiming a supervised instance: {events3:?}"
        );

        // (3b) `launchctl list` exits 0 with empty/headerless stdout: treated
        // identically to a query failure (fail-closed, zero signals, bounded backoff).
        let (st3b, runs3b, sigs3b, _upd3b, _sleeps3b, events3b) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nexit 0\n",
            ignore_term: false,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(st3b.success());
        assert_eq!(
            runs3b.len(),
            50,
            "empty headerless launchctl stdout must fail closed and back off: {events3b:?}"
        );
        assert!(
            sigs3b.is_empty(),
            "empty headerless launchctl stdout must send zero signals: {sigs3b:?}"
        );

        // (4) Perpetual / unkillable PPID==1 orphan on exit 43: must NOT spin
        // unboundedly; bounds to 3 reap attempts + 1 exponential backoff per
        // consecutive failure, zero crash-loop updates, and gives up cleanly at
        // MAX_CONSECUTIVE_FAILURES (50 * 4 = 200 runs).
        let (st4, runs4, sigs4, upd4, sleeps4, events4) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n9999\\t0\\torg.freenet.node\\n'\nexit 0\n",
            ignore_term: false,
            perpetual_orphan: true,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(
            st4.success(),
            "perpetual exit-43 loop must give up cleanly (exit 0) at MAX_CONSECUTIVE_FAILURES: events={events4:?}"
        );
        assert_eq!(
            runs4.len(),
            200,
            "50 consecutive failures * (3 reaps + 1 backoff) = 200 runs"
        );
        assert_eq!(
            sigs4.iter().filter(|s| s.starts_with("TERM ")).count(),
            150,
            "3 reap attempts per 50 consecutive failures = 150 SIGTERM passes"
        );
        assert!(
            upd4.is_empty(),
            "exit 43 must never trigger crash-loop freenet update"
        );
        let backoff_sleeps: Vec<u64> = sleeps4.into_iter().filter(|&s| s >= 8).collect();
        assert_eq!(backoff_sleeps.len(), 49);
        assert_jittered(&backoff_sleeps[..6]);

        // (5) Exit 43 has its own reap budget: exhausting the port-conflict
        // kills first must not stop it reaping the orphan straight away.
        let (st5, runs5, sigs5, _upd5, sleeps5, events5) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n'\nexit 0\n",
            ignore_term: false,
            perpetual_orphan: false,
            port_conflicts_first: 3,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(st5.success());
        assert_eq!(
            runs5.len(),
            5,
            "3 conflicts, exit 43, relaunch: {events5:?}"
        );
        assert_eq!(sigs5, vec!["TERM 5001"]);
        assert!(sleeps5.iter().all(|&s| s < 8), "no backoff: {sleeps5:?}");

        // (6) SIGTERM during the drain grace: exit at once, without SIGKILL
        // and without relaunching.
        let (st6, runs6, sigs6, _upd6, sleeps6, events6) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n'\nexit 0\n",
            ignore_term: true,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: true,
            stop_at_launch: false,
            stop_in_backoff: false,
        });
        assert!(st6.success(), "stop must exit 0: {events6:?}");
        assert_eq!(runs6.len(), 1, "no relaunch after stop: {events6:?}");
        assert_eq!(sigs6, vec!["TERM 5001"], "no SIGKILL after stop");
        assert_eq!(sleeps6.iter().filter(|&&s| s == 1).count(), 5);

        // (7) SIGTERM before the node's PID is known must still reach the node.
        let (st7, runs7, ..) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nexit 1\n",
            ignore_term: false,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: true,
            stop_in_backoff: false,
        });
        assert!(st7.success());
        assert!(
            !runs7.iter().any(|r| r == "ran-out"),
            "node ran on unsignaled after a stop: {runs7:?}"
        );

        // (8) SIGTERM during the exit-43 backoff ends the wrapper at once.
        let (st8, runs8, ..) = run_scenario(Exit43Scenario {
            launchctl_body: "#!/bin/sh\nexit 1\n",
            ignore_term: false,
            perpetual_orphan: false,
            port_conflicts_first: 0,
            stop_during_wait: false,
            stop_at_launch: false,
            stop_in_backoff: true,
        });
        assert!(st8.success());
        assert_eq!(runs8.len(), 1, "no relaunch after a stop in backoff");
    }
}
