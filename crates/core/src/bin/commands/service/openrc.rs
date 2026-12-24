//! OpenRC service for Linux hosts that OpenRC, not systemd or runit, booted
//! (Alpine Linux, Gentoo, Artix with OpenRC, Devuan with OpenRC), #5125.
//!
//! `freenet service install --system` on such a host writes an OpenRC service
//! and its companion supervisor loop:
//!
//! * `/etc/init.d/freenet` is an `openrc-run` script using OpenRC's built-in
//!   `supervise-daemon` to run `/etc/freenet/openrc-supervisor` as the non-root
//!   service account (`command_user`), from `/`, with `rc_ulimit="-n 65536"`
//!   and `retry="TERM/45/KILL/5"`.
//! * `/etc/freenet/openrc-supervisor` runs `freenet network` with
//!   `FREENET_SUPERVISED=1` (#4580) and `FREENET_SYSTEMD_FAST_CRASH=1` (#4551),
//!   catches every exit, runs `freenet update --quiet` with
//!   `FREENET_POST_STOP_EXIT_CODE`, checks once for a newer release (with that
//!   variable empty, as `runit.rs` does, #6842) before giving up on exit 47,
//!   enforces exponential backoff and the 50-failure cap (#4073), forwards
//!   `SIGTERM`/`SIGINT`/`SIGHUP` to the node child with 35s-to-`SIGKILL` drain
//!   escalation so no wedged node is left orphaned, and rotates
//!   `/var/log/freenet/supervisor.log` at 1 MiB (#4251).
//! * `/etc/runlevels/default/freenet -> /etc/init.d/freenet` enables the
//!   service on boot.
//!
//! Known divergences from the systemd unit, each deliberate (shared with
//! `service/runit.rs`):
//!
//! * No `MemoryMax` / `CPUQuota` cgroup limits; only the open-file limit is
//!   raised to `65536` (`rc_ulimit="-n 65536"`).
//! * `freenet update` runs as the non-root service account, so it does not
//!   rewrite `/etc/init.d/freenet` or `/etc/freenet/openrc-supervisor` (#4287).
//!   Re-running `sudo freenet service install --system` rewrites them.
//! * An exit while a stop signal is pending exits cleanly without running the
//!   updater, so stopping the service is not delayed by a new download.
//! * The node is a child of a shell, not of supervise-daemon, so killing only
//!   that shell orphans it. The respawned supervisor stops the orphan before it
//!   starts a node, the counterpart of the unit's `ORPHAN_REAP_PREFLIGHT`. If
//!   none respawns (a second kill within a minute, or a stop in the second
//!   before the respawn), the orphan runs until the next start.
//! * No `INVOCATION_ID`, so the #6700 record of which version stopped is not
//!   written, matching `runit.rs` and the macOS/Windows wrappers.
//! * `freenet service uninstall --purge` reads `SERVICE_USER=` from
//!   `/etc/freenet/openrc-supervisor` before deleting it so user-owned XDG
//!   data and desktop URL handlers are cleaned up for the service account
//!   rather than `/root`.

use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};

const SERVICE_NAME: &str = "freenet";

/// Marker comment written into `/etc/init.d/freenet` so Freenet never overwrites
/// or deletes a hand-written or distro-packaged init script.
pub(crate) const MANAGED_INIT_MARKER: &str = "# Managed by freenet service install";

/// Ephemeral runtime state directory on tmpfs (`/run/freenet-openrc`), holding
/// `failures`, `backoff`, `node_pid` and `stand_down`. Cleared on reboot; `start_pre()`
/// clears `stand_down` on explicit `rc-service freenet start` / `restart`.
pub(crate) const STATE_DIR: &str = "/run/freenet-openrc";

/// Directory for the supervisor's size-rotated log (`supervisor.log`, `.1`) and
/// the node's stderr from its last two runs (`node.stderr.last`, `.1`), which
/// holds little: the node writes its own rotated logs.
pub(crate) const LOG_DIR: &str = "/var/log/freenet";

/// Upper bound on a single `freenet update` invocation, matching `runit.rs`.
const UPDATER_TIMEOUT_SECS: u32 = 600;

/// Seconds `openrc-supervisor` waits for the node child to drain after
/// `SIGTERM` before escalating to `SIGKILL` (the node's own `DRAIN_TIMEOUT` is
/// 30s, and OpenRC's `retry="TERM/45/KILL/5"` gives the supervisor 45s).
const DRAIN_SECS: u32 = 35;

const SCRIPT_MODE: u32 = 0o755;

const RC_SERVICE: &[&str] = &["rc-service"];
const RC_UPDATE: &[&str] = &["rc-update"];

/// Paths for Freenet's OpenRC service on a host rooted at `/` (or a test
/// directory).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OpenrcLayout {
    /// `/etc/init.d/freenet`
    pub(crate) init_script: PathBuf,
    /// `/etc/freenet/openrc-supervisor`
    pub(crate) supervisor_script: PathBuf,
    /// `/etc/runlevels/default`
    pub(crate) runlevel_dir: PathBuf,
}

impl OpenrcLayout {
    /// `/etc/runlevels/default/freenet`
    pub(crate) fn enable_link(&self) -> PathBuf {
        self.runlevel_dir.join(SERVICE_NAME)
    }

    /// True if Freenet's OpenRC service files are installed. A foreign or
    /// symlinked `/etc/init.d/freenet` without [`MANAGED_INIT_MARKER`] does not
    /// count.
    pub(crate) fn installed(&self) -> bool {
        is_regular_file(&self.supervisor_script) || is_managed_init_script(&self.init_script)
    }
}

fn is_regular_file(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_file())
}

fn is_managed_init_script(path: &Path) -> bool {
    if !is_regular_file(path) {
        return false;
    }
    std::fs::read_to_string(path)
        .is_ok_and(|content| content.lines().any(|line| line == MANAGED_INIT_MARKER))
}

/// True if `link` is a symlink pointing to `init_script` (either directly or
/// via a relative symlink such as `../../init.d/freenet` created by
/// `rc-update add freenet default`).
fn is_our_enable_link(link: &Path, init_script: &Path) -> bool {
    let Ok(target) = std::fs::read_link(link) else {
        return false;
    };
    if target == init_script {
        return true;
    }
    if !init_script.exists() {
        return false;
    }
    let resolved = if target.is_relative() {
        link.parent().map(|p| p.join(&target))
    } else {
        Some(target)
    };
    match (
        resolved.and_then(|p| p.canonicalize().ok()),
        init_script.canonicalize().ok(),
    ) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

/// Detect an OpenRC host rooted at `root`, returning `None` unless OpenRC (and
/// neither systemd nor runit) is the running service manager.
///
/// `/run/openrc` is created at boot by OpenRC (`openrc sysinit`); merely having
/// OpenRC packages on disk without `/run/openrc` returns `None`.
pub(crate) fn host_layout(root: &Path) -> Option<OpenrcLayout> {
    if root.join("run/systemd/system").is_dir()
        || root.join("run/runit").is_dir()
        || !root.join("run/openrc").is_dir()
    {
        return None;
    }
    Some(OpenrcLayout {
        init_script: root.join("etc/init.d").join(SERVICE_NAME),
        supervisor_script: root.join("etc/freenet/openrc-supervisor"),
        runlevel_dir: root.join("etc/runlevels/default"),
    })
}

/// Quote `s` for a POSIX shell: single quotes, with each `'` written as `'\''`.
fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

const INIT_TEMPLATE: &str = r#"#!/sbin/openrc-run
# Managed by freenet service install
# shellcheck shell=sh disable=SC2034
# Freenet node service for OpenRC (#5125). Written by
# `freenet service install --system`; running that again rewrites this file.

name="freenet"
description="Freenet decentralized network daemon"
supervisor="supervise-daemon"
command=@SUPERVISOR@
command_user=@USER@
directory="/"
# Match the systemd unit's LimitNOFILE=65536.
rc_ulimit="-n 65536"
# The node drains for up to 30s on SIGTERM and openrc-supervisor escalates to
# SIGKILL at 35s; match the systemd unit's TimeoutStopSec=45 before OpenRC
# sends SIGKILL to the supervisor itself.
retry="TERM/45/KILL/5"
# openrc-supervisor loops across node restarts and auto-updates internally.
# Allow 1 supervisor respawn if the shell itself is killed; the new one stops
# the node the old one left behind before it starts its own. When
# openrc-supervisor stands down deliberately (exit 43 or 50 consecutive
# failures), it writes @STATE@/stand_down so that respawn exits 0 immediately
# and OpenRC marks the service stopped.
respawn_delay=1
respawn_max=1
respawn_period=60

depend() {
    use net
    after firewall
}

start_pre() {
    rm -f @STATE@/stand_down
    checkpath -d -m 0755 -o "$command_user" @STATE@
    checkpath -d -m 0750 -o "$command_user" @LOG_DIR@
    # Files an earlier install under another account left here would be closed
    # to this one. Remove them; a chown could be led astray by a link, since
    # the account controls both directories.
    for f in @STATE@/failures @STATE@/backoff @STATE@/node_pid \
        @LOG_DIR@/supervisor.log @LOG_DIR@/supervisor.log.1 \
        @LOG_DIR@/node.stderr.last @LOG_DIR@/node.stderr.last.1; do
        if [ -e "$f" ] || [ -L "$f" ]; then
            [ "$(stat -c %U "$f" 2>/dev/null)" = "$command_user" ] || rm -f "$f"
        fi
    done
    return 0
}
"#;

/// Single-pass `@TOKEN@` template renderer so path values containing `@...`
/// are never re-expanded by later substitutions.
fn render_template(template: &str, vars: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(template.len() + 128);
    let mut rest = template;
    while let Some(at_pos) = rest.find('@') {
        out.push_str(&rest[..at_pos]);
        let after = &rest[at_pos..];
        if let Some((key, val)) = vars.iter().find(|(k, _)| after.starts_with(k)) {
            out.push_str(val);
            rest = &after[key.len()..];
        } else {
            out.push('@');
            rest = &after[1..];
        }
    }
    out.push_str(rest);
    out
}

/// Render `/etc/init.d/freenet`.
pub(crate) fn generate_init_script(
    supervisor: &Path,
    username: &str,
    state_dir: &str,
    log_dir: &str,
) -> String {
    let sup_q = sh_quote(&supervisor.to_string_lossy());
    let user_q = sh_quote(username);
    let state_q = sh_quote(state_dir);
    let log_q = sh_quote(log_dir);
    render_template(
        INIT_TEMPLATE,
        &[
            ("@SUPERVISOR@", &sup_q),
            ("@USER@", &user_q),
            ("@STATE@", &state_q),
            ("@LOG_DIR@", &log_q),
        ],
    )
}

const SUPERVISOR_TEMPLATE: &str = r#"#!/bin/sh
# Freenet node supervisor for OpenRC (#5125). Written by
# `freenet service install --system`; running that again rewrites this file.
# Runs under OpenRC's supervise-daemon as SERVICE_USER.
SERVICE_USER=@USER@
BINARY=@BINARY@

# Prevent caller XDG variables (e.g. from `su` without `-`) from leaking into
# the service user's node or updater runs.
unset XDG_CONFIG_HOME XDG_DATA_HOME XDG_STATE_HOME XDG_CACHE_HOME XDG_RUNTIME_DIR

STATE=@STATE@
LOG_DIR=@LOG_DIR@
SUPERVISOR_LOG="$LOG_DIR/supervisor.log"
# Bound supervisor.log to 1 MiB (+ 1 MiB .1 backup) so a chatty failure loop
# never fills disk (#4251); the node writes its own rotated logs under
# ~/.local/state/freenet.
MAX_LOG_BYTES=1048576

MAX_BACKOFF=300
MAX_CONSECUTIVE_FAILURES=50
MIN_FAST_CRASH_RUNTIME=60
MIN_HEALTHY_RUNTIME=300
MIN_CLEAN_RUNTIME=10
UPDATER_TIMEOUT_SECS=@UPDATER_TIMEOUT@
DRAIN_SECS=@DRAIN_SECS@

# rc_ulimit fails where the hard limit is below it; then at least raise the
# soft limit to the hard one, as runit.rs does.
# shellcheck disable=SC3045  # ulimit -n: dash, busybox ash and bash all have it
ulimit -S -n "$(ulimit -H -n)" 2>/dev/null || :

mkdir -p "$STATE" "$LOG_DIR" 2>/dev/null || :
# When a previous run stood down deliberately (exit 43 or 50 consecutive
# failures), supervise-daemon's respawn_max=1 spawns this script one more time;
# exit 0 immediately so OpenRC settles the service to `stopped`.
if [ -f "$STATE/stand_down" ]; then
    exit 0
fi

rotate_log() {
    if [ -f "$SUPERVISOR_LOG" ]; then
        sz=$(wc -c <"$SUPERVISOR_LOG" 2>/dev/null || echo 0)
        case "$sz" in ''|*[!0-9]*) sz=0 ;; esac
        if [ "$sz" -ge "$MAX_LOG_BYTES" ]; then
            mv -f "$SUPERVISOR_LOG" "$SUPERVISOR_LOG.1" 2>/dev/null || :
        fi
    fi
}

log() {
    rotate_log
    printf '%s freenet openrc-supervisor: %s\n' \
        "$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date)" "$*" \
        2>/dev/null >>"$SUPERVISOR_LOG" || :
}

# Print $1 if it can be appended to, else /dev/null. The shell does not run a
# command whose redirection fails, so an unwritable log would otherwise keep
# the node and the updater from ever starting.
log_target() {
    if (: >>"$1") 2>/dev/null; then echo "$1"; else echo /dev/null; fi
}

stop_requested=0
node_pid=""
sleep_pid=""
updater_pid=""

drain_node() {
    dn_pid=$1
    kill -TERM "$dn_pid" 2>/dev/null || return 0
    if sleep 0.1 2>/dev/null; then
        dn_ticks=$((DRAIN_SECS * 10))
        dn_step="0.1"
        dn_i=1
    else
        dn_ticks=$DRAIN_SECS
        dn_step="1"
        dn_i=0
    fi
    while kill -0 "$dn_pid" 2>/dev/null; do
        if [ "$dn_i" -ge "$dn_ticks" ]; then
            log "node (pid $dn_pid) did not exit after ${DRAIN_SECS}s; sending SIGKILL"
            kill -KILL "$dn_pid" 2>/dev/null || :
            break
        fi
        sleep "$dn_step"
        dn_i=$((dn_i + 1))
    done
    wait "$dn_pid" 2>/dev/null || :
}

wait_or_stop_updater() {
    up_pid=$1
    kill -0 "$up_pid" 2>/dev/null || return 0
    if sleep 0.1 2>/dev/null; then
        up_ticks=$((DRAIN_SECS * 10))
        up_step="0.1"
        up_i=1
    else
        up_ticks=$DRAIN_SECS
        up_step="1"
        up_i=0
    fi
    while kill -0 "$up_pid" 2>/dev/null; do
        if [ "$up_i" -ge "$up_ticks" ]; then
            log "updater (pid $up_pid) still running during stop after ${DRAIN_SECS}s; sending SIGTERM"
            kill -TERM "$up_pid" 2>/dev/null || :
            # GNU timeout(1) is $up_pid's process: it passes TERM on and
            # KILLs the updater 5s later (-k 5). Killing timeout before that
            # would leave a wedged updater running.
            up_i=0
            while [ "$up_i" -lt 7 ] && kill -0 "$up_pid" 2>/dev/null; do
                sleep 1
                up_i=$((up_i + 1))
            done
            kill -KILL "$up_pid" 2>/dev/null || :
            break
        fi
        sleep "$up_step"
        up_i=$((up_i + 1))
    done
    wait "$up_pid" 2>/dev/null || :
}

on_stop_signal() {
    # A second signal must not restart the drain: OpenRC's KILL would then come
    # before ours and orphan a wedged node.
    [ "$stop_requested" -ne 0 ] && return 0
    stop_requested=1
    if [ -n "$sleep_pid" ]; then
        # KILL: a shell that has forked but not yet run sleep still has this
        # trap, and swallows a TERM.
        kill -KILL "$sleep_pid" 2>/dev/null || :
    fi
    if [ -n "$node_pid" ]; then
        drain_node "$node_pid"
    fi
    if [ -n "$updater_pid" ]; then
        wait_or_stop_updater "$updater_pid"
    fi
}

trap 'on_stop_signal' TERM INT HUP

pause_sleep() {
    [ "$stop_requested" -ne 0 ] && return 0
    sleep "$1" &
    sleep_pid=$!
    # A signal before the line above found no sleep to end.
    [ "$stop_requested" -ne 0 ] && kill -KILL "$sleep_pid" 2>/dev/null
    wait "$sleep_pid" 2>/dev/null || :
    sleep_pid=""
}

save() {
    echo "$failures" >"$STATE/failures"
    echo "$backoff" >"$STATE/backoff"
}

stand_down() {
    : >"$STATE/stand_down"
    exit 0
}

# Apply an update or a rollback. The arguments are extra environment
# assignments: the post-stop runs pass the stop status that `freenet update`
# classifies (#4073).
run_update() {
    rotate_log
    t=
    if timeout -k 1 5 true >/dev/null 2>&1; then
        t="timeout -k 5 $UPDATER_TIMEOUT_SECS"
    elif command -v timeout >/dev/null 2>&1; then
        t="timeout $UPDATER_TIMEOUT_SECS"
    fi
    ru_log=$(log_target "$SUPERVISOR_LOG")
    # shellcheck disable=SC2086  # $t is empty or several words
    $t env HOME=@HOME@ USER="$SERVICE_USER" LOGNAME="$SERVICE_USER" \
        "$@" "$BINARY" update --quiet >>"$ru_log" 2>&1 &
    updater_pid=$!
    if [ "$stop_requested" -ne 0 ]; then
        wait_or_stop_updater "$updater_pid"
    fi
    wait "$updater_pid"
    ru_rc=$?
    updater_pid=""
    if [ "$stop_requested" -ne 0 ]; then
        log "stopped on request"
        exit 0
    fi
    return "$ru_rc"
}

back_off() {
    log "$1; restarting in ${backoff}s"
    wait_secs=$backoff
    backoff=$((backoff * 2))
    [ "$backoff" -gt "$MAX_BACKOFF" ] && backoff=$MAX_BACKOFF
    save
    pause_sleep "$wait_secs"
    if [ "$stop_requested" -ne 0 ]; then
        log "stopped on request"
        exit 0
    fi
}

fail() {
    failures=$((failures + 1))
    if [ "$failures" -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
        log "giving up after $failures failures in a row; fix the cause, then run as root: $BINARY service start"
        failures=0
        backoff=10
        save
        stand_down
    fi
    back_off "$1; failure $failures in a row"
}

failures=$(cat "$STATE/failures" 2>/dev/null)
backoff=$(cat "$STATE/backoff" 2>/dev/null)
case "$failures" in ''|*[!0-9]*) failures=0 ;; esac
case "$backoff" in ''|*[!0-9]*) backoff=10 ;; esac

cd / || :

# If the previous supervisor was killed, its node runs on with nothing to
# update or restart it, and holds the port, so a new node would exit 43 and
# stand this service down. Stop it first. The pid may have been reused: check
# that it still is our node.
old_pid=$(cat "$STATE/node_pid" 2>/dev/null)
case "$old_pid" in
    ''|*[!0-9]*) ;;
    *)
        case "$(tr '\0' ' ' 2>/dev/null <"/proc/$old_pid/cmdline")" in
            "$BINARY network "|*" $BINARY network ")
                log "stopping the node (pid $old_pid) a killed supervisor left running"
                drain_node "$old_pid"
                ;;
        esac
        ;;
esac

while :; do
    if [ "$stop_requested" -ne 0 ]; then
        log "stopped on request"
        exit 0
    fi

    started=$(date +%s)
    # Keep the previous run's stderr, where a panic message ends up.
    mv -f "$LOG_DIR/node.stderr.last" "$LOG_DIR/node.stderr.last.1" 2>/dev/null || :
    node_err=$(log_target "$LOG_DIR/node.stderr.last")

    HOME=@HOME@ USER="$SERVICE_USER" LOGNAME="$SERVICE_USER" \
        @SUPERVISED@=1 @FAST_CRASH@=1 \
        "$BINARY" network </dev/null >/dev/null 2>"$node_err" &
    node_pid=$!
    echo "$node_pid" 2>/dev/null >"$STATE/node_pid"
    if [ "$stop_requested" -ne 0 ]; then
        drain_node "$node_pid"
    fi
    wait "$node_pid"
    status=$?
    node_pid=""
    rm -f "$STATE/node_pid"

    now=$(date +%s)
    runtime=$((now - started))
    [ "$runtime" -lt 0 ] && runtime=0
    if [ "$runtime" -ge "$MIN_HEALTHY_RUNTIME" ]; then
        failures=0
        backoff=10
        save
    fi

    if [ "$stop_requested" -ne 0 ]; then
        log "stopped on request"
        exit 0
    fi

    # Direct HUP (129), INT (130), PIPE (141) or TERM (143) delivered to the
    # node process without a service stop request: match the systemd unit's
    # "success killed" guard (#5227) and `runit.rs`.
    case "$status" in
        129|130|141|143)
            sig=$((status - 128))
            if [ "$runtime" -lt "$MIN_CLEAN_RUNTIME" ]; then
                fail "node ended by signal $sig after ${runtime}s"
            else
                log "node ended by signal $sig; restarting"
            fi
            continue
            ;;
        0)
            if [ "$runtime" -lt "$MIN_CLEAN_RUNTIME" ]; then
                fail "node exited cleanly after ${runtime}s"
            fi
            continue
            ;;
        43)
            log "another Freenet node is already running; stopping this service (to start it again, run as root: $BINARY service start)"
            stand_down
            ;;
        @PORT_IN_USE@)
            # A non-Freenet program holds the client API port. Updating cannot
            # fix that; back off and retry. But a release can cause a 47 itself
            # (#6842), so check for a newer one once before giving up. The stop
            # status is passed EMPTY: with 47 in it the updater skips the
            # check, and an empty one still marks the run as the supervisor's,
            # so the download budget and an auto-update opt-out (#6664) apply.
            if [ $((failures + 1)) -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
                log "the client API port is used by another program; checking for a newer release before giving up"
                if run_update @POST_STOP@=; then
                    log "exit $status: installed a newer release; restarting"
                    failures=0
                    backoff=10
                    save
                    pause_sleep 2
                    continue
                fi
            fi
            fail "the client API port is used by another program"
            continue
            ;;
    esac

    run_update @POST_STOP@="$status"
    update_rc=$?
    if [ "$update_rc" -eq 0 ]; then
        log "exit $status: updated or rolled back; restarting"
        failures=0
        backoff=10
        save
        pause_sleep 2
        continue
    fi
    if [ "$status" -eq 42 ] && [ "$update_rc" -eq @UP_TO_DATE@ ] \
        && [ "$runtime" -ge "$MIN_FAST_CRASH_RUNTIME" ]; then
        log "exit 42 with nothing to update; restarting"
        backoff=10
        save
        pause_sleep 2
        continue
    fi
    if [ "$status" -eq 42 ] && [ "$runtime" -ge "$MIN_FAST_CRASH_RUNTIME" ]; then
        back_off "update after exit 42 failed (exit $update_rc); keeping the current version"
        continue
    fi
    fail "exit $status, update exit $update_rc"
done
"#;

/// Render `/etc/freenet/openrc-supervisor`. `state_dir`, `log_dir`,
/// `updater_timeout_secs`, and `drain_secs` are parameters so tests can run the
/// script hermetically in milliseconds.
pub(crate) fn generate_supervisor_script(
    binary: &Path,
    username: &str,
    home: &Path,
    state_dir: &str,
    log_dir: &str,
    updater_timeout_secs: u32,
    drain_secs: u32,
) -> String {
    let user_q = sh_quote(username);
    let bin_q = sh_quote(&binary.to_string_lossy());
    let home_q = sh_quote(&home.to_string_lossy());
    let state_q = sh_quote(state_dir);
    let log_q = sh_quote(log_dir);
    let timeout_s = updater_timeout_secs.to_string();
    let drain_s = drain_secs.to_string();
    let port_in_use_s = super::super::auto_update::EXIT_CODE_PORT_IN_USE.to_string();
    let up_to_date_s = super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE.to_string();
    render_template(
        SUPERVISOR_TEMPLATE,
        &[
            ("@USER@", &user_q),
            ("@BINARY@", &bin_q),
            ("@HOME@", &home_q),
            ("@STATE@", &state_q),
            ("@LOG_DIR@", &log_q),
            ("@UPDATER_TIMEOUT@", &timeout_s),
            ("@DRAIN_SECS@", &drain_s),
            (
                "@SUPERVISED@",
                super::super::auto_update::SUPERVISED_ENV_VAR,
            ),
            (
                "@FAST_CRASH@",
                super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR,
            ),
            (
                "@POST_STOP@",
                super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR,
            ),
            ("@PORT_IN_USE@", &port_in_use_s),
            ("@UP_TO_DATE@", &up_to_date_s),
        ],
    )
}

/// The supervisor script [`install`] writes.
pub(crate) fn installed_supervisor_script(binary: &Path, username: &str, home: &Path) -> String {
    generate_supervisor_script(
        binary,
        username,
        home,
        STATE_DIR,
        LOG_DIR,
        UPDATER_TIMEOUT_SECS,
        DRAIN_SECS,
    )
}

/// Parse `SERVICE_USER='...'` from `openrc-supervisor`.
fn parse_service_user(supervisor_script: &str) -> Option<String> {
    let line = supervisor_script
        .lines()
        .find_map(|l| l.strip_prefix("SERVICE_USER="))?;
    let user = line.strip_prefix('\'')?.strip_suffix('\'')?;
    (!user.is_empty() && !user.contains('\'')).then(|| user.to_string())
}

/// The binary and home an unedited `script` runs the node with, or `None` if
/// anything but its comments differs from what [`generate_supervisor_script`]
/// writes: shell code can move the node's config directory in more ways than a
/// text search can find.
pub(crate) fn node_command(script: &str) -> Option<(PathBuf, PathBuf)> {
    // Undoes `sh_quote`, without its outer quotes.
    let path = |quoted: &str| PathBuf::from(quoted.replace(r"'\''", "'"));
    let binary = script
        .lines()
        .find_map(|line| line.strip_prefix("BINARY='")?.strip_suffix('\''))?;
    let home = script.lines().find_map(|line| {
        let (_, rest) = line.split_once("HOME='")?;
        Some(rest.split_once("' USER=")?.0)
    })?;
    let (binary, home) = (path(binary), path(home));
    let generated = installed_supervisor_script(&binary, &parse_service_user(script)?, &home);
    (code_lines(&generated) == code_lines(script)).then_some((binary, home))
}

/// Whether the init script is what [`generate_init_script`] writes for `user`,
/// comments aside.
pub(crate) fn init_script_unedited(layout: &OpenrcLayout, init: &str, user: &str) -> bool {
    let generated = generate_init_script(&layout.supervisor_script, user, STATE_DIR, LOG_DIR);
    code_lines(&generated) == code_lines(init)
}

fn code_lines(script: &str) -> Vec<&str> {
    script
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect()
}

/// Create `dir` with mode 0755 whatever the umask. One that exists keeps its
/// mode: it may hold an administrator's own files.
fn create_dir_0755(dir: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if dir.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dir).with_context(|| format!("Failed to create {}", dir.display()))?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(SCRIPT_MODE))
        .with_context(|| format!("Failed to set permissions on {}", dir.display()))
}

/// Atomically write an executable script (`0o755`) via `.new` + `sync_all` +
/// `rename`, so a running shell reading `/etc/freenet/openrc-supervisor` keeps
/// its old inode instead of reading mixed old/new bytes.
fn replace_script(path: &Path, content: &str) -> Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".new");
    let tmp = PathBuf::from(tmp);
    super::linux::write_regular_file_nofollow(&tmp, content.as_bytes(), Some(SCRIPT_MODE))
        .with_context(|| format!("Failed to write {}", tmp.display()))?;
    std::fs::File::open(&tmp)
        .and_then(|f| f.sync_all())
        .with_context(|| format!("Failed to sync {}", tmp.display()))?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("Failed to move {} to {}", tmp.display(), path.display()))
}

fn is_root() -> bool {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    unsafe { libc::geteuid() == 0 }
}

fn sudo_hint_for(exe: &Path, action: &str) -> String {
    as_root(
        super::linux::system_service_command(exe, action),
        std::env::var_os("PATH"),
    )
}

/// `hint`, a `sudo ...` command, with doas where only that is on `path`: Alpine
/// ships doas, not sudo.
fn as_root(hint: String, path: Option<std::ffi::OsString>) -> String {
    let path = path.unwrap_or_default();
    let has = |program: &str| std::env::split_paths(&path).any(|dir| dir.join(program).is_file());
    if has("doas") && !has("sudo") {
        hint.replacen("sudo", "doas", 1)
    } else {
        hint
    }
}

fn sudo_hint(action: &str) -> String {
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("freenet"));
    sudo_hint_for(&exe, action)
}

#[derive(Debug)]
struct Installed {
    link: PathBuf,
    rewritten: bool,
}

/// Write `/etc/freenet/openrc-supervisor`, `/etc/init.d/freenet`, and the
/// `/etc/runlevels/default/freenet` enable symlink. Validates pre-existing
/// paths before writing anything so a conflict never leaves a half-installed
/// service.
fn install_files(
    layout: &OpenrcLayout,
    exe: &Path,
    username: &str,
    home: &Path,
) -> Result<Installed> {
    if !layout.runlevel_dir.is_dir() {
        bail!(
            "This system uses OpenRC, but the default runlevel directory {} does not \
             exist. Check your OpenRC installation.",
            layout.runlevel_dir.display()
        );
    }
    if layout.init_script.symlink_metadata().is_ok() && !is_managed_init_script(&layout.init_script)
    {
        bail!(
            "{} already exists and was not created by `freenet service install`. \
             Remove or rename it, then install again.",
            layout.init_script.display()
        );
    }
    if let Ok(meta) = layout.supervisor_script.symlink_metadata() {
        if !meta.file_type().is_file() {
            bail!(
                "{} already exists and is not a regular file. Remove it, then install again.",
                layout.supervisor_script.display()
            );
        }
    }

    let link = layout.enable_link();
    let ours = if is_our_enable_link(&link, &layout.init_script) {
        true
    } else if let Ok(target) = std::fs::read_link(&link) {
        bail!(
            "{} already points to {}, not {}. Remove it, then install again.",
            link.display(),
            target.display(),
            layout.init_script.display()
        );
    } else if link.symlink_metadata().is_ok() {
        bail!(
            "{} already exists and is not a link to {}. Remove it, then install again.",
            link.display(),
            layout.init_script.display()
        );
    } else {
        false
    };

    if let Some(dir) = layout.supervisor_script.parent() {
        use std::os::unix::fs::PermissionsExt;
        // OpenRC runs the supervisor as the service account, and reports the
        // service as started even if that account cannot reach the script.
        if std::fs::metadata(dir).is_ok_and(|meta| meta.permissions().mode() & 0o001 == 0) {
            bail!(
                "{0} is closed to other users, so the service account could not run the \
                 script Freenet keeps there. Run `chmod o+x {0}` as root, then install again.",
                dir.display()
            );
        }
    }

    let rewritten = layout.installed();

    if let Some(sup_parent) = layout.supervisor_script.parent() {
        create_dir_0755(sup_parent)?;
    }
    if let Some(init_parent) = layout.init_script.parent() {
        create_dir_0755(init_parent)?;
    }

    // Write supervisor first so `/etc/init.d/freenet` never points at a missing
    // executable.
    replace_script(
        &layout.supervisor_script,
        &installed_supervisor_script(exe, username, home),
    )?;
    replace_script(
        &layout.init_script,
        &generate_init_script(&layout.supervisor_script, username, STATE_DIR, LOG_DIR),
    )?;

    if !ours {
        std::os::unix::fs::symlink(&layout.init_script, &link)
            .with_context(|| format!("Failed to enable the service: link {}", link.display()))?;
    }

    Ok(Installed { link, rewritten })
}

fn rc_command(cmd_spec: &[&str]) -> Command {
    let mut cmd = Command::new(cmd_spec[0]);
    cmd.args(&cmd_spec[1..]);
    cmd
}

fn rc_service(rc_service_cmd: &[&str], args: &[&str]) -> Result<ExitStatus> {
    rc_command(rc_service_cmd)
        .args(args)
        .stdin(Stdio::null())
        .status()
        .context("Failed to run rc-service (OpenRC's service control tool)")
}

fn refresh_rc_deptree(rc_update_cmd: &[&str]) {
    rc_command(rc_update_cmd)
        .arg("-u")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .ok();
}

fn install_with(
    layout: &OpenrcLayout,
    exe: &Path,
    username: &str,
    home: &Path,
    user_log_dir: &Path,
    rc_service_cmd: &[&str],
    rc_update_cmd: &[&str],
) -> Result<()> {
    let installed = install_files(layout, exe, username, home)?;
    refresh_rc_deptree(rc_update_cmd);

    println!(
        "Freenet OpenRC service installed: {}",
        layout.init_script.display()
    );
    println!("  Service runs as user: {username}");
    println!(
        "  Supervisor script: {}",
        layout.supervisor_script.display()
    );
    println!(
        "  Enabled in default runlevel: {} -> {}",
        installed.link.display(),
        layout.init_script.display()
    );
    println!("Node logs: {}", user_log_dir.display());
    println!("Supervisor logs: {LOG_DIR}/supervisor.log");
    println!();

    if installed.rewritten {
        println!("The service files were rewritten. To restart the node with them:");
        println!("  {}", sudo_hint_for(exe, "restart"));
    } else {
        match rc_service(rc_service_cmd, &[SERVICE_NAME, "start"]) {
            Ok(status) if status.success() => {
                println!("OpenRC started the service, and starts it on every boot.");
                println!(
                    "Open http://127.0.0.1:7509/ in your browser to view your Freenet dashboard."
                );
            }
            Ok(status) => {
                eprintln!(
                    "Warning: the service was installed and enabled for boot, but \
                     `rc-service {SERVICE_NAME} start` exited with {status}. Start it with:\n  {}",
                    sudo_hint_for(exe, "start")
                );
            }
            Err(e) => {
                eprintln!(
                    "Warning: the service was installed and enabled for boot, but \
                     starting it failed ({e}). Start it with:\n  {}",
                    sudo_hint_for(exe, "start")
                );
            }
        }
    }
    Ok(())
}

/// Install, or rewrite, the OpenRC service, enable it in `default`, and start
/// it on first install.
pub(crate) fn install(layout: &OpenrcLayout) -> Result<()> {
    if !is_root() {
        bail!(
            "This system uses OpenRC, whose services are system-wide, so installing \
             the Freenet service needs root. Run:\n  {}",
            sudo_hint("install")
        );
    }
    let exe = std::env::current_exe().context("Failed to get current executable path")?;
    let (username, uid, gid, home) = super::linux::resolve_system_service_account()?;
    let log_dir = super::linux::prepare_system_log_dir(&home, uid, gid)?;
    install_with(
        layout, &exe, &username, &home, &log_dir, RC_SERVICE, RC_UPDATE,
    )
}

pub(crate) fn require_runnable(layout: &OpenrcLayout) -> Result<()> {
    if layout.init_script.symlink_metadata().is_ok() && !is_managed_init_script(&layout.init_script)
    {
        bail!(
            "{} exists, but was not created by `freenet service install`.",
            layout.init_script.display()
        );
    }
    if !is_managed_init_script(&layout.init_script) {
        bail!(
            "The Freenet OpenRC service is not installed ({} not found). Install it with:\n  {}",
            layout.init_script.display(),
            sudo_hint("install")
        );
    }
    if !is_regular_file(&layout.supervisor_script) {
        bail!(
            "The Freenet OpenRC service is incomplete ({} not found). Reinstall it with:\n  {}",
            layout.supervisor_script.display(),
            sudo_hint("install")
        );
    }
    Ok(())
}

fn start_with(layout: &OpenrcLayout, rc_service_cmd: &[&str], root: bool) -> Result<()> {
    require_runnable(layout)?;
    if !root {
        bail!(
            "Failed to start the service. OpenRC's rc-service needs root; try:\n  {}",
            sudo_hint("start")
        );
    }
    let status = rc_service(rc_service_cmd, &[SERVICE_NAME, "start"])?;
    if !status.success() {
        bail!(
            "Failed to start the Freenet OpenRC service (`rc-service {SERVICE_NAME} start` \
             exited with {status}). Check {LOG_DIR}/supervisor.log."
        );
    }
    Ok(())
}

fn stop_with(layout: &OpenrcLayout, rc_service_cmd: &[&str], root: bool) -> Result<()> {
    require_runnable(layout)?;
    if !root {
        bail!(
            "Failed to stop the service. OpenRC's rc-service needs root; try:\n  {}",
            sudo_hint("stop")
        );
    }
    let status = rc_service(rc_service_cmd, &["--ifstarted", SERVICE_NAME, "stop"])?;
    if !status.success() {
        bail!(
            "Failed to stop the Freenet OpenRC service (`rc-service --ifstarted \
             {SERVICE_NAME} stop` exited with {status})."
        );
    }
    Ok(())
}

fn restart_with(layout: &OpenrcLayout, rc_service_cmd: &[&str], root: bool) -> Result<()> {
    require_runnable(layout)?;
    if !root {
        bail!(
            "Failed to restart the service. OpenRC's rc-service needs root; try:\n  {}",
            sudo_hint("restart")
        );
    }
    let status = rc_service(rc_service_cmd, &[SERVICE_NAME, "restart"])?;
    if !status.success() {
        bail!(
            "Failed to restart the Freenet OpenRC service (`rc-service {SERVICE_NAME} restart` \
             exited with {status}). Check {LOG_DIR}/supervisor.log."
        );
    }
    Ok(())
}

fn remove_with(
    layout: &OpenrcLayout,
    rc_service_cmd: &[&str],
    rc_update_cmd: &[&str],
    root: bool,
) -> Result<bool> {
    if !layout.installed() {
        return Ok(false);
    }
    if !root {
        bail!(
            "Removing the Freenet OpenRC service needs root; try:\n  {}",
            sudo_hint("uninstall")
        );
    }

    if is_managed_init_script(&layout.init_script) {
        match rc_service(rc_service_cmd, &["--ifstarted", SERVICE_NAME, "stop"]) {
            Ok(status) if status.success() => {}
            Ok(status) => {
                bail!(
                    "Failed to stop the Freenet OpenRC service before removal \
                     (`rc-service --ifstarted {SERVICE_NAME} stop` exited with {status}); \
                     leaving {} in place so OpenRC can still stop it.",
                    layout.init_script.display()
                );
            }
            Err(e) => {
                eprintln!("Note: {e}");
            }
        }
        let link = layout.enable_link();
        if is_our_enable_link(&link, &layout.init_script) {
            std::fs::remove_file(&link)
                .with_context(|| format!("Failed to remove {}", link.display()))?;
        }
        std::fs::remove_file(&layout.init_script)
            .with_context(|| format!("Failed to remove {}", layout.init_script.display()))?;
        refresh_rc_deptree(rc_update_cmd);
    }

    if is_regular_file(&layout.supervisor_script) {
        std::fs::remove_file(&layout.supervisor_script)
            .with_context(|| format!("Failed to remove {}", layout.supervisor_script.display()))?;
        if let Some(parent) = layout.supervisor_script.parent() {
            // Best-effort cleanup of `/etc/freenet` when empty.
            std::fs::remove_dir(parent).ok();
        }
    }

    Ok(true)
}

pub(crate) fn start(layout: &OpenrcLayout) -> Result<()> {
    start_with(layout, RC_SERVICE, is_root())
}

pub(crate) fn stop(layout: &OpenrcLayout) -> Result<()> {
    stop_with(layout, RC_SERVICE, is_root())
}

pub(crate) fn restart(layout: &OpenrcLayout) -> Result<()> {
    restart_with(layout, RC_SERVICE, is_root())
}

/// Print `rc-service freenet status` and exit with its status code, matching
/// `runit.rs` and `linux.rs`.
pub(crate) fn status(layout: &OpenrcLayout) -> Result<()> {
    require_runnable(layout)?;
    let status = rc_service(RC_SERVICE, &[SERVICE_NAME, "status"])?;
    if status.code() == Some(1) && !is_root() {
        eprintln!(
            "OpenRC's rc-service may need root to read the service status; try:\n  {}",
            sudo_hint("status")
        );
    }
    std::process::exit(status.code().unwrap_or(1));
}

/// Read the non-root service account from `/etc/freenet/openrc-supervisor` so
/// `freenet service uninstall --purge` can clean up that user's files before
/// the script is deleted.
pub(crate) fn service_user(layout: &OpenrcLayout) -> Option<String> {
    if !is_regular_file(&layout.supervisor_script) {
        return None;
    }
    let script = std::fs::read_to_string(&layout.supervisor_script).ok()?;
    parse_service_user(&script)
}

/// Stop, disable, and delete the OpenRC service. Returns `false` if not
/// installed.
pub(crate) fn remove(layout: &OpenrcLayout) -> Result<bool> {
    remove_with(layout, RC_SERVICE, RC_UPDATE, is_root())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    fn mkdirs(root: &Path, dirs: &[&str]) {
        for d in dirs {
            std::fs::create_dir_all(root.join(d)).unwrap();
        }
    }

    fn make_openrc_root() -> (tempfile::TempDir, OpenrcLayout) {
        let tmp = tempfile::tempdir().unwrap();
        mkdirs(
            tmp.path(),
            &["run/openrc", "etc/init.d", "etc/runlevels/default"],
        );
        let layout = host_layout(tmp.path()).expect("OpenRC host layout should be detected");
        (tmp, layout)
    }

    #[test]
    fn host_layout_is_none_when_systemd_booted_the_host() {
        let root = tempfile::tempdir().unwrap();
        mkdirs(
            root.path(),
            &["run/systemd/system", "run/openrc", "etc/runlevels/default"],
        );
        assert_eq!(host_layout(root.path()), None);
    }

    #[test]
    fn host_layout_is_none_when_runit_booted_the_host() {
        let root = tempfile::tempdir().unwrap();
        mkdirs(
            root.path(),
            &["run/runit", "run/openrc", "etc/runlevels/default"],
        );
        assert_eq!(host_layout(root.path()), None);
    }

    #[test]
    fn host_layout_is_none_when_openrc_is_only_installed_on_disk() {
        let root = tempfile::tempdir().unwrap();
        mkdirs(root.path(), &["etc/init.d", "etc/runlevels/default"]);
        assert_eq!(host_layout(root.path()), None);
    }

    #[test]
    fn host_layout_detects_running_openrc_host() {
        let root = tempfile::tempdir().unwrap();
        mkdirs(
            root.path(),
            &["run/openrc", "etc/init.d", "etc/runlevels/default"],
        );
        let layout = host_layout(root.path()).expect("OpenRC host must be detected");
        assert_eq!(layout.init_script, root.path().join("etc/init.d/freenet"));
        assert_eq!(
            layout.supervisor_script,
            root.path().join("etc/freenet/openrc-supervisor")
        );
        assert_eq!(
            layout.runlevel_dir,
            root.path().join("etc/runlevels/default")
        );
    }

    #[test]
    fn installed_ignores_foreign_or_symlinked_init_script() {
        let (tmp, layout) = make_openrc_root();
        assert!(!layout.installed());

        // Foreign init script without our marker does not count as installed.
        std::fs::write(
            &layout.init_script,
            "#!/sbin/openrc-run\ncommand=/bin/true\n",
        )
        .unwrap();
        assert!(!layout.installed());

        // Symlinked init script never counts as our managed script, even if its
        // target contains the marker line.
        std::fs::remove_file(&layout.init_script).unwrap();
        let target = tmp.path().join("elsewhere");
        std::fs::write(
            &target,
            format!("#!/sbin/openrc-run\n{MANAGED_INIT_MARKER}\n"),
        )
        .unwrap();
        std::os::unix::fs::symlink(&target, &layout.init_script).unwrap();
        assert!(!layout.installed());

        // Regular managed init script counts as installed.
        std::fs::remove_file(&layout.init_script).unwrap();
        std::fs::write(
            &layout.init_script,
            format!("#!/sbin/openrc-run\n{MANAGED_INIT_MARKER}\n"),
        )
        .unwrap();
        assert!(layout.installed());
    }

    #[test]
    fn install_files_writes_executable_scripts_and_enable_link_and_rewrites_idempotently() {
        let _umask = crate::tests::ScopedUmask::new(0o077);
        let (tmp, layout) = make_openrc_root();
        let exe = Path::new("/home/alice/.local/bin/freenet");
        let home = Path::new("/home/alice");

        // An existing directory keeps the mode its administrator gave it.
        let etc_freenet = layout.supervisor_script.parent().unwrap();
        std::fs::create_dir(etc_freenet).unwrap();
        std::fs::set_permissions(etc_freenet, std::fs::Permissions::from_mode(0o711)).unwrap();
        let first = install_files(&layout, exe, "alice", home).expect("first install_files");
        let mode = std::fs::metadata(etc_freenet).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o711);
        assert!(!first.rewritten);
        assert_eq!(first.link, layout.enable_link());
        assert!(layout.installed());

        for script in [&layout.init_script, &layout.supervisor_script] {
            let meta = std::fs::symlink_metadata(script).unwrap();
            assert!(meta.file_type().is_file());
            assert_eq!(meta.permissions().mode() & 0o777, 0o755);
        }
        assert_eq!(std::fs::read_link(&first.link).unwrap(), layout.init_script);
        assert_eq!(service_user(&layout).as_deref(), Some("alice"));

        // Reinstall is idempotent and marks rewritten = true.
        let second = install_files(&layout, exe, "alice", home).expect("second install_files");
        assert!(second.rewritten);

        // Relative symlink created by `rc-update add freenet default` is also
        // accepted as ours during reinstall.
        std::fs::remove_file(&first.link).unwrap();
        std::os::unix::fs::symlink("../../init.d/freenet", &first.link).unwrap();
        let third = install_files(&layout, exe, "alice", home).expect("third install_files");
        assert!(third.rewritten);
        let _ = tmp;
    }

    #[test]
    fn install_files_refuses_foreign_init_script_or_foreign_link_without_partial_writes() {
        // 1. Foreign /etc/init.d/freenet
        let (_tmp1, layout1) = make_openrc_root();
        std::fs::write(&layout1.init_script, "#!/sbin/openrc-run\n# hand-written\n").unwrap();
        let err = install_files(
            &layout1,
            Path::new("/usr/bin/freenet"),
            "alice",
            Path::new("/home/alice"),
        )
        .expect_err("foreign init script must be refused");
        assert!(
            err.to_string().contains("not created by"),
            "unexpected error: {err:#}"
        );
        assert!(!layout1.supervisor_script.exists());
        assert!(layout1.enable_link().symlink_metadata().is_err());

        // 2. Foreign enable link in /etc/runlevels/default/freenet
        let (tmp2, layout2) = make_openrc_root();
        std::os::unix::fs::symlink(tmp2.path().join("other"), layout2.enable_link()).unwrap();
        let err2 = install_files(
            &layout2,
            Path::new("/usr/bin/freenet"),
            "alice",
            Path::new("/home/alice"),
        )
        .expect_err("foreign enable link must be refused");
        assert!(
            err2.to_string().contains("already points to"),
            "unexpected error: {err2:#}"
        );
        assert!(!layout2.init_script.exists());
        assert!(!layout2.supervisor_script.exists());

        // 3. Symlink at /etc/freenet/openrc-supervisor
        let (tmp3, layout3) = make_openrc_root();
        std::fs::create_dir_all(layout3.supervisor_script.parent().unwrap()).unwrap();
        let secret = tmp3.path().join("secret");
        std::fs::write(&secret, "keep").unwrap();
        std::os::unix::fs::symlink(&secret, &layout3.supervisor_script).unwrap();
        assert!(
            install_files(
                &layout3,
                Path::new("/usr/bin/freenet"),
                "alice",
                Path::new("/home/alice"),
            )
            .is_err(),
            "symlink at supervisor_script must be refused"
        );
        assert_eq!(std::fs::read_to_string(&secret).unwrap(), "keep");
    }

    /// OpenRC would report such a service as started while nothing runs.
    #[test]
    fn install_files_refuses_a_directory_closed_to_the_service_account() {
        let (_tmp, layout) = make_openrc_root();
        let dir = layout.supervisor_script.parent().unwrap();
        std::fs::create_dir(dir).unwrap();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        let (exe, home) = (Path::new("/usr/bin/freenet"), Path::new("/home/alice"));
        let err = install_files(&layout, exe, "alice", home).unwrap_err();
        assert!(err.to_string().contains("chmod o+x"), "{err:#}");
        assert!(!layout.installed(), "nothing may be written");
        assert!(layout.enable_link().symlink_metadata().is_err());
    }

    #[test]
    fn hints_name_doas_only_where_there_is_no_sudo() {
        let tmp = tempfile::tempdir().unwrap();
        mkdirs(tmp.path(), &["doas", "both"]);
        for file in ["doas/doas", "both/doas", "both/sudo"] {
            std::fs::write(tmp.path().join(file), "").unwrap();
        }
        let hint =
            |path: &str| as_root("sudo /x/sudo y".into(), Some(tmp.path().join(path).into()));
        assert_eq!(hint("doas"), "doas /x/sudo y");
        assert_eq!(hint("both"), "sudo /x/sudo y");
        assert_eq!(hint("neither"), "sudo /x/sudo y");
    }

    #[test]
    fn sudo_hint_quotes_paths_with_spaces() {
        let exe = Path::new("/opt/My Apps/freenet");
        let hint = as_root(
            super::super::linux::system_service_command(exe, "install"),
            None,
        );
        assert_eq!(hint, "sudo '/opt/My Apps/freenet' service install --system");
    }

    #[test]
    fn generated_scripts_parse_and_pass_shellcheck_when_available() {
        let shellcheck = Command::new("shellcheck")
            .arg("--version")
            .output()
            .is_ok_and(|out| out.status.success());

        let tmp = tempfile::tempdir().unwrap();
        let init_path = tmp.path().join("freenet.initd");
        let sup_path = tmp.path().join("openrc-supervisor");

        let init = generate_init_script(
            Path::new("/etc/freenet/openrc-supervisor"),
            "alice",
            STATE_DIR,
            LOG_DIR,
        );
        let sup = generate_supervisor_script(
            Path::new("/home/alice/My Apps/free'net"),
            "alice",
            Path::new("/home/alice/My Home"),
            STATE_DIR,
            LOG_DIR,
            UPDATER_TIMEOUT_SECS,
            DRAIN_SECS,
        );
        assert!(init.contains(MANAGED_INIT_MARKER));
        // A TERM can be swallowed between fork and exec, too rarely to test.
        assert!(!sup.contains("kill -TERM \"$sleep_pid\""));
        assert!(sup.contains("\nulimit -S -n \"$(ulimit -H -n)\""));
        assert_eq!(parse_service_user(&sup).as_deref(), Some("alice"));

        std::fs::write(&init_path, &init).unwrap();
        std::fs::write(&sup_path, &sup).unwrap();

        for path in [&init_path, &sup_path] {
            assert!(
                Command::new("sh")
                    .arg("-n")
                    .arg(path)
                    .status()
                    .unwrap()
                    .success()
            );
            if !shellcheck {
                continue;
            }
            let out = Command::new("shellcheck")
                .arg(path)
                .output()
                .expect("failed to run shellcheck");
            assert!(
                out.status.success(),
                "shellcheck failed on {}:\n{}\n{}",
                path.display(),
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }

    /// Fails, rather than hangs, if `done` does not come true.
    fn wait_until(done: impl Fn() -> bool) {
        for _ in 0..600 {
            if done() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("the fake node did not start, or was not recorded, within 30s");
    }

    /// Whether `pid`, not our child, ends within a few seconds. A killed process
    /// still answers signals until init reaps it.
    fn gone(pid: i32) -> bool {
        (0..100).any(|_| {
            // SAFETY: signal 0 only probes existence.
            let alive = unsafe { libc::kill(pid, 0) == 0 };
            if alive {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            !alive
        })
    }

    /// Runs the supervisor over a fake node whose first run exits with a given
    /// status after a given time and whose second exits 43, which ends it.
    struct Policy {
        tmp: tempfile::TempDir,
    }

    impl Policy {
        fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            mkdirs(tmp.path(), &["state", "bin", "home"]);
            let rig = Self { tmp };
            // Each `date +%s` is `runtime` seconds after the one before.
            rig.program(
                "bin/date",
                "[ \"$1\" = +%s ] || { echo now; exit 0; }\n\
                 t=$(($(cat \"$D/clock\" 2>/dev/null || echo 1000) + RUNTIME))\n\
                 echo $t >\"$D/clock\"; echo $t\n",
            );
            rig.program("bin/sleep", "echo \"sleep $1\" >>\"$D/log\"\n");
            rig.program(
                "freenet",
                "echo \"$1\" >>\"$D/log\"\n\
                 if [ \"$1\" = update ]; then\n\
                 [ -z \"$HANG\" ] || exec /bin/sleep 60\n\
                 exit \"$UPDATE\"; fi\n\
                 n=$(grep -c network \"$D/log\"); echo \"run $n\" >&2\n\
                 [ \"$n\" -ge 2 ] && exit 43\n\
                 exit \"$NODE\"\n",
            );
            rig
        }

        fn program(&self, name: &str, body: &str) {
            let path = self.tmp.path().join(name);
            let dir = self.tmp.path().display();
            std::fs::write(&path, format!("#!/bin/sh\nD='{dir}'\n{body}")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        fn set(&self, name: &str, value: &str) {
            std::fs::write(self.tmp.path().join("state").join(name), value).unwrap();
        }

        fn get(&self, name: &str) -> String {
            std::fs::read_to_string(self.tmp.path().join("state").join(name))
                .unwrap_or_default()
                .trim()
                .to_string()
        }

        fn command(&self, logs: &Path) -> Command {
            self.command_edited(logs, |script| script)
        }

        fn command_edited(&self, logs: &Path, edit: impl Fn(String) -> String) -> Command {
            let root = self.tmp.path();
            let script = root.join("supervisor.sh");
            let rendered = generate_supervisor_script(
                &root.join("freenet"),
                "alice",
                &root.join("home"),
                &root.join("state").to_string_lossy(),
                &logs.to_string_lossy(),
                1,
                1,
            );
            std::fs::write(&script, edit(rendered)).unwrap();
            let path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
            let mut cmd = Command::new("sh");
            cmd.arg(script)
                .env("PATH", format!("{}:{path}", root.join("bin").display()))
                .env("HANG", "")
                .env("NODE", "1")
                .env("UPDATE", "1")
                .env("RUNTIME", "1");
            cmd
        }

        /// The calls of the node, the updater and the backoff sleeps, in order.
        fn log(&self) -> Vec<String> {
            std::fs::read_to_string(self.tmp.path().join("log"))
                .unwrap_or_default()
                .lines()
                .filter(|line| *line != "sleep 0.1")
                .map(str::to_owned)
                .collect()
        }

        fn run(&self, node: i32, update: i32, runtime: u32) -> Vec<String> {
            for file in ["log", "clock", "state/stand_down"] {
                std::fs::remove_file(self.tmp.path().join(file)).ok();
            }
            let status = self
                .command(&self.tmp.path().join("logs"))
                .env("NODE", node.to_string())
                .env("UPDATE", update.to_string())
                .env("RUNTIME", runtime.to_string())
                .status()
                .unwrap();
            assert!(status.success());
            self.log()
        }
    }

    #[test]
    fn supervisor_failed_update_counts_and_backs_off_exponentially_to_a_ceiling() {
        let rig = Policy::new();
        assert_eq!(
            rig.run(101, 1, 1),
            ["network", "update", "sleep 10", "network"]
        );
        assert_eq!(
            (rig.get("failures"), rig.get("backoff")),
            ("1".into(), "20".into())
        );
        assert_eq!(rig.run(101, 1, 1)[2], "sleep 20");
        assert_eq!(
            (rig.get("failures"), rig.get("backoff")),
            ("2".into(), "40".into())
        );
        rig.set("backoff", "300");
        assert_eq!(rig.run(101, 1, 1)[2], "sleep 300");
        assert_eq!(rig.get("backoff"), "300", "backoff is capped");
        // The stderr of the run before the last is kept, for a panic message.
        let stderr =
            |file: &str| std::fs::read_to_string(rig.tmp.path().join("logs").join(file)).unwrap();
        assert_eq!(stderr("node.stderr.last.1"), "run 1\n");
        assert_eq!(stderr("node.stderr.last"), "run 2\n");
    }

    #[test]
    fn supervisor_gives_up_at_fifty_failures_not_before() {
        let rig = Policy::new();
        rig.set("failures", "48");
        assert_eq!(rig.run(101, 1, 1).last().unwrap(), "network");
        assert_eq!(rig.get("failures"), "49");
        assert_eq!(rig.run(101, 1, 1), ["network", "update"]);
        assert_eq!(rig.get("failures"), "0", "a later start gets a new streak");
        assert!(rig.tmp.path().join("state/stand_down").exists());
    }

    #[test]
    fn supervisor_counts_exit_42_only_when_the_node_barely_ran() {
        // GitHub down or rate-limited must not end supervision of a healthy
        // node: back off, keep the current version, retry.
        let rig = Policy::new();
        rig.set("failures", "49");
        assert_eq!(
            rig.run(42, 1, 100),
            ["network", "update", "sleep 10", "network"]
        );
        assert_eq!(
            (rig.get("failures"), rig.get("backoff")),
            ("49".into(), "20".into())
        );
        // A node that asks for an update at once, with nothing to install,
        // would loop forever if it did not count.
        let rig = Policy::new();
        assert_eq!(
            rig.run(42, 2, 5),
            ["network", "update", "sleep 10", "network"]
        );
        assert_eq!(rig.get("failures"), "1");
    }

    #[test]
    fn supervisor_treats_corrupt_state_as_fresh() {
        let rig = Policy::new();
        rig.set("failures", "x1");
        rig.set("backoff", "");
        assert_eq!(rig.run(101, 1, 1)[2], "sleep 10");
        assert_eq!(rig.get("failures"), "1");
    }

    #[test]
    fn supervisor_bounds_a_hung_updater() {
        let rig = Policy::new();
        let begun = std::time::Instant::now();
        let status = rig
            .command(&rig.tmp.path().join("logs"))
            .env("HANG", "1")
            .status()
            .unwrap();
        assert!(status.success());
        assert!(begun.elapsed() < std::time::Duration::from_secs(30));
        assert_eq!(rig.get("failures"), "1");
    }

    /// A log the account cannot write (left by another account, or its
    /// directory deleted) must not keep the node or the updater from running:
    /// a shell skips a command whose redirection fails.
    #[test]
    fn supervisor_runs_node_and_updater_without_a_writable_log() {
        let rig = Policy::new();
        let not_a_dir = rig.tmp.path().join("file");
        std::fs::write(&not_a_dir, "").unwrap();
        let status = rig.command(&not_a_dir.join("logs")).status().unwrap();
        assert!(status.success());
        assert_eq!(rig.log(), ["network", "update", "sleep 10", "network"]);
    }

    /// A supervisor killed with KILL leaves its node running with nothing to
    /// update it; the next one stops that node, and only that.
    #[test]
    fn supervisor_stops_the_node_a_killed_supervisor_left() {
        let rig = Policy::new();
        rig.program(
            "freenet",
            "mkdir \"$D/held\" 2>/dev/null || exit 43\nwhile :; do /bin/sleep 0.1; done\n",
        );
        let logs = rig.tmp.path().join("logs");
        let mut killed = rig.command(&logs).spawn().unwrap();
        wait_until(|| rig.tmp.path().join("held").exists() && !rig.get("node_pid").is_empty());
        killed.kill().unwrap();
        killed.wait().unwrap();
        let orphan: i32 = rig.get("node_pid").parse().unwrap();
        // SAFETY: signal 0 only probes existence.
        let alive = unsafe { libc::kill(orphan, 0) == 0 };
        assert!(alive, "the node must outlive its supervisor");
        assert!(rig.command(&logs).status().unwrap().success());
        assert!(gone(orphan), "the orphaned node must be stopped");
        assert_eq!(
            rig.get("node_pid"),
            "",
            "an ended node must not be recorded"
        );

        // A reused pid is some other process: leave it alone.
        let mut other = Command::new("/bin/sleep").arg("60").spawn().unwrap();
        std::fs::remove_file(rig.tmp.path().join("state/stand_down")).unwrap();
        rig.set("node_pid", &other.id().to_string());
        assert!(rig.command(&logs).status().unwrap().success());
        let ended = other.try_wait().unwrap();
        other.kill().ok();
        other.wait().unwrap();
        assert!(ended.is_none(), "an unrelated process must not be stopped");
    }

    /// OpenRC kills the supervisor 45s after a stop. A signal that restarted the
    /// drain would put our KILL past that and orphan a wedged node.
    #[test]
    fn supervisor_second_stop_signal_does_not_restart_the_drain() {
        let rig = Policy::new();
        std::fs::remove_file(rig.tmp.path().join("bin/sleep")).unwrap();
        rig.program(
            "freenet",
            "trap '' TERM\n: >\"$D/held\"\nwhile :; do /bin/sleep 0.1; done\n",
        );
        let mut sup = rig
            .command_edited(&rig.tmp.path().join("logs"), |script| {
                assert!(script.contains("\nDRAIN_SECS=1\n"));
                script.replace("\nDRAIN_SECS=1\n", "\nDRAIN_SECS=6\n")
            })
            .spawn()
            .unwrap();
        wait_until(|| rig.tmp.path().join("held").exists());
        let begun = std::time::Instant::now();
        // SAFETY: `sup` has not been waited on yet.
        let stop = |sup: &std::process::Child| unsafe {
            libc::kill(sup.id() as i32, libc::SIGTERM);
        };
        stop(&sup);
        std::thread::sleep(std::time::Duration::from_secs(5));
        stop(&sup);
        assert!(sup.wait().unwrap().success());
        // About 6s; 11s or more if the second signal started over.
        let elapsed = begun.elapsed();
        assert!(elapsed < std::time::Duration::from_secs(9), "{elapsed:?}");
    }

    #[test]
    fn supervisor_stop_just_as_a_backoff_begins_ends_it() {
        let rig = Policy::new();
        std::fs::remove_file(rig.tmp.path().join("bin/sleep")).unwrap();
        rig.set("backoff", "60");
        let begun = std::time::Instant::now();
        let status = rig
            .command_edited(&rig.tmp.path().join("logs"), |script| {
                let recorded = "    sleep_pid=$!\n";
                assert!(script.contains(recorded));
                script.replace(recorded, &format!("    kill -TERM $$\n{recorded}"))
            })
            .status()
            .unwrap();
        assert!(status.success());
        assert!(begun.elapsed() < std::time::Duration::from_secs(30));
        assert_eq!(rig.log(), ["network", "update"]);
    }

    /// `service uninstall` keeps the logs, so installing again for another
    /// account finds files that account cannot write.
    #[test]
    fn start_pre_removes_files_of_another_account_only() {
        let tmp = tempfile::tempdir().unwrap();
        mkdirs(tmp.path(), &["state", "logs"]);
        let me = Command::new("id").arg("-un").output().unwrap().stdout;
        let me = String::from_utf8(me).unwrap().trim().to_string();
        let files = [
            "state/failures",
            "state/backoff",
            "state/node_pid",
            "logs/supervisor.log",
            "logs/supervisor.log.1",
            "logs/node.stderr.last",
            "logs/node.stderr.last.1",
        ];
        let start_pre = |account: &str| {
            for file in files {
                std::fs::write(tmp.path().join(file), "x").unwrap();
            }
            let init = tmp.path().join("init");
            let script = generate_init_script(
                Path::new("/sup"),
                account,
                &tmp.path().join("state").to_string_lossy(),
                &tmp.path().join("logs").to_string_lossy(),
            );
            std::fs::write(&init, script).unwrap();
            let status = Command::new("sh")
                .args(["-c", "checkpath() { :; }; . \"$1\"; start_pre", "_"])
                .arg(&init)
                .status()
                .unwrap();
            assert!(status.success());
            files
                .iter()
                .filter(|file| tmp.path().join(file).exists())
                .count()
        };
        assert_eq!(start_pre(&me), files.len());
        assert_eq!(start_pre("no-such-account"), 0);
    }

    #[test]
    fn supervisor_stands_down_on_exit_43_and_skips_when_stand_down_present() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let logs = tmp.path().join("logs");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let calls = tmp.path().join("calls.log");
        let fake_bin = tmp.path().join("fake-freenet");
        std::fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\necho \"$1 sup=${{FREENET_SUPERVISED:-}} fast=${{FREENET_SYSTEMD_FAST_CRASH:-}} home=$HOME user=$USER xdg=${{XDG_CONFIG_HOME:-}}\" >>'{}'\nexit 43\n",
                calls.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup = tmp.path().join("supervisor.sh");
        std::fs::write(
            &sup,
            generate_supervisor_script(
                &fake_bin,
                "alice",
                &home,
                &state.to_string_lossy(),
                &logs.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();

        let status = Command::new("sh")
            .arg(&sup)
            .env("XDG_CONFIG_HOME", "/root/.config")
            .status()
            .unwrap();
        assert!(status.success());
        assert!(
            state.join("stand_down").is_file(),
            "exit 43 must write stand_down"
        );
        let recorded = std::fs::read_to_string(&calls).unwrap();
        assert_eq!(
            recorded.lines().count(),
            1,
            "must not run updater on exit 43: {recorded}"
        );
        assert!(recorded.contains("network sup=1 fast=1"));
        assert!(recorded.contains("xdg="));
        assert!(!recorded.contains("/root/.config"));

        // Respawn while stand_down exists exits 0 immediately without launching node.
        let status2 = Command::new("sh").arg(&sup).status().unwrap();
        assert!(status2.success());
        assert_eq!(
            std::fs::read_to_string(&calls).unwrap().lines().count(),
            1,
            "stand_down must prevent respawn from starting node"
        );
    }

    #[test]
    fn supervisor_applies_exit_42_update_and_restarts_node() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let logs = tmp.path().join("logs");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let calls = tmp.path().join("calls.log");
        let updated_flag = tmp.path().join("updated");
        let fake_bin = tmp.path().join("fake-freenet");
        std::fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\n\
                 echo \"$1 post=${{FREENET_POST_STOP_EXIT_CODE-unset}}\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then\n\
                     if [ -f '{flag}' ]; then\n\
                         exit 43\n\
                     fi\n\
                     exit 42\n\
                 fi\n\
                 if [ \"$1\" = \"update\" ]; then\n\
                     : >'{flag}'\n\
                     exit 0\n\
                 fi\n\
                 exit 1\n",
                calls = calls.display(),
                flag = updated_flag.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup = tmp.path().join("supervisor.sh");
        std::fs::write(
            &sup,
            generate_supervisor_script(
                &fake_bin,
                "alice",
                &home,
                &state.to_string_lossy(),
                &logs.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();

        let status = Command::new("sh").arg(&sup).status().unwrap();
        assert!(status.success());
        let lines: Vec<String> = std::fs::read_to_string(&calls)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            lines,
            vec!["network post=unset", "update post=42", "network post=unset"]
        );
    }

    #[test]
    fn supervisor_checks_for_a_release_once_before_giving_up_on_exit_47_only() {
        // 1. The 50th exit 47 in a row runs one update with the post-stop
        // variable present but EMPTY (#6842, as runit.rs); a release that went
        // in gets a fresh streak.
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let logs = tmp.path().join("logs");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(&state).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(state.join("failures"), "49\n").unwrap();

        let calls = tmp.path().join("calls.log");
        let hotfixed = tmp.path().join("hotfixed");
        let fake_bin = tmp.path().join("fake-freenet");
        std::fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\n\
                 echo \"$1 post=${{FREENET_POST_STOP_EXIT_CODE-unset}}\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then\n\
                     if [ -f '{flag}' ]; then exit 43; fi\n\
                     exit 47\n\
                 fi\n\
                 if [ \"$1\" = \"update\" ]; then\n\
                     : >'{flag}'\n\
                     exit 0\n\
                 fi\n",
                calls = calls.display(),
                flag = hotfixed.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup = tmp.path().join("supervisor.sh");
        std::fs::write(
            &sup,
            generate_supervisor_script(
                &fake_bin,
                "alice",
                &home,
                &state.to_string_lossy(),
                &logs.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();

        assert!(Command::new("sh").arg(&sup).status().unwrap().success());
        let lines: Vec<String> = std::fs::read_to_string(&calls)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            lines,
            vec!["network post=unset", "update post=", "network post=unset"]
        );
        assert_eq!(
            std::fs::read_to_string(state.join("failures"))
                .unwrap()
                .trim(),
            "0"
        );

        // 2. With nothing newer (exit 2) it checks once and stands down.
        let calls2 = tmp.path().join("calls2.log");
        std::fs::remove_file(state.join("stand_down")).unwrap();
        std::fs::write(state.join("failures"), "49\n").unwrap();
        std::fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\n\
                 echo \"$1 post=${{FREENET_POST_STOP_EXIT_CODE-unset}}\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then exit 47; fi\n\
                 exit 2\n",
                calls = calls2.display(),
            ),
        )
        .unwrap();
        assert!(Command::new("sh").arg(&sup).status().unwrap().success());
        let lines2: Vec<String> = std::fs::read_to_string(&calls2)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines2, vec!["network post=unset", "update post="]);
        assert!(state.join("stand_down").is_file());

        // 3. A crash ran the updater for its own exit already, so the cap does
        // not run it again.
        let calls3 = tmp.path().join("calls3.log");
        std::fs::remove_file(state.join("stand_down")).unwrap();
        std::fs::write(state.join("failures"), "49\n").unwrap();
        std::fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\n\
                 echo \"$1 post=${{FREENET_POST_STOP_EXIT_CODE-unset}}\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then exit 101; fi\n\
                 exit 2\n",
                calls = calls3.display(),
            ),
        )
        .unwrap();
        assert!(Command::new("sh").arg(&sup).status().unwrap().success());
        let lines3: Vec<String> = std::fs::read_to_string(&calls3)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines3, vec!["network post=unset", "update post=101"]);
        assert!(state.join("stand_down").is_file());

        // 4. Below the cap, exit 47 backs off without the updater, and a fast
        // clean exit at the cap gives up without it.
        for (code, failures) in [(47, "5"), (0, "49")] {
            let calls4 = tmp.path().join(format!("calls4-{code}.log"));
            std::fs::remove_file(state.join("stand_down")).unwrap();
            std::fs::write(state.join("failures"), failures).unwrap();
            std::fs::write(state.join("backoff"), "0").unwrap();
            std::fs::write(
                &fake_bin,
                format!(
                    "#!/bin/sh\n\
                     echo \"$1\" >>'{calls}'\n\
                     [ \"$(wc -l <'{calls}')\" -ge 2 ] && exit 43\n\
                     exit {code}\n",
                    calls = calls4.display(),
                ),
            )
            .unwrap();
            assert!(Command::new("sh").arg(&sup).status().unwrap().success());
            let seen = std::fs::read_to_string(&calls4).unwrap();
            assert!(!seen.contains("update"), "exit {code}: {seen}");
            // The cap, not the 43 of a second run, must end the last case.
            let runs = if code == 0 { 1 } else { 2 };
            assert_eq!(seen.lines().count(), runs, "exit {code}: {seen}");
            assert!(state.join("stand_down").is_file());
        }
    }

    #[test]
    fn supervisor_forwards_sigterm_escalates_wedged_node_to_sigkill_and_interrupts_backoff() {
        // 1. Wedged node ignoring SIGTERM is escalated to SIGKILL after drain_secs=1,
        // leaving zero orphan child processes and never running the updater on stop.
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let logs = tmp.path().join("logs");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let node_pid_file = tmp.path().join("node.pid");
        let calls = tmp.path().join("calls.log");
        let fake_bin = tmp.path().join("fake-freenet");
        std::fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\n\
                 echo \"$1\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then\n\
                     trap '' TERM\n\
                     echo $$ >'{pid_file}'\n\
                     while :; do sleep 1; done\n\
                 fi\n",
                calls = calls.display(),
                pid_file = node_pid_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup = tmp.path().join("supervisor.sh");
        std::fs::write(
            &sup,
            generate_supervisor_script(
                &fake_bin,
                "alice",
                &home,
                &state.to_string_lossy(),
                &logs.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();

        let mut child = Command::new("sh").arg(&sup).spawn().unwrap();
        let mut node_pid: Option<i32> = None;
        for _ in 0..50 {
            if let Ok(s) = std::fs::read_to_string(&node_pid_file) {
                if let Ok(p) = s.trim().parse::<i32>() {
                    node_pid = Some(p);
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let node_pid = node_pid.expect("fake node must write its PID");
        // SAFETY: `child` has not been waited on yet, so `child.id()` is a valid live PID.
        unsafe {
            libc::kill(child.id() as i32, libc::SIGTERM);
        }
        let start = std::time::Instant::now();
        let exit_status = child.wait().unwrap();
        assert!(exit_status.success(), "supervisor must exit 0 on SIGTERM");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(6),
            "supervisor must escalate to SIGKILL after 1s drain"
        );
        // Verify wedged node process is dead (kill(pid, 0) == -1 / ESRCH).
        // SAFETY: `kill(pid, 0)` performs an existence/permission probe without sending a signal.
        let alive = unsafe { libc::kill(node_pid, 0) == 0 };
        assert!(
            !alive,
            "wedged node PID {node_pid} must not remain orphaned"
        );
        assert_eq!(
            std::fs::read_to_string(&calls).unwrap().trim(),
            "network",
            "updater must not run on requested stop"
        );

        // 2. SIGTERM during a long backoff sleep interrupts immediately, not after 120s.
        let state2 = tmp.path().join("state2");
        let logs2 = tmp.path().join("logs2");
        std::fs::create_dir_all(&state2).unwrap();
        std::fs::write(state2.join("backoff"), "120\n").unwrap();
        std::fs::write(
            &fake_bin,
            "#!/bin/sh\n\
             if [ \"$1\" = \"network\" ]; then exit 47; fi\n\
             exit 2\n",
        )
        .unwrap();
        let sup2 = tmp.path().join("supervisor2.sh");
        std::fs::write(
            &sup2,
            generate_supervisor_script(
                &fake_bin,
                "alice",
                &home,
                &state2.to_string_lossy(),
                &logs2.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();
        let mut child2 = Command::new("sh").arg(&sup2).spawn().unwrap();
        let sup_log2 = logs2.join("supervisor.log");
        let mut entered_backoff = false;
        for _ in 0..50 {
            if std::fs::read_to_string(&sup_log2).is_ok_and(|s| s.contains("restarting in 120s")) {
                entered_backoff = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert!(entered_backoff, "supervisor must enter 120s backoff");
        let t0 = std::time::Instant::now();
        // SAFETY: `child2` has not been waited on yet, so `child2.id()` is a valid live PID.
        unsafe {
            libc::kill(child2.id() as i32, libc::SIGTERM);
        }
        assert!(child2.wait().unwrap().success());
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(10),
            "SIGTERM must interrupt 120s backoff immediately, took {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn supervisor_rotates_log_at_one_mib() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let logs = tmp.path().join("logs");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(&logs).unwrap();
        std::fs::create_dir_all(&home).unwrap();

        // Pre-seed supervisor.log just over 1 MiB.
        let big = vec![b'x'; 1_048_600];
        std::fs::write(logs.join("supervisor.log"), &big).unwrap();

        let fake_bin = tmp.path().join("fake-freenet");
        std::fs::write(&fake_bin, "#!/bin/sh\nexit 43\n").unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup = tmp.path().join("supervisor.sh");
        std::fs::write(
            &sup,
            generate_supervisor_script(
                &fake_bin,
                "alice",
                &home,
                &state.to_string_lossy(),
                &logs.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();

        assert!(Command::new("sh").arg(&sup).status().unwrap().success());
        assert_eq!(
            std::fs::metadata(logs.join("supervisor.log.1"))
                .unwrap()
                .len(),
            1_048_600
        );
        let new_log = std::fs::read_to_string(logs.join("supervisor.log")).unwrap();
        assert!(new_log.contains("another Freenet node is already running"));
        assert!(new_log.len() < 1024);
    }

    #[test]
    fn template_rendering_is_single_pass_and_init_pins_stand_down_contract() {
        let init = generate_init_script(
            Path::new("/etc/freenet/openrc-supervisor"),
            "alice",
            STATE_DIR,
            LOG_DIR,
        );
        assert!(init.contains(r#"supervisor="supervise-daemon""#));
        assert!(init.contains(r#"retry="TERM/45/KILL/5""#));
        assert!(init.contains("respawn_max=1"));
        assert!(
            init.contains("rm -f /run/freenet-openrc/stand_down")
                || init.contains("rm -f '/run/freenet-openrc'/stand_down"),
            "start_pre must clear stand_down so start/restart recovers: {init}"
        );

        // Single-pass template substitution: `@STATE@` or `@LOG_DIR@` inside a path
        // must not be expanded by a subsequent `.replace(...)`.
        let tricky_home = Path::new("/home/alice/@STATE@/@LOG_DIR@");
        let sup = generate_supervisor_script(
            Path::new("/opt/@HOME@/freenet"),
            "alice",
            tricky_home,
            STATE_DIR,
            LOG_DIR,
            UPDATER_TIMEOUT_SECS,
            DRAIN_SECS,
        );
        assert!(
            sup.contains("HOME='/home/alice/@STATE@/@LOG_DIR@'"),
            "home path containing @TOKEN@ was corrupted by multi-pass replace:\n{sup}"
        );
        assert!(
            sup.contains("BINARY='/opt/@HOME@/freenet'"),
            "binary path containing @HOME@ was corrupted by multi-pass replace:\n{sup}"
        );
    }

    #[test]
    fn supervisor_closes_pre_spawn_sigterm_race_and_stops_mid_updater() {
        let tmp = tempfile::tempdir().unwrap();

        // 1. SIGTERM arriving during `started=$(date +%s)` BEFORE `node_pid=$!` must
        // not lose the stop signal and leave `wait "$node_pid"` hanging on a newly spawned node.
        let state1 = tmp.path().join("state1");
        let logs1 = tmp.path().join("logs1");
        let home1 = tmp.path().join("home1");
        let shim_dir = tmp.path().join("shim-bin");
        std::fs::create_dir_all(&home1).unwrap();
        std::fs::create_dir_all(&shim_dir).unwrap();

        let sup_pid_file = tmp.path().join("sup.pid");
        let node_pid_file = tmp.path().join("race-node.pid");
        let date_fired = tmp.path().join("date.fired");

        let fake_date = shim_dir.join("date");
        std::fs::write(
            &fake_date,
            format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"+%s\" ] && [ ! -f '{fired}' ] && [ -f '{sup_pid}' ]; then\n\
                     : >'{fired}'\n\
                     kill -TERM \"$(cat '{sup_pid}')\" 2>/dev/null || :\n\
                     sleep 0.1 2>/dev/null || :\n\
                 fi\n\
                 exec /bin/date \"$@\"\n",
                fired = date_fired.display(),
                sup_pid = sup_pid_file.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_date, std::fs::Permissions::from_mode(0o755)).unwrap();

        let fake_bin1 = tmp.path().join("fake-freenet-race");
        std::fs::write(
            &fake_bin1,
            format!(
                "#!/bin/sh\n\
                 echo $$ >'{npid}'\n\
                 exec sleep 60\n",
                npid = node_pid_file.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin1, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup1 = tmp.path().join("sup-race.sh");
        let rendered1 = generate_supervisor_script(
            &fake_bin1,
            "alice",
            &home1,
            &state1.to_string_lossy(),
            &logs1.to_string_lossy(),
            5,
            1,
        );
        let instrumented1 = rendered1.replacen(
            "#!/bin/sh\n",
            &format!("#!/bin/sh\necho $$ >'{}'\n", sup_pid_file.display()),
            1,
        );
        std::fs::write(&sup1, instrumented1).unwrap();

        let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
        let race_t0 = std::time::Instant::now();
        let status1 = Command::new("sh")
            .arg(&sup1)
            .env("PATH", format!("{}:{orig_path}", shim_dir.display()))
            .status()
            .unwrap();
        assert!(
            status1.success(),
            "supervisor must exit 0 on pre-spawn SIGTERM"
        );
        assert!(date_fired.exists(), "fake date shim must have sent SIGTERM");
        assert!(
            race_t0.elapsed() < std::time::Duration::from_secs(20),
            "pre-spawn SIGTERM raced and hung waiting on node (took {:?})",
            race_t0.elapsed()
        );
        if let Ok(s) = std::fs::read_to_string(&node_pid_file) {
            if let Ok(npid) = s.trim().parse::<i32>() {
                // SAFETY: `kill(pid, 0)` probes process existence without sending a signal.
                let alive = unsafe { libc::kill(npid, 0) == 0 };
                assert!(
                    !alive,
                    "spawned node {npid} must be drained on pre-spawn SIGTERM"
                );
            }
        }

        // 2. SIGINT arriving while `freenet update` is running mid-flight must terminate
        // the wedged updater after DRAIN_SECS=1 and exit 0 without restarting the node.
        let state2 = tmp.path().join("state2");
        let logs2 = tmp.path().join("logs2");
        let home2 = tmp.path().join("home2");
        std::fs::create_dir_all(&home2).unwrap();
        let upd_pid_file = tmp.path().join("updater.pid");
        let calls2 = tmp.path().join("calls2.log");
        let fake_bin2 = tmp.path().join("fake-freenet-upd");
        std::fs::write(
            &fake_bin2,
            format!(
                "#!/bin/sh\n\
                 echo \"$1\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then exit 1; fi\n\
                 if [ \"$1\" = \"update\" ]; then\n\
                     trap '' TERM\n\
                     echo $$ >'{upid}'\n\
                     sleep 30\n\
                 fi\n",
                calls = calls2.display(),
                upid = upd_pid_file.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin2, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup2 = tmp.path().join("sup-upd.sh");
        std::fs::write(
            &sup2,
            generate_supervisor_script(
                &fake_bin2,
                "alice",
                &home2,
                &state2.to_string_lossy(),
                &logs2.to_string_lossy(),
                30,
                1,
            ),
        )
        .unwrap();
        let mut child2 = Command::new("sh").arg(&sup2).spawn().unwrap();
        let mut upid: Option<i32> = None;
        for _ in 0..50 {
            if let Ok(s) = std::fs::read_to_string(&upd_pid_file) {
                if let Ok(p) = s.trim().parse::<i32>() {
                    upid = Some(p);
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let upid = upid.expect("updater must write its PID");
        // SAFETY: `child2` has not been waited on yet.
        unsafe {
            libc::kill(child2.id() as i32, libc::SIGINT);
        }
        let upd_t0 = std::time::Instant::now();
        assert!(child2.wait().unwrap().success());
        assert!(
            upd_t0.elapsed() < std::time::Duration::from_secs(15),
            "mid-updater SIGINT must escalate and exit promptly"
        );
        assert!(gone(upid), "wedged updater {upid} must be dead");
        let call_lines: Vec<String> = std::fs::read_to_string(&calls2)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(call_lines, vec!["network", "update"]);
    }

    #[test]
    fn supervisor_handles_fast_signal_exit_healthy_reset_and_exit_42_outcomes() {
        let tmp = tempfile::tempdir().unwrap();

        // 1. A fast stop signal (143) counts as a failure but never runs the
        // updater, so the 50th in a row gives up (as runit.rs).
        let state1 = tmp.path().join("state1");
        let logs1 = tmp.path().join("logs1");
        let home1 = tmp.path().join("home1");
        std::fs::create_dir_all(&state1).unwrap();
        std::fs::create_dir_all(&home1).unwrap();
        std::fs::write(state1.join("failures"), "49\n").unwrap();
        let calls1 = tmp.path().join("calls1.log");
        let flag1 = tmp.path().join("updated1");
        let fake_bin1 = tmp.path().join("fake-freenet-sig");
        std::fs::write(
            &fake_bin1,
            format!(
                "#!/bin/sh\n\
                 echo \"$1 post=${{FREENET_POST_STOP_EXIT_CODE-unset}}\" >>'{calls}'\n\
                 if [ \"$1\" = \"network\" ]; then\n\
                     if [ -f '{flag}' ]; then exit 43; fi\n\
                     exit 143\n\
                 fi\n\
                 if [ \"$1\" = \"update\" ]; then\n\
                     : >'{flag}'\n\
                     exit 0\n\
                 fi\n",
                calls = calls1.display(),
                flag = flag1.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin1, std::fs::Permissions::from_mode(0o755)).unwrap();
        let sup1 = tmp.path().join("sup1.sh");
        std::fs::write(
            &sup1,
            generate_supervisor_script(
                &fake_bin1,
                "alice",
                &home1,
                &state1.to_string_lossy(),
                &logs1.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();
        assert!(Command::new("sh").arg(&sup1).status().unwrap().success());
        let lines1: Vec<String> = std::fs::read_to_string(&calls1)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines1, vec!["network post=unset"]);
        assert!(state1.join("stand_down").is_file());
        assert_eq!(
            std::fs::read_to_string(state1.join("failures"))
                .unwrap()
                .trim(),
            "0"
        );

        // 2. Healthy runtime (>= MIN_HEALTHY_RUNTIME) resets failure streak & backoff;
        //    exit 42 with ALREADY_UP_TO_DATE (2) after >= MIN_FAST_CRASH_RUNTIME restarts cleanly.
        let state2 = tmp.path().join("state2");
        let logs2 = tmp.path().join("logs2");
        let home2 = tmp.path().join("home2");
        let shim2 = tmp.path().join("shim2");
        std::fs::create_dir_all(&state2).unwrap();
        std::fs::create_dir_all(&home2).unwrap();
        std::fs::create_dir_all(&shim2).unwrap();
        std::fs::write(state2.join("failures"), "12\n").unwrap();
        std::fs::write(state2.join("backoff"), "160\n").unwrap();

        let clock_file = tmp.path().join("fake.clock");
        std::fs::write(&clock_file, "1000\n").unwrap();
        let fake_date2 = shim2.join("date");
        std::fs::write(
            &fake_date2,
            format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"+%s\" ]; then\n\
                     t=$(cat '{clk}')\n\
                     echo \"$((t + 400))\" >'{clk}'\n\
                     echo \"$t\"\n\
                     exit 0\n\
                 fi\n\
                 exec /bin/date \"$@\"\n",
                clk = clock_file.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_date2, std::fs::Permissions::from_mode(0o755)).unwrap();

        let step_file = tmp.path().join("step");
        let fake_bin2 = tmp.path().join("fake-freenet-42");
        std::fs::write(
            &fake_bin2,
            format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"network\" ]; then\n\
                     if [ ! -f '{step}' ]; then\n\
                         : >'{step}'\n\
                         exit 42\n\
                     fi\n\
                     exit 43\n\
                 fi\n\
                 if [ \"$1\" = \"update\" ]; then\n\
                     exit 2\n\
                 fi\n",
                step = step_file.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin2, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup2 = tmp.path().join("sup2.sh");
        std::fs::write(
            &sup2,
            generate_supervisor_script(
                &fake_bin2,
                "alice",
                &home2,
                &state2.to_string_lossy(),
                &logs2.to_string_lossy(),
                5,
                1,
            ),
        )
        .unwrap();
        let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
        assert!(
            Command::new("sh")
                .arg(&sup2)
                .env("PATH", format!("{}:{orig_path}", shim2.display()))
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(
            std::fs::read_to_string(state2.join("failures"))
                .unwrap()
                .trim(),
            "0",
            "healthy runtime >= 300s must reset failures streak to 0"
        );
        assert_eq!(
            std::fs::read_to_string(state2.join("backoff"))
                .unwrap()
                .trim(),
            "10",
            "healthy runtime + exit 42 up-to-date must reset backoff to 10"
        );
        let sup_log2 = std::fs::read_to_string(logs2.join("supervisor.log")).unwrap();
        assert!(sup_log2.contains("exit 42 with nothing to update; restarting"));
    }

    #[test]
    fn remove_with_aborts_and_keeps_init_script_when_rc_service_stop_fails() {
        let (tmp, layout) = make_openrc_root();
        let exe = Path::new("/home/alice/.local/bin/freenet");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        install_files(&layout, exe, "alice", &home).unwrap();

        let failing_rc_service = tmp.path().join("failing-rc-service.sh");
        std::fs::write(&failing_rc_service, "#!/bin/sh\nexit 1\n").unwrap();
        let fake_rc_update = tmp.path().join("noop-rc-update.sh");
        std::fs::write(&fake_rc_update, "#!/bin/sh\nexit 0\n").unwrap();
        let rc_svc_str = failing_rc_service.to_string_lossy().into_owned();
        let rc_upd_str = fake_rc_update.to_string_lossy().into_owned();
        let rc_svc = ["sh", rc_svc_str.as_str()];
        let rc_upd = ["sh", rc_upd_str.as_str()];

        let err = remove_with(&layout, &rc_svc, &rc_upd, true)
            .expect_err("remove_with must fail when rc-service stop exits non-zero");
        assert!(
            err.to_string().contains("Failed to stop"),
            "unexpected error: {err:#}"
        );
        assert!(
            layout.init_script.is_file(),
            "init script must remain in place when stop fails so OpenRC can still stop the daemon"
        );
    }

    #[test]
    fn control_commands_require_root_and_delegate_to_rc_service_and_remove_safely() {
        let (tmp, layout) = make_openrc_root();
        let exe = Path::new("/home/alice/.local/bin/freenet");
        let home = tmp.path().join("home");
        let user_logs = home.join(".local/state/freenet");
        std::fs::create_dir_all(&user_logs).unwrap();

        let rc_log = tmp.path().join("rc.log");
        let fake_rc_service = tmp.path().join("fake-rc-service.sh");
        std::fs::write(
            &fake_rc_service,
            format!(
                "#!/bin/sh\necho \"rc-service $*\" >>'{}'\nexit 0\n",
                rc_log.display()
            ),
        )
        .unwrap();
        let fake_rc_update = tmp.path().join("fake-rc-update.sh");
        std::fs::write(
            &fake_rc_update,
            format!(
                "#!/bin/sh\necho \"rc-update $*\" >>'{}'\nexit 0\n",
                rc_log.display()
            ),
        )
        .unwrap();
        let rc_svc_str = fake_rc_service.to_string_lossy().into_owned();
        let rc_upd_str = fake_rc_update.to_string_lossy().into_owned();
        let rc_svc = ["sh", rc_svc_str.as_str()];
        let rc_upd = ["sh", rc_upd_str.as_str()];

        // Removing when not installed returns Ok(false) and leaves foreign init script untouched.
        std::fs::write(&layout.init_script, "#!/sbin/openrc-run\n# foreign\n").unwrap();
        assert!(!remove_with(&layout, &rc_svc, &rc_upd, true).unwrap());
        assert!(layout.init_script.exists());
        std::fs::remove_file(&layout.init_script).unwrap();

        // Install runs rc-update -u and starts the service on first install.
        install_with(&layout, exe, "alice", &home, &user_logs, &rc_svc, &rc_upd).unwrap();
        assert!(layout.installed());

        // Installing again rewrites the files and does not start the service.
        install_with(&layout, exe, "alice", &home, &user_logs, &rc_svc, &rc_upd).unwrap();

        // Non-root control commands fail with sudo hint.
        assert!(
            start_with(&layout, &rc_svc, false)
                .unwrap_err()
                .to_string()
                .contains("needs root")
        );
        assert!(
            stop_with(&layout, &rc_svc, false)
                .unwrap_err()
                .to_string()
                .contains("needs root")
        );
        assert!(
            restart_with(&layout, &rc_svc, false)
                .unwrap_err()
                .to_string()
                .contains("needs root")
        );
        assert!(
            remove_with(&layout, &rc_svc, &rc_upd, false)
                .unwrap_err()
                .to_string()
                .contains("needs root")
        );

        // Root control commands delegate to rc-service.
        start_with(&layout, &rc_svc, true).unwrap();
        stop_with(&layout, &rc_svc, true).unwrap();
        restart_with(&layout, &rc_svc, true).unwrap();
        assert!(remove_with(&layout, &rc_svc, &rc_upd, true).unwrap());
        assert!(!layout.installed());
        assert!(!layout.init_script.exists());
        assert!(!layout.supervisor_script.exists());
        assert!(layout.enable_link().symlink_metadata().is_err());

        let logged: Vec<String> = std::fs::read_to_string(&rc_log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            logged,
            vec![
                "rc-update -u",
                "rc-service freenet start",
                "rc-update -u",
                "rc-service freenet start",
                "rc-service --ifstarted freenet stop",
                "rc-service freenet restart",
                "rc-service --ifstarted freenet stop",
                "rc-update -u",
            ]
        );
    }
}
