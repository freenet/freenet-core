//! runit service for Linux hosts that systemd did not boot (Void Linux,
//! Artix with runit, Debian with runit-init), #5125.
//!
//! `freenet service install --system` on such a host writes a runit service
//! directory instead of a systemd unit:
//!
//! * `run` starts `freenet network` as the service account (`chpst -u`), with
//!   `FREENET_SUPERVISED=1` so the node knows a supervisor applies its update
//!   exit (#4580). runsv restarts it whenever it exits, like `Restart=always`.
//! * `finish` runs after every exit, before runsv restarts `run`. It is the
//!   counterpart of the unit's `ExecStopPost`: every exit except 0, 43, 47 and
//!   a stop signal runs `freenet update` with the stop status in
//!   `FREENET_POST_STOP_EXIT_CODE`, so the 42 update exit is applied and
//!   crash-loop rollback (#4073) still counts crashes. A run of 47s reaching
//!   the give-up cap runs `freenet update` once first, with the stop status
//!   variable empty (a 47 in it makes the updater skip the check), so a release
//!   that itself causes the 47 does not strand the node (#6842). Like the unit, and
//!   unlike the macOS and Windows run wrapper's `crash_update_due` schedule,
//!   it runs the updater after every such exit. It also carries the restart
//!   backoff and the give-up cap that systemd's `RestartSec` /
//!   `RestartMaxDelaySec` and `StartLimit*` provide, following the macOS
//!   launchd wrapper (`generate_wrapper_script`, service/macos.rs).
//! * `log/run` sends the node's stdout/stderr and `finish`'s messages to
//!   `svlogd` in `/var/log/freenet`.
//!
//! The service is enabled by a symlink in runsvdir's scan directory
//! (`/var/service` on Void), which also starts it within about five seconds.
//!
//! Known divergences from the systemd unit, each deliberate:
//!
//! * No orphan pre-flight (`ORPHAN_REAP_PREFLIGHT`, #3967). runsv `exec`s the
//!   node as its direct child, so a restart cannot leave a node behind the way a
//!   shell wrapper can. A node started outside the service still makes the
//!   service node exit 43, and the service then stands down, as the unit's
//!   `RestartPreventExitStatus=43` does.
//! * No `MemoryMax` / `CPUQuota`: runit has no cgroup limits, and `chpst -m`
//!   limits address space, which a Rust node with large virtual mappings would
//!   trip long before it used real memory. Only the open-file limit is set,
//!   to the unit's `LimitNOFILE=65536`.
//! * `freenet update` does not rewrite these files the way it refreshes the
//!   systemd unit (#4287). Re-running `freenet service install --system`
//!   rewrites them.
//! * An exit while a stop is pending (`sv down`) skips the updater, so a crash
//!   racing an operator's stop is not counted. The unit's `ExecStopPost` still
//!   runs then; here it would hold up the stop for as long as the update takes.
//! * `chpst -u` drops the account's supplementary groups; systemd's `User=`
//!   keeps them.
//! * No `INVOCATION_ID`, so the #6700 record of which version stopped is not
//!   written, and a crash after a manual update counts against the new
//!   version, as under the macOS and Windows wrappers.
//! * Void's shutdown (`sv force-stop` with a 7s wait) kills the node before
//!   its 30s drain ends; `finish` sees the stop and counts nothing.
//! * A failed update after exit 42 from a healthy node backs off but never
//!   counts toward the give-up cap, as 42 never trips systemd's start limit.
//! * `freenet uninstall --purge` finds the service user from the `run`
//!   script's `SERVICE_USER=` before removing it, falling back to `SUDO_USER`.
//!
//! Tested on Void Linux (runsvdir with `/var/service`). The Artix
//! (`/run/runit/service`, `/etc/runit/sv`) and Debian (`/etc/service`) layouts
//! follow their distributions' documentation but have not been run.

use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};

const SERVICE_NAME: &str = "freenet";

/// Where runit distributions keep service definitions, relative to `/`, in
/// order of preference: Void and Debian use `/etc/sv`, Artix `/etc/runit/sv`.
const SERVICE_BASE_DIRS: &[&str] = &["etc/sv", "etc/runit/sv"];

/// The directory runsvdir scans for enabled services, relative to `/`: Void
/// uses `/var/service`, Artix `/run/runit/service`, Debian's runit-init
/// `/etc/service`, and the original runit layout `/service`.
const SCAN_DIRS: &[&str] = &["var/service", "run/runit/service", "etc/service", "service"];

/// Restart bookkeeping shared by `run` and `finish` (start time, consecutive
/// failures, current backoff). Under `/run` so a reboot starts it fresh.
pub(crate) const STATE_DIR: &str = "/run/freenet-runit";

/// runit's runtime directory, a tmpfs, where runsv keeps service state.
const RUNIT_RUN_DIR: &str = "/run/runit";

/// Where `log/run` keeps the svlogd log of the node's stdout and stderr.
const SVLOGD_DIR: &str = "/var/log/freenet";

/// Where the runit service lives on this host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunitLayout {
    /// The service definition directory, e.g. `/etc/sv/freenet`.
    pub(crate) service_dir: PathBuf,
    /// runsvdir's scan directory, e.g. `/var/service`, if one exists.
    pub(crate) scan_dir: Option<PathBuf>,
}

impl RunitLayout {
    /// The symlink in the scan directory that enables the service.
    fn enable_link(&self) -> Option<PathBuf> {
        self.scan_dir.as_ref().map(|d| d.join(SERVICE_NAME))
    }

    /// Whether there is a service, including one the user wrote, which the
    /// `freenet service` commands control too.
    pub(crate) fn installed(&self) -> bool {
        self.service_dir.join("run").is_file()
    }

    /// Whether something other than `freenet service install` made the service.
    /// Freenet must not overwrite or delete it.
    pub(crate) fn is_foreign(&self) -> bool {
        let run = self.service_dir.join("run");
        run.symlink_metadata().is_ok() && !is_managed_run(&run)
    }
}

/// The line of [`RUN_TEMPLATE`] that tells Freenet's `run` script from one the
/// user wrote. Every release with runit support writes it, so changing it would
/// make uninstall leave their services behind. scripts/uninstall.sh looks for
/// it too.
const MANAGED_RUN_LINE: &str =
    "# `freenet service install --system`; running that again rewrites this file.";

/// Whether Freenet wrote the `run` script at `path`: a regular file, as
/// [`replace_script`] makes, with [`MANAGED_RUN_LINE`].
fn is_managed_run(path: &Path) -> bool {
    path.symlink_metadata().is_ok_and(|m| m.is_file())
        && std::fs::read(path).is_ok_and(|script| {
            String::from_utf8_lossy(&script)
                .lines()
                .any(|line| line == MANAGED_RUN_LINE)
        })
}

/// The runit layout of the host whose filesystem root is `root`, or `None`
/// unless runit, not systemd, is the running init system.
///
/// `/run/systemd/system` is the marker sd_booted(3) checks, so its presence
/// means systemd booted the host whatever else is installed. `/run/runit` is a
/// runtime directory runit's stage 1 creates; `/etc/runit` alone is not enough,
/// because Debian and Artix ship it with the package even when another init
/// runs. The same markers are used by `detect_init_system` in
/// scripts/install.sh. `root` is a parameter so tests can pass a fake tree.
pub(crate) fn host_layout(root: &Path) -> Option<RunitLayout> {
    if root.join("run/systemd/system").is_dir() || !root.join("run/runit").is_dir() {
        return None;
    }
    let base = SERVICE_BASE_DIRS
        .iter()
        .map(|d| root.join(d))
        .find(|d| d.is_dir())
        .unwrap_or_else(|| root.join(SERVICE_BASE_DIRS[0]));
    let scan_dir = SCAN_DIRS.iter().map(|d| root.join(d)).find(|d| d.is_dir());
    Some(RunitLayout {
        service_dir: base.join(SERVICE_NAME),
        scan_dir,
    })
}

/// Quote `s` for a POSIX shell: single quotes, with each `'` written as `'\''`.
fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

const RUN_TEMPLATE: &str = r#"#!/bin/sh
# Freenet node, supervised by runit (#5125). Written by
# `freenet service install --system`; running that again rewrites this file.
# runsv restarts the node whenever it exits; ./finish runs first and applies
# updates, like the systemd unit's ExecStopPost.
SERVICE_USER=@USER@
exec 2>&1
# Start time of this run, read by ./finish to tell a fast crash from a
# healthy run.
mkdir -p @STATE@ && date +%s >@STATE@/started
# The unit's LimitNOFILE=65536, set as root before dropping to the service
# user (raising the hard limit needs CAP_SYS_RESOURCE). Failing that, at
# least the soft limit up to the hard one.
# shellcheck disable=SC3045  # ulimit -n: dash, busybox ash and bash all have it
ulimit -n 65536 2>/dev/null || ulimit -S -n "$(ulimit -H -n)" 2>/dev/null || :
# Like the systemd unit, which runs the node from /, not the root-owned
# service directory.
cd /
# FREENET_SUPERVISED: a supervisor applies the update exit 42 (#4580).
# @FAST_CRASH@: ./finish handles the fast-crash exit 45 (#4551), as the
# systemd unit and the macOS wrapper do.
exec chpst -u "$SERVICE_USER" env HOME=@HOME@ USER="$SERVICE_USER" \
    LOGNAME="$SERVICE_USER" @SUPERVISED@=1 @FAST_CRASH@=1 @BINARY@ network
"#;

/// The service's `run` script. `username` must already have passed
/// `validate_service_username`. `state_dir` is a parameter so tests can run
/// the script against a temporary directory; installs use [`STATE_DIR`].
pub(crate) fn generate_run_script(
    binary: &Path,
    username: &str,
    home: &Path,
    state_dir: &str,
) -> String {
    RUN_TEMPLATE
        .replace("@USER@", &sh_quote(username))
        .replace("@STATE@", &sh_quote(state_dir))
        .replace("@HOME@", &sh_quote(&home.to_string_lossy()))
        .replace("@BINARY@", &sh_quote(&binary.to_string_lossy()))
        .replace(
            "@SUPERVISED@",
            super::super::auto_update::SUPERVISED_ENV_VAR,
        )
        .replace(
            "@FAST_CRASH@",
            super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR,
        )
}

/// The account `generate_run_script` wrote into `run_script`, if any.
fn parse_service_user(run_script: &str) -> Option<String> {
    let line = run_script
        .lines()
        .find_map(|l| l.strip_prefix("SERVICE_USER="))?;
    let user = line.strip_prefix('\'')?.strip_suffix('\'')?;
    (!user.is_empty() && !user.contains('\'')).then(|| user.to_string())
}

/// What starts the node in a run script.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NodeCommand {
    pub(crate) binary: PathBuf,
    pub(crate) home: PathBuf,
    /// Flags added after `network`, all literal.
    pub(crate) flags: String,
}

/// Read back the node's command from `run_script`, or `None` if anything in
/// the script but its comments and literal flags after `network` differs from
/// what [`generate_run_script`] writes: shell code can move the node's config
/// directory in more ways than a text search can find.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn node_command(run_script: &str) -> Option<NodeCommand> {
    fn code(script: &str) -> Vec<&str> {
        script
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .collect()
    }
    // Undoes `sh_quote`, without its outer quotes.
    let path = |quoted: &str| PathBuf::from(quoted.replace(r"'\''", "'"));

    let lines = code(run_script);
    let (_, home) = lines
        .iter()
        .find_map(|line| line.split_once(" env HOME='"))?;
    let (home, _) = home.split_once("' USER=")?;
    let (_, command) = lines.last()?.split_once("=1 '")?;
    let (binary, flags) = command.rsplit_once("' network")?;
    let literal = |c: char| c.is_ascii_alphanumeric() || " -_=.,:/".contains(c);
    if !(flags.is_empty() || flags.starts_with(' ')) || !flags.chars().all(literal) {
        return None;
    }
    let command = NodeCommand {
        binary: path(binary),
        home: path(home),
        flags: flags.to_string(),
    };
    let user = parse_service_user(run_script)?;
    let generated = generate_run_script(&command.binary, &user, &command.home, STATE_DIR);
    (code(&format!("{}{flags}", generated.trim_end())) == lines).then_some(command)
}

const FINISH_TEMPLATE: &str = r#"#!/bin/sh
# Runs after every exit of ./run and before runsv restarts it (runsv(8)):
#   $1 = exit code of ./run, or -1 if a signal killed it
#   $2 = that signal's number
# The counterpart of the systemd unit's ExecStopPost, Restart* and StartLimit*
# settings (#5125); see service/runit.rs for the reasoning.
# runsv sends only stdout to the log service. The updater reports failures,
# rollbacks and crash counts on stderr, so send that there too.
exec 2>&1
STATE=@STATE@
MAX_BACKOFF=300
# Give up (sv down) after this many failures in a row, so a node that can
# never start does not restart and poll for updates forever. Well above the
# #4073 rollback threshold (3), so rollback always gets its chance first. The
# same cap as the macOS wrapper.
MAX_CONSECUTIVE_FAILURES=50
# An exit 42 after at least this long, with nothing to update, is a routine
# update check rather than a failure (p2p_impl::MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT).
MIN_FAST_CRASH_RUNTIME=60
# A run at least this long clears the failure count and the backoff. Shorter
# clean exits neither count nor clear it.
MIN_HEALTHY_RUNTIME=300
# A clean exit (or a stop signal) sooner than this is counted like a crash, so
# a node that keeps exiting at once is capped, as systemd's StartLimitBurst
# caps every start.
MIN_CLEAN_RUNTIME=10
# A hung `freenet update` would keep the node down; systemd bounds it too.
UPDATER_TIMEOUT_SECS=@UPDATER_TIMEOUT@

log() {
    echo "freenet runit finish: $*"
}

# True once an operator asked for the service to stop (sv down / sv stop).
# Only the main service's part counts: `sv status` appends the log service
# after a `;`.
want_down() {
    wd_status=$(sv status . 2>/dev/null)
    case "${wd_status%%;*}" in
        *"want down"*) return 0 ;;
    esac
    return 1
}

# Sleep $1 seconds, but return as soon as a stop is requested, so `sv stop`
# does not wait out a backoff.
pause() {
    left=$1
    while [ "$left" -gt 0 ] && ! want_down; do
        sleep 1
        left=$((left - 1))
    done
}

save() {
    echo "$failures" >"$STATE/failures"
    echo "$backoff" >"$STATE/backoff"
}

# Wait the current backoff, then double it (up to MAX_BACKOFF).
back_off() {
    log "$1; restarting in ${backoff}s"
    wait_secs=$backoff
    backoff=$((backoff * 2))
    [ "$backoff" -gt "$MAX_BACKOFF" ] && backoff=$MAX_BACKOFF
    save
    pause "$wait_secs"
}

# Count a failure; stop the service at the cap, otherwise back off.
fail() {
    failures=$((failures + 1))
    if [ "$failures" -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
        log "giving up after $failures failures in a row; fix the cause, then run: sudo freenet service start"
        failures=0
        backoff=10
        save
        sv down . || log "sv down failed"
        exit 0
    fi
    back_off "$1; failure $failures in a row"
}

# Apply an update or a rollback as the service account. The arguments are
# extra environment assignments: the post-stop runs pass the stop status that
# `freenet update` classifies (#4073). Bounded, with a KILL if TERM is
# ignored, where this host's timeout(1) supports -k.
run_update() {
    t=
    if timeout -k 1 5 true >/dev/null 2>&1; then
        t="timeout -k 10 $UPDATER_TIMEOUT_SECS"
    elif command -v timeout >/dev/null 2>&1; then
        t="timeout $UPDATER_TIMEOUT_SECS"
    fi
    # shellcheck disable=SC2086  # $t is empty or several words
    $t chpst -u @USER@ env HOME=@HOME@ USER=@USER@ LOGNAME=@USER@ \
        "$@" @BINARY@ update --quiet
}

mkdir -p "$STATE"
now=$(date +%s)
started=$(cat "$STATE/started" 2>/dev/null)
# Consumed: if runsv cannot even start ./run, a stale start time must not make
# every failure look like the end of a long healthy run.
rm -f "$STATE/started"
failures=$(cat "$STATE/failures" 2>/dev/null)
backoff=$(cat "$STATE/backoff" 2>/dev/null)
case "$started" in ''|*[!0-9]*) started=$now ;; esac
case "$failures" in ''|*[!0-9]*) failures=0 ;; esac
case "$backoff" in ''|*[!0-9]*) backoff=10 ;; esac
runtime=$((now - started))
if [ "$runtime" -ge "$MIN_HEALTHY_RUNTIME" ]; then
    failures=0
    backoff=10
    # Saved now: a stop and the clean-exit paths below leave without saving,
    # and a long run that ends in a stop or restart must still clear an old
    # streak.
    save
fi

# A requested stop is not a crash, and must not wait for anything.
if want_down; then
    log "stopped on request (exit $1, signal $2)"
    exit 0
fi

sig=${2:-0}
case "$sig" in ''|*[!0-9]*) sig=0 ;; esac
# $2 is the low byte of the wait status, which has the core-dump bit (128)
# set when the signal dumped core.
sig=$((sig & 127))
if [ "$1" = "-1" ]; then
    case "$sig" in
        # HUP, INT, PIPE or TERM before the node installed its own handler: a
        # stop or `sv restart`, not a fault. The unit's "success killed" guard
        # (#5227); the node never reports a fault with these signals.
        # A plain `sv restart` within MIN_CLEAN_RUNTIME of a start therefore
        # costs one 10s backoff; `freenet service restart` stops first.
        1|2|13|15)
            if [ "$runtime" -lt "$MIN_CLEAN_RUNTIME" ]; then
                fail "node ended by signal $sig after ${runtime}s"
                exit 0
            fi
            log "node ended by signal $sig; restarting"
            exit 0
            ;;
    esac
    # Any other signal is a crash, reported as the shell would (KILL is 137).
    status=$((128 + sig))
else
    status=$1
fi

case "$status" in
    0)
        # A clean exit; runsv restarts it, as the unit's Restart=always does.
        if [ "$runtime" -lt "$MIN_CLEAN_RUNTIME" ]; then
            fail "node exited cleanly after ${runtime}s"
        fi
        exit 0
        ;;
    43)
        # Another Freenet node already holds the port: stand down, as the
        # unit's RestartPreventExitStatus=43 does.
        log "another Freenet node is already running; stopping this service (start it again with: sudo freenet service start)"
        # If sv fails, wait rather than letting runsv restart at once.
        sv down . || pause 10
        exit 0
        ;;
    @PORT_IN_USE@)
        # A non-Freenet program holds the client API port. Updating cannot
        # fix that; back off and retry.
        # But a release can cause a 47 itself (#6842), so check for a newer
        # one once before giving up; a node that gives up never checks
        # again. The stop status variable is passed EMPTY: with 47 in it the
        # updater skips the check, and an empty one still marks the run as the
        # supervisor's, so the download budget and an auto-update opt-out
        # (#6664) still apply; the opt-out record is written only by a start
        # that held the port, so it covers an earlier such start. If a release went in, run it with a new streak;
        # its own 50th 47 checks again and finds nothing newer.
        if [ $((failures + 1)) -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
            log "the client API port is used by another program; checking for a newer release before giving up"
            if run_update @POST_STOP@=; then
                log "exit $status: installed a newer release; restarting"
                failures=0
                backoff=10
                save
                pause 2
                exit 0
            fi
        fi
        fail "the client API port is used by another program"
        exit 0
        ;;
esac

# Every other exit: the update exit 42, the fast crash 45, panics, signals and
# startup errors all run the updater, as the unit's ExecStopPost does.
run_update @POST_STOP@="$status"
update_rc=$?
if [ "$update_rc" -eq 0 ]; then
    log "exit $status: updated or rolled back; restarting"
    failures=0
    backoff=10
    save
    pause 2
    exit 0
fi
if [ "$status" = 42 ] && [ "$update_rc" -eq @UP_TO_DATE@ ] \
    && [ "$runtime" -ge "$MIN_FAST_CRASH_RUNTIME" ]; then
    # Nothing to update after a healthy run (already current, rate-limited
    # or pinned): not a failure.
    log "exit 42 with nothing to update; restarting"
    backoff=10
    save
    pause 2
    exit 0
fi
if [ "$status" = 42 ] && [ "$runtime" -ge "$MIN_FAST_CRASH_RUNTIME" ]; then
    # The update failed (GitHub down, rate-limited, no asset for this
    # platform) after a healthy run: keep running the current version and
    # retry later, but never give up over it. Under systemd 42 is a success
    # status and never trips the start limit either.
    back_off "update after exit 42 failed (exit $update_rc); keeping the current version"
    exit 0
fi
fail "exit $status, update exit $update_rc"
exit 0
"#;

/// How long `finish` lets `freenet update` run before stopping it. A hung
/// updater would keep the node down; systemd bounds `ExecStopPost` too.
const UPDATER_TIMEOUT_SECS: u32 = 600;

/// The service's `finish` script. `state_dir` and `updater_timeout_secs` are
/// parameters so tests can run the script against a temporary directory with
/// a short timeout; installs use [`STATE_DIR`] and [`UPDATER_TIMEOUT_SECS`].
pub(crate) fn generate_finish_script(
    binary: &Path,
    username: &str,
    home: &Path,
    state_dir: &str,
    updater_timeout_secs: u32,
) -> String {
    FINISH_TEMPLATE
        .replace("@STATE@", &sh_quote(state_dir))
        .replace("@UPDATER_TIMEOUT@", &updater_timeout_secs.to_string())
        .replace("@USER@", &sh_quote(username))
        .replace("@HOME@", &sh_quote(&home.to_string_lossy()))
        .replace("@BINARY@", &sh_quote(&binary.to_string_lossy()))
        .replace(
            "@POST_STOP@",
            super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR,
        )
        .replace(
            "@PORT_IN_USE@",
            &super::super::auto_update::EXIT_CODE_PORT_IN_USE.to_string(),
        )
        .replace(
            "@UP_TO_DATE@",
            &super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE.to_string(),
        )
}

/// The `log/run` script: svlogd keeps the node's output, rotated, in
/// [`SVLOGD_DIR`].
pub(crate) fn generate_log_run_script() -> String {
    format!(
        "#!/bin/sh\n\
         # Keeps the Freenet node's stdout/stderr and ./finish's messages (#5125).\n\
         mkdir -p {SVLOGD_DIR} && chmod 750 {SVLOGD_DIR}\n\
         exec svlogd -tt {SVLOGD_DIR}\n"
    )
}

const SCRIPT_MODE: u32 = 0o755;

fn create_dir_0755(dir: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(dir).with_context(|| format!("Failed to create {}", dir.display()))?;
    // The process umask is 0o077; runit and readers need 0o755.
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(SCRIPT_MODE))
        .with_context(|| format!("Failed to set permissions on {}", dir.display()))
}

/// Replace `path` with an executable script holding `content`. Written to a
/// temporary file and renamed into place: a `finish` that is still running
/// (backing off, or waiting for the updater) is a shell reading its script as
/// it goes, and rewriting that file in place could make it run a mix of old
/// and new text. After the rename it keeps reading the old inode.
fn replace_script(path: &Path, content: &str) -> Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".new");
    let tmp = PathBuf::from(tmp);
    super::linux::write_regular_file_nofollow(&tmp, content.as_bytes(), Some(SCRIPT_MODE))
        .with_context(|| format!("Failed to write {}", tmp.display()))?;
    // On disk before the rename, so a power cut cannot leave an empty script.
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

fn sudo_hint(action: &str) -> String {
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("freenet"));
    format!("sudo {} service {action} --system", exe.display())
}

/// What [`install_files`] did.
#[derive(Debug)]
struct Installed {
    /// The enable link in runsvdir's scan directory.
    link: PathBuf,
    /// The service files already existed and were rewritten.
    rewritten: bool,
}

/// Write the service files and create the enable link. Split from [`install`],
/// which adds the root check, the account lookup and the messages, so it can
/// be tested against a temporary tree.
fn install_files(
    layout: &RunitLayout,
    exe: &Path,
    username: &str,
    home: &Path,
) -> Result<Installed> {
    let Some(link) = layout.enable_link() else {
        bail!(
            "This system uses runit, but none of the runsvdir service directories \
             ({}) exists, so the Freenet service cannot be enabled.",
            SCAN_DIRS
                .iter()
                .map(|d| format!("/{d}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    };
    let dir = &layout.service_dir;
    if layout.is_foreign() {
        bail!(
            "{} already exists and was not created by `freenet service install`. \
             Remove or rename {}, then install again.",
            dir.join("run").display(),
            dir.display()
        );
    }
    // Refuse before writing anything if the link name is taken by something
    // else, so a failed install leaves no half-made service behind.
    let ours = match std::fs::read_link(&link) {
        Ok(target) if target == *dir => true,
        Ok(target) => bail!(
            "{} already points to {}, not {}. Remove it, then install again.",
            link.display(),
            target.display(),
            dir.display()
        ),
        Err(_) if link.symlink_metadata().is_ok() => bail!(
            "{} already exists and is not a link to {}. Remove it, then install again.",
            link.display(),
            dir.display()
        ),
        Err(_) => false,
    };
    let rewritten = layout.installed();
    create_dir_0755(dir)?;
    create_dir_0755(&dir.join("log"))?;
    // runsv keeps its state and control fifos in `supervise/`. Void's own
    // services point it into /run/runit (a tmpfs), so runsv still works on a
    // read-only root and writes nothing to /etc on every state change; runsv
    // creates the target directory.
    for (parent, name) in [
        (dir.clone(), "supervise.freenet"),
        (dir.join("log"), "supervise.freenet-log"),
    ] {
        let supervise = parent.join("supervise");
        if supervise.symlink_metadata().is_err() {
            std::os::unix::fs::symlink(Path::new(RUNIT_RUN_DIR).join(name), &supervise)
                .with_context(|| format!("Failed to create {}", supervise.display()))?;
        }
    }
    // `run` last, and all of them before the enable link, so runsv never
    // starts a service whose `finish` or log service is missing.
    replace_script(
        &dir.join("finish"),
        &generate_finish_script(exe, username, home, STATE_DIR, UPDATER_TIMEOUT_SECS),
    )?;
    replace_script(&dir.join("log/run"), &generate_log_run_script())?;
    replace_script(
        &dir.join("run"),
        &generate_run_script(exe, username, home, STATE_DIR),
    )?;
    if !ours {
        std::os::unix::fs::symlink(dir, &link)
            .with_context(|| format!("Failed to enable the service: link {}", link.display()))?;
    }
    Ok(Installed { link, rewritten })
}

/// Install, or rewrite, the runit service and enable it.
pub(crate) fn install(layout: &RunitLayout) -> Result<()> {
    if !is_root() {
        bail!(
            "This system uses runit, whose services are system-wide, so installing \
             the Freenet service needs root. Run:\n  {}",
            sudo_hint("install")
        );
    }
    let exe = std::env::current_exe().context("Failed to get current executable path")?;
    let (username, uid, gid, home) = super::linux::resolve_system_service_account()?;
    let log_dir = super::linux::prepare_system_log_dir(&home, uid, gid)?;
    let installed = install_files(layout, &exe, &username, &home)?;
    let dir = &layout.service_dir;

    println!("Freenet runit service installed: {}", dir.display());
    println!("  Service runs as user: {username}");
    println!(
        "  Enabled by: {} -> {}",
        installed.link.display(),
        dir.display()
    );
    println!("Node logs: {}", log_dir.display());
    println!("Service output and restarts: {SVLOGD_DIR}/current");
    println!();

    // The scan directory is the first of several conventional locations that
    // exists; make sure a runsvdir actually scans it. runsvdir looks every five
    // seconds.
    let mut picked_up = false;
    for _ in 0..16 {
        if supervised(SV, dir) {
            picked_up = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    if !picked_up {
        eprintln!(
            "Warning: runit has not started supervising {} after 8 seconds. Check that \
             runsvdir scans {} (see `ps ax | grep runsvdir`).",
            dir.display(),
            installed
                .link
                .parent()
                .map_or_else(String::new, |p| p.display().to_string())
        );
    } else if installed.rewritten {
        println!("The service files were rewritten. To restart the node with them:");
        println!("  {}", sudo_hint("restart"));
    } else {
        println!("runit started the service, and starts it on every boot.");
    }
    // A scan directory that resolves into /run (a tmpfs) loses the enable link
    // at reboot. Void and Artix point theirs at /etc/runit/runsvdir/<level>.
    if let Some(real) = installed.link.parent().and_then(|p| p.canonicalize().ok()) {
        if real.starts_with("/run") {
            eprintln!(
                "Warning: {} is under /run, so the enable link may not survive a \
                 reboot. Link {} from your runlevel directory (usually \
                 /etc/runit/runsvdir/default) as well.",
                real.display(),
                dir.display()
            );
        }
    }
    Ok(())
}

/// runit's service control tool, as a program and leading arguments. A
/// parameter of the functions that run it, so tests can pass a fake (run
/// through `sh`, since executing a script the test process just wrote races
/// other test threads' forks and can fail with ETXTBSY).
const SV: &[&str] = &["sv"];

fn sv_command(sv_cmd: &[&str]) -> std::process::Command {
    let mut cmd = std::process::Command::new(sv_cmd[0]);
    cmd.args(&sv_cmd[1..]);
    cmd
}

fn sv(sv_cmd: &[&str], args: &[&str], dir: &Path) -> Result<std::process::ExitStatus> {
    sv_command(sv_cmd)
        .args(args)
        .arg(dir)
        .stdin(std::process::Stdio::null())
        .status()
        .context("Failed to run sv (runit's service control tool)")
}

/// Whether a runsv supervises `dir`, asked without printing anything.
fn supervised(sv_cmd: &[&str], dir: &Path) -> bool {
    sv_command(sv_cmd)
        .arg("status")
        .arg(dir)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// The service's state as `sv status` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SvState {
    /// `run:` the node is running.
    Run,
    /// `down:` nothing is running.
    Down,
    /// `down:` but `want up`: runsv has not started the node yet, or has not
    /// yet read a `d` sent a moment ago. Not settled either way.
    Starting,
    /// `finish:` the node has exited and ./finish is running: backing off or
    /// applying an update. runsv cannot signal it (runsv.c only signals
    /// ./run), so stopping means waiting for it.
    Finish,
    /// Anything else, such as no runsv supervising the directory.
    Unknown,
}

fn parse_sv_state(status: &str) -> SvState {
    // `sv status` appends the log service after a `;` ("...; run: log: ...");
    // only the main service's part counts.
    let main = status.split(';').next().unwrap_or(status);
    if main.starts_with("run:") {
        SvState::Run
    } else if main.starts_with("down:") && main.contains("want up") {
        SvState::Starting
    } else if main.starts_with("down:") {
        SvState::Down
    } else if main.starts_with("finish:") {
        SvState::Finish
    } else {
        SvState::Unknown
    }
}

fn sv_state(sv_cmd: &[&str], dir: &Path) -> SvState {
    sv_command(sv_cmd)
        .arg("status")
        .arg(dir)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .map_or(SvState::Unknown, |out| {
            parse_sv_state(&String::from_utf8_lossy(&out.stdout))
        })
}

/// How long the control commands wait, in polls of [`Waits::poll`].
/// Parameters so tests run in milliseconds.
struct Waits {
    poll: std::time::Duration,
    /// For the node to drain after TERM before it is killed, as the unit's
    /// `TimeoutStopSec=45` does (the node drains for up to 30s).
    stop: u32,
    /// For a killed node to be reported down.
    kill: u32,
    /// For ./finish to complete: the updater's bound plus its KILL grace.
    finish: u32,
    /// For runsv to report the node running after `sv up`.
    start: u32,
}

const WAITS: Waits = Waits {
    poll: std::time::Duration::from_millis(500),
    stop: 2 * 45,
    kill: 2 * 10,
    finish: 2 * (UPDATER_TIMEOUT_SECS + 30),
    start: 2 * 10,
};

pub(crate) fn require_installed(layout: &RunitLayout) -> Result<()> {
    if layout.installed() {
        return Ok(());
    }
    bail!(
        "The Freenet runit service is not installed ({} not found). Install it with:\n  {}",
        layout.service_dir.join("run").display(),
        sudo_hint("install")
    )
}

/// The error for an `sv` command that failed outright.
fn sv_failed(layout: &RunitLayout, action: &str) -> anyhow::Error {
    if !is_root() {
        return anyhow::anyhow!(
            "Failed to {action} the service. runit's sv needs root; try:\n  {}",
            sudo_hint(action)
        );
    }
    anyhow::anyhow!(
        "Failed to {action} the service: runit is not supervising {}. runsvdir \
         picks up a newly installed service within five seconds.",
        layout.service_dir.display()
    )
}

/// Ask for the service to stay down and wait until it is: the node gets TERM
/// and, if it has not stopped after [`Waits::stop`], KILL. If ./finish is
/// running, wait for it instead of killing anything: it ends a backoff at
/// once when a stop is requested, and an update it is applying must not be
/// orphaned next to a later node (runsv cannot signal ./finish, and marks the
/// service down on `sv kill` while ./finish still runs).
fn stop_with(layout: &RunitLayout, sv_cmd: &[&str], waits: &Waits) -> Result<()> {
    require_installed(layout)?;
    let dir = &layout.service_dir;
    if !sv(sv_cmd, &["down"], dir)?.success() {
        return Err(sv_failed(layout, "stop"));
    }
    let (mut run_polls, mut finish_polls, mut starting_polls) = (0, 0, 0);
    let mut killed = false;
    let mut told_finish = false;
    loop {
        match sv_state(sv_cmd, dir) {
            SvState::Down => return Ok(()),
            SvState::Run => {
                run_polls += 1;
                if !killed && run_polls >= waits.stop {
                    eprintln!("The node did not stop after TERM; killing it.");
                    drop(sv(sv_cmd, &["kill"], dir));
                    killed = true;
                    run_polls = 0;
                } else if killed && run_polls >= waits.kill {
                    bail!(
                        "The node is still running after KILL; check `sv status {}`.",
                        dir.display()
                    );
                }
            }
            SvState::Finish => {
                if !told_finish {
                    println!(
                        "Waiting for the service's finish script (it may be applying an update)..."
                    );
                    told_finish = true;
                }
                finish_polls += 1;
                if finish_polls >= waits.finish {
                    bail!(
                        "The service's finish script is still running; check `sv status {}` \
                         and {SVLOGD_DIR}/current.",
                        dir.display()
                    );
                }
            }
            SvState::Starting => {
                starting_polls += 1;
                if starting_polls >= waits.start {
                    bail!(
                        "runit did not act on the stop request; check `sv status {}`.",
                        dir.display()
                    );
                }
            }
            SvState::Unknown => return Err(sv_failed(layout, "stop")),
        }
        std::thread::sleep(waits.poll);
    }
}

/// Start the service and wait until the node runs. A ./finish still running
/// (a restart backoff of up to five minutes, or an update) is stopped first,
/// so a start is not held up by a backoff, as `systemctl start` is not.
fn start_with(layout: &RunitLayout, sv_cmd: &[&str], waits: &Waits) -> Result<()> {
    require_installed(layout)?;
    let dir = &layout.service_dir;
    if sv_state(sv_cmd, dir) == SvState::Finish {
        stop_with(layout, sv_cmd, waits)?;
    }
    if !sv(sv_cmd, &["up"], dir)?.success() {
        return Err(sv_failed(layout, "start"));
    }
    for _ in 0..waits.start {
        if sv_state(sv_cmd, dir) == SvState::Run {
            return Ok(());
        }
        std::thread::sleep(waits.poll);
    }
    bail!(
        "The node did not stay running after start; check `sv status {}` and {SVLOGD_DIR}/current.",
        dir.display()
    )
}

fn restart_with(layout: &RunitLayout, sv_cmd: &[&str], waits: &Waits) -> Result<()> {
    stop_with(layout, sv_cmd, waits)?;
    start_with(layout, sv_cmd, waits)
}

pub(crate) fn start(layout: &RunitLayout) -> Result<()> {
    start_with(layout, SV, &WAITS)
}

pub(crate) fn stop(layout: &RunitLayout) -> Result<()> {
    stop_with(layout, SV, &WAITS)
}

pub(crate) fn restart(layout: &RunitLayout) -> Result<()> {
    restart_with(layout, SV, &WAITS)
}

/// Print `sv status` and exit with its status, like the systemd path does.
pub(crate) fn status(layout: &RunitLayout) -> Result<()> {
    require_installed(layout)?;
    let status = sv(SV, &["status"], &layout.service_dir)?;
    if !status.success() && !is_root() {
        eprintln!(
            "runit's sv needs root to read the service status; try:\n  {}",
            sudo_hint("status")
        );
    }
    std::process::exit(status.code().unwrap_or(1));
}

/// The account the installed service runs as, read back from its `run`
/// script, so uninstall can clean up that user's files.
pub(crate) fn service_user(layout: &RunitLayout) -> Option<String> {
    let script = std::fs::read_to_string(layout.service_dir.join("run")).ok()?;
    parse_service_user(&script)
}

/// Stop, disable and delete the service. Returns false if it was not
/// installed. Fails, so that the caller deletes nothing else either, if the
/// user wrote the service: it may be running the program being uninstalled.
pub(crate) fn remove(layout: &RunitLayout) -> Result<bool> {
    remove_with(layout, SV, &WAITS, is_root())
}

fn remove_with(layout: &RunitLayout, sv_cmd: &[&str], waits: &Waits, root: bool) -> Result<bool> {
    let dir = &layout.service_dir;
    if layout.is_foreign() {
        bail!(
            "The runit service {dir} was not created by `freenet service install`, so it was \
             left alone, and nothing was removed.\n\
             Stop it with `sudo sv down {dir}`, then rename or delete that directory and run \
             this command again.",
            dir = dir.display()
        );
    }
    if !layout.installed() {
        return Ok(false);
    }
    if !root {
        bail!(
            "Removing the Freenet runit service needs root; try:\n  {}",
            sudo_hint("uninstall")
        );
    }
    // Best effort: it may already be stopped, or not supervised at all.
    if let Err(e) = stop_with(layout, sv_cmd, waits) {
        eprintln!("Note: {e}");
    }
    if let Some(link) = layout.enable_link() {
        if std::fs::read_link(&link).is_ok_and(|t| t == *dir) {
            std::fs::remove_file(&link)
                .with_context(|| format!("Failed to remove {}", link.display()))?;
        }
    }
    // runsvdir notices the missing link within five seconds and stops this
    // service's runsv (and the log service's). Deleting the directory under a
    // live runsv would leave it failing, so wait for both to exit.
    let mut gone = false;
    for _ in 0..30 {
        if !supervised(sv_cmd, dir) && !supervised(sv_cmd, &dir.join("log")) {
            gone = true;
            break;
        }
        std::thread::sleep(waits.poll);
    }
    if !gone {
        bail!(
            "The service was disabled, but runit still supervises {}. Wait a few \
             seconds, then run the uninstall again to delete it.",
            dir.display()
        );
    }
    std::fs::remove_dir_all(dir).with_context(|| format!("Failed to remove {}", dir.display()))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn mkdirs(root: &Path, dirs: &[&str]) {
        for d in dirs {
            std::fs::create_dir_all(root.join(d)).unwrap();
        }
    }

    #[test]
    fn host_layout_is_none_when_systemd_booted_the_host() {
        let root = tempfile::tempdir().unwrap();
        mkdirs(
            root.path(),
            &["run/systemd/system", "run/runit", "var/service"],
        );
        assert_eq!(host_layout(root.path()), None);
    }

    #[test]
    fn host_layout_is_none_when_runit_is_only_installed() {
        // Debian and Artix ship /etc/runit and /etc/sv with the package even
        // when another init runs; only the runtime directory counts.
        let root = tempfile::tempdir().unwrap();
        mkdirs(
            root.path(),
            &["etc/runit/runsvdir", "etc/sv", "etc/service"],
        );
        assert_eq!(host_layout(root.path()), None);
    }

    #[test]
    fn host_layout_void() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        mkdirs(
            r,
            &["run/runit", "etc/sv", "var/service", "etc/runit/runsvdir"],
        );
        let layout = host_layout(r).unwrap();
        assert_eq!(layout.service_dir, r.join("etc/sv/freenet"));
        assert_eq!(layout.enable_link(), Some(r.join("var/service/freenet")));
    }

    #[test]
    fn host_layout_artix() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        mkdirs(r, &["run/runit/service", "etc/runit/sv"]);
        let layout = host_layout(r).unwrap();
        assert_eq!(layout.service_dir, r.join("etc/runit/sv/freenet"));
        assert_eq!(
            layout.enable_link(),
            Some(r.join("run/runit/service/freenet"))
        );
    }

    #[test]
    fn host_layout_without_scan_dir_still_detects_runit() {
        // install() reports the missing scan directory instead of falling
        // through to systemctl, which cannot work here.
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        mkdirs(r, &["run/runit"]);
        let layout = host_layout(r).unwrap();
        assert_eq!(layout.service_dir, r.join("etc/sv/freenet"));
        assert_eq!(layout.enable_link(), None);
    }

    #[test]
    fn sh_quote_round_trips_through_sh() {
        for s in ["plain", "with space", "it's", "$HOME `x` \\ \"q\"", "''"] {
            let out = std::process::Command::new("sh")
                .arg("-c")
                .arg(format!("printf %s {}", sh_quote(s)))
                .output()
                .unwrap();
            assert_eq!(String::from_utf8(out.stdout).unwrap(), s);
        }
    }

    #[test]
    fn service_user_round_trips_through_run_script() {
        let run = generate_run_script(Path::new("/x/freenet"), "alice", Path::new("/h"), "/s");
        assert_eq!(parse_service_user(&run).as_deref(), Some("alice"));
        assert_eq!(parse_service_user("#!/bin/sh\nexec true\n"), None);
    }

    /// The fake clock's time, in seconds since the epoch.
    const FAKE_NOW: u64 = 1_800_000_000;

    /// A fake PATH for running the generated scripts: `chpst` drops its
    /// `-u USER` (and `-o N`) and runs the rest, `sv` and `sleep` only log,
    /// and the fake `freenet` logs how it was called and exits with
    /// `$FAKE_UPDATE_RC`.
    struct Rig {
        dir: tempfile::TempDir,
    }

    impl Rig {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let bin = dir.path().join("bin");
            std::fs::create_dir(&bin).unwrap();
            std::fs::create_dir(dir.path().join("state")).unwrap();
            let log = dir.path().join("log");
            let log = log.display();
            let scripts = [
                (
                    "chpst",
                    format!(
                        "echo \"chpst $*\" >>'{log}'\n\
                         while [ \"$1\" = -u ] || [ \"$1\" = -o ]; do shift 2; done\n\
                         exec \"$@\"\n"
                    ),
                ),
                (
                    "sv",
                    format!(
                        "echo \"sv $*\" >>'{log}'\n\
                         [ \"$1\" = status ] && echo \"$FAKE_SV_STATUS\"\nexit 0\n"
                    ),
                ),
                ("sleep", format!("echo \"sleep $*\" >>'{log}'\n")),
                // A fixed clock for `date +%s`, so the runtime thresholds are
                // exact and do not depend on a second ticking over mid-test.
                (
                    "date",
                    "[ \"$1\" = +%s ] && [ -n \"$FAKE_NOW\" ] && { echo \"$FAKE_NOW\"; exit 0; }\n\
                     exec /usr/bin/env PATH=/usr/bin:/bin date \"$@\"\n"
                        .to_string(),
                ),
                (
                    "freenet",
                    format!(
                        "echo \"freenet $* status=$FREENET_POST_STOP_EXIT_CODE \
                         home=$HOME user=$USER\" >>'{log}'\n\
                         [ \"$1\" = update ] && echo updater-stderr >&2\n\
                         [ \"$1\" = update ] && [ -n \"$FAKE_UPDATE_HANG\" ] && \
                         exec /usr/bin/env PATH=/usr/bin:/bin sleep 30\n\
                         exit \"${{FAKE_UPDATE_RC:-0}}\"\n"
                    ),
                ),
            ];
            for (name, body) in scripts {
                let path = bin.join(name);
                std::fs::write(&path, format!("#!/bin/sh\n{body}")).unwrap();
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            Rig { dir }
        }

        fn state(&self) -> PathBuf {
            self.dir.path().join("state")
        }

        fn binary(&self) -> PathBuf {
            self.dir.path().join("bin/freenet")
        }

        fn set(&self, name: &str, value: &str) {
            std::fs::write(self.state().join(name), format!("{value}\n")).unwrap();
        }

        fn get(&self, name: &str) -> String {
            std::fs::read_to_string(self.state().join(name))
                .unwrap_or_default()
                .trim()
                .to_string()
        }

        /// Mark the run as having started `secs_ago` seconds before the
        /// fake clock's [`FAKE_NOW`].
        fn started(&self, secs_ago: u64) {
            self.set("started", &(FAKE_NOW - secs_ago).to_string());
        }

        fn take_log(&self) -> String {
            let path = self.dir.path().join("log");
            let log = std::fs::read_to_string(&path).unwrap_or_default();
            drop(std::fs::remove_file(&path));
            log
        }

        fn command(&self, script: &str) -> std::process::Command {
            let path = self.dir.path().join("script");
            std::fs::write(&path, script).unwrap();
            let mut cmd = std::process::Command::new("sh");
            cmd.arg(&path)
                .current_dir(self.dir.path())
                .env(
                    "PATH",
                    format!("{}:/usr/bin:/bin", self.dir.path().join("bin").display()),
                )
                .env("FAKE_SV_STATUS", "finish: .: (pid 1) 0s")
                .env("FAKE_NOW", FAKE_NOW.to_string())
                .env_remove("FAKE_UPDATE_HANG")
                .env_remove("FREENET_POST_STOP_EXIT_CODE");
            cmd
        }

        /// Run the generated finish script with runsv's two arguments.
        fn finish(&self, code: &str, signal: &str, update_rc: i32) -> String {
            self.finish_with(code, signal, update_rc, "finish: .: (pid 1) 0s")
        }

        fn finish_with(&self, code: &str, signal: &str, update_rc: i32, sv_status: &str) -> String {
            let script = generate_finish_script(
                &self.binary(),
                "alice",
                Path::new("/home/alice"),
                &self.state().to_string_lossy(),
                600,
            );
            let status = self
                .command(&script)
                .args([code, signal])
                .env("FAKE_UPDATE_RC", update_rc.to_string())
                .env("FAKE_SV_STATUS", sv_status)
                .status()
                .unwrap();
            assert!(status.success(), "finish must exit 0, got {status}");
            self.take_log()
        }
    }

    fn sleeps(log: &str) -> usize {
        log.lines().filter(|l| *l == "sleep 1").count()
    }

    fn updates(log: &str) -> Vec<&str> {
        log.lines().filter(|l| l.starts_with("freenet ")).collect()
    }

    #[test]
    fn generated_scripts_parse_with_sh() {
        let run = generate_run_script(Path::new("/a b/freenet"), "alice", Path::new("/h"), "/s");
        let finish = generate_finish_script(
            Path::new("/a b/freenet"),
            "alice",
            Path::new("/h"),
            "/s",
            600,
        );
        for script in [run, finish, generate_log_run_script()] {
            let out = std::process::Command::new("sh")
                .arg("-n")
                .arg("-c")
                .arg(&script)
                .output()
                .unwrap();
            assert!(out.status.success(), "sh -n failed: {out:?}\n{script}");
        }
    }

    #[test]
    fn run_script_starts_the_node_as_the_service_user() {
        let rig = Rig::new();
        let home = Path::new("/home/al ice");
        let script =
            generate_run_script(&rig.binary(), "alice", home, &rig.state().to_string_lossy());
        assert!(script.starts_with("#!/bin/sh\n"));
        // The open-file limit is raised as root, before chpst drops to the
        // service user, who could not raise the hard limit.
        let exec = script.find("exec chpst").unwrap();
        let ulimit = script
            .find("ulimit -n 65536")
            .expect("run raises the fd limit");
        let fallback = script
            .find("ulimit -S -n \"$(ulimit -H -n)\"")
            .expect("run falls back to the hard limit");
        // Run from /, as the systemd unit does, not the service directory.
        let cd = script.find("\ncd /\n").expect("run changes to /");
        assert!(ulimit < exec && fallback < exec && cd < exec);
        let status = rig.command(&script).status().unwrap();
        assert!(status.success());
        let log = rig.take_log();
        assert_eq!(
            log.lines().next().unwrap(),
            format!(
                "chpst -u alice env HOME=/home/al ice USER=alice LOGNAME=alice \
                 FREENET_SUPERVISED=1 FREENET_SYSTEMD_FAST_CRASH=1 {} network",
                rig.binary().display()
            )
        );
        assert_eq!(
            updates(&log),
            ["freenet network status= home=/home/al ice user=alice"]
        );
        assert!(
            rig.get("started").parse::<u64>().is_ok(),
            "start time recorded"
        );
    }

    #[test]
    fn finish_stop_signals_are_not_crashes() {
        for sig in ["1", "2", "13", "15"] {
            let rig = Rig::new();
            rig.started(100);
            let log = rig.finish("-1", sig, 0);
            assert!(updates(&log).is_empty(), "signal {sig}: {log}");
            assert!(!log.contains("sv down"), "signal {sig}: {log}");
            assert_eq!(sleeps(&log), 0, "signal {sig}: {log}");
        }
    }

    #[test]
    fn finish_skips_everything_once_a_stop_was_requested() {
        let rig = Rig::new();
        let log = rig.finish_with("101", "0", 0, "finish: .: (pid 1) 0s, want down");
        assert!(updates(&log).is_empty(), "{log}");
        assert_eq!(sleeps(&log), 0, "{log}");
        assert_eq!(rig.get("failures"), "");
    }

    #[test]
    fn finish_ignores_want_down_on_the_log_service() {
        // `sv status` appends the log service after a `;`; only the main
        // service's "want down" is a stop request.
        let rig = Rig::new();
        rig.started(100);
        let log = rig.finish_with(
            "101",
            "0",
            0,
            "finish: .: (pid 1) 0s; run: log: (pid 2) 9s, want down",
        );
        assert!(!updates(&log).is_empty(), "{log}");
        assert!(!log.contains("stopped on request"), "{log}");
    }

    #[test]
    fn finish_clean_exit_restarts_without_update() {
        let rig = Rig::new();
        rig.started(100);
        let log = rig.finish("0", "0", 0);
        assert!(updates(&log).is_empty(), "{log}");
        assert!(!log.contains("sv down"), "{log}");
        assert_eq!(sleeps(&log), 0);
    }

    #[test]
    fn finish_exit_43_stands_the_service_down() {
        let rig = Rig::new();
        let log = rig.finish("43", "0", 0);
        assert!(updates(&log).is_empty(), "{log}");
        assert!(log.lines().any(|l| l == "sv down ."), "{log}");
    }

    #[test]
    fn finish_exit_47_backs_off_without_update() {
        let rig = Rig::new();
        rig.started(1);
        let log = rig.finish("47", "0", 0);
        assert!(updates(&log).is_empty(), "{log}");
        assert!(!log.contains("sv down"), "{log}");
        assert_eq!(sleeps(&log), 10);
        assert_eq!(rig.get("failures"), "1");
        assert_eq!(rig.get("backoff"), "20");
    }

    #[test]
    fn finish_update_exit_runs_the_updater_as_the_service_user() {
        let rig = Rig::new();
        rig.started(1);
        rig.set("failures", "3");
        rig.set("backoff", "80");
        let log = rig.finish("42", "0", 0);
        assert_eq!(
            updates(&log),
            ["freenet update --quiet status=42 home=/home/alice user=alice"]
        );
        assert!(log.contains("chpst -u alice env HOME=/home/alice"), "{log}");
        // A successful update clears the failure streak and backoff.
        assert_eq!(rig.get("failures"), "0");
        assert_eq!(rig.get("backoff"), "10");
        assert_eq!(sleeps(&log), 2);
    }

    #[test]
    fn finish_crash_statuses_reach_the_updater() {
        // Signal deaths are forwarded as 128 + signal, which rollback.rs
        // classifies as a crash (#4073).
        for (code, sig, status) in [
            ("-1", "9", "137"),
            ("-1", "11", "139"),
            ("-1", "6", "134"),
            // runsv passes the low byte of the wait status, which carries the
            // core-dump bit (128) when the signal dumped core.
            ("-1", "139", "139"),
            ("-1", "134", "134"),
            ("101", "0", "101"),
            ("45", "0", "45"),
            ("1", "0", "1"),
        ] {
            let rig = Rig::new();
            let log = rig.finish(code, sig, 0);
            assert_eq!(
                updates(&log),
                [format!(
                    "freenet update --quiet status={status} home=/home/alice user=alice"
                )],
                "{code} {sig}"
            );
        }
    }

    #[test]
    fn finish_failed_update_counts_and_backs_off_exponentially() {
        let rig = Rig::new();
        rig.started(1);
        let log = rig.finish("101", "0", 1);
        assert_eq!(updates(&log).len(), 1);
        assert_eq!(sleeps(&log), 10);
        assert_eq!(rig.get("failures"), "1");
        rig.started(1);
        let log = rig.finish("101", "0", 1);
        assert_eq!(sleeps(&log), 20);
        assert_eq!(rig.get("failures"), "2");
        assert_eq!(rig.get("backoff"), "40");
        rig.set("backoff", "300");
        rig.started(1);
        let log = rig.finish("101", "0", 1);
        assert_eq!(sleeps(&log), 300);
        assert_eq!(rig.get("backoff"), "300", "backoff is capped");
    }

    #[test]
    fn finish_routine_exit_42_with_nothing_to_update_is_not_a_failure() {
        let rig = Rig::new();
        rig.started(100);
        let log = rig.finish("42", "0", 2);
        assert_eq!(updates(&log).len(), 1);
        assert_eq!(rig.get("failures"), "0");
        assert_eq!(sleeps(&log), 2);
    }

    #[test]
    fn finish_fast_exit_42_with_nothing_to_update_counts() {
        let rig = Rig::new();
        rig.started(5);
        let log = rig.finish("42", "0", 2);
        assert_eq!(rig.get("failures"), "1");
        assert_eq!(sleeps(&log), 10);
    }

    #[test]
    fn finish_gives_up_at_the_failure_cap() {
        let rig = Rig::new();
        rig.started(1);
        rig.set("failures", "49");
        rig.set("backoff", "300");
        let log = rig.finish("101", "0", 1);
        assert!(log.lines().any(|l| l == "sv down ."), "{log}");
        assert_eq!(sleeps(&log), 0);
        assert_eq!(rig.get("failures"), "0");
    }

    #[test]
    fn finish_healthy_run_clears_the_failure_streak() {
        let rig = Rig::new();
        rig.started(400);
        rig.set("failures", "49");
        rig.set("backoff", "300");
        let log = rig.finish("101", "0", 1);
        assert!(!log.contains("sv down"), "{log}");
        assert_eq!(rig.get("failures"), "1");
        assert_eq!(sleeps(&log), 10);
    }

    #[test]
    fn finish_backoff_stops_waiting_when_a_stop_is_requested() {
        // `sv stop` during a backoff must not wait out up to 300s: this sv
        // reports "want down" only after three one-second sleeps.
        let rig = Rig::new();
        rig.started(1);
        rig.set("backoff", "300");
        let sv = rig.dir.path().join("bin/sv");
        let log = rig.dir.path().join("log");
        std::fs::write(
            &sv,
            format!(
                "#!/bin/sh\necho \"sv $*\" >>'{log}'\n\
                 n=$(grep -c '^sleep' '{log}')\n\
                 [ \"$1\" = status ] && [ \"$n\" -ge 3 ] && echo 'finish: .: (pid 1) 0s, want down'\n\
                 exit 0\n",
                log = log.display()
            ),
        )
        .unwrap();
        let out = rig.finish("101", "0", 1);
        assert_eq!(sleeps(&out), 3, "{out}");
    }

    #[test]
    fn finish_sends_updater_stderr_to_the_log() {
        // runsv pipes only stdout to the log service; the updater reports
        // failures and rollbacks on stderr.
        let rig = Rig::new();
        let script = generate_finish_script(
            &rig.binary(),
            "alice",
            Path::new("/home/alice"),
            &rig.state().to_string_lossy(),
            600,
        );
        let out = rig.command(&script).args(["101", "0"]).output().unwrap();
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("updater-stderr"),
            "{out:?}"
        );
        assert!(!String::from_utf8_lossy(&out.stderr).contains("updater-stderr"));
    }

    #[test]
    fn finish_consumes_the_start_time() {
        let rig = Rig::new();
        rig.started(400);
        rig.finish("101", "0", 1);
        assert_eq!(rig.get("started"), "");
        // A second exit with no fresh start time is a fast failure, not
        // another long healthy run that would clear the streak.
        rig.finish("101", "0", 1);
        assert_eq!(rig.get("failures"), "2");
    }

    #[test]
    fn finish_exit_42_routine_threshold_is_60_seconds() {
        let rig = Rig::new();
        rig.started(59);
        rig.finish("42", "0", 2);
        assert_eq!(rig.get("failures"), "1", "59s is still a fast exit");
        let rig = Rig::new();
        rig.started(60);
        rig.finish("42", "0", 2);
        assert_eq!(rig.get("failures"), "0", "60s is a routine update check");
    }

    #[test]
    fn finish_nothing_to_update_after_a_crash_still_counts() {
        // Only exit 42 gets the "nothing to update" pass; a crash whose
        // updater found nothing to do is still a failure.
        let rig = Rig::new();
        rig.started(100);
        rig.finish("101", "0", 2);
        assert_eq!(rig.get("failures"), "1");
    }

    #[test]
    fn finish_healthy_threshold_is_300_seconds() {
        let rig = Rig::new();
        rig.started(299);
        rig.set("failures", "3");
        rig.finish("101", "0", 1);
        assert_eq!(rig.get("failures"), "4", "299s does not clear the streak");
        let rig = Rig::new();
        rig.started(300);
        rig.set("failures", "3");
        rig.finish("101", "0", 1);
        assert_eq!(rig.get("failures"), "1", "300s clears the streak");
    }

    #[test]
    fn finish_does_not_give_up_below_the_cap() {
        let rig = Rig::new();
        rig.started(1);
        rig.set("failures", "48");
        let log = rig.finish("101", "0", 1);
        assert!(!log.contains("sv down"), "{log}");
        assert_eq!(rig.get("failures"), "49");
    }

    #[test]
    fn finish_exit_47_counts_even_after_a_healthy_run() {
        let rig = Rig::new();
        rig.started(400);
        rig.finish("47", "0", 0);
        assert_eq!(rig.get("failures"), "1");
    }

    /// Exit 47 never runs the post-stop updater, so before this the service
    /// gave up after 50 of them without ever checking for a release, and a
    /// release whose own bug causes the 47 (#6842) stranded the node on it.
    /// At the cap it now runs `freenet update` once with the post-stop status
    /// variable present but EMPTY: a 47 in it makes the updater skip the
    /// check, and its absence would make the run ignore an auto-update
    /// opt-out (#6664) and the download budget. The fake `freenet` prints an
    /// unset and an empty variable alike, so the `chpst` command line is what
    /// checks that it is passed.
    #[test]
    fn finish_exit_47_at_the_cap_checks_for_a_release_before_giving_up() {
        for update_rc in [1, 2] {
            let rig = Rig::new();
            rig.started(1);
            rig.set("failures", "49");
            rig.set("backoff", "300");
            let log = rig.finish("47", "0", update_rc);
            assert_eq!(
                updates(&log),
                ["freenet update --quiet status= home=/home/alice user=alice"],
                "update exit {update_rc}"
            );
            assert!(
                log.contains("LOGNAME=alice FREENET_POST_STOP_EXIT_CODE= "),
                "{log}"
            );
            assert!(log.lines().any(|l| l == "sv down ."), "{log}");
            assert_eq!(sleeps(&log), 0, "{log}");
            assert_eq!(rig.get("failures"), "0");
        }
    }

    #[test]
    fn finish_exit_47_at_the_cap_restarts_when_a_release_was_installed() {
        let rig = Rig::new();
        rig.started(1);
        rig.set("failures", "49");
        rig.set("backoff", "300");
        let log = rig.finish("47", "0", 0);
        assert_eq!(
            updates(&log),
            ["freenet update --quiet status= home=/home/alice user=alice"]
        );
        assert!(
            log.contains("LOGNAME=alice FREENET_POST_STOP_EXIT_CODE= "),
            "{log}"
        );
        assert!(!log.contains("sv down"), "{log}");
        // The new release gets a fresh streak, so it is not given up on
        // after one 47.
        assert_eq!(rig.get("failures"), "0");
        assert_eq!(rig.get("backoff"), "10");
        assert_eq!(sleeps(&log), 2);
    }

    #[test]
    fn finish_exit_47_below_the_cap_still_skips_the_updater() {
        let rig = Rig::new();
        rig.started(1);
        rig.set("failures", "48");
        let log = rig.finish("47", "0", 0);
        assert!(updates(&log).is_empty(), "{log}");
        assert!(!log.contains("sv down"), "{log}");
        assert_eq!(rig.get("failures"), "49");
    }

    #[test]
    fn finish_treats_corrupt_state_as_fresh() {
        let rig = Rig::new();
        rig.set("started", "abc");
        rig.set("failures", "x1");
        rig.set("backoff", "");
        let log = rig.finish("101", "0", 1);
        assert_eq!(rig.get("failures"), "1");
        assert_eq!(sleeps(&log), 10);
    }

    fn test_layout(root: &Path, scan: bool) -> RunitLayout {
        mkdirs(root, &["etc/sv"]);
        if scan {
            mkdirs(root, &["var/service"]);
        }
        RunitLayout {
            service_dir: root.join("etc/sv/freenet"),
            scan_dir: scan.then(|| root.join("var/service")),
        }
    }

    fn install_test_files(layout: &RunitLayout) -> Result<Installed> {
        install_files(
            layout,
            Path::new("/home/alice/.local/bin/freenet"),
            "alice",
            Path::new("/home/alice"),
        )
    }

    #[test]
    fn install_files_writes_executable_scripts_then_links() {
        let root = tempfile::tempdir().unwrap();
        let layout = test_layout(root.path(), true);
        let installed = install_test_files(&layout).unwrap();
        assert!(!installed.rewritten);
        let dir = &layout.service_dir;
        for f in ["run", "finish", "log/run"] {
            let mode = std::fs::metadata(dir.join(f)).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o755, "{f}");
            assert!(
                !dir.join(format!("{f}.new")).exists(),
                "{f}.new left behind"
            );
        }
        for d in [dir.clone(), dir.join("log")] {
            let mode = std::fs::metadata(&d).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o755, "{}", d.display());
        }
        assert_eq!(installed.link, root.path().join("var/service/freenet"));
        // runsv state goes to the tmpfs, as Void's own services do.
        assert_eq!(
            std::fs::read_link(dir.join("supervise")).unwrap(),
            Path::new("/run/runit/supervise.freenet")
        );
        assert_eq!(
            std::fs::read_link(dir.join("log/supervise")).unwrap(),
            Path::new("/run/runit/supervise.freenet-log")
        );
        assert_eq!(std::fs::read_link(&installed.link).unwrap(), *dir);
        assert_eq!(service_user(&layout).as_deref(), Some("alice"));
    }

    #[test]
    fn install_files_again_rewrites_and_keeps_the_link() {
        let root = tempfile::tempdir().unwrap();
        let layout = test_layout(root.path(), true);
        install_test_files(&layout).unwrap();
        let run = layout.service_dir.join("run");
        let fresh = std::fs::read_to_string(&run).unwrap();
        std::fs::write(&run, format!("{fresh}# stale\n")).unwrap();
        let installed = install_test_files(&layout).unwrap();
        assert!(installed.rewritten);
        assert_eq!(std::fs::read_to_string(&run).unwrap(), fresh);
        assert_eq!(
            std::fs::read_link(&installed.link).unwrap(),
            layout.service_dir
        );
    }

    #[test]
    fn install_files_refuses_a_taken_link_name_before_writing() {
        let root = tempfile::tempdir().unwrap();
        let layout = test_layout(root.path(), true);
        let link = root.path().join("var/service/freenet");
        std::os::unix::fs::symlink("/elsewhere", &link).unwrap();
        let err = install_test_files(&layout).unwrap_err().to_string();
        assert!(err.contains("already points to /elsewhere"), "{err}");
        assert!(!layout.service_dir.exists(), "nothing written");

        std::fs::remove_file(&link).unwrap();
        std::fs::write(&link, "").unwrap();
        let err = install_test_files(&layout).unwrap_err().to_string();
        assert!(err.contains("is not a link"), "{err}");
        assert!(!layout.service_dir.exists(), "nothing written");
    }

    #[test]
    fn install_files_without_scan_dir_fails_cleanly() {
        let root = tempfile::tempdir().unwrap();
        let layout = test_layout(root.path(), false);
        let err = install_test_files(&layout).unwrap_err().to_string();
        assert!(err.contains("/var/service"), "{err}");
        assert!(!layout.service_dir.exists());
    }

    /// A fake `sv` script, run as `sh <script>` (see [`SV`]).
    struct SvFake(PathBuf);

    impl SvFake {
        fn cmd(&self) -> [&str; 2] {
            ["sh", self.0.to_str().unwrap()]
        }
    }

    /// A fake `sv` for [`remove_with`]: logs its arguments, and `status`
    /// fails as it does once no runsv supervises the directory.
    fn unsupervised_sv(dir: &Path) -> SvFake {
        let path = dir.join("sv");
        let log = dir.join("sv.log");
        std::fs::write(
            &path,
            format!(
                "#!/bin/sh\necho \"$*\" >>'{}'\n[ \"$1\" = status ] && exit 1\nexit 0\n",
                log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        SvFake(path)
    }

    #[test]
    fn remove_stops_unlinks_and_deletes() {
        let root = tempfile::tempdir().unwrap();
        let layout = test_layout(root.path(), true);
        let installed = install_test_files(&layout).unwrap();
        let sv = unsupervised_sv(root.path());
        assert!(remove_with(&layout, &sv.cmd(), &TEST_WAITS, true).unwrap());
        assert!(installed.link.symlink_metadata().is_err(), "link removed");
        assert!(!layout.service_dir.exists(), "service dir removed");
        let log = std::fs::read_to_string(root.path().join("sv.log")).unwrap();
        assert!(log.lines().next().unwrap().starts_with("down "), "{log}");
        // Not installed any more.
        assert!(!remove_with(&layout, &sv.cmd(), &TEST_WAITS, true).unwrap());
    }

    #[test]
    fn remove_leaves_a_foreign_link_alone() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let link = root.path().join("var/service/freenet");
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("/elsewhere", &link).unwrap();
        let sv = unsupervised_sv(root.path());
        assert!(remove_with(&layout, &sv.cmd(), &TEST_WAITS, true).unwrap());
        assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("/elsewhere"));
    }

    /// A `run` script a user might write, which names Freenet's commands.
    const HAND_WRITTEN_RUN: &str = "#!/bin/sh\n\
        # Instead of `freenet service install --system`.\n\
        exec chpst -u alice /home/alice/bin/freenet network\n";

    /// A service the user wrote and enabled, with its own `finish` and log
    /// service.
    fn hand_written_layout(root: &Path) -> RunitLayout {
        let layout = test_layout(root, true);
        let dir = &layout.service_dir;
        mkdirs(dir, &["log"]);
        std::fs::write(dir.join("run"), HAND_WRITTEN_RUN).unwrap();
        std::fs::write(dir.join("finish"), "my finish").unwrap();
        std::fs::write(dir.join("log/run"), "my log").unwrap();
        std::os::unix::fs::symlink(dir, layout.enable_link().unwrap()).unwrap();
        layout
    }

    #[track_caller]
    fn assert_hand_written_untouched(layout: &RunitLayout) {
        let dir = &layout.service_dir;
        let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
        assert_eq!(read("run"), HAND_WRITTEN_RUN);
        assert_eq!(read("finish"), "my finish");
        assert_eq!(read("log/run"), "my log");
        assert!(dir.join("supervise").symlink_metadata().is_err());
        assert_eq!(
            std::fs::read_link(layout.enable_link().unwrap()).unwrap(),
            *dir
        );
    }

    #[test]
    fn remove_leaves_a_hand_written_service_alone() {
        let root = tempfile::tempdir().unwrap();
        let layout = hand_written_layout(root.path());
        let sv = unsupervised_sv(root.path());
        // Without root too, where asking for root would be no help.
        for as_root in [true, false] {
            // An error, so that the uninstall does not go on to delete the
            // program or data this service may be using.
            let err = remove_with(&layout, &sv.cmd(), &TEST_WAITS, as_root)
                .unwrap_err()
                .to_string();
            assert!(err.contains("was not created by"), "{err}");
            assert!(err.contains("nothing was removed"), "{err}");
            assert_hand_written_untouched(&layout);
            assert!(!root.path().join("sv.log").exists(), "sv was called");
        }

        // Once the user has moved it away, there is no service to remove.
        std::fs::rename(&layout.service_dir, root.path().join("etc/sv/mine")).unwrap();
        assert!(!remove_with(&layout, &sv.cmd(), &TEST_WAITS, false).unwrap());
    }

    #[test]
    fn remove_leaves_a_linked_run_script_alone() {
        // Freenet writes a regular file, so a link is the user's, even one to
        // a copy of Freenet's script.
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let run = layout.service_dir.join("run");
        let mine = root.path().join("my-run");
        std::fs::rename(&run, &mine).unwrap();
        std::os::unix::fs::symlink(&mine, &run).unwrap();
        let sv = unsupervised_sv(root.path());
        assert!(remove_with(&layout, &sv.cmd(), &TEST_WAITS, true).is_err());
        assert_eq!(std::fs::read_link(&run).unwrap(), mine);
        assert!(install_test_files(&layout).is_err());
        assert_eq!(std::fs::read_link(&run).unwrap(), mine);
    }

    #[test]
    fn install_files_refuses_a_hand_written_service_before_writing() {
        let root = tempfile::tempdir().unwrap();
        let layout = hand_written_layout(root.path());
        let err = install_test_files(&layout).unwrap_err().to_string();
        assert!(err.contains("was not created by"), "{err}");
        assert_hand_written_untouched(&layout);
    }

    /// The start of `run` as v0.2.180 to v1.0.3 wrote it. Do not update it
    /// with [`RUN_TEMPLATE`]: uninstall must keep recognising these services.
    const RELEASED_RUN: &str = r#"#!/bin/sh
# Freenet node, supervised by runit (#5125). Written by
# `freenet service install --system`; running that again rewrites this file.
# runsv restarts the node whenever it exits; ./finish runs first and applies
# updates, like the systemd unit's ExecStopPost.
SERVICE_USER='alice'
"#;

    #[test]
    fn a_service_from_an_earlier_release_is_still_rewritten_and_removed() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let run = layout.service_dir.join("run");
        std::fs::write(&run, RELEASED_RUN).unwrap();
        assert!(install_test_files(&layout).unwrap().rewritten);
        assert_ne!(std::fs::read_to_string(&run).unwrap(), RELEASED_RUN);

        std::fs::write(&run, RELEASED_RUN).unwrap();
        let sv = unsupervised_sv(root.path());
        let err = remove_with(&layout, &sv.cmd(), &TEST_WAITS, false).unwrap_err();
        assert!(err.to_string().contains("needs root"), "{err}");
        assert!(run.exists(), "removed without root");
        assert!(remove_with(&layout, &sv.cmd(), &TEST_WAITS, true).unwrap());
        assert!(!layout.service_dir.exists());
    }

    #[test]
    fn log_run_keeps_the_log_private() {
        let script = generate_log_run_script();
        let chmod = script.find("chmod 750 /var/log/freenet").unwrap();
        assert!(chmod < script.find("exec svlogd").unwrap());
    }

    #[test]
    fn finish_stop_after_a_healthy_run_clears_the_streak() {
        // A stop or restart is the usual end of a long run; it must not
        // leave an old streak for the next crash to resume.
        let rig = Rig::new();
        rig.started(400);
        rig.set("failures", "49");
        rig.set("backoff", "300");
        rig.finish_with("-1", "15", 0, "finish: .: (pid 1) 0s, want down");
        assert_eq!(rig.get("failures"), "0");
        assert_eq!(rig.get("backoff"), "10");
    }

    #[test]
    fn finish_healthy_clean_exit_saves_the_reset() {
        // The clean-exit paths leave without saving, so the reset after a
        // long run must already be on disk, or the next fast crash would
        // resume an old streak and give up at once.
        let rig = Rig::new();
        rig.started(400);
        rig.set("failures", "49");
        rig.set("backoff", "300");
        rig.finish("0", "0", 0);
        assert_eq!(rig.get("failures"), "0");
        assert_eq!(rig.get("backoff"), "10");
    }

    #[test]
    fn finish_fast_clean_exits_count_like_crashes() {
        for (code, sig) in [("0", "0"), ("-1", "15")] {
            let rig = Rig::new();
            rig.started(9);
            let log = rig.finish(code, sig, 0);
            assert!(updates(&log).is_empty(), "{code} {sig}: {log}");
            assert_eq!(rig.get("failures"), "1", "{code} {sig}");
            assert_eq!(sleeps(&log), 10, "{code} {sig}");
            let rig = Rig::new();
            rig.started(10);
            let log = rig.finish(code, sig, 0);
            assert_eq!(rig.get("failures"), "", "{code} {sig}: 10s is not fast");
            assert_eq!(sleeps(&log), 0, "{code} {sig}");
        }
    }

    #[test]
    fn finish_failed_update_after_a_healthy_42_never_counts() {
        // GitHub down or rate-limited must not end supervision: back off,
        // keep running the current version, retry.
        let rig = Rig::new();
        rig.started(100);
        rig.set("failures", "49");
        let log = rig.finish("42", "0", 1);
        assert!(!log.contains("sv down"), "{log}");
        assert_eq!(rig.get("failures"), "49");
        assert_eq!(rig.get("backoff"), "20");
        assert_eq!(sleeps(&log), 10);
    }

    #[test]
    fn finish_bounds_a_hung_updater() {
        let rig = Rig::new();
        rig.started(1);
        let script = generate_finish_script(
            &rig.binary(),
            "alice",
            Path::new("/home/alice"),
            &rig.state().to_string_lossy(),
            1,
        );
        let begun = std::time::Instant::now();
        let status = rig
            .command(&script)
            .args(["101", "0"])
            .env("FAKE_UPDATE_HANG", "1")
            .status()
            .unwrap();
        assert!(status.success());
        assert!(
            begun.elapsed() < std::time::Duration::from_secs(20),
            "the updater was not stopped: {:?}",
            begun.elapsed()
        );
        assert_eq!(rig.get("failures"), "1");
    }

    const TEST_WAITS: Waits = Waits {
        poll: std::time::Duration::from_millis(1),
        stop: 3,
        kill: 3,
        finish: 5,
        start: 3,
    };

    /// A fake `sv` whose `status` answers come from `statuses` in order (the
    /// last one repeats), and which logs every command.
    fn queued_sv(dir: &Path, statuses: &[&str]) -> (SvFake, PathBuf) {
        let queue = dir.join("sv.queue");
        let log = dir.join("sv.log");
        std::fs::write(&queue, statuses.join("\n") + "\n").unwrap();
        let path = dir.join("sv");
        std::fs::write(
            &path,
            format!(
                "#!/bin/sh\necho \"$1\" >>'{log}'\n\
                 if [ \"$1\" = status ]; then\n\
                 first=$(head -n 1 '{q}')\n\
                 [ \"$(wc -l <'{q}')\" -gt 1 ] && sed -i 1d '{q}'\n\
                 echo \"$first\"\nexit 0\nfi\n\
                 exit \"${{FAKE_SV_RC:-0}}\"\n",
                log = log.display(),
                q = queue.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        (SvFake(path), log)
    }

    fn installed_layout(root: &Path) -> RunitLayout {
        let layout = test_layout(root, true);
        install_test_files(&layout).unwrap();
        layout
    }

    fn commands(log: &Path) -> Vec<String> {
        std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn parse_sv_state_reads_the_leading_word() {
        assert_eq!(
            parse_sv_state("run: /etc/sv/freenet: (pid 5) 3s"),
            SvState::Run
        );
        assert_eq!(
            parse_sv_state("down: freenet: 1s, normally up"),
            SvState::Down
        );
        assert_eq!(
            parse_sv_state("finish: freenet: (pid 7) 2s, want down"),
            SvState::Finish
        );
        assert_eq!(
            parse_sv_state("warning: freenet: unable to open supervise/ok"),
            SvState::Unknown
        );
    }

    #[test]
    fn stop_waits_for_the_node_to_go_down() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(root.path(), &["run: x", "down: x"]);
        stop_with(&layout, &sv.cmd(), &TEST_WAITS).unwrap();
        assert_eq!(commands(&log), ["down", "status", "status"]);
    }

    #[test]
    fn stop_kills_a_node_that_ignores_term() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(root.path(), &["run: x", "run: x", "run: x", "down: x"]);
        stop_with(&layout, &sv.cmd(), &TEST_WAITS).unwrap();
        assert_eq!(
            commands(&log),
            ["down", "status", "status", "status", "kill", "status"]
        );
    }

    #[test]
    fn stop_waits_for_finish_without_killing() {
        // runsv cannot signal ./finish, and `sv kill` there would mark the
        // service down while an update still runs.
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(
            root.path(),
            &[
                "finish: x",
                "finish: x",
                "finish: x",
                "finish: x",
                "down: x",
            ],
        );
        stop_with(&layout, &sv.cmd(), &TEST_WAITS).unwrap();
        assert!(
            !commands(&log).contains(&"kill".to_string()),
            "{:?}",
            commands(&log)
        );
        // Past the bound it gives up rather than wait forever.
        let (sv, _) = queued_sv(root.path(), &["finish: x"]);
        assert!(stop_with(&layout, &sv.cmd(), &TEST_WAITS).is_err());
    }

    #[test]
    fn stop_does_not_take_a_pending_start_for_down() {
        // `down: ..., want up` means runsv has not yet acted on the `d`.
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(
            root.path(),
            &["down: x: 0s, normally up, want up", "run: x", "down: x: 1s"],
        );
        stop_with(&layout, &sv.cmd(), &TEST_WAITS).unwrap();
        assert_eq!(commands(&log), ["down", "status", "status", "status"]);
    }

    #[test]
    fn parse_sv_state_ignores_the_log_service() {
        assert_eq!(
            parse_sv_state("down: freenet: 0s, normally up, want up; run: log: (pid 9) 3s"),
            SvState::Starting
        );
        assert_eq!(
            parse_sv_state("down: freenet: 3s, normally up; down: log: 0s, want up"),
            SvState::Down
        );
        assert_eq!(
            parse_sv_state("finish: freenet: (pid 7) 2s; run: log: (pid 9) 3s"),
            SvState::Finish
        );
    }

    #[test]
    fn stop_gives_up_if_runit_never_acts() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, _) = queued_sv(root.path(), &["down: x: 0s, normally up, want up"]);
        let err = stop_with(&layout, &sv.cmd(), &TEST_WAITS)
            .unwrap_err()
            .to_string();
        assert!(err.contains("did not act on the stop request"), "{err}");
    }

    #[test]
    fn stop_reports_a_node_that_survives_kill_or_an_unsupervised_service() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(root.path(), &["run: x"]);
        let err = stop_with(&layout, &sv.cmd(), &TEST_WAITS)
            .unwrap_err()
            .to_string();
        assert!(err.contains("still running after KILL"), "{err}");
        assert_eq!(commands(&log).iter().filter(|c| *c == "kill").count(), 1);
        let (sv, _) = queued_sv(root.path(), &["warning: x: unable to open supervise/ok"]);
        assert!(stop_with(&layout, &sv.cmd(), &TEST_WAITS).is_err());
    }

    #[test]
    fn start_cuts_a_backoff_short() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(root.path(), &["finish: x", "down: x", "run: x"]);
        start_with(&layout, &sv.cmd(), &TEST_WAITS).unwrap();
        assert_eq!(commands(&log), ["status", "down", "status", "up", "status"]);
    }

    #[test]
    fn restart_stops_then_starts() {
        let root = tempfile::tempdir().unwrap();
        let layout = installed_layout(root.path());
        let (sv, log) = queued_sv(root.path(), &["down: x", "down: x", "run: x"]);
        restart_with(&layout, &sv.cmd(), &TEST_WAITS).unwrap();
        assert_eq!(commands(&log), ["down", "status", "status", "up", "status"]);
    }

    #[test]
    fn control_commands_report_a_failed_sv_and_a_missing_service() {
        let root = tempfile::tempdir().unwrap();
        let layout = test_layout(root.path(), true);
        let (sv, _) = queued_sv(root.path(), &["run: x"]);
        let err = start_with(&layout, &sv.cmd(), &TEST_WAITS)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not installed"), "{err}");
        install_test_files(&layout).unwrap();
        // An sv that cannot reach runsv, as for a non-root user.
        let fail = root.path().join("svfail");
        std::fs::write(&fail, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&fail, std::fs::Permissions::from_mode(0o755)).unwrap();
        let fail = SvFake(fail);
        assert!(stop_with(&layout, &fail.cmd(), &TEST_WAITS).is_err());
        assert!(start_with(&layout, &fail.cmd(), &TEST_WAITS).is_err());
        // A node that never comes up is reported, not announced as started.
        let (sv, _) = queued_sv(root.path(), &["down: x"]);
        let err = start_with(&layout, &sv.cmd(), &TEST_WAITS)
            .unwrap_err()
            .to_string();
        assert!(err.contains("did not stay running"), "{err}");
    }
}
