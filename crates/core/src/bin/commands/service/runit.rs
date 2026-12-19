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
//!   crash-loop rollback (#4073) still counts crashes. It also carries the
//!   restart backoff and the give-up cap that systemd's `RestartSec` /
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
//!   trip long before it used real memory. Only the open-file limit is set.
//! * `freenet update` does not rewrite these files the way it refreshes the
//!   systemd unit (#4287). Re-running `freenet service install --system`
//!   rewrites them.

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

/// Where `log/run` keeps the svlogd log of the node's stdout and stderr.
const SVLOGD_DIR: &str = "/var/log/freenet";

/// How long `sv` waits for the node to stop: the node drains for up to 30s on
/// TERM (`shutdown-drain-secs`), and the systemd unit allows 45s.
const SV_WAIT_SECS: &str = "60";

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

    fn installed(&self) -> bool {
        self.service_dir.join("run").is_file()
    }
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
# FREENET_SUPERVISED: a supervisor applies the update exit 42 (#4580).
# @FAST_CRASH@: ./finish handles the fast-crash exit 45 (#4551), as the
# systemd unit and the macOS wrapper do.
exec chpst -u "$SERVICE_USER" -o 65536 env HOME=@HOME@ USER="$SERVICE_USER" \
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

const FINISH_TEMPLATE: &str = r#"#!/bin/sh
# Runs after every exit of ./run and before runsv restarts it (runsv(8)):
#   $1 = exit code of ./run, or -1 if a signal killed it
#   $2 = that signal's number
# The counterpart of the systemd unit's ExecStopPost, Restart* and StartLimit*
# settings (#5125); see service/runit.rs for the reasoning.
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
# A run at least this long clears the failure count and the backoff.
MIN_HEALTHY_RUNTIME=300
# A hung `freenet update` would keep the node down; systemd bounds it too.
UPDATER_TIMEOUT_SECS=600

log() {
    echo "freenet runit finish: $*"
}

# True once an operator asked for the service to stop (sv down / sv stop).
want_down() {
    case "$(sv status . 2>/dev/null)" in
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

# Count a failure; stop the service at the cap, otherwise back off.
fail() {
    failures=$((failures + 1))
    if [ "$failures" -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
        log "giving up after $failures failures in a row; fix the cause, then run: sv up freenet"
        failures=0
        backoff=10
        save
        sv down .
        exit 0
    fi
    log "$1; failure $failures in a row, restarting in ${backoff}s"
    wait_secs=$backoff
    backoff=$((backoff * 2))
    [ "$backoff" -gt "$MAX_BACKOFF" ] && backoff=$MAX_BACKOFF
    save
    pause "$wait_secs"
}

# Apply an update or a rollback as the service account, with the stop status
# the post-stop logic in `freenet update` classifies (#4073).
run_update() {
    t=
    command -v timeout >/dev/null 2>&1 && t="timeout $UPDATER_TIMEOUT_SECS"
    # shellcheck disable=SC2086  # $t is empty or two words
    $t chpst -u @USER@ env HOME=@HOME@ USER=@USER@ LOGNAME=@USER@ \
        @POST_STOP@="$status" @BINARY@ update --quiet
}

# A requested stop is not a crash, and must not wait for anything.
if want_down; then
    log "stopped on request (exit $1, signal $2)"
    exit 0
fi

mkdir -p "$STATE"
now=$(date +%s)
started=$(cat "$STATE/started" 2>/dev/null)
failures=$(cat "$STATE/failures" 2>/dev/null)
backoff=$(cat "$STATE/backoff" 2>/dev/null)
case "$started" in ''|*[!0-9]*) started=$now ;; esac
case "$failures" in ''|*[!0-9]*) failures=0 ;; esac
case "$backoff" in ''|*[!0-9]*) backoff=10 ;; esac
runtime=$((now - started))
if [ "$runtime" -ge "$MIN_HEALTHY_RUNTIME" ]; then
    failures=0
    backoff=10
fi

sig=${2:-0}
case "$sig" in ''|*[!0-9]*) sig=0 ;; esac
if [ "$1" = "-1" ]; then
    case "$sig" in
        # HUP, INT, PIPE or TERM before the node installed its own handler: a
        # stop or `sv restart`, not a fault. The unit's "success killed" guard
        # (#5227); the node never reports a fault with these signals.
        1|2|13|15)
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
        exit 0
        ;;
    43)
        # Another Freenet node already holds the port: stand down, as the
        # unit's RestartPreventExitStatus=43 does.
        log "another Freenet node is already running; stopping this service (start it again with: sv up freenet)"
        sv down .
        exit 0
        ;;
    @PORT_IN_USE@)
        # A non-Freenet program holds the client API port. Updating cannot
        # fix that; back off and retry.
        fail "the client API port is used by another program"
        exit 0
        ;;
esac

# Every other exit: the update exit 42, the fast crash 45, panics, signals and
# startup errors all run the updater, as the unit's ExecStopPost does.
run_update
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
fail "exit $status, update exit $update_rc"
exit 0
"#;

/// The service's `finish` script. `state_dir` is a parameter so tests can run
/// the script against a temporary directory; installs use [`STATE_DIR`].
pub(crate) fn generate_finish_script(
    binary: &Path,
    username: &str,
    home: &Path,
    state_dir: &str,
) -> String {
    FINISH_TEMPLATE
        .replace("@STATE@", &sh_quote(state_dir))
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
         mkdir -p {SVLOGD_DIR}\n\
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

fn sudo_hint(action: &str) -> String {
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("freenet"));
    format!("sudo {} service {action} --system", exe.display())
}

/// Install, or rewrite, the runit service and enable it.
pub(crate) fn install(layout: &RunitLayout) -> Result<()> {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    if unsafe { libc::geteuid() } != 0 {
        bail!(
            "This system uses runit, whose services are system-wide, so installing \
             the Freenet service needs root. Run:\n  {}",
            sudo_hint("install")
        );
    }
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
    let exe = std::env::current_exe().context("Failed to get current executable path")?;
    let (username, uid, gid, home) = super::linux::resolve_system_service_account()?;
    let log_dir = super::linux::prepare_system_log_dir(&home, uid, gid)?;

    let dir = &layout.service_dir;
    let was_installed = layout.installed();
    create_dir_0755(dir)?;
    create_dir_0755(&dir.join("log"))?;
    // Written before the enable link, so runsv never sees a half-written
    // service.
    let files = [
        (
            dir.join("finish"),
            generate_finish_script(&exe, &username, &home, STATE_DIR),
        ),
        (dir.join("log/run"), generate_log_run_script()),
        (
            dir.join("run"),
            generate_run_script(&exe, &username, &home, STATE_DIR),
        ),
    ];
    for (path, content) in &files {
        super::linux::write_regular_file_nofollow(path, content.as_bytes(), Some(SCRIPT_MODE))
            .with_context(|| format!("Failed to write {}", path.display()))?;
    }

    match std::fs::read_link(&link) {
        Ok(target) if target == *dir => {}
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
        Err(_) => std::os::unix::fs::symlink(dir, &link)
            .with_context(|| format!("Failed to enable the service: link {}", link.display()))?,
    }

    println!("Freenet runit service installed: {}", dir.display());
    println!("  Service runs as user: {username}");
    println!("  Enabled by: {} -> {}", link.display(), dir.display());
    println!();
    if was_installed {
        println!("The service files were rewritten. To restart the node with them:");
        println!("  sudo sv restart {}", dir.display());
    } else {
        println!("runit starts the service within a few seconds, and on every boot.");
    }
    println!("Node logs: {}", log_dir.display());
    println!("Service output and restarts: {SVLOGD_DIR}/current");
    Ok(())
}

fn sv(args: &[&str], dir: &Path) -> Result<std::process::ExitStatus> {
    std::process::Command::new("sv")
        .args(args)
        .arg(dir)
        .status()
        .context("Failed to run sv (runit's service control tool)")
}

/// Whether a runsv still supervises `dir`, asked without printing anything.
fn supervised(dir: &Path) -> bool {
    std::process::Command::new("sv")
        .arg("status")
        .arg(dir)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn require_installed(layout: &RunitLayout) -> Result<()> {
    if layout.installed() {
        return Ok(());
    }
    bail!(
        "The Freenet runit service is not installed ({} not found). Install it with:\n  {}",
        layout.service_dir.join("run").display(),
        sudo_hint("install")
    )
}

fn sv_checked(args: &[&str], layout: &RunitLayout, action: &str) -> Result<()> {
    require_installed(layout)?;
    if !sv(args, &layout.service_dir)?.success() {
        bail!(
            "Failed to {action}. runit's sv needs root; try:\n  {}",
            sudo_hint(action)
        );
    }
    Ok(())
}

pub(crate) fn start(layout: &RunitLayout) -> Result<()> {
    sv_checked(&["up"], layout, "start")
}

pub(crate) fn stop(layout: &RunitLayout) -> Result<()> {
    sv_checked(&["-w", SV_WAIT_SECS, "stop"], layout, "stop")
}

pub(crate) fn restart(layout: &RunitLayout) -> Result<()> {
    sv_checked(&["-w", SV_WAIT_SECS, "restart"], layout, "restart")
}

/// Print `sv status` and exit with its status, like the systemd path does.
pub(crate) fn status(layout: &RunitLayout) -> Result<()> {
    require_installed(layout)?;
    let status = sv(&["status"], &layout.service_dir)?;
    std::process::exit(status.code().unwrap_or(1));
}

/// The account the installed service runs as, read back from its `run`
/// script, so uninstall can clean up that user's files.
pub(crate) fn service_user(layout: &RunitLayout) -> Option<String> {
    let script = std::fs::read_to_string(layout.service_dir.join("run")).ok()?;
    parse_service_user(&script)
}

/// Stop, disable and delete the service. Returns false if it was not
/// installed.
pub(crate) fn remove(layout: &RunitLayout) -> Result<bool> {
    let dir = &layout.service_dir;
    if !layout.installed() {
        return Ok(false);
    }
    // Best effort: it may already be stopped.
    drop(sv(&["-w", SV_WAIT_SECS, "stop"], dir));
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
        if !supervised(dir) && !supervised(&dir.join("log")) {
            gone = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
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
                (
                    "freenet",
                    format!(
                        "echo \"freenet $* status=$FREENET_POST_STOP_EXIT_CODE \
                         home=$HOME user=$USER\" >>'{log}'\n\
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

        /// Mark the run as having started `secs_ago` seconds ago.
        fn started(&self, secs_ago: u64) {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            self.set("started", &(now - secs_ago).to_string());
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
        let finish =
            generate_finish_script(Path::new("/a b/freenet"), "alice", Path::new("/h"), "/s");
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
        let status = rig.command(&script).status().unwrap();
        assert!(status.success());
        let log = rig.take_log();
        assert_eq!(
            log.lines().next().unwrap(),
            format!(
                "chpst -u alice -o 65536 env HOME=/home/al ice USER=alice LOGNAME=alice \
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
    fn finish_clean_exit_restarts_without_update() {
        let rig = Rig::new();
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
}
