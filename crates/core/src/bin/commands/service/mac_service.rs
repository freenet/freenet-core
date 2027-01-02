//! macOS: find, stop and report every way Freenet can be running.
//!
//! `freenet service` used to know only the launchd agent the old `install.sh`
//! path writes (`org.freenet.node`). Most Macs run Freenet.app instead, which
//! registers a different agent (`org.freenet.Freenet`) and, when opened from
//! Finder, is not a launchd job of ours at all. Every command then reported
//! success about an agent that did not exist while the node kept running.
//!
//! So success here is decided by looking at the process table, never by what
//! `launchctl` returned. A process is Freenet's if its executable is, whatever
//! its arguments: when in doubt, a command fails and names the pid. The logic
//! takes a [`MacServiceOps`] and is compiled for unit tests on every Unix, so it
//! is tested without a Mac or a real process.

use super::launch_at_login::{
    LAUNCH_AT_LOGIN_LABEL, LEGACY_SERVICE_LAUNCHD_LABEL, macos_app_bundle_path,
};
use super::purge::{
    ORPHAN_REAP_POLL_INTERVAL, OrphanReapOps, PsRow, UnixOrphanReapOps, has_custom_instance_flag,
    is_freenet_comm, is_freenet_network_command, is_zombie_stat, parse_ps_table,
};
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Both launchd agents Freenet has ever registered for a user.
pub(super) const AGENT_LABELS: [&str; 2] = [LEGACY_SERVICE_LAUNCHD_LABEL, LAUNCH_AT_LOGIN_LABEL];

/// How long launchd may take to finish stopping an agent. Its own limit before
/// it kills the job is 20s by default.
pub(super) const AGENT_STOP_WAIT: Duration = Duration::from_secs(30);

/// How long Freenet.app may take to stop its node and exit. It gives the node
/// 12s (`WRAPPER_CHILD_STOP_TIMEOUT`) before killing it.
const APP_STOP_WAIT: Duration = Duration::from_secs(25);

/// How long another Freenet command, such as `freenet open`, may take to exit
/// by itself before it is reported as still running.
const COMMAND_EXIT_WAIT: Duration = Duration::from_secs(5);

/// How long a freshly opened app may take to appear in the process table.
const APP_START_WAIT: Duration = Duration::from_secs(20);

const UPDATING: &str = "An update of Freenet.app is being installed. Try again in a minute.";

/// What the commands need from the operating system. `None` from a listing means
/// that it failed.
pub(super) trait MacServiceOps {
    /// Every process, with its command line.
    fn list_processes(&self) -> Option<Vec<PsRow>>;
    /// Every process, with its state and executable, separated by whitespace, in
    /// place of the command line.
    fn list_executables(&self) -> Option<Vec<PsRow>>;
    fn send_sigterm(&self, pid: u32);
    fn sleep_step(&self, duration: Duration);
    /// Where launchd has this agent loaded for the user, such as
    /// `gui/501/org.freenet.node`: in the desktop session, or else outside it.
    fn agent_target(&self, label: &str) -> Option<String>;
    fn agent_loaded(&self, label: &str) -> bool {
        self.agent_target(label).is_some()
    }
    /// The process launchd runs for this agent. A loaded agent can have none.
    fn agent_pid(&self, label: &str) -> Option<u32>;
    /// Ask launchd to stop and unload the agent. The caller checks the result.
    fn boot_out(&self, label: &str);
    /// Have launchd restart the agent without unloading it; the error is
    /// launchd's reason.
    fn restart_in_place(&self, target: &str) -> Result<(), String>;
    /// `open <bundle>`; the error is what `open` printed.
    fn open_app(&self, bundle: &Path) -> Result<(), String>;
}

/// A process that runs a Freenet executable, or the script that replaces
/// Freenet.app during an update and reopens it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Running {
    pub pid: u32,
    ppid: u32,
    uid: u32,
    exe: String,
    /// Empty if `ps` did not say.
    command: String,
}

impl Running {
    /// The command line, or else the executable.
    fn description(&self) -> &str {
        if self.command.is_empty() {
            &self.exe
        } else {
            &self.command
        }
    }

    fn is_updater(&self) -> bool {
        !is_freenet_comm(&self.exe)
    }

    /// The Freenet.app this executable is in.
    fn bundle(&self) -> Option<PathBuf> {
        let bundle = self.exe.strip_suffix("/Contents/MacOS/freenet-bin")?;
        bundle.ends_with(".app").then(|| PathBuf::from(bundle))
    }

    /// The menu bar app, which starts and restarts its node, exactly as macOS
    /// starts it. Only this is ever signalled, so anything else in the bundle
    /// must not match: it may be a node someone started by hand.
    fn is_app(&self) -> bool {
        self.ppid == 1
            && self.bundle().is_some()
            && self
                .command
                .strip_prefix(&self.exe)
                .is_some_and(|args| matches!(args, "" | " service run-wrapper"))
    }

    /// A node started with its own port or directories is a separate instance
    /// that the service commands have never touched.
    fn is_separate_instance(&self) -> bool {
        has_custom_instance_flag(&self.command)
    }
}

/// Under `sudo` we would look for root's processes and agents, find none, and
/// report success, or purge the user's data (macOS `sudo` keeps `$HOME`) while
/// their node runs.
pub(super) fn refuse_root(self_uid: u32) -> Result<()> {
    anyhow::ensure!(
        self_uid != 0,
        "Run this command without sudo: on macOS, Freenet runs as your own user."
    );
    Ok(())
}

/// Every Freenet process of this user, apart from this command itself. An error
/// means we do not know, which callers must not read as "nothing is running".
pub(super) fn running_processes<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
) -> Result<Vec<Running>> {
    look(ops, self_uid, self_pid, &[self_uid])
}

/// The Freenet processes of `users`.
fn look<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
    users: &[u32],
) -> Result<Vec<Running>> {
    refuse_root(self_uid)?;
    // Two listings, because `ps` does not mark where a path with spaces ends and
    // the arguments begin.
    let listed = |rows: Option<Vec<PsRow>>| {
        rows.filter(|rows| !rows.is_empty()).context(
            "Could not list processes with `ps`, so cannot tell whether Freenet is running",
        )
    };
    let executables = listed(ops.list_executables())?;
    let commands = listed(ops.list_processes())?;
    let mut found = Vec::new();
    for row in executables {
        let Some((stat, exe)) = row.command.split_once(|c: char| c.is_ascii_whitespace()) else {
            continue;
        };
        let exe = exe.trim();
        if !users.contains(&row.uid) || row.pid == self_pid || row.pid <= 1 || is_zombie_stat(stat)
        {
            continue;
        }
        // Without a command line it still counts, but is never stopped.
        let command = commands
            .iter()
            .find(|command| command.pid == row.pid)
            .map_or("", |command| command.command.trim());
        let is_updater =
            exe.rsplit('/').next() == Some("bash") && command.contains("/macos-bundle-updater.sh ");
        if is_updater || is_freenet_comm(exe) {
            found.push(Running {
                pid: row.pid,
                ppid: row.ppid,
                uid: row.uid,
                exe: exe.to_string(),
                command: command.to_string(),
            });
        }
    }
    Ok(found)
}

/// Poll until `done` returns true, for about `limit`. Returns whether it did.
fn wait_until<O: MacServiceOps>(
    ops: &O,
    limit: Duration,
    mut done: impl FnMut() -> Result<bool>,
) -> Result<bool> {
    let steps = limit
        .as_millis()
        .div_ceil(ORPHAN_REAP_POLL_INTERVAL.as_millis());
    for _ in 0..steps {
        if done()? {
            return Ok(true);
        }
        ops.sleep_step(ORPHAN_REAP_POLL_INTERVAL);
    }
    done()
}

/// Give the processes that `look` returns a few seconds to exit, then fail if
/// any is left.
fn ensure_none_left<O: MacServiceOps>(
    ops: &O,
    look: impl Fn() -> Result<Vec<Running>>,
) -> Result<()> {
    let mut left = Vec::new();
    wait_until(ops, COMMAND_EXIT_WAIT, || {
        left = look()?;
        Ok(left.is_empty())
    })?;
    if left.is_empty() {
        return Ok(());
    }
    anyhow::ensure!(!left.iter().any(Running::is_updater), UPDATING);
    anyhow::bail!("{}", still_running_message(&left))
}

/// Stop both agents and any Freenet.app, which stops its node, then check that
/// nothing is left. Returns whether anything had been running.
///
/// Any other node makes this fail: reporting "stopped" while it serves is the
/// bug this module exists for. It is not killed, even if its parent is gone: it
/// may be left over from a crash (`freenet service doctor` ends those), or a
/// separate instance configured by environment variables, which we cannot see.
pub(super) fn stop_everything<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
) -> Result<bool> {
    let running = || -> Result<Vec<Running>> {
        let mut running = running_processes(ops, self_uid, self_pid)?;
        running.retain(|p| !p.is_separate_instance());
        Ok(running)
    };
    let any_agent = || {
        AGENT_LABELS
            .into_iter()
            .find(|label| ops.agent_loaded(label))
    };

    // The updater reopens the app when it is done, and stopping it halfway could
    // leave no app installed.
    let first = running()?;
    anyhow::ensure!(!first.iter().any(Running::is_updater), UPDATING);
    let found = !first.is_empty() || any_agent().is_some();

    // The agents first, so launchd does not restart what is stopped below.
    for label in AGENT_LABELS.into_iter().filter(|l| ops.agent_loaded(l)) {
        ops.boot_out(label);
    }
    wait_until(ops, AGENT_STOP_WAIT, || Ok(any_agent().is_none()))?;

    for app in running()?.iter().filter(|p| p.is_app()) {
        ops.send_sigterm(app.pid);
    }
    wait_until(ops, APP_STOP_WAIT, || {
        Ok(!running()?.iter().any(Running::is_app))
    })?;

    ensure_none_left(ops, running)?;
    if let Some(label) = any_agent() {
        anyhow::bail!(
            "launchd did not unload the Freenet agent.\n\
             Try `launchctl bootout gui/$(id -u)/{label}`, or the same with `user` for `gui`, \
             to see why."
        );
    }
    Ok(found)
}

/// Restart the loaded `install.sh` agent: stop and unload it, wait until launchd
/// is done with it, then load it again with `start_legacy_agent`. Unlike
/// `service restart` it leaves Freenet.app and nodes started by hand alone, so
/// neither can make `freenet update` leave the agent stopped.
///
/// `start_legacy_agent` loads the plist into the desktop session. An agent
/// without a plist, or outside that session (as on a Mac used over SSH), might
/// not load again, so launchd restarts that one in place.
pub(super) fn restart_legacy_agent<O: MacServiceOps>(
    ops: &O,
    plist_exists: bool,
    start_legacy_agent: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let target = ops
        .agent_target(LEGACY_SERVICE_LAUNCHD_LABEL)
        .context("launchd no longer has the Freenet agent loaded")?;
    if !plist_exists || !target.starts_with("gui/") {
        return ops.restart_in_place(&target).map_err(|reason| {
            anyhow::anyhow!("{reason}\nTo restart it, run `launchctl kickstart -k {target}`.")
        });
    }
    ops.boot_out(LEGACY_SERVICE_LAUNCHD_LABEL);
    let unloaded = wait_until(ops, AGENT_STOP_WAIT, || {
        Ok(!ops.agent_loaded(LEGACY_SERVICE_LAUNCHD_LABEL))
    })?;
    let restarted = if unloaded {
        start_legacy_agent()
    } else {
        Err(anyhow::anyhow!("launchd did not unload the Freenet agent"))
    };
    restarted.map_err(|e| anyhow::anyhow!("{e:#}\nTo restart it, run `freenet service restart`."))
}

/// [`stop_everything`], then `remove_files`, which deletes the agents' plists.
/// They stay if anything is left: without its plist, an agent that launchd still
/// has loaded would be harder to find and unload.
pub(super) fn stop_and_remove<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
    remove_files: impl FnOnce() -> Result<bool>,
) -> Result<bool> {
    match stop_everything(ops, self_uid, self_pid) {
        Ok(stopped) => Ok(remove_files()? || stopped),
        Err(e) => anyhow::bail!("{e}\nThe Freenet service was not uninstalled."),
    }
}

fn still_running_message(left: &[Running]) -> String {
    let mut message = "Freenet is still running:".to_string();
    for process in left {
        message.push_str(&format!(
            "\n  pid {}: {}",
            process.pid,
            process.description()
        ));
    }
    let pids: Vec<String> = left.iter().map(|p| p.pid.to_string()).collect();
    let pids = pids.join(" ");
    let sudo = if left.iter().any(|p| p.uid == 0) {
        "sudo "
    } else {
        ""
    };
    message.push_str(&format!(
        "\nThe Freenet service did not start it, or could not stop it. Stop it with \
         `{sudo}kill {pids}`, or `{sudo}kill -9 {pids}` if that does not work, then run this \
         command again."
    ));
    message
}

/// Refuse to delete the default data directories while a process may be using
/// them, or when that cannot be determined.
pub(super) fn ensure_data_unused<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
) -> Result<()> {
    // Even a node with its own `--data-dir`: its config, logs and cache can
    // still be in the directories a purge deletes.
    // And one started with `sudo`, which keeps $HOME on a Mac, uses this user's
    // directories.
    ensure_none_left(ops, || look(ops, self_uid, self_pid, &[self_uid, 0]))
        .map_err(|e| anyhow::anyhow!("Freenet's data was not removed. {e}"))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct StatusReport {
    pub lines: Vec<String>,
    /// Whether the service, in either form, is running a node.
    pub running: bool,
}

/// The state of the agent `freenet service install` registers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LegacyAgent {
    NotLoaded,
    /// launchd knows it but runs no process for it, as after a clean exit.
    Stopped,
    Running,
}

pub(super) fn legacy_agent<O: MacServiceOps>(ops: &O) -> LegacyAgent {
    if ops.agent_pid(LEGACY_SERVICE_LAUNCHD_LABEL).is_some() {
        LegacyAgent::Running
    } else if ops.agent_loaded(LEGACY_SERVICE_LAUNCHD_LABEL) {
        LegacyAgent::Stopped
    } else {
        LegacyAgent::NotLoaded
    }
}

/// What `freenet service status` says. `legacy` is the `install.sh` agent,
/// whose own wrapper is a shell script and so not in `processes`.
pub(super) fn status_report(legacy: LegacyAgent, processes: &[Running]) -> StatusReport {
    let mut report = StatusReport {
        lines: Vec::new(),
        running: legacy == LegacyAgent::Running,
    };
    match legacy {
        LegacyAgent::NotLoaded => {}
        LegacyAgent::Stopped => report.lines.push(
            "Freenet service is loaded but stopped. Start it with `freenet service start`.".into(),
        ),
        LegacyAgent::Running => report.lines.push("Freenet service is running.".into()),
    }
    let (apps, others): (Vec<&Running>, Vec<&Running>) = processes
        .iter()
        .filter(|p| !p.is_updater())
        .partition(|p| p.is_app());
    for app in &apps {
        let node = others
            .iter()
            .find(|p| p.ppid == app.pid && is_freenet_network_command(&p.command));
        report.lines.push(match node {
            Some(node) => {
                report.running = true;
                format!(
                    "Freenet.app is running (pid {}), with its node (pid {}).",
                    app.pid, node.pid
                )
            }
            None => format!(
                "Freenet.app is running (pid {}), but its node is not.",
                app.pid
            ),
        });
    }
    if report.lines.is_empty() {
        report.lines.push("Freenet service is not running.".into());
    }
    if legacy != LegacyAgent::Running {
        for other in others
            .iter()
            .filter(|p| !apps.iter().any(|app| app.pid == p.ppid))
        {
            report.lines.push(format!(
                "A Freenet process is running outside the service (pid {}): {}",
                other.pid,
                other.description()
            ));
        }
    }
    report
}

/// What to bring back up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StartTarget {
    /// The agent `freenet service install` registered.
    LegacyAgent,
    /// Freenet.app.
    App(PathBuf),
}

/// What `start` should start: an installed agent, else the app.
pub(super) fn start_target(legacy_installed: bool, app: Option<PathBuf>) -> Result<StartTarget> {
    if legacy_installed {
        return Ok(StartTarget::LegacyAgent);
    }
    app.map(StartTarget::App).context(
        "Freenet is not installed as a service. Open Freenet.app, or run \
         `freenet service install` if you do not use the app.",
    )
}

/// What a restart should bring back: the app if that is what is running.
pub(super) fn restart_target(
    processes: &[Running],
    legacy_installed: bool,
    app: Option<PathBuf>,
) -> Result<StartTarget> {
    match processes
        .iter()
        .filter(|p| p.is_app())
        .find_map(Running::bundle)
    {
        Some(bundle) => Ok(StartTarget::App(bundle)),
        None => start_target(legacy_installed, app),
    }
}

/// Whether a Freenet.app is running, as opposed to only a node or the agent.
pub(super) fn app_is_running(processes: &[Running]) -> bool {
    processes.iter().any(Running::is_app)
}

/// The installed Freenet.app: the bundle this command belongs to (it usually
/// runs through a link in `/usr/local/bin`), else one in `folders`.
pub(super) fn installed_app(exe: Option<&Path>, folders: &[PathBuf]) -> Option<PathBuf> {
    exe.and_then(|exe| macos_app_bundle_path(&std::fs::canonicalize(exe).ok()?))
        .or_else(|| {
            folders
                .iter()
                .map(|folder| folder.join("Freenet.app"))
                .find(|app| app.is_dir())
        })
}

/// Start `target`; `start_legacy_agent` loads the `install.sh` agent. Refuses
/// during an update: the updater waits for Freenet to exit, and gives up if it
/// does not.
pub(super) fn start<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
    target: StartTarget,
    start_legacy_agent: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let processes = running_processes(ops, self_uid, self_pid)?;
    anyhow::ensure!(!processes.iter().any(Running::is_updater), UPDATING);
    let bundle = match target {
        StartTarget::LegacyAgent => return start_legacy_agent(),
        StartTarget::App(bundle) => bundle,
    };
    if app_is_running(&processes) {
        anyhow::ensure!(
            status_report(LegacyAgent::NotLoaded, &processes).running,
            "Freenet.app is running, but its node is not. Choose Start in its menu bar \
             menu, or run `freenet service restart`."
        );
        return Ok(());
    }
    open_app_and_wait(ops, &bundle, self_uid, self_pid)
}

/// Open the app and wait until it is really running.
fn open_app_and_wait<O: MacServiceOps>(
    ops: &O,
    bundle: &Path,
    self_uid: u32,
    self_pid: u32,
) -> Result<()> {
    let mut result = ops.open_app(bundle);
    for _ in 0..4 {
        match &result {
            // LaunchServices can still be tracking the copy that just exited
            // (error -600, #5956).
            Err(error) if error.contains("-600") => {
                ops.sleep_step(Duration::from_secs(1));
                result = ops.open_app(bundle);
            }
            Ok(()) | Err(_) => break,
        }
    }
    if let Err(error) = result {
        anyhow::bail!("Could not open {}: {error}", bundle.display());
    }
    let started = wait_until(ops, APP_START_WAIT, || {
        Ok(app_is_running(&running_processes(ops, self_uid, self_pid)?))
    })?;
    anyhow::ensure!(
        started,
        "{} was opened but is not running",
        bundle.display()
    );
    Ok(())
}

/// The real operating system.
pub(super) struct UnixMacServiceOps<'a> {
    pub(super) processes: UnixOrphanReapOps<'a>,
    pub(super) launchctl: &'a std::ffi::OsStr,
}

impl UnixMacServiceOps<'_> {
    /// Where launchd can have the agent: the GUI session, or outside it, as
    /// when it was loaded over SSH.
    fn service_targets(label: &str) -> [String; 2] {
        // SAFETY: libc::getuid is always safe; it touches no memory.
        let uid = unsafe { libc::getuid() };
        ["gui", "user"].map(|domain| format!("{domain}/{uid}/{label}"))
    }

    /// `launchctl print` exits 0 exactly when the service is in the domain. It
    /// is the only reliable signal: `bootout` returns the same opaque error 5
    /// for "was not loaded" and for a real failure (#4900).
    fn is_loaded(&self, target: &str) -> bool {
        std::process::Command::new(self.launchctl)
            .args(["print", target])
            .output()
            .is_ok_and(|output| output.status.success())
    }
}

impl MacServiceOps for UnixMacServiceOps<'_> {
    fn list_processes(&self) -> Option<Vec<PsRow>> {
        self.processes.list_processes()
    }

    fn send_sigterm(&self, pid: u32) {
        self.processes.send_sigterm(pid);
    }

    fn sleep_step(&self, duration: Duration) {
        self.processes.sleep_step(duration)
    }

    fn list_executables(&self) -> Option<Vec<PsRow>> {
        let output = std::process::Command::new("ps")
            .args([
                "-A", "-ww", "-o", "uid=", "-o", "pid=", "-o", "ppid=", "-o", "stat=", "-o",
                "comm=",
            ])
            .output()
            .ok()
            .filter(|output| output.status.success())?;
        Some(parse_ps_table(&String::from_utf8_lossy(&output.stdout)))
    }

    fn agent_target(&self, label: &str) -> Option<String> {
        Self::service_targets(label)
            .into_iter()
            .find(|target| self.is_loaded(target))
    }

    fn restart_in_place(&self, target: &str) -> Result<(), String> {
        use super::macos::{LaunchctlOutcome, classify_launchctl};
        let output = std::process::Command::new(self.launchctl)
            .args(["kickstart", "-k", target])
            .output()
            .map_err(|e| e.to_string())?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        match classify_launchctl(output.status.code(), &stderr) {
            LaunchctlOutcome::Failed(reason) => Err(reason),
            LaunchctlOutcome::Ok | LaunchctlOutcome::AlreadyInState => Ok(()),
        }
    }

    fn agent_pid(&self, label: &str) -> Option<u32> {
        Self::service_targets(label).iter().find_map(|target| {
            let output = std::process::Command::new(self.launchctl)
                .args(["print", target])
                .output()
                .ok()
                .filter(|output| output.status.success())?;
            super::macos::running_agent_pid(&String::from_utf8_lossy(&output.stdout))
        })
    }

    /// By label rather than plist path, so an agent whose plist was already
    /// deleted by hand is still stopped.
    fn boot_out(&self, label: &str) {
        for target in Self::service_targets(label) {
            if !self.is_loaded(&target) {
                continue;
            }
            if let Err(e) = std::process::Command::new(self.launchctl)
                .args(["bootout", &target])
                .output()
            {
                eprintln!("Warning: could not run `launchctl bootout`: {e}");
            }
        }
    }

    fn open_app(&self, bundle: &Path) -> Result<(), String> {
        let output = std::process::Command::new("/usr/bin/open")
            .arg(bundle)
            .output()
            .map_err(|e| e.to_string())?;
        if output.status.success() {
            return Ok(());
        }
        Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
    }
}

#[cfg(test)]
mod tests;
