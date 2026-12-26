//! macOS: find, stop and report every way Freenet can be running.
//!
//! `freenet service` used to know only the launchd agent the old `install.sh`
//! path writes (`org.freenet.node`). Most Macs run Freenet.app instead, which
//! registers a different agent (`org.freenet.Freenet`) and, when opened from
//! Finder, is not a launchd job of ours at all. Every command then reported
//! success about an agent that did not exist while the node kept running.
//!
//! So success here is decided by looking at the process table, never by what
//! `launchctl` returned. The logic takes a [`MacServiceOps`] and is compiled for
//! unit tests on every Unix, so it is tested without a Mac or a real process.

use super::launch_at_login::{
    LAUNCH_AT_LOGIN_LABEL, LEGACY_SERVICE_LAUNCHD_LABEL, macos_app_bundle_path,
};
use super::purge::{
    ORPHAN_REAP_POLL_INTERVAL, ORPHAN_REAP_SIGKILL_WAIT, ORPHAN_REAP_SIGTERM_GRACE, OrphanReapOps,
    PidPollStatus, PsProcessInfo, PsRow, UnixOrphanReapOps, has_custom_instance_flag,
    is_freenet_comm, is_zombie_stat, reap_orphan_freenet_processes_with_ops,
};
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Both launchd agents Freenet has ever registered for a user.
pub(super) const AGENT_LABELS: [&str; 2] = [LEGACY_SERVICE_LAUNCHD_LABEL, LAUNCH_AT_LOGIN_LABEL];

/// How long launchd may take to finish stopping an agent. Its own limit before
/// it kills the job is 20s by default.
const AGENT_STOP_WAIT: Duration = Duration::from_secs(30);

/// How long a Freenet.app wrapper may take to stop its node and exit. It gives
/// the node 12s (`WRAPPER_CHILD_STOP_TIMEOUT`) before killing it.
const WRAPPER_STOP_WAIT: Duration = Duration::from_secs(25);

/// How long to wait for a bundle update to finish replacing the app.
const UPDATER_WAIT: Duration = Duration::from_secs(60);

/// How long a freshly opened app may take to appear in the process table.
const APP_START_WAIT: Duration = Duration::from_secs(20);

/// Stopping one wrapper can reveal another: an update hands over to a new
/// wrapper or reopens the app. Bounded, because the final check reports
/// whatever is still there.
const STOP_ROUNDS: usize = 3;

/// What the commands need from the operating system, on top of the process
/// operations the orphan reaper already uses.
pub(super) trait MacServiceOps: OrphanReapOps {
    /// Whether launchd has this agent loaded in the user's GUI session.
    fn agent_loaded(&self, label: &str) -> bool;
    /// Ask launchd to stop and unload the agent. The caller checks the result.
    fn boot_out(&self, label: &str);
    /// Unload an agent that may be loaded outside the GUI session, as the old
    /// `launchctl load` does over SSH. Does nothing if it is not loaded.
    fn unload_elsewhere(&self, label: &str);
    /// `open <bundle>`; the error is what `open` printed.
    fn open_app(&self, bundle: &Path) -> Result<(), String>;
}

const UPDATE_JUST_FINISHED: &str =
    "An update has just finished and is opening Freenet.app. Run this command again.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProcessKind {
    /// The menu bar app, which starts and restarts its node.
    Wrapper,
    /// A node.
    Node,
    /// The script that replaces Freenet.app during an update and reopens it.
    BundleUpdater,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Running {
    pub pid: u32,
    pub ppid: u32,
    uid: u32,
    pub kind: ProcessKind,
    pub command: String,
    lstart: Option<String>,
}

impl Running {
    /// A node started with its own port or directories is a separate instance
    /// that the service commands have never touched.
    fn is_separate_instance(&self) -> bool {
        self.kind == ProcessKind::Node && has_custom_instance_flag(&self.command)
    }
}

/// The subcommands that run neither a node nor the app, so the command exits by
/// itself. `scripts/uninstall.sh` has the same list, and a test compares both
/// with the real command line.
const PASSING_SUBCOMMANDS: [&str; 9] = [
    "service",
    "update",
    "uninstall",
    "open",
    "secrets",
    "verify-release",
    "build-info",
    "set-telemetry-preference",
    "help",
];

/// Options that print something and exit, but see [`classify_args`].
const HELP_OPTIONS: [&str; 2] = ["--help", "-h"];
const VERSION_OPTIONS: [&str; 3] = ["--version", "-v", "-V"];

/// `command` split after every word or file name that is a Freenet binary's.
fn freenet_names(command: &str) -> impl Iterator<Item = (&str, &str)> {
    command
        .match_indices("freenet")
        .filter_map(|(start, name)| {
            let mut end = start + name.len();
            if command[end..].starts_with("-bin") {
                end += "-bin".len();
            }
            let (exe, rest) = command.split_at(end);
            let starts_a_name = start == 0 || command[..start].ends_with('/');
            let ends_a_name =
                rest.is_empty() || rest.starts_with(|c: char| c.is_ascii_whitespace());
            (starts_a_name && ends_a_name).then_some((exe, rest))
        })
}

/// Every way to split `command` into a Freenet executable and its arguments,
/// shortest executable first. `ps` does not quote, and an app path can contain
/// spaces, so there can be more than one candidate.
fn executable_splits(command: &str) -> impl Iterator<Item = (&str, &str)> {
    freenet_names(command).filter(|(exe, _)| {
        let is_path = ["/", "./", "../"].iter().any(|p| exe.starts_with(p));
        is_path || !exe.contains(|c: char| c.is_ascii_whitespace())
    })
}

/// What `exe` does when given `args`: run as a [`ProcessKind`], or exit by
/// itself (`Some(None)`). `None` if Freenet has no such arguments.
fn classify_args(exe: &str, args: &str) -> Option<Option<ProcessKind>> {
    let in_bundle = exe.starts_with('/') && exe.ends_with(".app/Contents/MacOS/freenet-bin");
    let args: Vec<&str> = args.split_ascii_whitespace().collect();
    let runs_a_node = |arg: &str| matches!(arg, "network" | "local");
    let is_subcommand = |arg: &str| runs_a_node(arg) || PASSING_SUBCOMMANDS.contains(&arg);
    let Some(&first) = args.first() else {
        // LaunchServices starts the app with no arguments; anywhere else a bare
        // `freenet` runs a node.
        return Some(Some(if in_bundle {
            ProcessKind::Wrapper
        } else {
            ProcessKind::Node
        }));
    };
    if !first.starts_with('-') && !is_subcommand(first) {
        return None;
    }
    // `ps` does not quote, so any word after an option can be part of its
    // value, as in `--data-dir "/x/my update"`. Only the words before that are
    // certain, and only they can show that this is not a node: a node taken for
    // something else would have its data purged under it.
    //
    // `freenet -v` prints the version, but `freenet -v network` runs a node.
    let mut words = args
        .iter()
        .copied()
        .skip_while(|arg| VERSION_OPTIONS.contains(arg));
    let Some(first) = words.next() else {
        return Some(None);
    };
    let rest: Vec<&str> = words.collect();
    let second = rest.first();
    if HELP_OPTIONS.contains(&first) {
        return Some(None);
    }
    if PASSING_SUBCOMMANDS.contains(&first) {
        let wrapper = first == "service" && second == Some(&"run-wrapper");
        return Some(wrapper.then_some(ProcessKind::Wrapper));
    }
    if runs_a_node(first)
        && second.is_some_and(|arg| HELP_OPTIONS.contains(arg) || VERSION_OPTIONS.contains(arg))
    {
        return Some(None);
    }
    // macOS can add options of its own to an app launch.
    let app_launch = in_bundle
        && ["-psn_", "-Apple", "-NS"]
            .iter()
            .any(|p| first.starts_with(p))
        && !rest
            .iter()
            .any(|arg| arg.starts_with("--") || is_subcommand(arg));
    Some(Some(if app_launch {
        ProcessKind::Wrapper
    } else {
        ProcessKind::Node
    }))
}

fn names_the_updater(command: &str) -> bool {
    command.contains("/macos-bundle-updater.sh ")
}

/// Whether a process with this command line is worth a closer look.
fn may_be_freenet(command: &str) -> bool {
    names_the_updater(command) || freenet_names(command).next().is_some()
}

/// What a command line is, going by its text alone: `vim /opt/freenet` looks
/// like a bare `freenet` here. The first split with arguments Freenet has
/// decides. A later one is a path among those arguments.
fn classify_command(command: &str) -> Option<ProcessKind> {
    let command = command.trim();
    if names_the_updater(command) {
        return Some(ProcessKind::BundleUpdater);
    }
    executable_splits(command)
        .find_map(|(exe, args)| classify_args(exe, args))
        .flatten()
}

/// What a process is. macOS reports the executable's whole path in `comm`, which
/// settles where the arguments begin; Linux only its name.
fn classify_process(info: &PsProcessInfo) -> Option<ProcessKind> {
    if is_zombie_stat(&info.stat) {
        return None;
    }
    let exe = info.comm.trim();
    let command = info.command.trim();
    if exe.rsplit('/').next() == Some("bash") {
        return names_the_updater(command).then_some(ProcessKind::BundleUpdater);
    }
    if !is_freenet_comm(exe) {
        return None;
    }
    match command.strip_prefix(exe) {
        Some(args) if args.is_empty() || args.starts_with(|c: char| c.is_ascii_whitespace()) => {
            classify_args(exe, args).flatten()
        }
        Some(_) | None => classify_command(command),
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
    Ok(scan(ops, self_uid, self_pid, &[self_uid])?.running)
}

struct Scan {
    running: Vec<Running>,
    /// A bundle updater was listed but had exited before it could be inspected.
    /// The app it reopened is then too new to be in `running`.
    updater_exited: bool,
}

/// Look for the Freenet processes of `users`.
fn scan<O: MacServiceOps>(ops: &O, self_uid: u32, self_pid: u32, users: &[u32]) -> Result<Scan> {
    refuse_root(self_uid)?;
    let rows = ops
        .list_processes()
        .filter(|rows| !rows.is_empty())
        .context("Could not list processes with `ps`, so cannot tell whether Freenet is running")?;
    let mut scan = Scan {
        running: Vec::new(),
        updater_exited: false,
    };
    for row in rows {
        if !users.contains(&row.uid)
            || row.pid == self_pid
            || row.pid <= 1
            || !may_be_freenet(&row.command)
        {
            continue;
        }
        let (kind, lstart) = match poll_settled(ops, row.pid) {
            PidPollStatus::Alive(info) if !is_zombie_stat(&info.stat) => {
                (classify_process(&info), info.lstart)
            }
            PidPollStatus::Alive(_) | PidPollStatus::Gone => {
                scan.updater_exited |= names_the_updater(&row.command);
                continue;
            }
            // It exists but could not be inspected: count it as running.
            PidPollStatus::TransientError => (classify_command(&row.command), None),
        };
        if let Some(kind) = kind {
            scan.running.push(Running {
                pid: row.pid,
                ppid: row.ppid,
                uid: row.uid,
                kind,
                command: row.command,
                lstart,
            });
        }
    }
    Ok(scan)
}

/// `poll_pid`, repeated briefly while `ps` fails on a process that exists.
fn poll_settled<O: MacServiceOps>(ops: &O, pid: u32) -> PidPollStatus {
    for _ in 0..3 {
        let status = ops.poll_pid(pid);
        if status != PidPollStatus::TransientError {
            return status;
        }
        ops.sleep_step(ORPHAN_REAP_POLL_INTERVAL);
    }
    ops.poll_pid(pid)
}

fn still_running<O: MacServiceOps>(ops: &O, process: &Running) -> bool {
    match ops.poll_pid(process.pid) {
        PidPollStatus::Alive(info) => {
            (process.lstart.is_none() || info.lstart == process.lstart)
                && classify_process(&info) == Some(process.kind)
        }
        PidPollStatus::Gone => false,
        PidPollStatus::TransientError => true,
    }
}

/// Poll until `done` returns true, for about `limit`. Returns whether it did.
fn wait_until<O: MacServiceOps>(ops: &O, limit: Duration, mut done: impl FnMut() -> bool) -> bool {
    let steps = limit
        .as_millis()
        .div_ceil(ORPHAN_REAP_POLL_INTERVAL.as_millis());
    for _ in 0..steps {
        if done() {
            return true;
        }
        ops.sleep_step(ORPHAN_REAP_POLL_INTERVAL);
    }
    done()
}

/// SIGTERM, wait, then SIGKILL whatever is provably still the same process.
/// One that could not be inspected is not signalled, since it may not be
/// Freenet at all; the final check in [`stop_everything`] still reports it.
fn terminate<O: MacServiceOps>(ops: &O, processes: &[Running], grace: Duration) {
    let processes: Vec<&Running> = processes.iter().filter(|p| p.lstart.is_some()).collect();
    for process in &processes {
        ops.send_sigterm(process.pid);
    }
    let all_gone = || !processes.iter().any(|p| still_running(ops, p));
    if wait_until(ops, grace, all_gone) {
        return;
    }
    for process in &processes {
        // Not `still_running`, which says yes when it cannot tell.
        if let PidPollStatus::Alive(info) = poll_settled(ops, process.pid)
            && info.lstart == process.lstart
            && classify_process(&info) == Some(process.kind)
        {
            ops.send_sigkill(process.pid);
        }
    }
    wait_until(ops, ORPHAN_REAP_SIGKILL_WAIT, all_gone);
}

fn of_kind(processes: &[Running], kind: ProcessKind) -> Vec<Running> {
    processes
        .iter()
        .filter(|p| p.kind == kind)
        .cloned()
        .collect()
}

/// Stop both agents, any Freenet.app and its node, and orphaned nodes, then
/// check that nothing is left. Returns whether anything had been running.
///
/// A node running in someone's terminal is not ours to kill, but it makes this
/// fail: reporting "stopped" while a node serves is the bug this module exists
/// for. One whose terminal is gone is an orphan, and is stopped.
pub(super) fn stop_everything<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
) -> Result<bool> {
    let running = || running_processes(ops, self_uid, self_pid);
    let look = || scan(ops, self_uid, self_pid, &[self_uid]);
    let first = look()?;
    let mut found = first.running.iter().any(|p| !p.is_separate_instance());
    // An updater reopens the app once Freenet has exited, perhaps while the
    // agents below are still unloading.
    let mut reopening =
        first.updater_exited || !of_kind(&first.running, ProcessKind::BundleUpdater).is_empty();

    // The agents first, so launchd does not restart what is stopped below.
    let loaded: Vec<&str> = AGENT_LABELS
        .into_iter()
        .filter(|label| ops.agent_loaded(label))
        .collect();
    found |= !loaded.is_empty();
    for label in AGENT_LABELS {
        if loaded.contains(&label) {
            ops.boot_out(label);
        } else {
            ops.unload_elsewhere(label);
        }
    }
    wait_until(ops, AGENT_STOP_WAIT, || {
        !loaded.iter().any(|label| ops.agent_loaded(label))
    });

    for _ in 0..STOP_ROUNDS {
        // One listing for both, so an updater cannot reopen the app and exit
        // between a look for apps and a look for updaters.
        let now = look()?;
        let wrappers = of_kind(&now.running, ProcessKind::Wrapper);
        let updaters = of_kind(&now.running, ProcessKind::BundleUpdater);
        if !updaters.is_empty() || now.updater_exited {
            reopening = true;
        } else if !wrappers.is_empty() {
            // The updater is done, so what it reopened is among these.
            reopening = false;
        } else if !reopening {
            break;
        }
        terminate(ops, &wrappers, WRAPPER_STOP_WAIT);
        if reopening {
            println!("Waiting for an update of Freenet.app to finish...");
        }
        // Killing an updater could leave no app installed. It waits for Freenet
        // to exit, swaps the app and reopens it, and the next round stops that.
        let updated = wait_until(ops, UPDATER_WAIT, || {
            !updaters.iter().any(|p| still_running(ops, p))
        });
        if reopening && updated {
            // `open` returns before the app is in the process table.
            let reopened = wait_until(ops, APP_START_WAIT, || {
                running().is_ok_and(|p| app_is_running(&p))
            });
            if !reopened {
                // The update may have failed, so this is not an error.
                println!(
                    "Freenet.app was being updated and may still open. If it does, run this \
                     command again."
                );
            }
            reopening = false;
        }
    }

    // A wrapper that had to be killed leaves its node behind.
    reap_orphan_freenet_processes_with_ops(
        ops,
        self_uid,
        self_pid,
        ORPHAN_REAP_SIGTERM_GRACE,
        ORPHAN_REAP_SIGKILL_WAIT,
        ORPHAN_REAP_POLL_INTERVAL,
    );

    let last = look()?;
    anyhow::ensure!(!last.updater_exited, UPDATE_JUST_FINISHED);
    let left: Vec<Running> = last
        .running
        .into_iter()
        .filter(|p| !p.is_separate_instance())
        .collect();
    if !left.is_empty() {
        anyhow::bail!("{}", still_running_message(&left));
    }
    if let Some(label) = AGENT_LABELS
        .into_iter()
        .find(|label| ops.agent_loaded(label))
    {
        anyhow::bail!(
            "launchd did not unload the Freenet agent.\n\
             Try `launchctl bootout gui/$(id -u)/{label}` to see why."
        );
    }
    Ok(found)
}

/// [`stop_everything`] before a restart. If it fails, what it did stop stays
/// stopped, so say so.
pub(super) fn stop_for_restart<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
) -> Result<()> {
    match stop_everything(ops, self_uid, self_pid) {
        Ok(_) => Ok(()),
        Err(e) => anyhow::bail!(
            "{e}\nThe Freenet service was not started again. When nothing else is running, start \
             it with `freenet service start`."
        ),
    }
}

/// [`stop_everything`], then `remove_files`, which deletes the agents' plists.
///
/// If something is still running they go anyway, so that Freenet does not come
/// back at the next login. But not while launchd has an agent loaded: without its
/// plist, the agent would be harder to find and unload.
pub(super) fn stop_and_remove<O: MacServiceOps>(
    ops: &O,
    self_uid: u32,
    self_pid: u32,
    remove_files: impl FnOnce() -> Result<bool>,
) -> Result<bool> {
    refuse_root(self_uid)?;
    let stopped = stop_everything(ops, self_uid, self_pid);
    match stopped {
        Ok(stopped) => Ok(remove_files()? || stopped),
        Err(e) if AGENT_LABELS.iter().any(|label| ops.agent_loaded(label)) => {
            anyhow::bail!("{e}\nThe Freenet service was not uninstalled.")
        }
        Err(e) => {
            remove_files()?;
            anyhow::bail!("{e}\nFreenet will no longer start when you log in.")
        }
    }
}

fn still_running_message(left: &[Running]) -> String {
    let mut message = "Freenet is still running:".to_string();
    for process in left {
        message.push_str(&format!("\n  pid {}: {}", process.pid, process.command));
    }
    if left.iter().any(|p| p.kind == ProcessKind::BundleUpdater) {
        message.push_str(
            "\nAn update is still being installed. Wait a minute, then run this command again.",
        );
    } else {
        let pids: Vec<String> = left.iter().map(|p| p.pid.to_string()).collect();
        message.push_str(&format!(
            "\nThe Freenet service did not start it, or could not stop it. Stop it with \
             `{}kill {}`, then run this command again.",
            if left.iter().any(|p| p.uid == 0) {
                "sudo "
            } else {
                ""
            },
            pids.join(" ")
        ));
    }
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
    let now =
        scan(ops, self_uid, self_pid, &[self_uid, 0]).context("Freenet's data was not removed")?;
    anyhow::ensure!(
        !now.updater_exited,
        "Freenet's data was not removed. {UPDATE_JUST_FINISHED}"
    );
    let users = now.running;
    if users.is_empty() {
        return Ok(());
    }
    anyhow::bail!(
        "Freenet's data was not removed. {}",
        still_running_message(&users)
    )
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct StatusReport {
    pub lines: Vec<String>,
    /// Whether the service, in either form, is running a node.
    pub running: bool,
}

/// What `freenet service status` says. `legacy_loaded` is the `install.sh`
/// agent, whose own wrapper is a shell script and so not in `processes`.
pub(super) fn status_report(legacy_loaded: bool, processes: &[Running]) -> StatusReport {
    let mut report = StatusReport {
        lines: Vec::new(),
        running: legacy_loaded,
    };
    if legacy_loaded {
        report.lines.push("Freenet service is running.".into());
    }
    let wrappers = of_kind(processes, ProcessKind::Wrapper);
    let nodes = of_kind(processes, ProcessKind::Node);
    for wrapper in &wrappers {
        match nodes.iter().find(|node| node.ppid == wrapper.pid) {
            Some(node) => {
                report.running = true;
                report.lines.push(format!(
                    "Freenet.app is running (pid {}), with its node (pid {}).",
                    wrapper.pid, node.pid
                ));
            }
            None => report.lines.push(format!(
                "Freenet.app is running (pid {}), but its node is not.",
                wrapper.pid
            )),
        }
    }
    if report.lines.is_empty() {
        report.lines.push("Freenet service is not running.".into());
    }
    if !legacy_loaded {
        for node in nodes
            .iter()
            .filter(|node| !wrappers.iter().any(|w| w.pid == node.ppid))
        {
            report.lines.push(format!(
                "A Freenet node is running outside the service (pid {}): {}",
                node.pid, node.command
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

/// The bundle a wrapper runs from, or `None` for a wrapper run by hand from a
/// binary outside any bundle.
fn wrapper_bundle(process: &Running) -> Option<PathBuf> {
    let end = process.command.find(".app/Contents/MacOS/freenet-bin")?;
    Some(PathBuf::from(&process.command[..end + ".app".len()]))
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
        .filter(|p| p.kind == ProcessKind::Wrapper)
        .find_map(wrapper_bundle)
    {
        Some(bundle) => Ok(StartTarget::App(bundle)),
        None => start_target(legacy_installed, app),
    }
}

/// Whether a Freenet.app is running, as opposed to only a node or the agent.
pub(super) fn app_is_running(processes: &[Running]) -> bool {
    processes.iter().any(|p| p.kind == ProcessKind::Wrapper)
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

/// Open the app and wait until it is really running.
pub(super) fn open_app_and_wait<O: MacServiceOps>(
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
        running_processes(ops, self_uid, self_pid).is_ok_and(|p| app_is_running(&p))
    });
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
    /// `~/Library/LaunchAgents`, if there is a home directory.
    pub(super) agents_dir: Option<PathBuf>,
}

impl UnixMacServiceOps<'_> {
    fn service_target(label: &str) -> String {
        // SAFETY: libc::getuid is always safe; it touches no memory.
        let uid = unsafe { libc::getuid() };
        format!("gui/{uid}/{label}")
    }
}

impl OrphanReapOps for UnixMacServiceOps<'_> {
    fn list_processes(&self) -> Option<Vec<PsRow>> {
        self.processes.list_processes()
    }
    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
        self.processes.inspect_pid(pid)
    }
    fn poll_pid(&self, pid: u32) -> PidPollStatus {
        self.processes.poll_pid(pid)
    }
    fn send_sigterm(&self, pid: u32) -> bool {
        self.processes.send_sigterm(pid)
    }
    fn send_sigkill(&self, pid: u32) -> bool {
        self.processes.send_sigkill(pid)
    }
    fn record_deliberate_stop(&self, pid: u32) {
        self.processes.record_deliberate_stop(pid)
    }
    fn sleep_step(&self, duration: Duration) {
        self.processes.sleep_step(duration)
    }
    fn should_abort(&self) -> bool {
        self.processes.should_abort()
    }
    fn begin_reap_phase(&self) {
        self.processes.begin_reap_phase()
    }
    fn launchd_query_failed(&self) -> bool {
        self.processes.launchd_query_failed()
    }
}

impl MacServiceOps for UnixMacServiceOps<'_> {
    /// `launchctl print` exits 0 exactly when the service is in the domain. It
    /// is the only reliable signal: `bootout` returns the same opaque error 5
    /// for "was not loaded" and for a real failure (#4900).
    fn agent_loaded(&self, label: &str) -> bool {
        std::process::Command::new(self.launchctl)
            .arg("print")
            .arg(Self::service_target(label))
            .output()
            .is_ok_and(|output| output.status.success())
    }

    /// By label rather than plist path, so an agent whose plist was already
    /// deleted by hand is still stopped.
    fn boot_out(&self, label: &str) {
        if let Err(e) = std::process::Command::new(self.launchctl)
            .arg("bootout")
            .arg(Self::service_target(label))
            .output()
        {
            eprintln!("Warning: could not run `launchctl bootout`: {e}");
        }
    }

    fn unload_elsewhere(&self, label: &str) {
        let Some(dir) = &self.agents_dir else { return };
        let plist = dir.join(format!("{label}.plist"));
        if !plist.exists() {
            return;
        }
        if let Err(e) = std::process::Command::new(self.launchctl)
            .arg("unload")
            .arg(&plist)
            .output()
        {
            eprintln!("Warning: could not run `launchctl unload`: {e}");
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
