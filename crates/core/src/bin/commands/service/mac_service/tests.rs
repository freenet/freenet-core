//! A pretend Mac: processes and launchd agents, so stopping Freenet can be
//! tested on Linux CI. `scripts/macos-url-scheme-e2e.sh` runs the same commands
//! against a real Freenet.app.

use super::*;
use std::cell::{Cell, RefCell};

const UID: u32 = 501;
const SELF: u32 = 999;
const APP: &str = "/Applications/Freenet.app/Contents/MacOS/freenet-bin";
const UPDATER: &str = "/bin/bash /Users/a/Library/Caches/Freenet/updater/macos-bundle-updater.sh /Applications/Freenet.app /x /y";

#[derive(Clone)]
struct Process {
    uid: u32,
    pid: u32,
    ppid: u32,
    stat: &'static str,
    exe: String,
    command: String,
    /// How long it takes to exit on SIGTERM; `None` if it never does.
    stops_in: Option<Duration>,
    exits_in: Option<Duration>,
}

#[derive(Default)]
struct FakeMac {
    processes: RefCell<Vec<Process>>,
    /// Loaded agents, with the pid of the job each runs, if any.
    agents: RefCell<Vec<(&'static str, Option<u32>)>>,
    /// The agents are loaded outside the desktop session.
    agents_outside_desktop: bool,
    restarted_in_place: RefCell<Vec<String>>,
    /// launchd never unloads an agent.
    stuck_agent: bool,
    /// How long launchd takes to stop an agent's job and unload it.
    unload_delay: Duration,
    unloading: RefCell<Vec<(String, Duration)>>,
    /// What the two process listings return instead, if set.
    executables: Option<Option<Vec<PsRow>>>,
    commands: Option<Option<Vec<PsRow>>>,
    /// The app starts an update when it is told to stop.
    update_on_sigterm: bool,
    signals: RefCell<Vec<String>>,
    open_errors: RefCell<Vec<&'static str>>,
    opened: Cell<usize>,
    open_does_nothing: bool,
}

impl FakeMac {
    /// `exe` is the command up to its first space.
    fn add(&self, pid: u32, ppid: u32, command: &str) {
        self.processes.borrow_mut().push(Process {
            uid: UID,
            pid,
            ppid,
            stat: "S",
            exe: command.split(' ').next().unwrap().to_string(),
            command: command.to_string(),
            stops_in: Some(Duration::ZERO),
            exits_in: None,
        });
    }

    /// Freenet.app as Finder starts it: no arguments, and not our launchd job.
    fn with_app() -> Self {
        let mac = Self::default();
        mac.add(100, 1, APP);
        mac.add(101, 100, &format!("{APP} network"));
        mac
    }

    /// The old install.sh agent: a shell script that runs a node.
    fn add_install_sh_agent(&self) {
        self.add(
            50,
            1,
            "/bin/bash /Users/a/.local/bin/freenet-service-wrapper.sh",
        );
        self.add(51, 50, "/Users/a/.local/bin/freenet network");
        self.agents
            .borrow_mut()
            .push((LEGACY_SERVICE_LAUNCHD_LABEL, Some(50)));
    }

    fn change(&self, pid: u32, change: impl Fn(&mut Process)) {
        let mut processes = self.processes.borrow_mut();
        change(processes.iter_mut().find(|p| p.pid == pid).unwrap());
    }

    fn unload(&self, label: &str) {
        let mut agents = self.agents.borrow_mut();
        let jobs: Vec<_> = agents.extract_if(.., |(l, _)| *l == label).collect();
        for pid in jobs.into_iter().filter_map(|(_, job)| job) {
            self.exit_with_children(pid);
        }
    }

    fn exit_with_children(&self, pid: u32) {
        self.processes
            .borrow_mut()
            .retain(|p| p.pid != pid && p.ppid != pid);
    }

    fn pids(&self) -> Vec<u32> {
        self.processes.borrow().iter().map(|p| p.pid).collect()
    }

    fn list(&self, last_column: impl Fn(&Process) -> String) -> Vec<PsRow> {
        let row = |p: &Process| PsRow {
            uid: p.uid,
            pid: p.pid,
            ppid: p.ppid,
            command: last_column(p),
        };
        let launchd = PsRow {
            uid: 0,
            pid: 1,
            ppid: 0,
            command: "S /sbin/launchd".into(),
        };
        let processes = self.processes.borrow();
        processes.iter().map(row).chain([launchd]).collect()
    }

    fn stop(&self) -> Result<bool> {
        stop_everything(self, UID, SELF)
    }

    /// The error of a `stop` that must fail.
    fn stop_error(&self) -> String {
        self.stop().unwrap_err().to_string()
    }

    fn check_data_unused(&self) -> Result<()> {
        ensure_data_unused(self, UID, SELF)
    }

    fn running(&self) -> Vec<Running> {
        running_processes(self, UID, SELF).unwrap()
    }
}

impl MacServiceOps for FakeMac {
    fn list_processes(&self) -> Option<Vec<PsRow>> {
        self.commands
            .clone()
            .unwrap_or_else(|| Some(self.list(|p| p.command.clone())))
    }
    fn list_executables(&self) -> Option<Vec<PsRow>> {
        self.executables
            .clone()
            .unwrap_or_else(|| Some(self.list(|p| format!("{}   {}", p.stat, p.exe))))
    }
    fn send_sigterm(&self, pid: u32) {
        self.signals.borrow_mut().push(format!("TERM {pid}"));
        if self.update_on_sigterm {
            self.add(80, 1, UPDATER);
        }
        let processes = self.processes.borrow().clone();
        let Some(process) = processes.iter().find(|p| p.pid == pid) else {
            return;
        };
        if process.stops_in == Some(Duration::ZERO) {
            self.exit_with_children(pid);
            return;
        }
        for p in self.processes.borrow_mut().iter_mut() {
            if p.pid == pid || p.ppid == pid {
                p.exits_in = process.stops_in;
            }
        }
    }
    fn sleep_step(&self, duration: Duration) {
        self.processes.borrow_mut().retain_mut(|p| {
            p.exits_in = p.exits_in.map(|left| left.saturating_sub(duration));
            p.exits_in != Some(Duration::ZERO)
        });
        let mut unloading = self.unloading.borrow_mut();
        for (_, left) in unloading.iter_mut() {
            *left = left.saturating_sub(duration);
        }
        for (label, _) in unloading.extract_if(.., |(_, left)| left.is_zero()) {
            self.unload(&label);
        }
    }
    fn agent_target(&self, label: &str) -> Option<String> {
        let domain = if self.agents_outside_desktop {
            "user"
        } else {
            "gui"
        };
        let agents = self.agents.borrow();
        let (label, _) = agents.iter().find(|(l, _)| *l == label)?;
        Some(format!("{domain}/{UID}/{label}"))
    }
    fn restart_in_place(&self, target: &str) -> Result<(), String> {
        self.restarted_in_place.borrow_mut().push(target.into());
        Ok(())
    }
    fn agent_pid(&self, label: &str) -> Option<u32> {
        let agents = self.agents.borrow();
        agents.iter().find(|(l, _)| *l == label)?.1
    }
    fn boot_out(&self, label: &str) {
        if self.stuck_agent {
            return;
        }
        if self.unload_delay.is_zero() {
            self.unload(label);
        } else {
            self.unloading
                .borrow_mut()
                .push((label.to_string(), self.unload_delay));
        }
    }
    fn open_app(&self, bundle: &Path) -> Result<(), String> {
        self.opened.set(self.opened.get() + 1);
        if let Some(error) = self.open_errors.borrow_mut().pop() {
            return Err(error.to_string());
        }
        if !self.open_does_nothing {
            self.add(
                300,
                1,
                &format!("{}/Contents/MacOS/freenet-bin", bundle.display()),
            );
        }
        Ok(())
    }
}

// ── Stopping ──

/// The Hacker News report: only Freenet.app installed, opened from Finder.
/// `service uninstall` and `stop` looked for `org.freenet.node`, found nothing
/// and reported success.
#[test]
fn stop_ends_an_app_opened_from_finder_and_its_node() {
    let mac = FakeMac::with_app();
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert_eq!(
        *mac.signals.borrow(),
        ["TERM 100"],
        "the app stops its node"
    );
}

#[test]
fn stop_ends_an_app_started_at_login_and_unloads_its_agent() {
    let mac = FakeMac::default();
    mac.add(100, 1, &format!("{APP} service run-wrapper"));
    mac.add(101, 100, &format!("{APP} network"));
    mac.agents
        .borrow_mut()
        .push((LAUNCH_AT_LOGIN_LABEL, Some(100)));
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert!(mac.agents.borrow().is_empty());
}

/// The app's agent is loaded but idle: opening the app registers it, and its
/// duplicate wrapper then exits.
#[test]
fn stop_ends_both_installs_at_once() {
    let mac = FakeMac::with_app();
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    mac.add_install_sh_agent();
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert!(mac.agents.borrow().is_empty());
}

#[test]
fn stop_with_nothing_running_says_so() {
    assert!(!FakeMac::default().stop().unwrap());
}

#[test]
fn stop_reports_an_agent_that_was_loaded_but_idle() {
    let mac = FakeMac::default();
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    assert!(mac.stop().unwrap());
    assert!(mac.agents.borrow().is_empty());
}

/// The app gives its node 12 seconds.
#[test]
fn stop_waits_for_the_app_to_stop_its_node() {
    let mac = FakeMac::with_app();
    mac.change(100, |p| p.stops_in = Some(Duration::from_secs(14)));
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
}

/// None is the app as macOS starts it, so none is ours to stop, but "stopped"
/// would be false.
#[test]
fn stop_fails_and_names_what_it_did_not_start() {
    for (ppid, command) in [
        (60, "/usr/local/bin/freenet network".to_string()),
        (60, "freenet".to_string()),
        (60, APP.to_string()),
        (60, format!("{APP} network")),
        // Its terminal is gone, or another launchd agent runs it.
        (1, "/opt/freenet network".to_string()),
        (1, format!("{APP} network")),
        (1, "/opt/freenet --id x".to_string()),
        (1, format!("{APP} --id x")),
    ] {
        let mac = FakeMac::with_app();
        mac.add(70, ppid, &command);
        let error = mac.stop_error();
        assert!(error.contains("still running"), "{error}");
        assert!(error.contains(&format!("pid 70: {command}\n")), "{error}");
        assert!(error.contains("`kill 70`"), "{error}");
        assert_eq!(*mac.signals.borrow(), ["TERM 100"], "{command}");
        assert_eq!(mac.pids(), [70], "{command}");
    }
}

#[test]
fn stop_gives_other_commands_a_few_seconds_to_exit() {
    let mac = FakeMac::with_app();
    mac.add(70, 60, "/usr/local/bin/freenet open x");
    mac.change(70, |p| p.exits_in = Some(Duration::from_secs(4)));
    assert!(mac.stop().unwrap());

    mac.add(71, 60, "/usr/local/bin/freenet service logs");
    assert!(mac.stop_error().contains("pid 71"));
    assert_eq!(*mac.signals.borrow(), ["TERM 100"]);
}

#[test]
fn stop_fails_when_the_app_ignores_it() {
    let mac = FakeMac::with_app();
    mac.change(100, |p| p.stops_in = None);
    let error = mac.stop_error();
    assert!(error.contains("`kill -9 100 101`"), "{error}");
    assert_eq!(*mac.signals.borrow(), ["TERM 100"]);
}

#[test]
fn stop_ignores_an_instance_with_its_own_port_or_directories() {
    let mac = FakeMac::default();
    mac.add(70, 60, "/opt/freenet network --ws-api-port 7600");
    mac.add(71, 1, &format!("{APP} --data-dir=/srv/x"));
    assert!(!mac.stop().unwrap());
    assert_eq!(mac.pids(), [70, 71]);
}

/// `ps -A` lists at least itself, so an empty list means that it failed.
#[test]
fn nothing_is_claimed_when_processes_cannot_be_listed() {
    for broken in [None, Some(Vec::new())] {
        let no_executables = FakeMac {
            executables: Some(broken.clone()),
            ..FakeMac::default()
        };
        let no_commands = FakeMac {
            commands: Some(broken),
            ..FakeMac::default()
        };
        for mac in [no_executables, no_commands] {
            assert!(mac.stop_error().contains("Could not list processes"));
            assert!(mac.check_data_unused().is_err());
        }
    }
}

#[test]
fn a_process_without_a_command_line_counts_but_is_not_stopped() {
    let mac = FakeMac {
        commands: Some(Some(FakeMac::default().list(|p| p.command.clone()))),
        ..FakeMac::with_app()
    };
    let error = mac.stop_error();
    assert!(error.contains(&format!("pid 100: {APP}")), "{error}");
    assert!(mac.signals.borrow().is_empty());
}

#[test]
fn stop_fails_when_launchd_keeps_the_agent() {
    let mac = FakeMac {
        stuck_agent: true,
        ..FakeMac::default()
    };
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    let error = mac.stop_error();
    assert!(error.contains(LAUNCH_AT_LOGIN_LABEL), "{error}");
}

/// `bootout` can return while the agent's node is still shutting down.
#[test]
fn stop_waits_for_launchd_to_finish_unloading_an_agent() {
    let mac = FakeMac {
        unload_delay: Duration::from_secs(20),
        ..FakeMac::default()
    };
    mac.add_install_sh_agent();
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert!(mac.signals.borrow().is_empty(), "launchd stops its own job");
}

/// The updater waits for Freenet to exit and then reopens the app, which would
/// undo the stop. Killing it halfway could leave no app installed.
#[test]
fn stop_and_purge_fail_at_once_during_an_update() {
    let mac = FakeMac::with_app();
    mac.add_install_sh_agent();
    mac.add(80, 1, UPDATER);
    for error in [
        mac.stop_error(),
        mac.check_data_unused().unwrap_err().to_string(),
    ] {
        assert!(error.contains("is being installed. Try again"), "{error}");
    }
    assert!(mac.signals.borrow().is_empty());
    assert_eq!(mac.pids(), [100, 101, 50, 51, 80], "nothing was stopped");
}

#[test]
fn stop_fails_when_an_update_starts_meanwhile() {
    let mac = FakeMac {
        update_on_sigterm: true,
        ..FakeMac::with_app()
    };
    let error = mac.stop_error();
    assert!(error.contains("is being installed. Try again"), "{error}");
    assert_eq!(mac.pids(), [80]);
}

/// `sudo freenet uninstall --purge` must not mistake "root runs no Freenet"
/// for "no Freenet is running".
#[test]
fn commands_refuse_to_run_as_root() {
    let mac = FakeMac::with_app();
    let error = stop_everything(&mac, 0, SELF).unwrap_err().to_string();
    assert!(error.contains("without sudo"), "{error}");
    assert!(ensure_data_unused(&mac, 0, SELF).is_err());
    assert_eq!(mac.pids(), [100, 101]);
}

// ── Purging ──

#[test]
fn purge_is_refused_while_anything_may_use_the_data() {
    assert!(FakeMac::default().check_data_unused().is_ok());

    let error = FakeMac::with_app().check_data_unused().unwrap_err();
    assert!(error.to_string().contains("was not removed"), "{error}");

    // `stop` leaves these alone, but one uses the default data directory and
    // the other the default config directory, which on a Mac is the same one.
    for option in ["--ws-api-port 7600", "--data-dir /srv/other"] {
        let mac = FakeMac::default();
        mac.add(70, 60, &format!("/opt/freenet network {option}"));
        assert!(!mac.stop().unwrap());
        assert!(mac.check_data_unused().is_err(), "{option}");
    }
}

/// `sudo` keeps $HOME on a Mac, so root's node uses this user's data. Another
/// user's does not. Neither is ours to stop.
#[test]
fn another_users_node_is_left_alone_and_roots_blocks_a_purge() {
    let mac = FakeMac::default();
    mac.add(70, 1, "/usr/local/bin/freenet network");
    mac.change(70, |p| p.uid = 502);
    assert!(!mac.stop().unwrap());
    assert!(mac.check_data_unused().is_ok());

    mac.change(70, |p| p.uid = 0);
    assert!(!mac.stop().unwrap());
    let error = mac.check_data_unused().unwrap_err().to_string();
    assert!(error.contains("`sudo kill 70`"), "{error}");
    assert_eq!(mac.pids(), [70]);
}

// ── Recognising processes ──

/// By the executable: this command itself, a zombie, and programs that only name
/// Freenet's files are not a running Freenet.
#[test]
fn only_freenet_executables_and_the_updater_count() {
    let mac = FakeMac::default();
    mac.add(SELF, 60, APP);
    mac.add(70, 60, &format!("vim {APP}"));
    mac.add(71, 60, "/bin/bash -c freenet network");
    mac.add(72, 60, "tail -f /c/macos-bundle-updater.sh x");
    mac.add(73, 60, "/opt/freenet-core/target/debug/fdev network");
    mac.add(74, 60, "/opt/freenet network");
    mac.change(74, |p| p.stat = "Z+");
    assert_eq!(mac.running(), []);
    assert!(!mac.stop().unwrap());

    // A path with spaces, and one that looks like a command.
    let exe = "/Users/a/freenet network/My Apps/Freenet 2.app/Contents/MacOS/freenet-bin";
    mac.add(75, 1, exe);
    mac.change(75, |p| p.exe = exe.to_string());
    assert_eq!(
        mac.running()[0].bundle(),
        Some("/Users/a/freenet network/My Apps/Freenet 2.app".into())
    );
    assert!(mac.stop().unwrap());
    assert_eq!(*mac.signals.borrow(), ["TERM 75"]);
}

/// The real `ps`. On a Mac the end-to-end test covers it.
#[cfg(target_os = "linux")]
#[test]
fn a_real_process_is_found_by_its_executable() {
    // SAFETY: libc::getuid touches no memory.
    let uid = unsafe { libc::getuid() };
    if uid == 0 {
        return; // root is refused
    }
    let tmp = tempfile::tempdir().unwrap();
    let exe = tmp.path().join("freenet");
    std::os::unix::fs::symlink("/bin/sleep", &exe).unwrap();
    let mut child = std::process::Command::new(&exe).arg("60").spawn().unwrap();
    let never = || false;
    let ops = UnixMacServiceOps {
        processes: UnixOrphanReapOps::new(tmp.path(), &never),
        launchctl: std::ffi::OsStr::new("false"),
    };
    let found = running_processes(&ops, uid, SELF);
    child.kill().unwrap();
    child.wait().unwrap();
    let found = found.unwrap();
    let found = found.iter().find(|p| p.pid == child.id()).unwrap();
    assert_eq!(found.exe, "freenet");
    assert_eq!(found.command, format!("{} 60", exe.display()));
    assert_eq!(found.ppid, std::process::id());
}

// ── Status ──

#[test]
fn status_reports_a_running_app() {
    let report = status_report(LegacyAgent::NotLoaded, &FakeMac::with_app().running());
    assert!(report.running);
    assert_eq!(
        report.lines,
        ["Freenet.app is running (pid 100), with its node (pid 101)."]
    );
}

#[test]
fn status_tells_an_app_without_its_node_from_a_running_service() {
    let mac = FakeMac::default();
    mac.add(100, 1, APP);
    let report = status_report(LegacyAgent::NotLoaded, &mac.running());
    assert!(!report.running);
    assert_eq!(
        report.lines,
        ["Freenet.app is running (pid 100), but its node is not."]
    );
}

#[test]
fn status_of_a_terminal_node_is_not_running_but_mentions_it() {
    let mac = FakeMac::default();
    mac.add(70, 60, "/usr/local/bin/freenet network");
    let report = status_report(LegacyAgent::NotLoaded, &mac.running());
    assert!(!report.running);
    assert_eq!(report.lines[0], "Freenet service is not running.");
    assert!(report.lines[1].contains("pid 70"), "{:?}", report.lines);
}

#[test]
fn status_of_the_install_sh_agent_and_of_nothing() {
    let mac = FakeMac::default();
    mac.add_install_sh_agent();
    assert_eq!(legacy_agent(&mac), LegacyAgent::Running);
    let report = status_report(legacy_agent(&mac), &mac.running());
    assert!(report.running);
    assert_eq!(report.lines, ["Freenet service is running."]);

    let report = status_report(LegacyAgent::NotLoaded, &[]);
    assert!(!report.running);
    assert_eq!(report.lines, ["Freenet service is not running."]);
}

/// launchd keeps an agent loaded after a clean exit. That used to be reported as
/// running.
#[test]
fn status_of_a_loaded_but_stopped_agent_is_not_running() {
    let mac = FakeMac::default();
    assert_eq!(legacy_agent(&mac), LegacyAgent::NotLoaded);
    mac.agents
        .borrow_mut()
        .push((LEGACY_SERVICE_LAUNCHD_LABEL, None));
    let report = status_report(legacy_agent(&mac), &mac.running());
    assert!(!report.running);
    assert_eq!(
        report.lines,
        ["Freenet service is loaded but stopped. Start it with `freenet service start`."]
    );

    // Nor does it hide a node that someone started by hand.
    mac.add(70, 60, "/usr/local/bin/freenet network");
    let report = status_report(legacy_agent(&mac), &mac.running());
    assert!(!report.running);
    assert!(report.lines[1].contains("pid 70"), "{:?}", report.lines);
}

// ── Starting again: `start`, `restart`, and `disable`, which restarts ──

/// `disable` restarts what is running so its node reads the marker. For an app
/// install that used to fail, and the node kept serving.
#[test]
fn a_running_app_is_what_gets_restarted() {
    let mac = FakeMac::with_app();
    let app = PathBuf::from("/Applications/Freenet.app");
    for legacy_installed in [false, true] {
        assert_eq!(
            restart_target(&mac.running(), legacy_installed, None).unwrap(),
            StartTarget::App(app.clone())
        );
    }
    mac.stop().unwrap();
    open_app_and_wait(&mac, &app, UID, SELF).unwrap();
    assert!(app_is_running(&mac.running()));
}

#[test]
fn start_prefers_an_installed_agent_then_the_app() {
    let app = PathBuf::from("/Users/a/My Apps/Freenet.app");
    assert_eq!(
        start_target(true, Some(app.clone())).unwrap(),
        StartTarget::LegacyAgent
    );
    assert_eq!(
        restart_target(&[], false, Some(app.clone())).unwrap(),
        StartTarget::App(app)
    );
    let error = start_target(false, None).unwrap_err().to_string();
    assert!(error.contains("Open Freenet.app"), "{error}");
}

#[test]
fn start_opens_the_app_or_loads_the_agent() {
    let start_with = |mac: &FakeMac, target: StartTarget| {
        let loaded = Cell::new(false);
        let result = start(mac, UID, SELF, target, || {
            loaded.set(true);
            Ok(())
        });
        (result.map_err(|e| e.to_string()), loaded.get())
    };
    let app = || StartTarget::App(PathBuf::from("/Applications/Freenet.app"));

    let stopped = FakeMac::default();
    assert_eq!(start_with(&stopped, app()), (Ok(()), false));
    assert_eq!(stopped.opened.get(), 1);

    let running = FakeMac::with_app();
    assert_eq!(start_with(&running, app()), (Ok(()), false));
    assert_eq!(running.opened.get(), 0, "it already runs");

    let without_node = FakeMac::default();
    without_node.add(100, 1, APP);
    let error = start_with(&without_node, app()).0.unwrap_err();
    assert!(error.contains("its node is not"), "{error}");

    let mac = FakeMac::default();
    assert_eq!(start_with(&mac, StartTarget::LegacyAgent), (Ok(()), true));
    assert_eq!(mac.opened.get(), 0);
}

/// The updater waits for Freenet to exit. Starting it now would make the updater
/// give up and leave the old version installed.
#[test]
fn start_fails_at_once_during_an_update() {
    let stopped = FakeMac::default();
    for mac in [stopped, FakeMac::with_app()] {
        mac.add(80, 1, UPDATER);
        for target in [
            StartTarget::LegacyAgent,
            StartTarget::App(PathBuf::from("/Applications/Freenet.app")),
        ] {
            let error = start(&mac, UID, SELF, target, || panic!("loaded the agent"))
                .unwrap_err()
                .to_string();
            assert!(error.contains("is being installed. Try again"), "{error}");
        }
        assert_eq!(mac.opened.get(), 0);
    }
}

#[test]
fn opening_the_app_retries_only_the_transient_launchservices_error() {
    let app = Path::new("/Applications/Freenet.app");
    let busy = "The application cannot be opened: error -600";
    let mac = FakeMac::default();
    mac.open_errors.borrow_mut().extend([busy, busy]);
    open_app_and_wait(&mac, app, UID, SELF).unwrap();
    assert_eq!(mac.opened.get(), 3);

    let mac = FakeMac::default();
    mac.open_errors.borrow_mut().push("no such file");
    assert!(open_app_and_wait(&mac, app, UID, SELF).is_err());
    assert_eq!(mac.opened.get(), 1);

    let mac = FakeMac {
        open_does_nothing: true,
        ..FakeMac::default()
    };
    assert!(open_app_and_wait(&mac, app, UID, SELF).is_err());
}

#[test]
fn the_installed_app_is_found_through_the_command_line_link() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let macos = root.join("Mine/Freenet.app/Contents/MacOS");
    std::fs::create_dir_all(&macos).unwrap();
    std::fs::write(macos.join("freenet-bin"), b"").unwrap();
    let link = root.join("freenet");
    std::os::unix::fs::symlink(macos.join("freenet-bin"), &link).unwrap();

    let app = root.join("Mine/Freenet.app");
    assert_eq!(installed_app(Some(&link), &[]), Some(app.clone()));
    let folders = [root.join("Empty"), root.join("Mine")];
    assert_eq!(installed_app(None, &folders), Some(app));
    assert_eq!(installed_app(None, &folders[..1]), None);
}

// ── The real launchctl calls, against a stand-in ──

/// An executable `launchctl` in `dir` that runs the shell script `body`.
fn fake_launchctl(dir: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script = dir.join("launchctl");
    std::fs::write(&script, format!("#!/bin/sh\n{body}")).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    // Another test's fork can briefly hold the file open for writing.
    for _ in 0..100 {
        match std::process::Command::new(&script).output() {
            Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) => {
                std::thread::sleep(Duration::from_millis(20))
            }
            Ok(_) | Err(_) => break,
        }
    }
    script
}

const PRINT_RUNNING: &str =
    "gui/501/org.freenet.node = {\n\tstate = running\n\n\tpid = 4242\n\tlast exit code = 0\n}";
const PRINT_STOPPED: &str =
    "gui/501/org.freenet.node = {\n\tstate = not running\n\n\tlast exit code = 0\n}";

/// An agent that was told to stop while its node is still shutting down.
const PRINT_STOPPING: &str =
    "gui/501/org.freenet.node = {\n\tstate = SIGTERMed\n\n\tpid = 4242\n\tlast exit code = 0\n}";

/// Runs `start_agent` against a launchd in which `bootstrap` and `kickstart` end
/// with the given shell commands, and the agent is loaded if `print` has output.
/// Returns the result and the launchctl calls, in order.
fn start_agent_with(
    bootstrap: &str,
    print: Option<&str>,
    kickstart: &str,
) -> (Result<(), String>, Vec<String>) {
    start_changing_agent(bootstrap, print, 1_000_000, print, kickstart)
}

/// [`start_agent_with`], but after `looks` calls `print` answers `later`.
fn start_changing_agent(
    bootstrap: &str,
    print: Option<&str>,
    looks: usize,
    later: Option<&str>,
    kickstart: &str,
) -> (Result<(), String>, Vec<String>) {
    use crate::commands::service::macos::start_agent;
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let answer = |print: Option<&str>| {
        print.map_or("exit 113".to_string(), |out| {
            format!("cat <<'EOF'\n{out}\nEOF\nexit 0")
        })
    };
    let print = format!(
        "if [ \"$(grep -c '^print' '{}')\" -le {looks} ]; then\n{}\nfi\n{}",
        log.display(),
        answer(print),
        answer(later)
    );
    let script = fake_launchctl(
        tmp.path(),
        &format!(
            "[ $# -gt 0 ] && echo \"$*\" >> '{}'\ncase \"$1\" in\n\
             bootstrap) {bootstrap};;\nkickstart) {kickstart};;\nprint) {print};;\nesac\n",
            log.display()
        ),
    );
    let plist = Path::new("/agent.plist");
    let result = start_agent(script.as_os_str(), "gui/501", plist, |_| {});
    let calls = std::fs::read_to_string(&log).unwrap();
    (
        result.map_err(|e| e.to_string()),
        calls.lines().map(str::to_string).collect(),
    )
}

const BOOTSTRAP: &str = "bootstrap gui/501 /agent.plist";
const KICKSTART: &str = "kickstart gui/501/org.freenet.node";
const PRINT: &str = "print gui/501/org.freenet.node";
const ERROR_5: &str = "echo 'Bootstrap failed: 5: Input/output error' >&2; exit 5";

/// `bootstrap` only says that the agent is loaded already. It used to be
/// reported as started while it stayed stopped.
#[test]
fn starting_a_loaded_but_stopped_agent_kickstarts_it() {
    let (result, calls) = start_agent_with(ERROR_5, Some(PRINT_STOPPED), "exit 0");
    assert_eq!(result, Ok(()));
    // No `-k`: that would restart a node that is running.
    assert_eq!(calls, [BOOTSTRAP, PRINT, KICKSTART]);
}

#[test]
fn starting_an_agent_that_was_not_loaded_only_loads_it() {
    let (result, calls) = start_agent_with("exit 0", Some(PRINT_RUNNING), "exit 1");
    assert_eq!(result, Ok(()));
    assert_eq!(calls, [BOOTSTRAP]);
}

#[test]
fn an_agent_that_does_not_load_is_not_kickstarted() {
    let (result, calls) = start_agent_with(ERROR_5, None, "exit 0");
    let error = result.unwrap_err();
    assert!(error.contains("Bootstrap failed: 5"), "{error}");
    assert_eq!(calls, [BOOTSTRAP, PRINT]);
}

/// That the agent is loaded must not turn this failure into success, too.
#[test]
fn a_failed_kickstart_of_a_stopped_agent_is_reported() {
    let kickstart = "echo 'Could not kickstart service: 37' >&2; exit 37";
    let (result, _) = start_agent_with(ERROR_5, Some(PRINT_STOPPED), kickstart);
    let error = result.unwrap_err();
    assert!(error.contains("loaded but stopped"), "{error}");
    assert!(error.contains("Could not kickstart service: 37"), "{error}");
}

/// Something else started it between the look and the kickstart.
#[test]
fn a_failed_kickstart_of_a_running_agent_is_success() {
    let (stopped, running) = (Some(PRINT_STOPPED), Some(PRINT_RUNNING));
    let (result, calls) = start_changing_agent(ERROR_5, stopped, 1, running, "exit 37");
    assert_eq!(result, Ok(()));
    assert_eq!(calls, [BOOTSTRAP, PRINT, KICKSTART, PRINT]);
}

#[test]
fn starting_a_running_agent_leaves_it_alone() {
    let (result, calls) = start_agent_with(ERROR_5, Some(PRINT_RUNNING), "exit 1");
    assert_eq!(result, Ok(()));
    assert!(!calls.contains(&KICKSTART.to_string()), "{calls:?}");
}

/// `start` right after `launchctl stop` used to take the process that was about
/// to exit for a running node, which then stayed down.
#[test]
fn starting_an_agent_that_is_shutting_down_waits_and_kickstarts_it() {
    // If launchd still calls it running, only time tells.
    for (print, looks) in [(PRINT_STOPPING, 20), (PRINT_RUNNING, 15)] {
        let stopped = Some(PRINT_STOPPED);
        let (result, calls) = start_changing_agent(ERROR_5, Some(print), looks, stopped, "exit 0");
        assert_eq!(result, Ok(()));
        let (kickstart, before) = calls.split_last().unwrap();
        assert_eq!(kickstart, KICKSTART);
        assert_eq!(before.len(), 1 + looks + 1, "{calls:?}");
    }
}

/// As when `service stop` runs at the same time.
#[test]
fn starting_an_agent_that_is_being_unloaded_loads_it_again() {
    let (result, calls) = start_changing_agent(ERROR_5, Some(PRINT_STOPPING), 3, None, "exit 113");
    assert!(result.unwrap_err().contains("Bootstrap failed: 5"));
    assert_eq!(
        calls,
        [BOOTSTRAP, PRINT, PRINT, PRINT, PRINT, BOOTSTRAP],
        "an unloaded agent cannot be kickstarted"
    );
}

#[test]
fn an_agent_that_does_not_finish_shutting_down_is_reported() {
    let (result, calls) = start_agent_with(ERROR_5, Some(PRINT_STOPPING), "exit 0");
    let error = result.unwrap_err();
    assert!(error.contains("still shutting down"), "{error}");
    assert!(!calls.contains(&KICKSTART.to_string()), "{calls:?}");
}

/// `freenet update` used to run `launchctl start` while the old process was still
/// exiting, which did nothing, and then report a successful restart.
#[test]
fn an_update_starts_the_agent_only_after_launchd_unloaded_it() {
    let mac = FakeMac {
        unload_delay: Duration::from_secs(20),
        ..FakeMac::with_app()
    };
    mac.add_install_sh_agent();
    let started = Cell::new(false);
    restart_legacy_agent(&mac, true, || {
        assert!(!mac.agent_loaded(LEGACY_SERVICE_LAUNCHD_LABEL));
        started.set(true);
        Ok(())
    })
    .unwrap();
    assert!(started.get());
    assert_eq!(mac.pids(), [100, 101], "it must leave the app alone");

    let stuck = FakeMac {
        stuck_agent: true,
        ..FakeMac::default()
    };
    stuck.add_install_sh_agent();
    let error =
        restart_legacy_agent(&stuck, true, || panic!("started a loaded agent")).unwrap_err();
    assert!(error.to_string().contains("did not unload"), "{error}");

    let failing = FakeMac::default();
    failing.add_install_sh_agent();
    assert!(restart_legacy_agent(&failing, true, || anyhow::bail!("not started")).is_err());
}

/// It could not be loaded again after unloading it, and the node would stay down.
#[test]
fn an_update_does_not_unload_an_agent_it_may_not_be_able_to_load() {
    for (agents_outside_desktop, plist_exists, target) in [
        (true, true, "user/501/org.freenet.node"),
        (false, false, "gui/501/org.freenet.node"),
    ] {
        let mac = FakeMac {
            agents_outside_desktop,
            ..FakeMac::default()
        };
        mac.add_install_sh_agent();
        restart_legacy_agent(&mac, plist_exists, || panic!("loaded the plist")).unwrap();
        assert!(mac.agent_loaded(LEGACY_SERVICE_LAUNCHD_LABEL));
        assert_eq!(*mac.restarted_in_place.borrow(), [target]);
    }
}

/// The same through the real `launchctl` calls, and when launchd refuses.
#[test]
fn an_agent_outside_the_desktop_session_is_restarted_by_launchd_itself() {
    // SAFETY: libc::getuid touches no memory.
    let uid = unsafe { libc::getuid() };
    for (kickstart, ok) in [
        ("exit 0", true),
        ("echo 'not permitted' >&2; exit 1", false),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("log");
        let script = fake_launchctl(
            tmp.path(),
            &format!(
                "case \"$*\" in\nprint\\ user/*/org.freenet.node) exit 0;;\nprint*) exit 113;;\nesac\n\
                 [ $# -gt 0 ] && echo \"$*\" >> '{}'\n{kickstart}\n",
                log.display()
            ),
        );
        let never = || false;
        let ops = UnixMacServiceOps {
            processes: UnixOrphanReapOps::new(tmp.path(), &never),
            launchctl: script.as_os_str(),
        };
        let result = restart_legacy_agent(&ops, true, || panic!("loaded the plist"));
        let command = format!("kickstart -k user/{uid}/org.freenet.node");
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            format!("{command}\n")
        );
        assert_eq!(result.is_ok(), ok);
        if let Err(error) = result {
            let error = error.to_string();
            assert!(error.contains("not permitted"), "{error}");
            assert!(error.contains(&command), "{error}");
        }
    }
}

#[test]
fn the_agents_pid_is_read_only_from_its_own_line() {
    use crate::commands::service::macos::running_agent_pid;
    assert_eq!(running_agent_pid(PRINT_RUNNING), Some(4242));
    assert_eq!(running_agent_pid(PRINT_STOPPED), None);
    assert_eq!(running_agent_pid(""), None);
    assert_eq!(running_agent_pid("\tlast pid = 7\n\tpid = (none)\n"), None);
}

/// A disabled node idles, so there is no dashboard to send anyone to.
#[test]
fn the_started_message_says_when_the_node_is_disabled() {
    use crate::commands::daemon_control::write_disabled_marker;
    use crate::commands::service::macos::started_message;
    let tmp = tempfile::tempdir().unwrap();
    for message in [started_message(None), started_message(Some(tmp.path()))] {
        assert!(message.contains("http://127.0.0.1:7509/"), "{message}");
        assert!(!message.contains("disabled"), "{message}");
    }
    write_disabled_marker(tmp.path()).unwrap();
    let message = started_message(Some(tmp.path()));
    assert!(message.contains("freenet service enable"), "{message}");
    assert!(!message.contains("7509"), "{message}");
}

/// In the GUI session and outside it, as when it was loaded over SSH.
#[test]
fn agents_are_queried_and_booted_out_by_label_wherever_they_are() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("log");
    let script = fake_launchctl(
        tmp.path(),
        &format!(
            "case \"$*\" in\n\
             print\\ gui/*/org.freenet.Freenet) exit 0;;\n\
             print\\ user/*/org.freenet.node) echo 'pid = 4242'; exit 0;;\n\
             bootout*) echo \"$*\" >> '{}';;\nesac\nexit 113\n",
            log.display()
        ),
    );
    let never = || false;
    let ops = UnixMacServiceOps {
        processes: UnixOrphanReapOps::new(tmp.path(), &never),
        launchctl: script.as_os_str(),
    };
    assert!(ops.agent_loaded(LAUNCH_AT_LOGIN_LABEL));
    assert!(ops.agent_loaded(LEGACY_SERVICE_LAUNCHD_LABEL));
    assert!(!ops.agent_loaded("org.freenet.other"));
    assert_eq!(ops.agent_pid(LEGACY_SERVICE_LAUNCHD_LABEL), Some(4242));
    assert_eq!(ops.agent_pid(LAUNCH_AT_LOGIN_LABEL), None);
    for label in AGENT_LABELS {
        ops.boot_out(label);
    }
    // SAFETY: libc::getuid touches no memory.
    let uid = unsafe { libc::getuid() };
    assert_eq!(
        std::fs::read_to_string(&log).unwrap(),
        format!("bootout user/{uid}/org.freenet.node\nbootout gui/{uid}/org.freenet.Freenet\n")
    );
}

// ── Files ──

#[test]
fn uninstall_removes_both_agents_files() {
    use crate::commands::service::macos::remove_service_files_at;
    let tmp = tempfile::tempdir().unwrap();
    let agents = tmp.path().join("Library/LaunchAgents");
    std::fs::create_dir_all(&agents).unwrap();
    for label in AGENT_LABELS {
        std::fs::write(agents.join(format!("{label}.plist")), b"x").unwrap();
    }
    std::fs::write(agents.join("com.example.other.plist"), b"x").unwrap();

    assert!(remove_service_files_at(tmp.path()).unwrap());
    let left: Vec<_> = std::fs::read_dir(&agents)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left, ["com.example.other.plist"]);
    assert!(!remove_service_files_at(tmp.path()).unwrap());
}

/// Without its plist, an agent that launchd still has loaded would be harder to
/// find and unload.
#[test]
fn uninstall_keeps_the_agents_files_if_anything_is_left() {
    let uninstall = |mac: &FakeMac, uid: u32| {
        let removed = Cell::new(false);
        let result = stop_and_remove(mac, uid, SELF, || {
            removed.set(true);
            Ok(true)
        });
        (result, removed.get())
    };

    let stuck = FakeMac {
        stuck_agent: true,
        ..FakeMac::default()
    };
    stuck
        .agents
        .borrow_mut()
        .push((LEGACY_SERVICE_LAUNCHD_LABEL, None));
    let by_hand = FakeMac::default();
    by_hand.add(70, 60, "/usr/local/bin/freenet network");
    let updating = FakeMac::default();
    updating.add(80, 1, UPDATER);
    for mac in [&stuck, &by_hand, &updating] {
        let (result, removed) = uninstall(mac, UID);
        let error = result.unwrap_err().to_string();
        assert!(error.contains("was not uninstalled"), "{error}");
        assert!(!removed, "{error}");
    }

    let (result, removed) = uninstall(&FakeMac::with_app(), 0);
    assert!(result.is_err() && !removed, "root has no Freenet to remove");

    let (result, removed) = uninstall(&FakeMac::with_app(), UID);
    assert!(result.unwrap() && removed);
}
