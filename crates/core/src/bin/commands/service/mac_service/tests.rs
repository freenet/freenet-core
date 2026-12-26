//! A pretend Mac: processes, launchd agents and an updater, so stopping
//! Freenet can be tested on Linux CI. `scripts/macos-url-scheme-e2e.sh` runs
//! the same commands against a real Freenet.app.

use super::*;
use std::cell::{Cell, RefCell};

const UID: u32 = 501;
const SELF: u32 = 999;
const APP: &str = "/Applications/Freenet.app/Contents/MacOS/freenet-bin";

#[derive(Clone, Copy, PartialEq)]
enum OnTerm {
    /// Stops its children and exits, as the wrapper and the node do.
    Exit,
    Ignore,
}

#[derive(Clone)]
struct Process {
    pid: u32,
    ppid: u32,
    comm: String,
    command: String,
    on_term: OnTerm,
}

#[derive(Default)]
struct FakeMac {
    processes: RefCell<Vec<Process>>,
    /// Loaded agents, with the pid of the job each runs, if any.
    agents: RefCell<Vec<(&'static str, Option<u32>)>>,
    stuck_agent: bool,
    ps_fails: bool,
    /// Exits, and reopens the app, once no Freenet process is left.
    updater: Option<u32>,
    signals: RefCell<Vec<String>>,
    open_errors: RefCell<Vec<&'static str>>,
    opened: Cell<usize>,
    open_does_nothing: bool,
    /// How many more times inspecting a process fails.
    failing_polls: Cell<usize>,
    /// Inspecting processes fails from the first SIGTERM on.
    polls_fail_after_sigterm: bool,
    /// A process of another user.
    foreign: Option<u32>,
}

impl FakeMac {
    fn add(&self, pid: u32, ppid: u32, command: &str) {
        let comm = command.split(' ').next().unwrap();
        self.processes.borrow_mut().push(Process {
            pid,
            ppid,
            comm: comm.to_string(),
            command: command.to_string(),
            on_term: OnTerm::Exit,
        });
    }

    /// Freenet.app as Finder starts it: no arguments, and not our launchd job.
    fn with_app() -> Self {
        let mac = Self::default();
        mac.add(100, 1, APP);
        mac.add(101, 100, &format!("{APP} network"));
        mac
    }

    fn ignore_sigterm(&self, pid: u32) {
        for p in self.processes.borrow_mut().iter_mut() {
            if p.pid == pid {
                p.on_term = OnTerm::Ignore;
            }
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

    fn stop(&self) -> Result<bool> {
        stop_everything(self, UID, SELF)
    }

    fn running(&self) -> Vec<Running> {
        running_processes(self, UID, SELF).unwrap()
    }
}

impl OrphanReapOps for FakeMac {
    fn list_processes(&self) -> Option<Vec<PsRow>> {
        (!self.ps_fails).then(|| {
            self.processes
                .borrow()
                .iter()
                .map(|p| PsRow {
                    uid: if self.foreign == Some(p.pid) {
                        502
                    } else {
                        UID
                    },
                    pid: p.pid,
                    ppid: p.ppid,
                    command: p.command.clone(),
                })
                .collect()
        })
    }
    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
        self.processes
            .borrow()
            .iter()
            .find(|p| p.pid == pid)
            .map(|p| PsProcessInfo {
                uid: UID,
                ppid: p.ppid,
                stat: "S".into(),
                comm: p.comm.clone(),
                command: p.command.clone(),
                lstart: Some(format!("start of {pid}")),
            })
    }
    fn poll_pid(&self, pid: u32) -> PidPollStatus {
        if let Some(left) = self.failing_polls.get().checked_sub(1) {
            self.failing_polls.set(left);
            return PidPollStatus::TransientError;
        }
        match self.inspect_pid(pid) {
            Some(info) => PidPollStatus::Alive(info),
            None => PidPollStatus::Gone,
        }
    }
    fn send_sigterm(&self, pid: u32) -> bool {
        self.signals.borrow_mut().push(format!("TERM {pid}"));
        if self.polls_fail_after_sigterm {
            self.failing_polls.set(usize::MAX);
        }
        let on_term = self
            .processes
            .borrow()
            .iter()
            .find(|p| p.pid == pid)
            .map(|p| p.on_term);
        if on_term == Some(OnTerm::Exit) {
            self.exit_with_children(pid);
        }
        true
    }
    fn send_sigkill(&self, pid: u32) -> bool {
        self.signals.borrow_mut().push(format!("KILL {pid}"));
        let mut processes = self.processes.borrow_mut();
        processes.retain(|p| p.pid != pid);
        for p in processes.iter_mut().filter(|p| p.ppid == pid) {
            p.ppid = 1;
        }
        true
    }
    fn record_deliberate_stop(&self, _pid: u32) {}
    fn sleep_step(&self, _duration: Duration) {
        let Some(updater) = self.updater else { return };
        let pids = self.pids();
        if pids == [updater] {
            self.exit_with_children(updater);
            self.add(200, 1, APP);
            self.add(201, 200, &format!("{APP} network"));
        }
    }
    fn should_abort(&self) -> bool {
        false
    }
}

impl MacServiceOps for FakeMac {
    fn agent_loaded(&self, label: &str) -> bool {
        self.agents.borrow().iter().any(|(l, _)| *l == label)
    }
    fn boot_out(&self, label: &str) {
        if self.stuck_agent {
            return;
        }
        let job = self
            .agents
            .borrow()
            .iter()
            .find(|(l, _)| *l == label)
            .and_then(|(_, job)| *job);
        self.agents.borrow_mut().retain(|(l, _)| *l != label);
        if let Some(pid) = job {
            self.exit_with_children(pid);
        }
    }
    fn open_app(&self, bundle: &Path) -> Result<(), String> {
        self.opened.set(self.opened.get() + 1);
        if let Some(error) = self.open_errors.borrow_mut().pop() {
            return Err(error.to_string());
        }
        if self.open_does_nothing {
            return Ok(());
        }
        self.add(
            300,
            1,
            &format!("{}/Contents/MacOS/freenet-bin", bundle.display()),
        );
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

/// Opening the app registers the agent, whose duplicate wrapper then exits: the
/// agent is loaded, but the running app is not its job.
#[test]
fn stop_ends_a_finder_app_whose_agent_is_loaded_but_idle() {
    let mac = FakeMac::with_app();
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert!(mac.agents.borrow().is_empty());
}

#[test]
fn stop_ends_both_installs_at_once() {
    let mac = FakeMac::with_app();
    mac.add(
        50,
        1,
        "/bin/bash /Users/a/.local/bin/freenet-service-wrapper.sh",
    );
    mac.add(51, 50, "/Users/a/.local/bin/freenet network");
    mac.agents
        .borrow_mut()
        .push((LEGACY_SERVICE_LAUNCHD_LABEL, Some(50)));
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
}

#[test]
fn stop_kills_an_app_that_ignores_sigterm_and_then_its_orphaned_node() {
    let mac = FakeMac::with_app();
    mac.ignore_sigterm(100);
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert_eq!(
        *mac.signals.borrow(),
        ["TERM 100", "KILL 100", "TERM 101"],
        "the node is asked to stop cleanly even when the app had to be killed"
    );
}

#[test]
fn stop_with_nothing_running_says_so() {
    assert!(!FakeMac::default().stop().unwrap());
}

/// Not ours to kill, but "stopped" would be false.
#[test]
fn stop_fails_and_names_a_node_started_from_a_terminal() {
    let mac = FakeMac::with_app();
    mac.add(70, 60, "/usr/local/bin/freenet network");
    let error = mac.stop().unwrap_err().to_string();
    assert!(error.contains("still running"), "{error}");
    assert!(error.contains("`kill 70`"), "{error}");
    assert_eq!(mac.pids(), [70], "the app stops; the terminal node is left");
}

/// Bare `freenet` runs a node too.
#[test]
fn stop_fails_for_a_bare_freenet_in_a_terminal() {
    let mac = FakeMac::default();
    mac.add(70, 60, "freenet");
    assert!(mac.stop().is_err());
}

#[test]
fn stop_ignores_an_instance_with_its_own_port_or_directories() {
    let mac = FakeMac::default();
    mac.add(70, 60, "/opt/freenet network --ws-api-port 7600");
    assert!(!mac.stop().unwrap());
    assert_eq!(mac.pids(), [70]);
}

#[test]
fn stop_fails_when_processes_cannot_be_listed() {
    let mac = FakeMac {
        ps_fails: true,
        ..FakeMac::with_app()
    };
    assert!(mac.stop().is_err());
}

#[test]
fn stop_fails_when_launchd_keeps_the_agent() {
    let mac = FakeMac {
        stuck_agent: true,
        ..FakeMac::default()
    };
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    let error = mac.stop().unwrap_err().to_string();
    assert!(error.contains(LAUNCH_AT_LOGIN_LABEL), "{error}");
}

#[test]
fn stop_leaves_another_users_node_alone() {
    let mac = FakeMac {
        foreign: Some(70),
        ..FakeMac::default()
    };
    mac.add(70, 1, "/usr/local/bin/freenet network");
    assert!(!mac.stop().unwrap());
    assert_eq!(mac.pids(), [70]);
}

#[test]
fn stop_survives_a_passing_failure_to_inspect_the_app() {
    let mac = FakeMac::with_app();
    mac.failing_polls.set(2);
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
}

/// `vim .../freenet-bin` looks like the app until its executable is checked. If
/// that never works, do not signal it, and do not claim success either.
#[test]
fn stop_never_signals_a_process_it_could_not_inspect() {
    let mac = FakeMac::default();
    mac.add(70, 60, &format!("/usr/bin/vim {APP}"));
    mac.failing_polls.set(usize::MAX);
    assert!(mac.stop().is_err());
    assert!(mac.signals.borrow().is_empty());
}

/// Its pid could belong to something else by then.
#[test]
fn stop_never_kills_a_process_it_can_no_longer_inspect() {
    let mac = FakeMac {
        polls_fail_after_sigterm: true,
        ..FakeMac::with_app()
    };
    mac.ignore_sigterm(100);
    assert!(mac.stop().is_err());
    assert!(
        !mac.signals.borrow().iter().any(|s| s.starts_with("KILL")),
        "{:?}",
        mac.signals.borrow()
    );
}

#[test]
fn a_restart_blocked_by_another_node_says_freenet_was_not_started_again() {
    let mac = FakeMac::with_app();
    mac.add(70, 60, "/usr/local/bin/freenet network");
    let error = stop_for_restart(&mac, UID, SELF).unwrap_err().to_string();
    assert!(error.contains("`kill 70`"), "{error}");
    assert!(error.contains("was not started again"), "{error}");
}

/// The updater waits for Freenet to exit and then reopens the app, so a stop
/// that looked only once would be undone seconds after it reported success.
#[test]
fn stop_also_ends_the_app_an_update_reopens() {
    let mac = FakeMac {
        updater: Some(80),
        ..FakeMac::with_app()
    };
    mac.add(
        80,
        1,
        "/bin/bash /Users/a/Library/Caches/Freenet/updater/macos-bundle-updater.sh /Applications/Freenet.app /x /y",
    );
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert!(
        !mac.signals.borrow().iter().any(|s| s.ends_with(" 80")),
        "killing the updater mid-swap could leave no app installed"
    );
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
    assert!(ensure_data_unused(&FakeMac::default(), UID, SELF).is_ok());

    let app = FakeMac::with_app();
    let error = ensure_data_unused(&app, UID, SELF).unwrap_err().to_string();
    assert!(error.contains("was not removed"), "{error}");

    // `stop` leaves these alone, but one uses the default data directory and
    // the other the default config directory, which on a Mac is the same one.
    for option in ["--ws-api-port 7600", "--data-dir /srv/other"] {
        let separate = FakeMac::default();
        separate.add(70, 60, &format!("/opt/freenet network {option}"));
        assert!(!separate.stop().unwrap());
        assert!(
            ensure_data_unused(&separate, UID, SELF).is_err(),
            "{option}"
        );
    }

    let unknown = FakeMac {
        ps_fails: true,
        ..FakeMac::default()
    };
    assert!(ensure_data_unused(&unknown, UID, SELF).is_err());
}

// ── Status ──

#[test]
fn status_reports_a_running_app() {
    let report = status_report(false, &FakeMac::with_app().running());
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
    let report = status_report(false, &mac.running());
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
    let report = status_report(false, &mac.running());
    assert!(!report.running);
    assert_eq!(report.lines[0], "Freenet service is not running.");
    assert!(report.lines[1].contains("pid 70"), "{:?}", report.lines);
}

#[test]
fn status_of_the_install_sh_agent_and_of_nothing() {
    let mac = FakeMac::default();
    mac.add(51, 50, "/Users/a/.local/bin/freenet network");
    let report = status_report(true, &mac.running());
    assert!(report.running);
    assert_eq!(report.lines, ["Freenet service is running."]);

    let report = status_report(false, &[]);
    assert!(!report.running);
    assert_eq!(report.lines, ["Freenet service is not running."]);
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

// ── Recognising processes ──

#[test]
fn command_lines_are_classified() {
    use ProcessKind::{BundleUpdater, Node, Wrapper};
    let spaced = "/Users/a/My freenet apps/Freenet.app/Contents/MacOS/freenet-bin";
    for (command, expected) in [
        (APP.to_string(), Some(Wrapper)),
        (format!("{APP} -psn_0_12345"), Some(Wrapper)),
        (
            format!("{APP} -AppleLanguages (\"en-US\", fr)"),
            Some(Wrapper),
        ),
        (format!("{APP} service run-wrapper"), Some(Wrapper)),
        (format!("{APP} network"), Some(Node)),
        (format!("{APP} update --quiet"), None),
        (spaced.to_string(), Some(Wrapper)),
        (format!("{spaced} service run-wrapper"), Some(Wrapper)),
        (format!("{spaced} network"), Some(Node)),
        ("freenet service run-wrapper".into(), Some(Wrapper)),
        ("freenet".into(), Some(Node)),
        ("/usr/local/bin/freenet local".into(), Some(Node)),
        ("freenet --ws-api-port 7600".into(), Some(Node)),
        ("freenet --version".into(), None),
        ("freenet --config-dir /x service status".into(), None),
        ("freenet service stop".into(), None),
        ("freenet uninstall".into(), None),
        ("/usr/local/bin/fdev network".into(), None),
        ("tail -f /tmp/freenet.log".into(), None),
        (
            "/bin/bash /c/updater/macos-bundle-updater.sh /a /b".into(),
            Some(BundleUpdater),
        ),
    ] {
        assert_eq!(classify_command(&command), expected, "{command}");
    }
}

#[test]
fn an_editor_with_the_binary_open_is_not_freenet() {
    let mac = FakeMac::default();
    mac.add(70, 60, &format!("vim {APP}"));
    mac.add(71, 60, "less /opt/freenet");
    assert_eq!(mac.running(), []);
    assert!(!mac.stop().unwrap());
}

#[test]
fn this_command_itself_is_not_counted() {
    let mac = FakeMac::default();
    mac.add(SELF, 60, APP);
    assert_eq!(mac.running(), []);
}

// ── The real launchctl calls, against a stand-in ──

#[test]
fn agents_are_queried_and_booted_out_by_label() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let script = tmp.path().join("launchctl");
    let log = tmp.path().join("log");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\ncase \"$*\" in print*/org.freenet.Freenet) exit 0;; esac\nexit 113\n",
            log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let never = || false;
    let ops = UnixMacServiceOps {
        processes: UnixOrphanReapOps::new(tmp.path(), &never),
        launchctl: script.as_os_str(),
    };
    assert!(ops.agent_loaded(LAUNCH_AT_LOGIN_LABEL));
    assert!(!ops.agent_loaded(LEGACY_SERVICE_LAUNCHD_LABEL));
    ops.boot_out(LAUNCH_AT_LOGIN_LABEL);
    // SAFETY: libc::getuid touches no memory.
    let uid = unsafe { libc::getuid() };
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(
        calls.lines().last(),
        Some(format!("bootout gui/{uid}/org.freenet.Freenet").as_str())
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
