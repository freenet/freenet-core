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
    /// Exits, and its pid goes to a process that looks the same.
    PidReused,
}

#[derive(Clone)]
struct Process {
    pid: u32,
    ppid: u32,
    comm: String,
    command: String,
    on_term: OnTerm,
    lstart: String,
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
    /// The updater does that right after being listed, before it is inspected.
    updater_exits_once_listed: bool,
    /// How long `open` takes to put the app in the process table, and how much
    /// of that is left once the updater has run it.
    open_delay: Duration,
    opening: Cell<Option<Duration>>,
    /// How long launchd takes to stop an agent's job and unload it.
    unload_delay: Duration,
    unloading: RefCell<Vec<(&'static str, Duration)>>,
    /// The job of a launchd agent that is not Freenet's.
    other_agents_job: Option<u32>,
    signals: RefCell<Vec<String>>,
    open_errors: RefCell<Vec<&'static str>>,
    opened: Cell<usize>,
    open_does_nothing: bool,
    /// How many more times inspecting a process fails.
    failing_polls: Cell<usize>,
    /// Inspecting processes fails from the first SIGTERM on.
    polls_fail_after_sigterm: bool,
    /// A process of another user, and that user.
    foreign: Option<(u32, u32)>,
    lists_nothing: bool,
    listings: Cell<usize>,
    /// An updater is in this listing, and has exited by the time it is inspected.
    updater_in_listing: Option<usize>,
    /// An agent loaded outside the GUI session, and its job.
    agent_elsewhere: Option<(&'static str, u32)>,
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
            lstart: format!("start of {pid}"),
        });
    }

    /// Freenet.app as Finder starts it: no arguments, and not our launchd job.
    fn with_app() -> Self {
        let mac = Self::default();
        mac.add(100, 1, APP);
        mac.add(101, 100, &format!("{APP} network"));
        mac
    }

    fn on_sigterm(&self, pid: u32, on_term: OnTerm) {
        for p in self.processes.borrow_mut().iter_mut() {
            if p.pid == pid {
                p.on_term = on_term;
            }
        }
    }

    fn ignore_sigterm(&self, pid: u32) {
        self.on_sigterm(pid, OnTerm::Ignore);
    }

    /// The updater exits, having told macOS to open the app.
    fn finish_update(&self) {
        self.exit_with_children(self.updater.unwrap());
        self.opening.set(Some(self.open_delay));
    }

    fn unload(&self, label: &str) {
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

    fn exit_with_children(&self, pid: u32) {
        self.processes
            .borrow_mut()
            .retain(|p| p.pid != pid && p.ppid != pid);
    }

    fn pids(&self) -> Vec<u32> {
        self.processes.borrow().iter().map(|p| p.pid).collect()
    }

    fn look_at(&self, pid: u32) -> Option<PsProcessInfo> {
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
                lstart: Some(p.lstart.clone()),
            })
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
        self.listings.set(self.listings.get() + 1);
        if self.lists_nothing {
            return Some(Vec::new());
        }
        let passing_updater =
            (self.updater_in_listing == Some(self.listings.get())).then(|| PsRow {
                uid: UID,
                pid: 80,
                ppid: 1,
                command: UPDATER.into(),
            });
        let rows = (!self.ps_fails).then(|| {
            self.processes
                .borrow()
                .iter()
                .map(|p| PsRow {
                    uid: match self.foreign {
                        Some((pid, uid)) if pid == p.pid => uid,
                        Some(_) | None => UID,
                    },
                    pid: p.pid,
                    ppid: p.ppid,
                    command: p.command.clone(),
                })
                .chain([PsRow {
                    uid: 0,
                    pid: 1,
                    ppid: 0,
                    command: "/sbin/launchd".into(),
                }])
                .chain(passing_updater)
                .collect()
        });
        if self.updater_exits_once_listed && self.updater.is_some_and(|u| self.pids() == [u]) {
            self.finish_update();
        }
        rows
    }
    fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
        if self.other_agents_job == Some(pid) {
            return None;
        }
        self.look_at(pid)
    }
    fn poll_pid(&self, pid: u32) -> PidPollStatus {
        if let Some(left) = self.failing_polls.get().checked_sub(1) {
            self.failing_polls.set(left);
            return PidPollStatus::TransientError;
        }
        match self.look_at(pid) {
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
        match on_term {
            Some(OnTerm::Exit) => self.exit_with_children(pid),
            Some(OnTerm::PidReused) => {
                for p in self.processes.borrow_mut().iter_mut() {
                    if p.pid == pid {
                        p.lstart = "later".into();
                    }
                }
            }
            Some(OnTerm::Ignore) | None => {}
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
    fn sleep_step(&self, duration: Duration) {
        for (_, left) in self.unloading.borrow_mut().iter_mut() {
            *left = left.saturating_sub(duration);
        }
        let unloaded: Vec<_> = self
            .unloading
            .borrow_mut()
            .extract_if(.., |(_, left)| left.is_zero())
            .collect();
        for (label, _) in unloaded {
            self.unload(label);
        }

        if let Some(left) = self.opening.get() {
            let left = left.saturating_sub(duration);
            self.opening.set((!left.is_zero()).then_some(left));
            if left.is_zero() {
                self.add(200, 1, APP);
                self.add(201, 200, &format!("{APP} network"));
            }
        } else if self.updater.is_some_and(|updater| self.pids() == [updater]) {
            self.finish_update();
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
        if self.unload_delay.is_zero() {
            self.unload(label);
            return;
        }
        for known in AGENT_LABELS.into_iter().filter(|known| *known == label) {
            self.unloading.borrow_mut().push((known, self.unload_delay));
        }
    }
    fn unload_elsewhere(&self, label: &str) {
        if let Some((_, job)) = self.agent_elsewhere.filter(|(l, _)| *l == label) {
            self.exit_with_children(job);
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
        foreign: Some((70, 502)),
        ..FakeMac::default()
    };
    mac.add(70, 1, "/usr/local/bin/freenet network");
    assert!(!mac.stop().unwrap());
    assert_eq!(mac.pids(), [70]);
    assert!(ensure_data_unused(&mac, UID, SELF).is_ok());
}

/// `sudo` keeps $HOME on a Mac, so such a node uses this user's data.
#[test]
fn purge_is_refused_while_a_node_runs_as_root() {
    let mac = FakeMac {
        foreign: Some((70, 0)),
        ..FakeMac::default()
    };
    mac.add(70, 60, "/usr/local/bin/freenet network");
    let error = ensure_data_unused(&mac, UID, SELF).unwrap_err().to_string();
    assert!(error.contains("pid 70"), "{error}");
    assert!(error.contains("sudo kill 70"), "{error}");
    assert!(!mac.stop().unwrap(), "not this user's to stop");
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

const UPDATER: &str = "/bin/bash /Users/a/Library/Caches/Freenet/updater/macos-bundle-updater.sh /Applications/Freenet.app /x /y";

/// The updater waits for Freenet to exit and then reopens the app, so a stop
/// that looked only once would be undone seconds after it reported success.
#[test]
fn stop_also_ends_the_app_an_update_reopens() {
    // `open` returns before the app runs, and a new copy is checked first.
    for open_delay in [Duration::ZERO, Duration::from_secs(10)] {
        let mac = FakeMac {
            updater: Some(80),
            open_delay,
            ..FakeMac::with_app()
        };
        mac.add(80, 1, UPDATER);
        assert!(mac.stop().unwrap());
        assert_eq!(mac.pids(), Vec::<u32>::new());
        assert!(mac.opening.get().is_none(), "stopped before the app opened");
        assert!(mac.signals.borrow().contains(&"TERM 200".to_string()));
        assert!(
            !mac.signals.borrow().iter().any(|s| s.ends_with(" 80")),
            "killing the updater mid-swap could leave no app installed"
        );
    }
}

/// The updater can be gone by the time it is looked at more closely, with the
/// app it reopened not running yet.
#[test]
fn stop_ends_the_reopened_app_when_the_updater_exits_unseen() {
    let mac = FakeMac {
        updater: Some(80),
        updater_exits_once_listed: true,
        open_delay: Duration::from_secs(10),
        ..FakeMac::default()
    };
    mac.add(80, 1, UPDATER);
    mac.stop().unwrap();
    assert_eq!(*mac.signals.borrow(), ["TERM 200"]);
    assert_eq!(mac.pids(), Vec::<u32>::new());
}

/// Stopping the updater mid-swap could leave no app, and calling this stopped
/// would be undone when it reopens the app.
#[test]
fn an_updater_that_does_not_finish_is_a_failure() {
    let mac = FakeMac::default();
    mac.add(80, 1, UPDATER);
    // The same if it cannot be inspected.
    for failing_polls in [0, usize::MAX] {
        mac.failing_polls.set(failing_polls);
        let error = mac.stop().unwrap_err().to_string();
        assert!(error.contains("still being installed"), "{error}");
        assert!(ensure_data_unused(&mac, UID, SELF).is_err());
        assert!(mac.signals.borrow().is_empty());
    }
}

/// The same at whichever look the updater is caught exiting, the last included.
#[test]
fn stop_is_never_reported_while_an_updater_reopens_the_app() {
    let quiet = FakeMac::default();
    assert!(!quiet.stop().unwrap());
    let last = quiet.listings.get();
    assert!(last > 1);
    let mac = FakeMac {
        updater_in_listing: Some(last),
        ..FakeMac::default()
    };
    let error = mac.stop().unwrap_err().to_string();
    assert!(error.contains("just finished"), "{error}");
    assert_eq!(mac.listings.get(), last);
}

/// `ps -A` lists at least itself, so an empty list means that it failed.
#[test]
fn an_empty_process_list_is_a_failure() {
    let mac = FakeMac {
        lists_nothing: true,
        ..FakeMac::default()
    };
    assert!(mac.stop().is_err());
    assert!(ensure_data_unused(&mac, UID, SELF).is_err());
}

/// As the old `launchctl load` does over SSH.
#[test]
fn stop_unloads_an_agent_loaded_outside_the_gui_session() {
    let mac = FakeMac {
        agent_elsewhere: Some((LEGACY_SERVICE_LAUNCHD_LABEL, 50)),
        ..FakeMac::default()
    };
    mac.add(
        50,
        1,
        "/bin/bash /Users/a/.local/bin/freenet-service-wrapper.sh",
    );
    mac.add(51, 50, "/Users/a/.local/bin/freenet network");
    assert!(mac.stop().unwrap());
    assert_eq!(mac.pids(), Vec::<u32>::new());
    assert!(mac.signals.borrow().is_empty());
}

/// Nothing is running at that moment, but the app is about to.
#[test]
fn purge_is_refused_when_an_updater_has_just_exited() {
    let mac = FakeMac {
        updater: Some(80),
        updater_exits_once_listed: true,
        ..FakeMac::default()
    };
    mac.add(80, 1, UPDATER);
    let error = ensure_data_unused(&mac, UID, SELF).unwrap_err().to_string();
    assert!(error.contains("was not removed"), "{error}");
    assert!(error.contains("just finished"), "{error}");
}

/// Unloading the agent ends the app it runs, so the updater can finish while
/// `stop` is still waiting for launchd.
#[test]
fn stop_ends_the_app_reopened_while_an_agent_unloads() {
    let mac = FakeMac {
        updater: Some(80),
        open_delay: Duration::from_secs(10),
        unload_delay: Duration::from_secs(5),
        ..FakeMac::default()
    };
    mac.add(80, 1, UPDATER);
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    assert!(mac.stop().unwrap());
    assert_eq!(*mac.signals.borrow(), ["TERM 200"]);
    assert_eq!(mac.pids(), Vec::<u32>::new());
}

/// `bootout` can return while the agent's node is still shutting down.
#[test]
fn stop_waits_for_launchd_to_finish_unloading_an_agent() {
    let mac = FakeMac {
        unload_delay: Duration::from_secs(20),
        ..FakeMac::default()
    };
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
    assert!(mac.signals.borrow().is_empty(), "launchd stops its own job");
}

/// The app exits on SIGTERM and something else gets its pid while `stop` waits
/// for another one, which does have to be killed.
#[test]
fn stop_never_kills_a_process_that_got_a_reused_pid() {
    let mac = FakeMac::default();
    mac.add(100, 1, APP);
    mac.add(110, 1, APP);
    mac.on_sigterm(100, OnTerm::PidReused);
    mac.ignore_sigterm(110);
    terminate(&mac, &mac.running(), Duration::from_secs(1));
    assert_eq!(*mac.signals.borrow(), ["TERM 100", "TERM 110", "KILL 110"]);
}

/// Once the pid belongs to something else, the process it was sent to is gone.
#[test]
fn a_reused_pid_counts_as_stopped() {
    let mac = FakeMac::with_app();
    let app = mac.running().remove(0);
    assert!(still_running(&mac, &app));
    mac.on_sigterm(100, OnTerm::PidReused);
    mac.send_sigterm(100);
    assert!(!still_running(&mac, &app));
}

/// Its parent is launchd, as an orphan's is, but launchd would only start it
/// again.
#[test]
fn stop_spares_a_node_that_another_launchd_agent_runs() {
    let mac = FakeMac {
        other_agents_job: Some(70),
        ..FakeMac::with_app()
    };
    mac.add(70, 1, "/opt/freenet network");
    let error = mac.stop().unwrap_err().to_string();
    assert!(error.contains("pid 70"), "{error}");
    assert_eq!(*mac.signals.borrow(), ["TERM 100"]);
    assert_eq!(mac.pids(), [70]);
}

#[test]
fn stop_leaves_passing_commands_alone() {
    let mac = FakeMac::default();
    mac.add(70, 60, &format!("/usr/local/bin/freenet open {APP}"));
    mac.add(71, 60, "/usr/local/bin/freenet verify-release /x/freenet");
    assert!(!mac.stop().unwrap());
    assert!(ensure_data_unused(&mac, UID, SELF).is_ok());
    assert!(mac.signals.borrow().is_empty());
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

fn repo_script(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// `scripts/test-uninstall-sh.sh` runs the same cases through `uninstall.sh`.
#[test]
fn processes_are_recognised() {
    let cases = repo_script("mac-process-cases.txt");
    let mut checked = 0;
    for case in cases.lines().filter(|l| !l.starts_with('#')) {
        let mut fields = case.splitn(3, '|');
        let mut field = || fields.next().unwrap_or_else(|| panic!("{case}"));
        let (kind, comm, command) = (field(), field(), field());
        let mac = FakeMac::default();
        mac.add(70, 60, command);
        mac.processes.borrow_mut()[0].comm = comm.to_string();
        if comm.is_empty() {
            mac.failing_polls.set(usize::MAX);
        }
        let expected = match kind {
            "app" => Some(ProcessKind::Wrapper),
            "node" => Some(ProcessKind::Node),
            "none" => None,
            other => panic!("unknown kind {other}"),
        };
        let found = mac.running().first().map(|p| p.kind);
        assert_eq!(found, expected, "{case}");
        checked += 1;
    }
    assert!(checked > 40, "only {checked} cases");
}

#[test]
fn the_updater_is_recognised_by_its_shell() {
    let mac = FakeMac::default();
    mac.add(80, 1, UPDATER);
    mac.add(81, 60, "vim /c/updater/macos-bundle-updater.sh x");
    let running = mac.running();
    assert_eq!(of_kind(&running, ProcessKind::BundleUpdater).len(), 1);
    assert_eq!(running.len(), 1);
}

/// A zombie has exited; only its parent has not noticed.
#[test]
fn a_zombie_is_not_running() {
    let mut info = FakeMac::with_app().look_at(100).unwrap();
    assert_eq!(classify_process(&info), Some(ProcessKind::Wrapper));
    info.stat = "Z+".into();
    assert_eq!(classify_process(&info), None);
}

/// Whatever clap would run as a node or the app must be recognised as one, or a
/// purge could delete the data under it.
#[test]
fn every_command_line_that_runs_a_node_is_recognised() {
    use crate::{Cli, Command, commands::service::ServiceCommand};
    use clap::Parser;
    let words = [
        "network",
        "local",
        "update",
        "service",
        "run-wrapper",
        "help",
        // Arguments with spaces, which `ps` does not quote.
        "my update",
        "a service run-wrapper",
        "x -v y",
        "x -h",
        "--id=my open",
        "-v",
        "--version",
        "-h",
        "--help",
        "--id",
        "--id=x",
        "--is-gateway",
        "--ws-api-port",
        "7600",
        "--",
    ];
    let mut lines: Vec<Vec<&str>> = vec![vec![]];
    let mut longest = lines.clone();
    for _ in 0..3 {
        longest = longest
            .iter()
            .flat_map(|line| words.iter().map(|word| [&line[..], &[*word]].concat()))
            .collect();
        lines.extend(longest.iter().cloned());
    }
    lines.extend([
        vec!["-v", "--id", "update", "network"],
        vec!["-v", "--is-gateway", "--id", "x", "local"],
        vec!["--id", "local", "--ws-api-port", "7600", "network"],
    ]);
    let (mut nodes, mut apps) = (0, 0);
    for line in lines {
        let Ok(cli) = Cli::try_parse_from([&["freenet"], &line[..]].concat()) else {
            continue; // prints an error, or help, and exits
        };
        let expected = match &cli.command {
            None if !cli.config.version => Some(ProcessKind::Node),
            Some(Command::Network { config } | Command::Local { config }) if !config.version => {
                Some(ProcessKind::Node)
            }
            Some(Command::Service(ServiceCommand::RunWrapper)) => Some(ProcessKind::Wrapper),
            _ => None,
        };
        let text = format!("freenet {}", line.join(" "));
        let found = classify_command(&text);
        // An option makes the words after it uncertain. That must not hide a
        // node, and can only add one.
        let certain = line
            .iter()
            .find(|word| !VERSION_OPTIONS.contains(word))
            .filter(|word| !word.starts_with('-'));
        match expected {
            Some(ProcessKind::Node) => {
                nodes += 1;
                assert_eq!(found, expected, "{text}");
            }
            Some(_) => {
                apps += 1;
                assert!(
                    found == expected || certain.is_none() && found.is_some(),
                    "{text}"
                );
            }
            None if certain.is_some_and(|word| PASSING_SUBCOMMANDS.contains(word)) => {
                assert_eq!(found, None, "{text}");
            }
            None => {}
        }
    }
    assert!(nodes > 50 && apps > 0, "{nodes} nodes, {apps} apps");
}

/// A subcommand missing here could be taken for part of a path, and the path
/// after it for the executable.
#[test]
fn the_passing_subcommands_are_the_real_ones() {
    let mut parser = <crate::Cli as clap::CommandFactory>::command();
    parser.build();
    let mut real: Vec<&str> = parser
        .get_subcommands()
        .flat_map(|c| std::iter::once(c.get_name()).chain(c.get_all_aliases()))
        .filter(|name| !["network", "local"].contains(name))
        .collect();
    real.sort_unstable();
    let mut ours = PASSING_SUBCOMMANDS;
    ours.sort_unstable();
    assert_eq!(real, ours);

    let in_script = format!("MAC_PASSING=\"{}\"", PASSING_SUBCOMMANDS.join(" "));
    assert!(
        repo_script("uninstall.sh").lines().any(|l| l == in_script),
        "scripts/uninstall.sh lacks {in_script}"
    );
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
    // Another test's fork can briefly hold the file open for writing.
    for _ in 0..100 {
        match std::process::Command::new(&script).output() {
            Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) => {
                std::thread::sleep(Duration::from_millis(20))
            }
            Ok(_) | Err(_) => break,
        }
    }
    let never = || false;
    let ops = UnixMacServiceOps {
        processes: UnixOrphanReapOps::new(tmp.path(), &never),
        launchctl: script.as_os_str(),
        agents_dir: Some(tmp.path().to_path_buf()),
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

    ops.unload_elsewhere(LEGACY_SERVICE_LAUNCHD_LABEL);
    assert_eq!(std::fs::read_to_string(&log).unwrap(), calls, "no plist");
    let plist = tmp.path().join("org.freenet.node.plist");
    std::fs::write(&plist, b"x").unwrap();
    ops.unload_elsewhere(LEGACY_SERVICE_LAUNCHD_LABEL);
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(
        calls.lines().last(),
        Some(format!("unload {}", plist.display()).as_str())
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

/// Deleting the plist of an agent that is still loaded would make it harder to
/// find and unload. Otherwise it goes even when something keeps running.
#[test]
fn uninstall_keeps_the_agents_files_while_one_is_loaded() {
    let removed = Cell::new(false);
    let uninstall = |mac: &FakeMac, uid: u32| {
        removed.set(false);
        stop_and_remove(mac, uid, SELF, || {
            removed.set(true);
            Ok(true)
        })
    };

    let mac = FakeMac {
        ps_fails: true,
        ..FakeMac::default()
    };
    mac.agents.borrow_mut().push((LAUNCH_AT_LOGIN_LABEL, None));
    let error = uninstall(&mac, UID).unwrap_err().to_string();
    assert!(error.contains("was not uninstalled"), "{error}");
    assert!(!removed.get(), "never got as far as unloading the agent");

    let mac = FakeMac::with_app();
    mac.add(70, 60, "/usr/local/bin/freenet network");
    let error = uninstall(&mac, UID).unwrap_err().to_string();
    assert!(error.contains("`kill 70`"), "{error}");
    assert!(error.contains("no longer start when you log in"), "{error}");
    assert!(removed.get());

    assert!(uninstall(&FakeMac::with_app(), 0).is_err());
    assert!(!removed.get(), "root has no Freenet of its own to remove");

    assert!(uninstall(&FakeMac::default(), UID).unwrap());
}
