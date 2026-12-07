//! Guards for #6664: the `freenet update` a supervisor runs after the node
//! exits must honour the operator's `--disable-auto-update`.
//!
//! The flag only reaches `freenet network`. Every supervisor (systemd
//! `ExecStopPost`, the macOS launchd script, the nix wrapper, the in-process
//! wrapper) then runs `freenet update` with `FREENET_POST_STOP_EXIT_CODE` set,
//! and that process never saw the flag, so an opted-out node installed a newer
//! release after any crash or update exit. The node now records the opt-out in
//! the updater state directory on every start, and a supervisor-run update
//! reads it.
//!
//! These run the real binary against a temporary `HOME` with the GitHub
//! cooldown armed, so a run that gets as far as asking GitHub stops at once
//! with "Update check deferred" and nothing here touches the network. That line
//! is how a test tells "went on to update" from "refused".

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The binary Cargo built for this test run (see `update_command_is_not_mute.rs`
/// for why this is not a hand-rolled `target/` lookup).
const FREENET_BIN: &str = env!("CARGO_BIN_EXE_freenet");

/// The marker file the node writes, relative to the updater state directory.
const MARKER: &str = "auto_update_opt_out.json";

/// The line a run prints when it gets as far as asking GitHub (cooldown armed).
const REACHED_GITHUB: &str = "Update check deferred";

/// The line a supervised run prints when it refuses because of the opt-out.
const REFUSED: &str = "auto-update is disabled";

/// `EXIT_CODE_ALREADY_UP_TO_DATE`: what every supervisor already treats as
/// "nothing to do".
const ALREADY_UP_TO_DATE: i32 = 2;

fn state_dir(home: &Path) -> PathBuf {
    home.join(".local/state/freenet")
}

/// Put the installer's GitHub cooldown in the near future so a run that reaches
/// the tag probe defers without any HTTP.
fn arm_github_cooldown(home: &Path) {
    let dir = state_dir(home);
    std::fs::create_dir_all(&dir).expect("create state dir");
    let until = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs()
        + 600;
    std::fs::write(dir.join("github_ratelimit_cooldown"), until.to_string())
        .expect("write cooldown");
}

fn this_binary() -> PathBuf {
    std::fs::canonicalize(FREENET_BIN).expect("canonicalize the freenet binary")
}

fn write_marker(home: &Path, body: &str) {
    let dir = state_dir(home);
    std::fs::create_dir_all(&dir).expect("create state dir");
    std::fs::write(dir.join(MARKER), body).expect("write marker");
}

fn marker_for(exe: &Path) -> String {
    serde_json::json!({ "exe": exe }).to_string()
}

fn base_command(home: &Path) -> Command {
    let mut cmd = Command::new(FREENET_BIN);
    cmd.env("HOME", home)
        .env("FREENET_TELEMETRY_ENABLED", "false")
        .env_remove("STATE_DIRECTORY")
        .env_remove("FREENET_DISABLE_LOGS")
        .env_remove("FREENET_LOG_FORMAT")
        .env_remove("FREENET_LOG_TO_STDERR")
        .env_remove("RUST_LOG")
        .env_remove("LOG_DIR")
        .env_remove("FREENET_POST_STOP_EXIT_CODE");
    cmd
}

/// Run `freenet update --quiet` (plus `extra`), as a supervisor does when
/// `post_stop` is `Some`, or as an operator does by hand when it is `None`.
fn run_update(home: &Path, post_stop: Option<&str>, extra: &[&str]) -> (Output, String) {
    let mut cmd = base_command(home);
    cmd.args(["update", "--quiet"]).args(extra);
    if let Some(status) = post_stop {
        cmd.env("FREENET_POST_STOP_EXIT_CODE", status);
    }
    let out = cmd.output().expect("run freenet update");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    (out, stderr)
}

fn assert_refused(out: &Output, stderr: &str, case: &str) {
    assert_eq!(
        out.status.code(),
        Some(ALREADY_UP_TO_DATE),
        "{case}: an opted-out node's post-exit update must exit 'already up to date'.\n\
         stderr:\n{stderr}"
    );
    assert!(
        stderr.contains(REFUSED),
        "{case}: the refusal must say why, even under --quiet.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains(REACHED_GITHUB),
        "{case}: the run went on to ask GitHub for a release, so it would have installed one.\n\
         stderr:\n{stderr}"
    );
}

fn assert_went_on_to_update(stderr: &str, case: &str) {
    assert!(
        stderr.contains(REACHED_GITHUB),
        "{case}: this run must go on to look for a release exactly as before.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains(REFUSED),
        "{case}: this run must not be refused.\nstderr:\n{stderr}"
    );
}

/// The bug: a supervisor-run update after a crash (and after exit 42, and
/// with the empty status systemd forwards after a start timeout) installed
/// a release on an opted-out node.
#[test]
fn supervised_update_refuses_when_opted_out() {
    for status in ["1", "42", "101", "SEGV", ""] {
        let home = tempfile::tempdir().expect("tempdir");
        arm_github_cooldown(home.path());
        write_marker(home.path(), &marker_for(&this_binary()));

        let (out, stderr) = run_update(home.path(), Some(status), &[]);
        assert_refused(&out, &stderr, &format!("post-stop status {status:?}"));
    }
}

/// A refusal must leave no state behind: no hold, no cooldown, no failure
/// count, nothing that changes what the node does once the opt-out is lifted.
#[test]
fn refusal_writes_no_updater_state() {
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    write_marker(home.path(), &marker_for(&this_binary()));
    let list = |dir: &Path| {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .expect("read state dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let before = list(&state_dir(home.path()));

    let (out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert_refused(&out, &stderr, "state check");
    assert_eq!(
        list(&state_dir(home.path())),
        before,
        "a refused run must not create updater state"
    );
}

/// A node that has NOT opted out must update exactly as before: no marker,
/// or one that is corrupt, unreadable or names another binary.
#[test]
fn supervised_update_proceeds_when_not_opted_out() {
    let other = Path::new("/nonexistent/other/freenet");
    let cases: [(&str, Option<String>); 7] = [
        ("no marker", None),
        ("empty marker", Some(String::new())),
        ("not JSON", Some("disable-auto-update\n".into())),
        ("JSON without exe", Some("{}".into())),
        ("empty exe", Some(r#"{"exe":""}"#.into())),
        ("wrong type", Some(r#"{"exe":7}"#.into())),
        ("another binary", Some(marker_for(other))),
    ];
    for (case, marker) in cases {
        let home = tempfile::tempdir().expect("tempdir");
        arm_github_cooldown(home.path());
        if let Some(body) = &marker {
            write_marker(home.path(), body);
        }
        let (_out, stderr) = run_update(home.path(), Some("1"), &[]);
        assert_went_on_to_update(&stderr, case);
    }
}

/// An unreadable marker (here a directory where the file should be) reads as
/// "not opted out".
#[test]
fn supervised_update_proceeds_when_marker_is_unreadable() {
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    std::fs::create_dir_all(state_dir(home.path()).join(MARKER)).expect("dir in marker's place");
    let (_out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert_went_on_to_update(&stderr, "unreadable marker");
}

/// The operator can always update by hand: a run with no post-stop status
/// (a shell, or the tray's "Check for Updates") ignores the opt-out, and so
/// does `--force`.
#[test]
fn manual_update_proceeds_when_opted_out() {
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    write_marker(home.path(), &marker_for(&this_binary()));
    let (_out, stderr) = run_update(home.path(), None, &[]);
    assert_went_on_to_update(&stderr, "manual run");

    let (out, stderr) = run_update(home.path(), Some("1"), &["--force"]);
    assert!(
        !stderr.contains(REFUSED),
        "--force must override the opt-out.\nstderr:\n{stderr}\nstatus: {:?}",
        out.status
    );
}

/// Crash-loop rollback is not an update: it restores the previous binary, so
/// an opted-out node still counts probation crashes and still rolls back.
/// Only the path that would go on to install a newer release is refused.
#[test]
fn probation_crash_handling_still_runs_when_opted_out() {
    let version = env!("CARGO_PKG_VERSION");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs();
    let probation = |home: &Path, crash_count: u32| {
        let state = serde_json::json!({
            "new_version": version,
            "previous_version": "0.0.1",
            "rollback_binary": home.join("no-known-good"),
            "target_binary": home.join("no-target"),
            "rollback_size": 1,
            "rollback_sha256": "00",
            "installed_at_unix": now,
            "crash_count": crash_count,
        });
        std::fs::write(
            state_dir(home).join("update_probation.json"),
            state.to_string(),
        )
        .expect("write probation marker");
    };

    // Below the threshold: the crash is counted.
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    write_marker(home.path(), &marker_for(&this_binary()));
    probation(home.path(), 0);
    let (out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert!(
        stderr.contains("during post-update probation"),
        "an opted-out node must still count a probation crash.\nstderr:\n{stderr}"
    );
    assert_eq!(out.status.code(), Some(ALREADY_UP_TO_DATE));

    // At the threshold: the rollback is attempted (here it reports that it
    // cannot run, because the test retains no known-good binary).
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    write_marker(home.path(), &marker_for(&this_binary()));
    probation(home.path(), 2);
    let (_out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert!(
        stderr.contains("auto-rollback (#4073) could not run"),
        "an opted-out node must still attempt a crash-loop rollback.\nstderr:\n{stderr}"
    );
}

/// Start `freenet network` with `args` and stop it once `done` holds or a
/// deadline passes. The config dir carries the `freenet service disable`
/// marker, so the node parks idle without binding a port or joining the
/// network; it is killed either way.
fn start_node_until(home: &Path, args: &[&str], done: impl Fn() -> bool) {
    let config = home.join("config");
    std::fs::create_dir_all(&config).expect("config dir");
    std::fs::write(config.join("daemon-disabled"), "test").expect("park the node");
    let mut child = base_command(home)
        .arg("network")
        .args(args)
        .arg("--config-dir")
        .arg(&config)
        .arg("--data-dir")
        .arg(home.join("data"))
        .env_remove("CONFIG_DIR")
        .env_remove("DATA_DIR")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("start freenet network");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() && Instant::now() < deadline {
        if child.try_wait().expect("poll node").is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // The node may already have exited, so a failed kill is expected.
    child.kill().ok();
    child.wait().expect("reap the node");
}

/// How many times a node has logged that it parked disabled, from the logs it
/// writes in the state directory.
fn parked_count(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with("freenet.error.")
                })
                .filter_map(|e| std::fs::read_to_string(e.path()).ok())
                .map(|log| log.matches("background daemon is DISABLED").count())
                .sum()
        })
        .unwrap_or(0)
}

/// The node records the opt-out when started with the flag and removes it when
/// started without, so the record follows the operator's ExecStart line.
#[test]
fn node_start_records_and_clears_the_opt_out() {
    let home = tempfile::tempdir().expect("tempdir");
    let marker = state_dir(home.path()).join(MARKER);

    start_node_until(home.path(), &["--disable-auto-update"], || marker.exists());
    let body = std::fs::read_to_string(&marker).expect("node with the flag writes the marker");
    let parsed: serde_json::Value = serde_json::from_str(&body).expect("marker is JSON");
    assert_eq!(
        parsed["exe"].as_str().map(PathBuf::from),
        Some(this_binary()),
        "the marker names the binary it protects"
    );

    start_node_until(home.path(), &[], || !marker.exists());
    assert!(
        !marker.exists(),
        "a node started without the flag must remove the marker"
    );

    // A marker naming another binary is left for that binary. Wait until the
    // node has logged that it parked, which it does after the record is
    // refreshed, so a node that has not got that far cannot pass this.
    let foreign = marker_for(Path::new("/nonexistent/other/freenet"));
    write_marker(home.path(), &foreign);
    let dir = state_dir(home.path());
    let parked = || parked_count(&dir);
    let before = parked();
    start_node_until(home.path(), &[], || parked() > before);
    assert!(
        parked() > before,
        "the node never reached the point after the record is refreshed"
    );
    assert_eq!(
        std::fs::read_to_string(&marker).ok().as_deref(),
        Some(foreign.as_str()),
        "a node must not remove another binary's opt-out"
    );
}
