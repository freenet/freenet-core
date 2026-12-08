//! Guards for #6664: the `freenet update` a supervisor runs after the node
//! exits must honour the operator's `--disable-auto-update`.
//!
//! The flag only reaches `freenet network`. Every supervisor (systemd
//! `ExecStopPost`, the macOS launchd script, the nix wrapper, the in-process
//! wrapper) then runs `freenet update` with `FREENET_POST_STOP_EXIT_CODE` set,
//! and that process never saw the flag, so an opted-out node installed a newer
//! release after any crash or update exit. A running node now records the
//! opt-out in the updater state directory, and a supervisor-run update reads
//! it. The record's lifecycle is documented on
//! `auto_update::AUTO_UPDATE_OPT_OUT_FILE`.
//!
//! Everything here runs the real binary against a temporary `HOME`, OFFLINE:
//! every proxy variable points at a closed local port (`OFFLINE_PROXY`), so a
//! request that slips past the GitHub cooldown below fails at once instead of
//! reaching GitHub, and can never download a release over the binary under
//! test. Nodes run as isolated gateways with `--skip-load-from-network`.

#![cfg(unix)]

use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The binary Cargo built for this test run (see `update_command_is_not_mute.rs`
/// for why this is not a hand-rolled `target/` lookup).
const FREENET_BIN: &str = env!("CARGO_BIN_EXE_freenet");

/// The record file, relative to the updater state directory.
const MARKER: &str = "auto_update_opt_out.json";

/// A proxy nothing listens on (the discard port), so any HTTP(S) request the
/// binary makes fails locally. reqwest reads these variables by default.
const OFFLINE_PROXY: &str = "http://127.0.0.1:9";

/// The line a run prints when it gets as far as asking GitHub (the cooldown
/// is armed, so it stops there). Used in BOTH directions and both matter:
/// present proves a run went on to update, absent proves a refused run never
/// got that far. Deleting either use leaves the other blind.
const REACHED_GITHUB: &str = "Update check deferred";

/// The line a supervised run prints when it refuses because of the opt-out.
const REFUSED: &str = "auto-update is disabled";

/// `EXIT_CODE_ALREADY_UP_TO_DATE`: what every supervisor already treats as
/// "nothing to do". The cooldown deferral exits with it too, so the exit code
/// alone never distinguishes refused from proceeded.
const ALREADY_UP_TO_DATE: i32 = 2;

/// What a node logs (INFO, to its log dir) right after its late write of the
/// record. Waiting for it, rather than for the record to reach the expected
/// state, is what lets a test see a WRONG late write: the record's final
/// state is fixed by the time this line exists.
const RECONCILED: &str = "Auto-update opt-out record reconciled";

/// A node start that lost one of its ports to another process: the client
/// API port taken before the existing-process check (which then exits 43) or
/// either port taken before the node binds it.
const ALREADY_RUNNING: i32 = 43;
const ADDRESS_IN_USE: &str = "Address already in use";

fn state_dir(home: &Path) -> PathBuf {
    home.join(".local/state/freenet")
}

fn marker(home: &Path) -> PathBuf {
    state_dir(home).join(MARKER)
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

/// Whether the binary under test is a dirty build, which records the opt-out
/// even without the flag (it never self-updates either).
fn binary_is_dirty() -> bool {
    let out = Command::new(FREENET_BIN)
        .arg("--version")
        .output()
        .expect("freenet --version");
    let text = String::from_utf8_lossy(&out.stdout);
    // `Freenet version: X (<commit><GIT_DIRTY>)`, where crates/core/build.rs
    // sets GIT_DIRTY to exactly "-dirty" or "". The binary exposes no
    // sturdier signal; if that output changes, this panics rather than
    // silently picking the clean expectations.
    assert!(
        text.contains("Freenet version: ") && text.contains(')'),
        "unexpected --version output: {text}"
    );
    text.contains("-dirty)")
}

fn write_marker(home: &Path, body: &str) {
    std::fs::create_dir_all(state_dir(home)).expect("create state dir");
    std::fs::write(marker(home), body).expect("write marker");
}

fn marker_for(exes: &[&Path]) -> String {
    serde_json::json!({ "exes": exes }).to_string()
}

fn listed_exes(home: &Path) -> Vec<PathBuf> {
    let Ok(raw) = std::fs::read(marker(home)) else {
        return Vec::new();
    };
    let v: serde_json::Value = serde_json::from_slice(&raw).expect("record is JSON");
    v["exes"]
        .as_array()
        .expect("exes")
        .iter()
        .map(|e| PathBuf::from(e.as_str().expect("path")))
        .collect()
}

fn base_command(home: &Path) -> Command {
    let mut cmd = Command::new(FREENET_BIN);
    cmd.env("HOME", home)
        .env("FREENET_TELEMETRY_ENABLED", "false")
        .env("HTTPS_PROXY", OFFLINE_PROXY)
        .env("https_proxy", OFFLINE_PROXY)
        .env("HTTP_PROXY", OFFLINE_PROXY)
        .env("http_proxy", OFFLINE_PROXY)
        .env("ALL_PROXY", OFFLINE_PROXY)
        .env("all_proxy", OFFLINE_PROXY)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env_remove("STATE_DIRECTORY")
        .env_remove("XDG_STATE_HOME")
        // Read by the link-handler self-registration a node start runs.
        .env_remove("XDG_DATA_HOME")
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("CONFIG_DIR")
        .env_remove("DATA_DIR")
        .env_remove("LOG_DIR")
        .env_remove("FREENET_DISABLE_LOGS")
        .env_remove("FREENET_LOG_FORMAT")
        .env_remove("FREENET_LOG_TO_STDERR")
        .env_remove("RUST_LOG")
        .env_remove("FREENET_SUPERVISED")
        .env_remove("INVOCATION_ID")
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
        write_marker(home.path(), &marker_for(&[&this_binary()]));

        let (out, stderr) = run_update(home.path(), Some(status), &[]);
        assert_refused(&out, &stderr, &format!("post-stop status {status:?}"));
    }
}

/// Another installation's entry beside ours does not get in the way.
#[test]
fn supervised_update_refuses_when_listed_among_other_binaries() {
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    let other = Path::new("/nonexistent/other/freenet");
    write_marker(home.path(), &marker_for(&[other, &this_binary()]));
    let (out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert_refused(&out, &stderr, "listed second");
}

/// A refusal must leave no state behind: no hold, no cooldown, no failure
/// count, nothing that changes what the node does once the opt-out is lifted.
#[test]
fn refusal_writes_no_updater_state() {
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    write_marker(home.path(), &marker_for(&[&this_binary()]));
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
/// or one that is corrupt, empty, or lists only other binaries.
#[test]
fn supervised_update_proceeds_when_not_opted_out() {
    let other = Path::new("/nonexistent/other/freenet");
    let ours = serde_json::to_string(&this_binary()).expect("path json");
    let cases: Vec<(&str, Option<String>)> = vec![
        ("no marker", None),
        ("empty marker", Some(String::new())),
        ("not JSON", Some("disable-auto-update\n".into())),
        ("JSON without exes", Some("{}".into())),
        ("empty list", Some(r#"{"exes":[]}"#.into())),
        ("empty path", Some(r#"{"exes":[""]}"#.into())),
        ("wrong type", Some(r#"{"exes":7}"#.into())),
        ("another binary", Some(marker_for(&[other]))),
        ("another key", Some(format!(r#"{{"exe":{ours}}}"#))),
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
    std::fs::create_dir_all(marker(home.path())).expect("dir in marker's place");
    let (_out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert_went_on_to_update(&stderr, "unreadable marker");
}

/// The operator can always update by hand: a run with no post-stop status (a
/// shell, or the tray's "Check for Updates") ignores the opt-out, and so does
/// `--force`.
///
/// `--force` waives the cooldown, so that run really does try GitHub; the
/// offline proxy makes the attempt fail locally, and the failure it reports
/// is the positive proof that it went past the refusal check.
#[test]
fn manual_update_proceeds_when_opted_out() {
    let home = tempfile::tempdir().expect("tempdir");
    arm_github_cooldown(home.path());
    write_marker(home.path(), &marker_for(&[&this_binary()]));
    let (_out, stderr) = run_update(home.path(), None, &[]);
    assert_went_on_to_update(&stderr, "manual run");

    let (out, stderr) = run_update(home.path(), Some("1"), &["--force"]);
    assert!(
        !stderr.contains(REFUSED),
        "--force must override the opt-out.\nstderr:\n{stderr}"
    );
    assert!(
        !out.status.success(),
        "offline, a forced run cannot install anything.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("Failed to query GitHub releases"),
        "--force must go on to ask GitHub (and fail offline).\nstderr:\n{stderr}"
    );
    // The request died at the offline proxy. If the HTTP client ever stopped
    // honouring the proxy variables this run would reach GitHub for real, so
    // fail rather than let that pass.
    assert!(
        stderr.contains("tunnel error"),
        "the forced run did not go through the offline proxy, so it was not offline.\n\
         stderr:\n{stderr}"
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
    write_marker(home.path(), &marker_for(&[&this_binary()]));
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
    write_marker(home.path(), &marker_for(&[&this_binary()]));
    probation(home.path(), 2);
    let (_out, stderr) = run_update(home.path(), Some("1"), &[]);
    assert!(
        stderr.contains("auto-rollback (#4073) could not run"),
        "an opted-out node must still attempt a crash-loop rollback.\nstderr:\n{stderr}"
    );
}

// ── Node starts ─────────────────────────────────────────────────────────────

/// A node child that is killed and reaped however the test ends, so a failing
/// assertion cannot orphan it.
struct NodeGuard(Child);

impl Drop for NodeGuard {
    fn drop(&mut self) {
        // It may already have exited, so a failed kill is expected.
        self.0.kill().ok();
        self.0.wait().ok();
    }
}

/// A free TCP port for the client API. The node binds it again a moment
/// later, so another process could take it in between; the readiness check
/// below therefore confirms the listener is the node's own.
fn reserve_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

/// A free UDP port for the node's network socket, reserved in the protocol it
/// is used for. Another process could still take it before the node binds;
/// the node then fails to start and the test reports that exit, never a
/// false pass.
fn reserve_udp_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .expect("bind an ephemeral UDP port")
        .local_addr()
        .expect("local addr")
        .port()
}

/// Whether process `pid` itself holds a listening TCP socket on `port`: its
/// open socket inodes, matched against the LISTEN entries of its network
/// namespace. Without this, a connect could reach another process that took
/// the port, and the test would read that as the node being up.
#[cfg(target_os = "linux")]
fn process_listens_on(pid: u32, port: u16) -> bool {
    let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        return false;
    };
    let inodes: std::collections::HashSet<String> = fds
        .filter_map(Result::ok)
        .filter_map(|fd| std::fs::read_link(fd.path()).ok())
        .filter_map(|target| {
            target
                .to_string_lossy()
                .strip_prefix("socket:[")
                .and_then(|rest| rest.strip_suffix(']'))
                .map(str::to_string)
        })
        .collect();
    ["tcp", "tcp6"].iter().any(|table| {
        std::fs::read_to_string(format!("/proc/{pid}/net/{table}"))
            .unwrap_or_default()
            .lines()
            .skip(1)
            .any(|line| {
                let fields: Vec<&str> = line.split_whitespace().collect();
                let (Some(local), Some(state), Some(inode)) =
                    (fields.get(1), fields.get(3), fields.get(9))
                else {
                    return false;
                };
                let on_port = local
                    .rsplit_once(':')
                    .and_then(|(_, hex)| u16::from_str_radix(hex, 16).ok())
                    == Some(port);
                *state == "0A" && on_port && inodes.contains(*inode)
            })
    })
}

/// Elsewhere there is no cheap way to tell who owns a port; only the child's
/// liveness, checked on both sides of the connect, is verified.
#[cfg(not(target_os = "linux"))]
fn process_listens_on(_pid: u32, _port: u16) -> bool {
    true
}

/// Wait until `node` itself holds its client API `port`, or return how it
/// exited if it exits first.
fn wait_until_listening(node: &mut NodeGuard, port: u16) -> Result<(), ExitStatus> {
    let until = Instant::now() + Duration::from_secs(90);
    loop {
        if let Some(status) = node.0.try_wait().expect("poll node") {
            return Err(status);
        }
        let up = TcpStream::connect(("127.0.0.1", port)).is_ok()
            && process_listens_on(node.0.id(), port);
        if let Some(status) = node.0.try_wait().expect("poll node") {
            return Err(status);
        }
        if up {
            return Ok(());
        }
        assert!(
            Instant::now() < until,
            "timed out waiting for the node's port"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Everything the node under `home` wrote: its stderr files and its logs.
fn node_output(home: &Path) -> String {
    let mut text = String::new();
    for dir in [home.to_path_buf(), home.join("logs")] {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.ends_with(".log") || name.ends_with(".stderr") {
                text.push_str(&String::from_utf8_lossy(
                    &std::fs::read(&path).unwrap_or_default(),
                ));
            }
        }
    }
    text
}

/// Start a node under `home` and wait until it holds its client API port.
/// The ports are picked a moment before the node binds them, so another
/// process can take one first. Only in that case, recognised by how the start
/// failed, is the start retried, once, with fresh ports; any other early exit
/// fails the test, so a real regression cannot be retried away.
fn start_node(home: &Path, before: &[&str]) -> NodeGuard {
    for attempt in 0..2 {
        let ws_port = reserve_tcp_port();
        let mut node = NodeGuard(
            node_command(home, before, ws_port, &format!("node-{attempt}"))
                .spawn()
                .expect("start the node"),
        );
        let Err(status) = wait_until_listening(&mut node, ws_port) else {
            return node;
        };
        let text = node_output(home);
        let lost_a_port = status.code() == Some(ALREADY_RUNNING) || text.contains(ADDRESS_IN_USE);
        if attempt == 0 && lost_a_port {
            eprintln!("{before:?}: the node lost a port to another process ({status}); retrying");
            continue;
        }
        panic!("{before:?}: the node exited ({status}) before holding its port:\n{text}");
    }
    unreachable!("the second attempt returns or panics")
}

/// The command for an isolated gateway node under `home`, with `before` placed
/// ahead of the arguments (an optional subcommand and anything else), using
/// `ws_port` for its client API. No gateway-index fetch, no internet.
fn node_command(home: &Path, before: &[&str], ws_port: u16, name: &str) -> Command {
    let dir = home.join("node");
    std::fs::create_dir_all(&dir).expect("node dir");
    arm_github_cooldown(home);
    let network_port = reserve_udp_port();
    let mut cmd = base_command(home);
    cmd.args(before)
        .env("RUST_LOG", "info")
        .args(["--ws-api-address", "127.0.0.1"])
        .args(["--ws-api-port", &ws_port.to_string()])
        .args(["--network-address", "127.0.0.1"])
        .args(["--network-port", &network_port.to_string()])
        .args(["--public-network-address", "127.0.0.1"])
        .args(["--public-network-port", &network_port.to_string()])
        .arg("--is-gateway")
        .arg("--skip-load-from-network")
        .arg("--ignore-protocol-checking")
        .args(["--location", "0.5"])
        .arg("--config-dir")
        .arg(&dir)
        .arg("--data-dir")
        .arg(&dir)
        .arg("--log-dir")
        .arg(home.join("logs"))
        .stdout(Stdio::null())
        .stderr(
            std::fs::File::create(home.join(format!("{name}.stderr"))).expect("node stderr file"),
        );
    cmd
}

fn wait_until(what: &str, deadline: Duration, mut done: impl FnMut() -> bool) {
    let until = Instant::now() + deadline;
    while !done() {
        assert!(Instant::now() < until, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Start a node and wait until it has made its late write of the record, so
/// the record is in its final state for that node. Returns the running node.
fn run_node_until_reconciled(home: &Path, before: &[&str]) -> NodeGuard {
    let mut node = start_node(home, before);
    wait_until(
        "the node reconciles the record",
        Duration::from_secs(30),
        || {
            if let Some(status) = node.0.try_wait().expect("poll node") {
                panic!("{before:?}: the node exited ({status}) before reconciling the record");
            }
            node_output(home).contains(RECONCILED)
        },
    );
    node
}

/// A running node with the flag records it, in either position, with or
/// without the `network` subcommand.
#[test]
fn a_running_node_with_the_flag_records_it() {
    for before in [
        &["network", "--disable-auto-update"][..],
        &["--disable-auto-update", "network"],
        &["--disable-auto-update"],
    ] {
        let home = tempfile::tempdir().expect("tempdir");
        let _node = run_node_until_reconciled(home.path(), before);
        assert_eq!(listed_exes(home.path()), [this_binary()], "{before:?}");
    }
}

/// A node started without the flag (with or without `network`) clears this
/// binary's entry and leaves another installation's alone. A dirty build
/// writes its own entry back once it holds its port, because it never
/// self-updates either.
#[test]
fn a_node_without_the_flag_clears_only_its_own_entry() {
    let dirty = binary_is_dirty();
    let other = PathBuf::from("/nonexistent/other/freenet");
    for before in [&["network"][..], &[]] {
        let home = tempfile::tempdir().expect("tempdir");
        write_marker(home.path(), &marker_for(&[&other, &this_binary()]));
        let _node = run_node_until_reconciled(home.path(), before);
        let listed = listed_exes(home.path());
        assert!(
            listed.contains(&other),
            "{before:?}: another binary's entry survives"
        );
        assert_eq!(
            listed.contains(&this_binary()),
            dirty,
            "{before:?}: this binary is listed only if it is a dirty build"
        );
    }
}

/// M1 (review of #6671): a start clap rejects exits 2, which the post-exit
/// update reads as no crash and acts on. If the record survived such a start,
/// an operator who removed the flag and added an argument only a newer
/// release knows would be refused the very update that fixes it, forever.
///
/// The same holds for spellings that only look like the opt-out: clap rejects
/// a value on the flag, and nothing after `--` is an option.
#[test]
fn a_start_rejected_by_the_parser_clears_the_record_and_the_update_proceeds() {
    for args in [
        &["network", "--an-option-only-a-newer-release-knows"][..],
        &["network", "--disable-auto-update=false"],
        &["network", "--disable-auto-update=true"],
        &["network", "--", "--disable-auto-update"],
    ] {
        let home = tempfile::tempdir().expect("tempdir");
        arm_github_cooldown(home.path());
        write_marker(home.path(), &marker_for(&[&this_binary()]));
        let out = base_command(home.path())
            .args(args)
            .output()
            .expect("start the node");
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: clap rejects the start"
        );
        assert!(
            listed_exes(home.path()).is_empty(),
            "{args:?}: the rejected start must clear this binary's opt-out"
        );
        let (_out, stderr) = run_update(home.path(), Some("2"), &[]);
        assert_went_on_to_update(&stderr, &format!("after {args:?}"));
    }
}

/// A version or help request starts no node, so it must not clear a running
/// opted-out node's entry. `-v` is this CLI's short version flag.
#[test]
fn version_and_help_requests_leave_the_record_alone() {
    for args in [
        &["-v"][..],
        &["--version"],
        &["network", "-v"],
        &["network", "--version"],
        &["--help"],
        &["network", "-h"],
    ] {
        let home = tempfile::tempdir().expect("tempdir");
        write_marker(home.path(), &marker_for(&[&this_binary()]));
        let out = base_command(home.path())
            .args(args)
            .output()
            .expect("run freenet");
        assert!(out.status.success(), "{args:?}: {out:?}");
        assert_eq!(
            listed_exes(home.path()),
            [this_binary()],
            "{args:?} must not clear the opt-out"
        );
    }
}

/// When a flag value spells a subcommand, the pre-parse scan reads the start
/// as not a node start and skips the early clear. The running node still
/// reconciles the record once it holds its port: cleared for a clean build,
/// kept for a dirty one, which never self-updates.
#[test]
fn a_node_start_the_early_scan_misses_is_reconciled_by_the_running_node() {
    if binary_is_dirty() {
        // A dirty build writes its own entry back, so the late clear this
        // test is about never happens; the clean-build CI run covers it.
        eprintln!("SKIPPED: the binary under test is a dirty build, which keeps its entry");
        return;
    }
    let home = tempfile::tempdir().expect("tempdir");
    write_marker(home.path(), &marker_for(&[&this_binary()]));
    let _node = run_node_until_reconciled(home.path(), &["--id", "update", "network"]);
    assert!(
        listed_exes(home.path()).is_empty(),
        "the running node must clear the entry the early scan left"
    );
}

/// M2 (review of #6671): a second start with the flag that loses the port to a
/// running node (exit 43) must not write the record the running node's
/// post-exit update reads. The two use separate state directories, so a
/// dirty-build running node's own entry cannot hide a write by the second.
#[test]
fn a_start_that_loses_the_port_does_not_record_the_opt_out() {
    let running_home = tempfile::tempdir().expect("tempdir");
    let _running = run_node_until_reconciled(running_home.path(), &["network"]);
    let ws_port = node_output(running_home.path())
        .lines()
        .find_map(|line| {
            line.split_once("HTTP client API listening on 127.0.0.1:")
                .and_then(|(_, port)| port.trim().parse::<u16>().ok())
        })
        .expect("the running node logs its client API port");

    let second_home = tempfile::tempdir().expect("tempdir");
    let mut second = NodeGuard(
        node_command(
            second_home.path(),
            &["network", "--disable-auto-update"],
            ws_port,
            "second",
        )
        .spawn()
        .expect("start the second node"),
    );
    let mut status = None;
    wait_until("the second start exits", Duration::from_secs(60), || {
        status = second.0.try_wait().expect("poll the second node");
        status.is_some()
    });
    assert_eq!(
        status.and_then(|s| s.code()),
        Some(ALREADY_RUNNING),
        "the second start must lose to the running node"
    );
    assert!(
        !marker(second_home.path()).exists(),
        "a start that never held the port must not write the record"
    );
}
