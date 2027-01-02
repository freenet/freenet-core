//! The QUIC crash-loop breaker on Windows, through the real `freenet` process
//! (#6031).
//!
//! Runs killed right after they start never count: a kill, like a logoff or a
//! shutdown, records no QUIC panic. With the `quic-panic-injection` feature
//! (test builds only), a caught QUIC panic marks its run, and three runs that
//! each abort on an injected QUIC panic leave a marker that counts them, the fourth start records a trip and runs
//! with QUIC off, and the fifth stays off without moving the trip. The
//! decision itself is tested on every platform in
//! `quic/breaker/short_runs.rs`; this test covers what those tests cannot
//! reach, which is the wiring in the binary: `gate` taking the Windows
//! branch, the marker being written with no SIGTERM handler to wait for, and
//! the panic hook marking it before the process aborts.
//!
//! The `windows_unit` CI job runs it, with the feature.
//!
//! Windows only: on unix a gateway takes the crash-detecting breaker, and a
//! peer takes this short-run rule (#6151); both are tested through the real
//! process in `graceful_shutdown_exit_code.rs`, without injected panics.

#![cfg(windows)]

use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use anyhow::Context;

const MARKER_FILE: &str = "quic-crash-breaker.json";
/// Logged right after the node decides whether to build the QUIC endpoint.
const TRANSPORT_BOUND: &str = "UDP socket bound successfully";
const QUIC_BUILT: &str = "QUIC endpoint built";
const TRIP_WARN: &str = "Several runs in a row with QUIC enabled ended early";
/// Only the `quic-panic-injection` tests read it, so it is gated with them:
/// without the feature (CI's Windows Check) it is dead code under `-D warnings`.
#[cfg(feature = "quic-panic-injection")]
const COOLING_WARN: &str = "QUIC stays off: several runs in a row with QUIC enabled ended early";
/// What a run logs when its marker gets no timer, so it could never clear.
const NO_TIMER_WARN: &str = "No task registrar";

/// How long one start may take, from spawn to the last thing a test waits for.
/// The `ci` nextest profile ends a test at 240 s, and the longest test here has
/// five starts, so a stuck start fails with its logs instead of being killed.
const START_LIMIT: Duration = Duration::from_secs(40);

/// What turns QUIC on for a test node.
const QUIC_ON: &[&str] = &["--transport-quic", "prefer"];

/// An `extra_args` entry that starts the node as a peer: it is not passed
/// on, and `--is-gateway` is left out. A peer also needs `--gateway`.
const AS_PEER: &str = "<as-peer>";

/// A TCP port that is free right now, for the WebSocket API.
///
/// The node uses this port for TCP only and its network port for UDP only, so
/// each is asked for in its own protocol. Do not ask for one port free in both:
/// Windows can reserve a range of ports for one protocol and keep offering ports
/// from that range for the other.
fn free_tcp_port() -> anyhow::Result<u16> {
    let socket = std::net::TcpListener::bind(("127.0.0.1", 0)).context("no free TCP port")?;
    Ok(socket.local_addr()?.port())
}

/// A UDP port that is free right now, for the node's network port. See
/// [`free_tcp_port`].
fn free_udp_port() -> anyhow::Result<u16> {
    let socket = std::net::UdpSocket::bind(("127.0.0.1", 0)).context("no free UDP port")?;
    Ok(socket.local_addr()?.port())
}

/// A `freenet network` process, killed on drop.
struct Node {
    child: Child,
    log_dir: PathBuf,
    deadline: Instant,
}

impl Drop for Node {
    fn drop(&mut self) {
        if self.child.kill().is_ok() {
            let _reaped = self.child.wait().is_ok();
        }
    }
}

impl Node {
    /// Start an offline gateway with `extra_args` and wait until it has acted
    /// on the QUIC decision.
    fn start(dir: &Path, log_dir: PathBuf, extra_args: &[&str]) -> anyhow::Result<Self> {
        Self::start_with_env(dir, log_dir, extra_args, &[])
    }

    /// [`Self::start`], with `env` set for the node.
    fn start_with_env(
        dir: &Path,
        log_dir: PathBuf,
        extra_args: &[&str],
        env: &[(&str, &str)],
    ) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&log_dir)?;
        let deadline = Instant::now() + START_LIMIT;
        let ws_port = free_tcp_port()?.to_string();
        let network_port = free_udp_port()?.to_string();
        let child = Command::new(env!("CARGO_BIN_EXE_freenet"))
            .arg("network")
            // As in `graceful_shutdown_exit_code.rs`: no telemetry from a test,
            // and logs in a file, at a level that holds the lines read here.
            .env("FREENET_TELEMETRY_ENABLED", "false")
            .env("RUST_LOG", "info")
            .env_remove("FREENET_LOG_TO_STDERR")
            .env_remove("FREENET_DISABLE_LOGS")
            .env_remove("FREENET_LOG_FORMAT")
            .env_remove("FREENET_TEST_QUIC_PANIC")
            // An ambient setting would make the default test pass without
            // testing the default.
            .env_remove("FREENET_TRANSPORT_QUIC")
            .envs(env.iter().copied())
            .args(["--ws-api-address", "127.0.0.1"])
            .args(["--ws-api-port", &ws_port])
            .args(["--network-address", "127.0.0.1"])
            .args(["--network-port", &network_port])
            .args(["--public-network-address", "127.0.0.1"])
            .args(["--public-network-port", &network_port])
            .args((!extra_args.contains(&AS_PEER)).then_some("--is-gateway"))
            .arg("--skip-load-from-network")
            .arg("--ignore-protocol-checking")
            .arg("--disable-auto-update")
            .args(["--location", "0.5"])
            .args(extra_args.iter().filter(|arg| **arg != AS_PEER))
            .args(["--config-dir", &dir.to_string_lossy()])
            .args(["--data-dir", &dir.to_string_lossy()])
            .args(["--log-dir", &log_dir.to_string_lossy()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let mut node = Self {
            child,
            log_dir,
            deadline,
        };
        node.wait_for_log(TRANSPORT_BOUND)?;
        Ok(node)
    }

    fn logs(&self) -> String {
        let mut out = String::new();
        for entry in std::fs::read_dir(&self.log_dir).into_iter().flatten() {
            let path = entry.map(|e| e.path()).unwrap_or_default();
            if path.extension().is_some_and(|e| e == "log") {
                out.push_str(&std::fs::read_to_string(&path).unwrap_or_default());
            }
        }
        out
    }

    fn wait_for_log(&mut self, line: &str) -> anyhow::Result<()> {
        loop {
            if let Some(status) = self.child.try_wait()? {
                anyhow::bail!("exited ({status:?}) before {line:?}:\n{}", self.logs());
            }
            if self.logs().contains(line) {
                return Ok(());
            }
            if Instant::now() >= self.deadline {
                anyhow::bail!("no {line:?} within {START_LIMIT:?}:\n{}", self.logs());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Wait until this run's marker is on disk with `short_runs` counted. A
    /// failed read is retried: Windows refuses to open a file while the node
    /// renames it into place.
    fn wait_for_marker(&self, dir: &Path, short_runs: u64) -> anyhow::Result<()> {
        loop {
            let marker = read_marker(dir);
            let counted = marker.as_ref().ok().and_then(|marker| {
                let marker = marker.as_ref()?;
                (marker["state"] == "short_runs").then(|| marker["short_runs"].as_u64())?
            });
            if counted == Some(short_runs) {
                return Ok(());
            }
            if Instant::now() >= self.deadline {
                anyhow::bail!(
                    "the marker did not reach {short_runs}: {marker:?}\n{}",
                    self.logs()
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

fn read_marker(dir: &Path) -> anyhow::Result<Option<serde_json::Value>> {
    match std::fs::read(dir.join(MARKER_FILE)) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Fails at the first `wait_for_marker` if `gate` does not take the Windows
/// branch, since no marker is then written.
#[test]
fn killed_runs_do_not_count() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    for run in 0..4 {
        let logs = dir.path().join(format!("logs-{run}"));
        let mut node = Node::start(dir.path(), logs, QUIC_ON)?;
        node.wait_for_log(QUIC_BUILT)?;
        node.wait_for_marker(dir.path(), 0)?;
        // The warning comes just after the marker is written, and the log
        // writer runs on its own thread.
        std::thread::sleep(Duration::from_millis(500));
        assert!(!node.logs().contains(NO_TIMER_WARN), "{}", node.logs());
        assert!(!node.logs().contains(TRIP_WARN), "{}", node.logs());
        node.child.kill()?;
        node.child.wait()?;
        let marker = read_marker(dir.path())?;
        assert_eq!(
            marker
                .as_ref()
                .map(|marker| marker["quic_panicked"].clone()),
            Some(false.into()),
            "a kill records no QUIC panic: {marker:?}"
        );
    }
    Ok(())
}

/// A QUIC panic the node survives (as one the socket adapter catches) still
/// marks the run, so a kill afterwards counts.
#[cfg(feature = "quic-panic-injection")]
#[test]
fn a_caught_quic_panic_counts() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let inject = [("FREENET_TEST_QUIC_PANIC", "caught:2")];
    let mut node = Node::start_with_env(dir.path(), dir.path().join("logs-0"), QUIC_ON, &inject)?;
    node.wait_for_log(QUIC_BUILT)?;
    node.wait_for_marker(dir.path(), 0)?;
    loop {
        let marked = read_marker(dir.path())
            .ok()
            .flatten()
            .is_some_and(|marker| marker["quic_panicked"] == true);
        if marked {
            break;
        }
        anyhow::ensure!(
            node.child.try_wait()?.is_none(),
            "the node ended on a caught panic:\n{}",
            node.logs()
        );
        anyhow::ensure!(
            Instant::now() < node.deadline,
            "the caught panic did not mark the run:\n{}",
            node.logs()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    node.child.kill()?;
    node.child.wait()?;
    let next = Node::start(dir.path(), dir.path().join("logs-1"), QUIC_ON)?;
    next.wait_for_marker(dir.path(), 1)?;
    Ok(())
}

/// Three runs that abort on a QUIC panic trip; the fourth start runs with
/// QUIC off and the fifth stays off without moving the trip.
#[cfg(feature = "quic-panic-injection")]
#[test]
fn three_quic_panics_keep_quic_off_for_the_cooldown() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    // The countdown starts once the marker, and with it the panic hook, is
    // in place.
    let inject = [("FREENET_TEST_QUIC_PANIC", "abort:2")];
    for short_runs in 0..3 {
        let logs = dir.path().join(format!("logs-{short_runs}"));
        let mut node = Node::start_with_env(dir.path(), logs, QUIC_ON, &inject)?;
        node.wait_for_log(QUIC_BUILT)?;
        node.wait_for_marker(dir.path(), short_runs)?;
        let status = loop {
            if let Some(status) = node.child.try_wait()? {
                break status;
            }
            anyhow::ensure!(
                Instant::now() < node.deadline,
                "the injected panic did not end the node:\n{}",
                node.logs()
            );
            std::thread::sleep(Duration::from_millis(100));
        };
        assert!(!status.success(), "an abort: {status:?}");
        let marker = read_marker(dir.path())?;
        assert_eq!(
            marker
                .as_ref()
                .map(|marker| marker["quic_panicked"].clone()),
            Some(true.into()),
            "the hook marked the run before the abort: {marker:?}\n{}",
            node.logs()
        );
    }

    let fourth = Node::start(dir.path(), dir.path().join("logs-trip"), QUIC_ON)?;
    let logs = fourth.logs();
    assert!(logs.contains(TRIP_WARN), "{logs}");
    assert!(!logs.contains(QUIC_BUILT), "{logs}");
    let tripped = read_marker(dir.path())?;
    assert_eq!(
        tripped.as_ref().map(|marker| marker["state"].clone()),
        Some("tripped".into()),
        "{logs}"
    );
    drop(fourth);

    let fifth = Node::start(dir.path(), dir.path().join("logs-cool"), QUIC_ON)?;
    let logs = fifth.logs();
    assert!(logs.contains(COOLING_WARN), "{logs}");
    assert!(!logs.contains(QUIC_BUILT), "{logs}");
    assert_eq!(read_marker(dir.path())?, tripped, "the trip does not move");
    Ok(())
}

/// #6151: a Windows peer trips at two runs that abort on a QUIC panic while
/// UDP exists (`PEER_SHORT_RUNS_TO_TRIP_WITH_UDP`), one fewer than a
/// gateway: the third start trips and runs with QUIC off. The other tests
/// here start gateways.
#[cfg(feature = "quic-panic-injection")]
#[test]
fn a_peer_trips_after_two_quic_panics_in_a_row() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    // A peer needs a gateway to start; this one is never reached.
    let gateway = format!("127.0.0.1:9,{}", "11".repeat(32));
    let peer = [
        QUIC_ON[0],
        QUIC_ON[1],
        AS_PEER,
        "--gateway",
        gateway.as_str(),
    ];
    let trip_at = u64::from(freenet::PEER_SHORT_RUNS_TO_TRIP_WITH_UDP);
    assert_eq!(trip_at, 2);
    let inject = [("FREENET_TEST_QUIC_PANIC", "abort:2")];
    for short_runs in 0..trip_at {
        let logs = dir.path().join(format!("logs-{short_runs}"));
        let mut node = Node::start_with_env(dir.path(), logs, &peer, &inject)?;
        node.wait_for_log(QUIC_BUILT)?;
        node.wait_for_marker(dir.path(), short_runs)?;
        let status = loop {
            if let Some(status) = node.child.try_wait()? {
                break status;
            }
            anyhow::ensure!(
                Instant::now() < node.deadline,
                "the injected panic did not end the node:\n{}",
                node.logs()
            );
            std::thread::sleep(Duration::from_millis(100));
        };
        assert!(!status.success(), "an abort: {status:?}");
        let marker = read_marker(dir.path())?;
        assert_eq!(
            marker
                .as_ref()
                .map(|marker| marker["quic_panicked"].clone()),
            Some(true.into()),
            "the hook marked the run before the abort: {marker:?}\n{}",
            node.logs()
        );
    }

    let third = Node::start(dir.path(), dir.path().join("logs-trip"), &peer)?;
    let logs = third.logs();
    assert!(logs.contains(TRIP_WARN), "{logs}");
    assert!(!logs.contains(QUIC_BUILT), "{logs}");
    let tripped = read_marker(dir.path())?;
    assert_eq!(
        tripped.as_ref().map(|marker| marker["state"].clone()),
        Some("tripped".into()),
        "{logs}"
    );
    Ok(())
}

/// QUIC is on by default on Windows (prefer, as on Linux and macOS), now that
/// the breaker has been confirmed on a real Windows machine (#6031): a node
/// with no `transport-quic` builds the endpoint and arms the breaker's marker.
/// This fails if the default stops building the endpoint.
#[test]
fn quic_is_on_by_default_on_windows() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut node = Node::start(dir.path(), dir.path().join("logs"), &[])?;
    node.wait_for_log(QUIC_BUILT)?;
    node.wait_for_marker(dir.path(), 0)?;
    Ok(())
}
