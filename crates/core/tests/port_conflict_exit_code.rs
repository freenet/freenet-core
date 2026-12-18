//! End-to-end process exit-code tests for client API port conflicts (exit 47)
//! and post-stop `freenet update` exit-47 handling.
//!
//! Spawns the real `freenet` binary to verify that `main()` preserves the typed
//! `ClientApiPortInUse` error chain across `run_local` / `serve_dual_stack`,
//! classifies companion and wildcard bind conflicts accurately, emits exit 47
//! without `"already in use"` (for pre-PR macOS wrapper safety), and that
//! `FREENET_POST_STOP_EXIT_CODE=47 freenet update --quiet` bails out immediately
//! with `EXIT_CODE_ALREADY_UP_TO_DATE` (2) without touching the network.

#![cfg(unix)]

use std::{
    io::{Read, Write},
    net::{Ipv4Addr, Ipv6Addr, TcpListener},
    process::{Command, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const EXIT_CODE_PORT_IN_USE: i32 = 47;
const EXIT_CODE_ALREADY_UP_TO_DATE: i32 = 2;
const CHILD_EXIT_TIMEOUT: Duration = Duration::from_secs(30);

fn freenet_bin() -> &'static str {
    env!("CARGO_BIN_EXE_freenet")
}

/// Spawn `cmd` with piped stdout/stderr and wait up to `timeout` for it to exit.
/// If a regression makes `freenet` stay running instead of failing fast, this
/// kills the child and panics promptly instead of hanging until nextest timeout.
fn run_with_timeout(cmd: &mut Command, timeout: Duration, label: &str) -> Output {
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("failed to spawn {label}: {e}"));

    let mut stdout_pipe = child.stdout.take().expect("piped stdout");
    let mut stderr_pipe = child.stderr.take().expect("piped stderr");

    let stdout_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        drop(stdout_pipe.read_to_end(&mut buf));
        buf
    });
    let stderr_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        drop(stderr_pipe.read_to_end(&mut buf));
        buf
    });

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if Instant::now() >= deadline {
                    drop(child.kill());
                    drop(child.wait());
                    let stdout = stdout_reader.join().unwrap_or_default();
                    let stderr = stderr_reader.join().unwrap_or_default();
                    panic!(
                        "{label} did not exit within {timeout:?} (killed to avoid hang).\nstdout:\n{}\nstderr:\n{}",
                        String::from_utf8_lossy(&stdout),
                        String::from_utf8_lossy(&stderr),
                    );
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                drop(child.kill());
                drop(child.wait());
                panic!("try_wait failed for {label}: {e}");
            }
        }
    };

    let stdout = stdout_reader.join().unwrap_or_default();
    let stderr = stderr_reader.join().unwrap_or_default();
    Output {
        status,
        stdout,
        stderr,
    }
}

/// Spawn a minimal HTTP 404 responder on `listener` that accepts connections
/// until `stop` is set.
fn spawn_http_404_listener(
    listener: TcpListener,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    drop(stream.set_read_timeout(Some(Duration::from_millis(500))));
                    let mut buf = [0u8; 512];
                    drop(stream.read(&mut buf));
                    drop(stream.write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found",
                    ));
                    drop(stream.flush());
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    })
}

/// Companion IPv4 conflict in `local` mode (which skips startup preflight and
/// exercises `run_local` -> `serve_dual_stack` -> `ClientApiPortInUse` -> `main()`):
/// holding `127.0.0.1:P` while `[::1]:P` is free must cause `freenet local` to
/// exit 47 with `--ws-api-port` guidance and without `"already in use"`.
#[test]
fn local_mode_companion_ipv4_conflict_exits_47() {
    let (holder, port) = (0..16)
        .find_map(|_| {
            let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).ok()?;
            let p = l.local_addr().ok()?.port();
            let v6 = TcpListener::bind((Ipv6Addr::LOCALHOST, p)).ok()?;
            drop(v6);
            Some((l, p))
        })
        .expect("should find an ephemeral port free on IPv6 loopback");

    let stop = Arc::new(AtomicBool::new(false));
    let srv = spawn_http_404_listener(holder, Arc::clone(&stop));

    let tmp = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(freenet_bin());
    cmd.args([
        "local",
        "--ws-api-port",
        &port.to_string(),
        "--config-dir",
        tmp.path().to_str().unwrap(),
        "--data-dir",
        tmp.path().to_str().unwrap(),
        "--log-dir",
        tmp.path().to_str().unwrap(),
    ])
    .env("HOME", tmp.path())
    .env("XDG_CONFIG_HOME", tmp.path())
    .env("XDG_DATA_HOME", tmp.path())
    .env_remove("STATE_DIRECTORY");

    let out = run_with_timeout(&mut cmd, CHILD_EXIT_TIMEOUT, "freenet local");

    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(EXIT_CODE_PORT_IN_USE),
        "companion IPv4 non-Freenet conflict must exit 47; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("--ws-api-port"),
        "stderr must suggest --ws-api-port; got:\n{stderr}"
    );
    assert!(
        !stderr.contains("already in use"),
        "exit 47 stderr must avoid 'already in use' for pre-PR macOS wrapper safety; got:\n{stderr}"
    );
}

/// Wildcard bind conflict against a non-loopback-primary IPv4 address
/// (`127.0.0.2:P` vs `--ws-api-address 0.0.0.0`): probing `127.0.0.1:P` gets
/// `ConnectionRefused`, so `main()` must probe the actual conflicting socket
/// address from `/proc/net/tcp` (and never let loopback refusal discard the
/// resolved PID) and exit 47 rather than falling back to exit 1.
#[test]
#[cfg(target_os = "linux")]
fn wildcard_bind_conflict_against_specific_ip_exits_47() {
    let (holder, port) = (0..16)
        .find_map(|_| {
            let l = TcpListener::bind((Ipv4Addr::new(127, 0, 0, 2), 0)).ok()?;
            let p = l.local_addr().ok()?.port();
            // Ensure 127.0.0.1:p is NOT bound so a naive loopback probe would get ECONNREFUSED.
            let lo = TcpListener::bind((Ipv4Addr::LOCALHOST, p)).ok()?;
            drop(lo);
            Some((l, p))
        })
        .expect("should bind an ephemeral port on 127.0.0.2 with 127.0.0.1 free");

    let stop = Arc::new(AtomicBool::new(false));
    let srv = spawn_http_404_listener(holder, Arc::clone(&stop));

    let tmp = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(freenet_bin());
    cmd.args([
        "local",
        "--ws-api-address",
        "0.0.0.0",
        "--ws-api-port",
        &port.to_string(),
        "--config-dir",
        tmp.path().to_str().unwrap(),
        "--data-dir",
        tmp.path().to_str().unwrap(),
        "--log-dir",
        tmp.path().to_str().unwrap(),
    ])
    .env("HOME", tmp.path())
    .env("XDG_CONFIG_HOME", tmp.path())
    .env("XDG_DATA_HOME", tmp.path())
    .env_remove("STATE_DIRECTORY");

    let out = run_with_timeout(
        &mut cmd,
        CHILD_EXIT_TIMEOUT,
        "freenet local (wildcard bind)",
    );

    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(EXIT_CODE_PORT_IN_USE),
        "wildcard bind colliding with 127.0.0.2 listener must exit 47 (not 1); stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("--ws-api-port"),
        "stderr must suggest --ws-api-port; got:\n{stderr}"
    );
    assert!(
        !stderr.contains("already in use"),
        "exit 47 stderr must avoid 'already in use'; got:\n{stderr}"
    );
}

/// Pre-PR supervisors that have not yet refreshed their unit/wrapper template
/// still invoke `FREENET_POST_STOP_EXIT_CODE=47 freenet update --quiet` after a
/// newly updated binary exits 47. The new `freenet update` must immediately
/// exit with `EXIT_CODE_ALREADY_UP_TO_DATE` (2) without hitting GitHub.
#[test]
fn post_stop_update_skips_network_on_exit_47() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(freenet_bin());
    cmd.args(["update", "--quiet"])
        .env(
            "FREENET_POST_STOP_EXIT_CODE",
            EXIT_CODE_PORT_IN_USE.to_string(),
        )
        .env("HOME", tmp.path())
        .env("XDG_CONFIG_HOME", tmp.path())
        .env("XDG_DATA_HOME", tmp.path())
        .env_remove("STATE_DIRECTORY")
        // Point proxy at an unreachable local port so any attempted network call would fail fast.
        .env("HTTPS_PROXY", "http://127.0.0.1:1")
        .env("HTTP_PROXY", "http://127.0.0.1:1");

    let out = run_with_timeout(&mut cmd, CHILD_EXIT_TIMEOUT, "freenet update --quiet");

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(EXIT_CODE_ALREADY_UP_TO_DATE),
        "FREENET_POST_STOP_EXIT_CODE=47 freenet update must exit {EXIT_CODE_ALREADY_UP_TO_DATE}; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("skipping post-stop update"),
        "stderr must explain why post-stop update was skipped; got:\n{stderr}"
    );
    assert!(
        !stderr.contains("  "),
        "stderr must not contain stray runs of spaces; got:\n{stderr}"
    );
}
