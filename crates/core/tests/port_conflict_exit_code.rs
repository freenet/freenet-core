//! End-to-end process exit-code tests for client API port conflicts and
//! post-stop `freenet update` exit-47 handling.
//!
//! Spawns the real `freenet` binary to verify that a conflict on the dual-stack
//! companion address does not stop the node (it keeps serving on the primary);
//! that a bind-time conflict on the primary exits 1 as on v0.2.178, whatever
//! holds the port, with "already in use" on stderr (the wrappers' port-conflict
//! signal) and an occupant hint, including a wildcard bind whose conflicting
//! socket must be found in `/proc/net/tcp`; and that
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

const HTTP_404: &[u8] =
    b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found";
/// What a live Freenet node answers on `/v1/version`.
const HTTP_FREENET_VERSION: &[u8] = b"HTTP/1.1 200 OK\r\nx-freenet-node: true\r\nContent-Type: application/json\r\nContent-Length: 21\r\nConnection: close\r\n\r\n{\"version\":\"0.2.178\"}";

/// Spawn a minimal HTTP 404 responder on `listener` that accepts connections
/// until `stop` is set.
fn spawn_http_404_listener(
    listener: TcpListener,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    spawn_http_listener(listener, stop, HTTP_404)
}

/// Spawn a minimal HTTP responder on `listener` that answers every request
/// with `response` until `stop` is set.
fn spawn_http_listener(
    listener: TcpListener,
    stop: Arc<AtomicBool>,
    response: &'static [u8],
) -> std::thread::JoinHandle<()> {
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    drop(stream.set_read_timeout(Some(Duration::from_millis(500))));
                    let mut buf = [0u8; 512];
                    drop(stream.read(&mut buf));
                    drop(stream.write_all(response));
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

/// Regression for #6842: a companion IPv4 conflict in `local` mode (which
/// skips startup preflight and exercises `run_local` -> `serve_dual_stack`)
/// must NOT stop the node. Holding `127.0.0.1:P` while `[::1]:P` is free, the
/// node must keep running and serve the client API on `[::1]:P`, as v0.2.178
/// did. Exiting 47 here left a node that no supervisor would ever update.
#[test]
fn local_mode_companion_ipv4_conflict_keeps_serving_on_primary() {
    if TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_err() {
        // No IPv6 loopback on this host: the primary family is unavailable.
        eprintln!("skipping: no IPv6 loopback on this host");
        return;
    }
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
    let mut child = Command::new(freenet_bin())
        .args([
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
        .env_remove("STATE_DIRECTORY")
        // stderr goes to a file, not a pipe: an unread pipe could fill and
        // block the node before it serves, failing the test for the wrong reason.
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(tmp.path().join("stderr.log")).unwrap())
        .spawn()
        .expect("failed to spawn freenet local");

    // Wait until the primary answers HTTP, or the child exits.
    let primary = std::net::SocketAddr::from((Ipv6Addr::LOCALHOST, port));
    let deadline = Instant::now() + CHILD_EXIT_TIMEOUT;
    let mut served = false;
    let mut exited = None;
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            exited = Some(status);
            break;
        }
        if let Ok(mut s) =
            std::net::TcpStream::connect_timeout(&primary, Duration::from_millis(500))
        {
            drop(s.set_read_timeout(Some(Duration::from_secs(5))));
            drop(s.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"));
            let mut buf = Vec::new();
            drop(s.read_to_end(&mut buf));
            if buf.starts_with(b"HTTP/1.1") {
                served = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    // A fatal companion conflict exits within moments of binding: give it a
    // little longer to show it would have died, then stop the node.
    if served {
        std::thread::sleep(Duration::from_secs(2));
        if let Ok(Some(status)) = child.try_wait() {
            exited = Some(status);
        }
    }
    drop(child.kill());
    drop(child.wait());

    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();

    let stderr = std::fs::read_to_string(tmp.path().join("stderr.log")).unwrap_or_default();
    assert!(
        exited.is_none(),
        "companion IPv4 conflict must not stop the node (exited with {:?}); stderr:\n{stderr}",
        exited.map(|s| s.code())
    );
    assert!(
        served,
        "node must serve the client API on the free primary {primary}; stderr:\n{stderr}"
    );
}

/// Wildcard bind conflict against a non-loopback-primary IPv4 address
/// (`127.0.0.2:P` vs `--ws-api-address 0.0.0.0`): probing `127.0.0.1:P` gets
/// `ConnectionRefused`, so `main()` must probe the actual conflicting socket
/// address from `/proc/net/tcp` (and never let loopback refusal discard the
/// resolved PID) to name the occupant, and exit 1 as on v0.2.178 (#6842 made
/// it 47, which no supervisor follows with `freenet update`).
#[test]
#[cfg(target_os = "linux")]
fn wildcard_bind_conflict_against_specific_ip_exits_1_update_reachable() {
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
    assert_v0178_bind_conflict_exit(out.status.code(), &stderr, "occupied by another process");
}

/// Run `freenet local` with its primary `127.0.0.1:P` held by an HTTP
/// responder answering `response`, and return `(exit code, stderr)`. `local`
/// mode skips the startup preflight, so this exercises the bind-time path.
fn local_mode_primary_conflict(response: &'static [u8], label: &str) -> (Option<i32>, String) {
    let holder = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = holder.local_addr().unwrap().port();
    let stop = Arc::new(AtomicBool::new(false));
    let srv = spawn_http_listener(holder, Arc::clone(&stop), response);

    let tmp = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(freenet_bin());
    cmd.args([
        "local",
        "--ws-api-address",
        "127.0.0.1",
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

    let out = run_with_timeout(&mut cmd, CHILD_EXIT_TIMEOUT, label);
    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Assert the v0.2.178 contract for a bind-time conflict: exit 1 (which
/// supervisors follow with `freenet update`), and stderr carrying "already in
/// use" (which the macOS / Windows wrappers read as a port conflict rather
/// than a probation crash) plus `--ws-api-port` guidance.
fn assert_v0178_bind_conflict_exit(code: Option<i32>, stderr: &str, occupant_hint: &str) {
    assert_eq!(
        code,
        Some(1),
        "a bind-time conflict must exit 1 as on v0.2.178 (update-reachable); stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("already in use") && stderr.contains("--ws-api-port"),
        "stderr must keep v0.2.178's 'already in use' and suggest --ws-api-port; got:\n{stderr}"
    );
    assert!(
        stderr.contains(occupant_hint),
        "stderr must identify the occupant ({occupant_hint:?}); got:\n{stderr}"
    );
}

/// #6842 regression: a bind-time conflict on the PRIMARY with a foreign
/// service must exit 1, as on v0.2.178. Main exited 47, which no supervisor
/// follows with `freenet update`.
#[test]
fn local_mode_primary_bind_conflict_with_foreign_service_exits_1() {
    let (code, stderr) = local_mode_primary_conflict(HTTP_404, "foreign occupant");
    assert_v0178_bind_conflict_exit(code, &stderr, "occupied by another process");
}

/// #6842 regression: a bind-time conflict on the PRIMARY with another Freenet
/// node (a race the preflight missed) must exit 1, as on v0.2.178. Main
/// exited 43, which no supervisor follows with `freenet update`.
#[test]
fn local_mode_primary_bind_conflict_with_freenet_node_exits_1() {
    let (code, stderr) = local_mode_primary_conflict(HTTP_FREENET_VERSION, "freenet occupant");
    assert_v0178_bind_conflict_exit(code, &stderr, "Another freenet instance is listening");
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
