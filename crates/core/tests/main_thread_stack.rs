//! The node must not run on the process's main thread.
//!
//! The main thread's stack is fixed by the platform when the process starts:
//! 1 MiB on Windows, against 2 MiB for every thread std spawns (and more under
//! `RUST_MIN_STACK`, which CI sets, but which does not reach the main thread).
//! `run_node` used to `block_on` the whole node, so its startup futures were
//! polled on the main thread. In a debug build their nested poll frames used
//! about 900 KiB there by the first event-loop turn, a few KiB short of the
//! Windows limit. A branch that made those frames slightly larger (#6207, QUIC
//! `prefer` by default) overflowed in the Windows debug binary at startup
//! (exit 0xC00000FD, STATUS_STACK_OVERFLOW) before its transport was up. Linux
//! CI could not see it: the Linux main thread has 8 MiB.
//!
//! This test starts the real binary with a 640 KiB main-thread stack, set with
//! `ulimit -s` before `exec`, and requires the node to come up and keep running.
//! Before the fix the same build aborted with "thread 'main' has overflowed its
//! stack" at 640 KiB (and at every size up to about 900 KiB). With the node on
//! a worker, the main thread holds only command-line parsing and the wait on
//! the node task; clap's derived parser alone takes about 400 KiB in a debug
//! build, so the limit leaves room for it and none for the node.
//!
//! The node's work now runs on tokio workers, whose stack std sizes from
//! `RUST_MIN_STACK` (2 MiB when it is unset, as in production). CI sets it to
//! 256 MiB, which would let worker stack use grow far past the production size
//! unseen, so every case here sets it explicitly: 2 MiB, the production size,
//! for each transport, and 1.5 MiB as an early warning. The node's root task
//! keeps the same nested frames on its worker that it had on the main thread:
//! in a Linux debug build with CI's unit-test features it needs between 896
//! KiB and 1 MiB there (measured by lowering `RUST_MIN_STACK`; at 896 KiB it
//! overflows in the event listener's select). Production's 2 MiB leaves about
//! twice that, and the 1.5 MiB case fails once use grows by about half.
//!
//! Linux only: `ulimit -s` before `exec` sets the main thread's stack there;
//! Windows fixes it in the executable's header at link time. It proves the
//! Windows property anyway, because what it checks is where the node runs, not
//! a platform's frame sizes: at 640 KiB no node work fits on the main thread on
//! any platform. No test runs Windows at its real sizes on both kinds of
//! thread. `tests/quic_breaker_windows.rs` runs the binary with its real 1 MiB
//! main stack, but with QUIC at the default mode and with CI's 256 MiB
//! `RUST_MIN_STACK` on the workers, and Windows frames are usually somewhat
//! larger than the Linux ones measured here.
//!
//! `ulimit -s` also lowers glibc's default stack for threads that C code
//! creates without a size (Rust's own threads set theirs). A failure here can
//! therefore come from such a thread rather than from node work on the main
//! thread: read the overflow message, which names the thread.

#![cfg(target_os = "linux")]

use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// Main-thread stack for the node, in KiB. See the module doc for the sizes
/// measured on either side of it.
const MAIN_STACK_KIB: u32 = 640;

/// std's default stack for the threads it spawns, tokio's workers included,
/// when `RUST_MIN_STACK` is unset: the size production runs with.
const PRODUCTION_WORKER_STACK: usize = 2 * 1024 * 1024;

/// Three quarters of the production worker stack: fails when worker stack use
/// grows by about half from the measured 896 KiB - 1 MiB, before it reaches
/// production's limit.
const EARLY_WARNING_WORKER_STACK: usize = 3 * 512 * 1024;

/// Logged once the network listener is open, after the transport is bound:
/// the point the Windows run never reached.
const LISTENER_OPEN: &str = "Network listener opened";

/// How long the node must keep running after `LISTENER_OPEN`. Before the fix
/// the overflow came on the first event-loop turns, within milliseconds.
const KEEP_RUNNING: Duration = Duration::from_secs(3);

/// A port free in both TCP and UDP right now, below the ephemeral range.
fn reserve_port() -> std::io::Result<u16> {
    use std::sync::atomic::{AtomicU32, Ordering};
    const FIRST: u32 = 20_000;
    const COUNT: u32 = 10_000;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let start = std::process::id().wrapping_mul(2_654_435_761);
    for _ in 0..COUNT {
        let offset = start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % COUNT;
        let port = (FIRST + offset) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
            && std::net::UdpSocket::bind(("127.0.0.1", port)).is_ok()
        {
            return Ok(port);
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AddrInUse,
        "no free port below the ephemeral range",
    ))
}

/// The spawned node, killed and reaped on drop.
struct Node {
    child: Child,
    log_dir: PathBuf,
}

impl Drop for Node {
    fn drop(&mut self) {
        if self.child.kill().is_ok() {
            let _reaped = self.child.wait().is_ok();
        }
    }
}

impl Node {
    fn spawn(
        dir: &Path,
        extra_args: &[&str],
        worker_stack: usize,
        pass_is_gateway_flag: bool,
    ) -> anyhow::Result<Self> {
        let log_dir = dir.join("logs");
        std::fs::create_dir_all(&log_dir)?;
        let ws_port = reserve_port()?.to_string();
        let network_port = reserve_port()?.to_string();
        let dir_arg = dir.to_string_lossy().into_owned();
        let log_arg = log_dir.to_string_lossy().into_owned();
        let mut cmd = Command::new("/bin/sh");
        // `$0` is the binary and `$@` its arguments; `exec` keeps the
        // limit for the node's own main thread.
        cmd.arg("-c")
            .arg(format!("ulimit -s {MAIN_STACK_KIB} && exec \"$0\" \"$@\""))
            .arg(env!("CARGO_BIN_EXE_freenet"))
            .arg("network")
            // Same guards as graceful_shutdown_exit_code.rs: no telemetry, an
            // INFO file log whatever CI exports, and the QUIC mode from the
            // arguments alone.
            .env("FREENET_TELEMETRY_ENABLED", "false")
            // Workers at a stated size, not CI's 256 MiB (see the module doc).
            .env("RUST_MIN_STACK", worker_stack.to_string())
            .env("FREENET_QUIC_BREAKER_STOP_NOTE", dir.join("stop-note"))
            .env("RUST_LOG", "info")
            .env_remove("FREENET_LOG_TO_STDERR")
            .env_remove("FREENET_DISABLE_LOGS")
            .env_remove("FREENET_LOG_FORMAT")
            .env_remove("FREENET_TRANSPORT_QUIC")
            .env_remove("MAX_BLOCKING_THREADS")
            .env_remove("FREENET_HOSTED_MODE")
            .args(["--ws-api-address", "127.0.0.1"])
            .args(["--ws-api-port", &ws_port])
            .args(["--network-address", "127.0.0.1"])
            .args(["--network-port", &network_port])
            .args(["--public-network-address", "127.0.0.1"])
            .args(["--public-network-port", &network_port]);
        if pass_is_gateway_flag {
            cmd.arg("--is-gateway");
        }
        let child = cmd
            .arg("--skip-load-from-network")
            .arg("--ignore-protocol-checking")
            .arg("--disable-auto-update")
            .args(["--location", "0.5"])
            .args(["--config-dir", &dir_arg])
            .args(["--data-dir", &dir_arg])
            .args(["--log-dir", &log_arg])
            .args(extra_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        Ok(Self { child, log_dir })
    }

    fn logs(&self) -> String {
        let mut out = String::new();
        if let Ok(entries) = std::fs::read_dir(&self.log_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|e| e == "log") {
                    out.push_str(&std::fs::read_to_string(&path).unwrap_or_default());
                }
            }
        }
        out
    }

    /// The process's exit, with its stderr (where the overflow is reported).
    fn exited(&mut self) -> anyhow::Result<Option<String>> {
        let Some(status) = self.child.try_wait()? else {
            return Ok(None);
        };
        let mut stderr = String::new();
        if let Some(mut pipe) = self.child.stderr.take() {
            use std::io::Read;
            let _read = pipe.read_to_string(&mut stderr);
        }
        Ok(Some(format!(
            "{status:?}\nstderr:\n{stderr}\nlogs:\n{}",
            self.logs()
        )))
    }
}

fn starts_and_runs_with_a_small_main_stack_in(
    dir: &Path,
    extra_args: &[&str],
    worker_stack: usize,
    pass_is_gateway_flag: bool,
) -> anyhow::Result<String> {
    let mut node = Node::spawn(dir, extra_args, worker_stack, pass_is_gateway_flag)?;
    let deadline = Instant::now() + Duration::from_secs(120);
    while !node.logs().contains(LISTENER_OPEN) {
        if let Some(exit) = node.exited()? {
            anyhow::bail!(
                "the node exited before {LISTENER_OPEN:?} with a {MAIN_STACK_KIB} KiB main \
                 stack and {worker_stack} byte workers: {exit}"
            );
        }
        if Instant::now() >= deadline {
            anyhow::bail!("no {LISTENER_OPEN:?} within 120 s. Logs:\n{}", node.logs());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let running_until = Instant::now() + KEEP_RUNNING;
    while Instant::now() < running_until {
        if let Some(exit) = node.exited()? {
            anyhow::bail!(
                "the node exited after {LISTENER_OPEN:?} with a {MAIN_STACK_KIB} KiB main \
                 stack and {worker_stack} byte workers: {exit}"
            );
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(node.logs())
}

fn starts_and_runs_with_a_small_main_stack(
    extra_args: &[&str],
    worker_stack: usize,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    starts_and_runs_with_a_small_main_stack_in(dir.path(), extra_args, worker_stack, true)?;
    Ok(())
}

/// The default transport.
#[test]
fn the_node_starts_with_a_small_main_thread_stack() -> anyhow::Result<()> {
    starts_and_runs_with_a_small_main_stack(&[], PRODUCTION_WORKER_STACK)
}

/// QUIC `prefer`, the configuration that overflowed on Windows.
#[test]
fn the_node_starts_with_a_small_main_thread_stack_with_quic_prefer() -> anyhow::Result<()> {
    starts_and_runs_with_a_small_main_stack(
        &["--transport-quic", "prefer"],
        PRODUCTION_WORKER_STACK,
    )
}

/// QUIC off, so the UDP-only startup path is covered too.
#[test]
fn the_node_starts_with_a_small_main_thread_stack_with_quic_off() -> anyhow::Result<()> {
    starts_and_runs_with_a_small_main_stack(&["--transport-quic", "off"], PRODUCTION_WORKER_STACK)
}

/// QUIC `prefer` with workers at three quarters of their production stack: an
/// early warning that worker stack use is growing toward the production limit.
#[test]
fn the_node_starts_with_workers_at_three_quarters_of_their_production_stack() -> anyhow::Result<()>
{
    starts_and_runs_with_a_small_main_stack(
        &["--transport-quic", "prefer"],
        EARLY_WARNING_WORKER_STACK,
    )
}

/// Persisted `config.toml` (`is_gateway = true`, `max_blocking_threads = 37`)
/// without `--is-gateway` or `--max-blocking-threads` on the CLI: exercises the
/// pre-runtime config peek (`ConfigArgs::tokio_runtime_sizing`) on the 640 KiB
/// main-thread stack and confirms the peeked settings reach the Tokio runtime
/// builder across a real restart. Uses 37 because the default formula clamps to
/// `[4, 32]` (fallback 8), so 37 can never pass vacuously on any host core count.
#[test]
fn the_node_starts_with_a_small_main_thread_stack_and_persisted_config_peek() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    // Boot once with CLI flags so the node persists a real `config.toml`.
    starts_and_runs_with_a_small_main_stack_in(
        dir.path(),
        &["--max-blocking-threads", "37"],
        PRODUCTION_WORKER_STACK,
        true,
    )?;
    assert!(
        dir.path().join("config.toml").is_file(),
        "first boot should persist config.toml"
    );
    // Clear first-boot logs so assertions check only the reboot's startup log.
    std::fs::remove_dir_all(dir.path().join("logs"))?;

    // Reboot without `--is-gateway` or `--max-blocking-threads` on the CLI.
    let logs = starts_and_runs_with_a_small_main_stack_in(
        dir.path(),
        &[],
        PRODUCTION_WORKER_STACK,
        false,
    )?;
    let expected_workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .max(1);
    let expected_workers_tok = format!("worker_threads={expected_workers}");
    let sizing_line = logs
        .lines()
        .find(|l| l.contains("Tokio runtime configured with bounded thread pools"))
        .ok_or_else(|| {
            anyhow::anyhow!("missing Tokio runtime sizing log line on reboot; logs:\n{logs}")
        })?;
    let tokens: Vec<&str> = sizing_line.split_whitespace().collect();
    assert!(
        tokens.contains(&expected_workers_tok.as_str())
            && tokens.contains(&"max_blocking_threads=37")
            && tokens.contains(&"thread_keep_alive_secs=60")
            && tokens.contains(&"desktop_profile=false"),
        "expected reboot sizing log line to confirm peeked gateway + max_blocking_threads sizing \
         (wanted {expected_workers_tok}, max_blocking_threads=37, thread_keep_alive_secs=60, \
         desktop_profile=false); line:\n{sizing_line}"
    );
    Ok(())
}
