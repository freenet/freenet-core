//! Process-level tests of the compile worker. The test binary plays the worker:
//! the supervisor starts it with a filter that selects [`worker_entry`], which
//! becomes the worker when its environment says so and passes trivially otherwise.
//!
//! These tests need Linux (`/proc`, `prctl`, `RLIMIT_DATA`) and a kernel that
//! enforces `RLIMIT_DATA` on `mmap` (4.7 or later); on any other system the
//! module is compiled out and nothing here runs.

pub(crate) const PARENT_ENV: &str = "FNCW_TEST_PARENT";
pub(crate) const WORKER_ENTRY_TEST: &str =
    "wasm_runtime::engine::compile_worker::tests::worker_entry";

/// Not a test of anything on its own: it is the worker's entry point when the
/// supervisor tests start this binary as one.
#[test]
fn worker_entry() {
    #[cfg(target_os = "linux")]
    if let Some(parent) = std::env::var(PARENT_ENV)
        .ok()
        .and_then(|v| v.parse::<i32>().ok())
    {
        super::worker::run_worker(parent);
    }
}

#[cfg(target_os = "linux")]
mod process {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::super::budget::LimitsSource;
    use super::super::caps::Policy;
    use super::super::metrics::{CompileMetrics, Outcome};
    use super::super::protocol::{Caps, Identity};
    use super::super::supervisor::{
        BusyReason, End, Launcher, RunReport, Verdict, classify, run_worker_once,
    };
    use super::super::worker;
    use super::super::{CodeKind, HostLimits, Isolation, IsolationConfig};
    use crate::config::CompileIsolationMode;
    use crate::wasm_runtime::engine::compile_limits::CompileRefusal;
    use crate::wasm_runtime::engine::compile_verdicts::CompileVerdictCache;
    use crate::wasm_runtime::engine::wasmtime_engine::{WasmtimeEngine, engine_compat_id};
    use crate::wasm_runtime::engine::{WasmEngine, WasmError};

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;

    /// The node status flags (degraded, refusing-for-memory) are process-wide
    /// values; tests that set them and read them back take this lock so they
    /// do not see each other's writes. So must every test that can SET either
    /// flag without reading it: a test whose probe fails (degraded), and a
    /// test that runs out of headroom (refusing-for-memory). One that did not
    /// let a concurrent reader see the flag set.
    static STATUS_FLAG: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn engine_id() -> u64 {
        engine_compat_id(&WasmtimeEngine::create_worker_engine(false).expect("engine"))
    }

    fn identity() -> Identity {
        Identity {
            engine_compat_id: engine_id(),
            build_id: worker::build_id(),
            flags: 0,
        }
    }

    fn caps(cpu_ms: u64, data: u64, wall_ms: u64) -> Caps {
        Caps {
            cpu_ms,
            data_bytes: data,
            wall_ms,
        }
    }

    fn run(fault: Option<&str>, caps: Caps, code: &[u8]) -> (RunReport, Verdict) {
        let l = Launcher::for_tests(fault);
        let r = run_worker_once(&l, &identity(), &caps, code).expect("the worker starts");
        let v = classify(&r, &caps);
        (r, v)
    }

    fn valid() -> Vec<u8> {
        wat::parse_str("(module (func (export \"f\") (result i32) (i32.const 1)))").unwrap()
    }

    fn valid_variant(n: u8) -> Vec<u8> {
        wat::parse_str(format!(
            "(module (func (export \"f\") (result i32) (i32.const {n})))"
        ))
        .unwrap()
    }

    fn assert_parent_healthy() {
        let (_, v) = run(None, caps(20_000, GIB, 60_000), &valid());
        assert!(matches!(v, Verdict::Accepted { .. }), "{v:?}");
    }

    #[test]
    fn a_valid_module_is_accepted_and_the_worker_reports_itself() {
        let (r, v) = run(None, caps(20_000, GIB, 60_000), &valid());
        let Verdict::Accepted { vm_hwm_kib, .. } = v else {
            panic!("{v:?} {r:?}");
        };
        assert!(vm_hwm_kib > 0, "the worker reports its own peak memory");
        assert_eq!(r.end, End::Exited(0));
    }

    #[test]
    fn text_and_invalid_modules_are_refused() {
        let (_, v) = run(None, caps(20_000, GIB, 60_000), b"(module)");
        assert!(
            matches!(v, Verdict::Refused(CompileRefusal::Malformed(_))),
            "{v:?}"
        );
        let (_, v) = run(
            None,
            caps(20_000, GIB, 60_000),
            &[0, 0x61, 0x73, 0x6d, 1, 0, 0, 0, 0xff],
        );
        assert!(
            matches!(v, Verdict::Refused(CompileRefusal::Malformed(_))),
            "{v:?}"
        );
    }

    #[test]
    fn a_mismatched_engine_identity_is_not_a_verdict_on_the_module() {
        let mut id = identity();
        id.engine_compat_id ^= 1;
        let l = Launcher::for_tests(None);
        let c = caps(20_000, GIB, 60_000);
        let r = run_worker_once(&l, &id, &c, &valid()).unwrap();
        assert_eq!(classify(&r, &c), Verdict::Busy(BusyReason::VersionMismatch));
        let mut id = identity();
        id.build_id[0] ^= 1;
        let r = run_worker_once(&l, &id, &c, &valid()).unwrap();
        assert_eq!(classify(&r, &c), Verdict::Busy(BusyReason::VersionMismatch));
    }

    #[test]
    fn the_worker_engine_matches_the_nodes_and_has_no_cache() {
        // Same configuration function, so the same identity as a node engine.
        let node = WasmtimeEngine::new(&crate::wasm_runtime::RuntimeConfig::default(), false)
            .expect("node engine");
        assert_eq!(engine_id(), node.engine_identity_for_tests());
    }

    #[test]
    fn allocating_to_the_cap_is_over_memory_and_the_parent_is_unharmed() {
        let started = Instant::now();
        let (r, v) = run(Some("alloc"), caps(20_000, 256 * MIB, 60_000), &valid());
        assert_eq!(v, Verdict::Refused(CompileRefusal::OverMemory), "{r:?}");
        assert!(started.elapsed() < Duration::from_secs(40));
        assert_parent_healthy();
    }

    #[test]
    fn a_burst_of_allocation_from_four_threads_stays_under_the_cap() {
        let (r, v) = run(Some("burst"), caps(60_000, 256 * MIB, 60_000), &valid());
        assert!(
            matches!(v, Verdict::Refused(CompileRefusal::OverMemory)),
            "{v:?} {r:?}"
        );
        assert_parent_healthy();
    }

    #[test]
    fn spinning_past_the_cpu_cap_is_over_cpu() {
        let started = Instant::now();
        let (r, v) = run(Some("spin"), caps(1_000, GIB, 60_000), &valid());
        assert_eq!(v, Verdict::Refused(CompileRefusal::OverCpu), "{r:?}");
        // Four threads reach one CPU-second quickly; the hard limit follows a
        // second after the soft one.
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn spinning_until_the_wall_timer_is_killed_and_is_a_timeout() {
        let started = Instant::now();
        // One spinning thread, a CPU cap far above the wall limit.
        let (r, v) = run(Some("spin1"), caps(600_000, GIB, 1_500), &valid());
        assert_eq!(v, Verdict::Timeout, "{r:?}");
        assert!(r.killed_by_us);
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{:?}",
            started.elapsed()
        );
        assert_parent_healthy();
    }

    #[test]
    fn sleeping_is_a_timeout_not_a_cpu_refusal() {
        let (r, v) = run(Some("sleep"), caps(20_000, GIB, 1_000), &valid());
        assert_eq!(v, Verdict::Timeout, "{r:?}");
    }

    #[test]
    fn crashes_are_transient_and_do_not_affect_the_next_compile() {
        for fault in ["abort", "segv", "stack", "panic", "exit-silent", "exit-7"] {
            let (r, v) = run(Some(fault), caps(20_000, GIB, 60_000), &valid());
            assert_eq!(v, Verdict::Crashed, "{fault}: {r:?}");
        }
        assert_parent_healthy();
    }

    #[test]
    fn garbage_output_is_no_verdict() {
        let (r, v) = run(Some("garbage"), caps(20_000, GIB, 60_000), &valid());
        assert_eq!(v, Verdict::Busy(BusyReason::ProtocolError), "{r:?}");
    }

    #[test]
    fn stderr_and_stdout_floods_are_bounded() {
        let started = Instant::now();
        let (r, _) = run(Some("stderr-flood"), caps(20_000, GIB, 60_000), &valid());
        assert!(
            r.stderr_tail.len() <= 4096 + 8192,
            "{}",
            r.stderr_tail.len()
        );
        let (_r, _v) = run(Some("huge-reply"), caps(20_000, GIB, 60_000), &valid());
        assert!(started.elapsed() < Duration::from_secs(60));
    }

    #[test]
    fn the_worker_starts_with_an_empty_environment_and_no_inherited_descriptors() {
        let (r, _) = run(Some("report-env"), caps(20_000, GIB, 60_000), &valid());
        let text = r.response.expect("replied").reason;
        // Only what the test launcher itself passes.
        assert_eq!(text, "env=1");
        let (r, _) = run(Some("report-fds"), caps(20_000, GIB, 60_000), &valid());
        let text = r.response.expect("replied").reason;
        let nums: Vec<u32> = text
            .trim_start_matches("fds=[")
            .trim_end_matches(']')
            .split(", ")
            .filter_map(|n| n.parse().ok())
            .collect();
        // 0, 1, 2 and at most the descriptor used to list the directory.
        assert!(nums.iter().all(|n| *n <= 3), "{text}");
        assert!(
            nums.contains(&0) && nums.contains(&1) && nums.contains(&2),
            "{text}"
        );
    }

    #[test]
    fn a_worker_whose_parent_is_not_the_named_one_exits_at_once() {
        let l = Launcher::for_tests(Some("sleep")).with_parent_pid(1_999_999);
        let c = caps(20_000, GIB, 60_000);
        let started = Instant::now();
        let r = run_worker_once(&l, &identity(), &c, &valid()).unwrap();
        assert_eq!(r.end, End::Exited(3), "{r:?}");
        assert!(started.elapsed() < Duration::from_secs(20));
        assert_eq!(classify(&r, &c), Verdict::Busy(BusyReason::ProtocolError));
    }

    /// The test binary also plays a short-lived parent: it starts a sleeping worker
    /// and dies without waiting. Used by the parent-death test.
    // The child is left running on purpose: this process dies without waiting, and
    // the test that started it checks that the child follows.
    #[allow(clippy::zombie_processes)]
    #[test]
    fn mid_parent_entry() {
        let Ok(path) = std::env::var("FNCW_TEST_PIDFILE") else {
            return;
        };
        let l = Launcher::for_tests(Some("sleep"));
        let child = l.command().spawn().expect("spawn worker");
        std::fs::write(&path, child.id().to_string()).unwrap();
        // Give the worker time to arm its parent-death signal, then die abruptly.
        std::thread::sleep(Duration::from_millis(1500));
        // SAFETY: immediate process exit without destructors, as a crash would.
        unsafe { libc::_exit(0) };
    }

    #[test]
    fn a_worker_dies_when_its_parent_dies() {
        let dir = std::env::temp_dir().join(format!("fncw-pd-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pidfile = dir.join("pid");
        let mut mid = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "wasm_runtime::engine::compile_worker::tests::process::mid_parent_entry",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("FNCW_TEST_PIDFILE", &pidfile)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let pid = loop {
            if let Ok(t) = std::fs::read_to_string(&pidfile) {
                if let Ok(p) = t.trim().parse::<i32>() {
                    break p;
                }
            }
            assert!(
                Instant::now() < deadline,
                "the intermediate parent did not start a worker"
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        // SAFETY: signal 0 only tests for existence.
        let alive = |p: i32| unsafe { libc::kill(p, 0) } == 0;
        assert!(
            alive(pid),
            "the worker should be running while its parent lives"
        );
        drop(mid.wait());
        let deadline = Instant::now() + Duration::from_secs(20);
        while alive(pid) {
            // A dead worker is reaped by init once its parent is gone; a zombie
            // still answers kill(0), so also accept the zombie state.
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
            if stat.contains(") Z") || stat.is_empty() {
                break;
            }
            assert!(Instant::now() < deadline, "the worker outlived its parent");
            std::thread::sleep(Duration::from_millis(100));
        }
        drop(std::fs::remove_dir_all(&dir));
    }

    // -----------------------------------------------------------------------
    // The decision layer: modes, kinds, caching, the accepted set, the probe.
    // -----------------------------------------------------------------------

    fn limits() -> LimitsSource {
        Arc::new(|| HostLimits {
            memory_limit: 64 * GIB,
            node_rss: 0,
            cores: None,
            limit_unreadable: false,
        })
    }

    fn small_policy() -> Policy {
        Policy {
            cpu_ms: 20_000,
            wall_ms: 60_000,
            data_floor: 256 * MIB,
            data_ceiling: 256 * MIB,
            max_gate: 2,
        }
    }

    fn iso(
        mode: CompileIsolationMode,
        hosted: bool,
        fault: Option<&str>,
    ) -> (Isolation, Arc<CompileMetrics>) {
        iso_with(mode, hosted, Launcher::for_tests(fault), small_policy())
    }

    fn iso_with(
        mode: CompileIsolationMode,
        hosted: bool,
        launcher: Launcher,
        policy: Policy,
    ) -> (Isolation, Arc<CompileMetrics>) {
        iso_on(mode, hosted, launcher, policy, limits())
    }

    fn iso_on(
        mode: CompileIsolationMode,
        hosted: bool,
        launcher: Launcher,
        policy: Policy,
        host: LimitsSource,
    ) -> (Isolation, Arc<CompileMetrics>) {
        let metrics = Arc::new(CompileMetrics::default());
        let i = Isolation::build(
            &IsolationConfig {
                mode,
                explicit: true,
                isolate_delegates: hosted,
                accepted_dir: None,
                engine_flags: 0,
                keep_engine_ids: Vec::new(),
            },
            engine_id(),
            Some(launcher),
            policy,
            host,
            metrics.clone(),
        );
        (i, metrics)
    }

    fn compile_err(r: Result<super::super::isolation::Ticket, WasmError>) -> WasmError {
        match r {
            Err(e) => e,
            Ok(_) => panic!("expected the compile to be refused"),
        }
    }

    fn verdict_cache() -> CompileVerdictCache {
        CompileVerdictCache::new(
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            engine_id(),
        )
    }

    fn count(m: &CompileMetrics, o: Outcome) -> u64 {
        m.snapshot().outcome(o)
    }

    fn hash(code: &[u8]) -> [u8; 32] {
        *blake3::hash(code).as_bytes()
    }

    #[test]
    fn enforce_refuses_contract_code_the_worker_refuses_and_remembers_it() {
        let (i, m) = iso(CompileIsolationMode::Enforce, false, Some("alloc"));
        let v = verdict_cache();
        let code = valid();
        let first = i.admit(&hash(&code), &code, CodeKind::Contract, &v);
        assert!(
            matches!(
                first,
                Err(WasmError::CompileRefused(CompileRefusal::OverMemory))
            ),
            "{:?}",
            first.err()
        );
        let second = i.admit(&hash(&code), &code, CodeKind::Contract, &v);
        assert!(matches!(
            second,
            Err(WasmError::CompileRefused(CompileRefusal::OverMemory))
        ));
        assert_eq!(
            count(&m, Outcome::OverMemory),
            1,
            "the second answer came from the cache"
        );
    }

    #[test]
    fn a_crash_is_transient_not_cached_and_the_module_backs_off() {
        let (i, m) = iso(CompileIsolationMode::Enforce, false, Some("abort"));
        let v = verdict_cache();
        let a = valid();
        let mut b = valid();
        b.extend_from_slice(&[0, 1, 0]); // a custom-section-like trailing change
        let first = compile_err(i.admit(&hash(&a), &a, CodeKind::Contract, &v));
        assert!(matches!(first, WasmError::Compile(_)), "{first:?}");
        assert!(
            v.get(&hash(&a)).is_none(),
            "a crash is not a remembered refusal"
        );
        assert!(i.in_backoff_for_tests(&hash(&a)));
        // Asked again, the same bytes cost no worker.
        let again = compile_err(i.admit(&hash(&a), &a, CodeKind::Contract, &v));
        assert!(matches!(again, WasmError::Compile(_)));
        assert_eq!(count(&m, Outcome::Crashed), 1);
        assert_eq!(count(&m, Outcome::BackoffSkip), 1);
        // A changed byte is another module and costs one more worker.
        let other = compile_err(i.admit(&hash(&b), &b, CodeKind::Contract, &v));
        assert!(matches!(other, WasmError::Compile(_)));
        assert_eq!(count(&m, Outcome::Crashed), 2);
    }

    #[test]
    fn the_backoff_doubles_to_a_ceiling_and_the_map_stays_bounded() {
        let (i, _) = iso(CompileIsolationMode::Enforce, false, None);
        let h = [7u8; 32];
        let mut last = Duration::ZERO;
        for n in 1..=12u32 {
            i.note_failure_for_tests(h);
            let left = i.backoff_left_for_tests(&h).expect("in back-off");
            // 60 s doubling to 30 min, with the +-20% jitter of the shared tracker.
            let nominal = Duration::from_secs(60 * (1u64 << (n - 1).min(10)))
                .min(Duration::from_secs(30 * 60));
            assert!(
                left <= nominal.mul_f64(1.2)
                    && left + Duration::from_secs(5) >= nominal.mul_f64(0.8),
                "failure {n}: {left:?} vs {nominal:?}"
            );
            last = left;
        }
        assert!(last > Duration::from_secs(23 * 60) && last <= Duration::from_secs(36 * 60));
        for n in 0..2_000u32 {
            let mut k = [0u8; 32];
            k[..4].copy_from_slice(&n.to_le_bytes());
            i.note_failure_for_tests(k);
        }
        assert!(
            i.backoff_len_for_tests() <= 256,
            "{}",
            i.backoff_len_for_tests()
        );
    }

    #[test]
    fn dry_run_never_changes_the_outcome_but_records_what_would_happen() {
        for fault in [
            "alloc-big",
            "abort-big",
            "sleep-big",
            "exit-silent",
            "garbage",
        ] {
            let mut p = small_policy();
            p.wall_ms = 1_500;
            let (i, m) = iso_with(
                CompileIsolationMode::DryRun,
                false,
                Launcher::for_tests(Some(fault)),
                p,
            );
            let v = verdict_cache();
            let code = valid();
            let r = i.admit(&hash(&code), &code, CodeKind::Contract, &v);
            assert!(r.is_ok(), "{fault}: dry-run must not refuse: {:?}", r.err());
            i.wait_for_dry_runs();
            assert!(v.get(&hash(&code)).is_none());
            if fault != "garbage" {
                assert_eq!(count(&m, Outcome::WouldRefuse), 1, "{fault}");
            }
        }
    }

    /// Dry-run is behaviour-neutral: the node's compile is released at once and
    /// holds nothing of the worker's, whatever the worker does.
    #[test]
    fn dry_run_returns_at_once_and_a_busy_slot_skips_the_module() {
        let mut p = small_policy();
        p.wall_ms = 2_000;
        let (i, m) = iso_with(
            CompileIsolationMode::DryRun,
            false,
            Launcher::for_tests(Some("sleep")),
            p,
        );
        let v = verdict_cache();
        let a = valid();
        let mut b = valid();
        b.extend_from_slice(&[0, 1, 0]);
        let started = Instant::now();
        let t1 = i.admit(&hash(&a), &a, CodeKind::Contract, &v).unwrap();
        let t2 = i.admit(&hash(&b), &b, CodeKind::Contract, &v).unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(1_000),
            "dry-run delayed the compile: {:?}",
            started.elapsed()
        );
        // The first holds the one dry-run slot; the second is skipped and counted.
        assert_eq!(count(&m, Outcome::DryRunSkipped), 1);
        // The tickets hold no memory: the node's compile owns nothing of the worker's.
        assert_eq!(i.budget().reserved(), small_policy().data_ceiling);
        t1.finish(true);
        t2.finish(true);
        i.wait_for_dry_runs();
        assert_eq!(i.budget().reserved(), 0);
        assert_eq!(count(&m, Outcome::Timeout), 1);
    }

    #[test]
    fn dry_run_accepts_and_counts_an_accepted_module() {
        let (i, m) = iso(CompileIsolationMode::DryRun, false, None);
        let v = verdict_cache();
        let code = valid();
        let t = i
            .admit(&hash(&code), &code, CodeKind::Contract, &v)
            .unwrap();
        t.finish(true);
        i.wait_for_dry_runs();
        assert_eq!(count(&m, Outcome::Accepted), 1);
        assert_eq!(i.accepted_len(), 1);
        // The next request for the same module skips the worker.
        let t = i
            .admit(&hash(&code), &code, CodeKind::Contract, &v)
            .unwrap();
        t.finish(true);
        assert_eq!(count(&m, Outcome::AcceptedSkip), 1);
        assert_eq!(count(&m, Outcome::Accepted), 1);
        let snap = m.snapshot();
        assert_eq!(
            (
                snap.accepted_set_size,
                snap.module_bytes.iter().sum::<u64>()
            ),
            (1, 2)
        );
    }

    #[test]
    fn a_module_the_node_could_not_compile_is_not_remembered_as_accepted() {
        let (i, _) = iso(CompileIsolationMode::Enforce, false, None);
        let v = verdict_cache();
        let code = valid();
        let t = i
            .admit(&hash(&code), &code, CodeKind::Contract, &v)
            .unwrap();
        t.finish(false);
        assert_eq!(i.accepted_len(), 0);
    }

    #[test]
    fn off_runs_nothing() {
        let (i, m) = iso(CompileIsolationMode::Off, true, Some("abort"));
        let v = verdict_cache();
        let code = valid();
        for kind in [CodeKind::Contract, CodeKind::Delegate] {
            i.admit(&hash(&code), &code, kind, &v).unwrap().finish(true);
        }
        assert!(Outcome::ALL.iter().all(|o| count(&m, *o) == 0));
    }

    #[test]
    fn delegates_go_through_the_worker_only_on_hosted_nodes_when_enforcing() {
        let code = valid();
        // Not hosted: delegate code is not checked at all.
        let (i, m) = iso(CompileIsolationMode::Enforce, false, Some("abort"));
        let v = verdict_cache();
        assert!(i.admit(&hash(&code), &code, CodeKind::Delegate, &v).is_ok());
        assert!(
            Outcome::ALL.iter().all(|o| count(&m, *o) == 0),
            "no worker ran"
        );
        // Hosted: the same delegate is checked, and a worker that dies on it gives
        // no verdict (transient).
        let (i, m) = iso(CompileIsolationMode::Enforce, true, Some("abort"));
        let r = compile_err(i.admit(&hash(&code), &code, CodeKind::Delegate, &v));
        assert!(matches!(r, WasmError::Compile(_)), "{r:?}");
        assert_eq!(count(&m, Outcome::Crashed), 1);
    }

    #[test]
    fn delegates_are_measured_in_dry_run_on_every_node() {
        let code = valid();
        let (i, m) = iso(CompileIsolationMode::DryRun, false, Some("abort"));
        let v = verdict_cache();
        assert!(i.admit(&hash(&code), &code, CodeKind::Delegate, &v).is_ok());
        i.wait_for_dry_runs();
        assert_eq!(count(&m, Outcome::WouldRefuse), 1);
    }

    #[test]
    fn a_timeout_is_transient_and_the_same_module_backs_off() {
        let mut p = small_policy();
        p.wall_ms = 800;
        let (i, metrics) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(Some("sleep")),
            p,
        );
        let v = verdict_cache();
        let code = valid();
        let r = compile_err(i.admit(&hash(&code), &code, CodeKind::Contract, &v));
        assert!(matches!(r, WasmError::Compile(_)), "{r:?}");
        assert!(
            v.get(&hash(&code)).is_none(),
            "a timeout is not a remembered refusal"
        );
        assert_eq!(count(&metrics, Outcome::Timeout), 1);
        // The next answer comes without running a worker.
        let r = compile_err(i.admit(&hash(&code), &code, CodeKind::Contract, &v));
        assert!(matches!(r, WasmError::Compile(_)));
        assert_eq!(count(&metrics, Outcome::Timeout), 1);
        assert_eq!(count(&metrics, Outcome::BackoffSkip), 1);
    }

    #[test]
    fn when_no_worker_can_start_enforce_refuses_transiently_and_never_compiles_unchecked() {
        let (i, metrics) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::missing_for_tests(),
            small_policy(),
        );
        let v = verdict_cache();
        let code = valid();
        let r = compile_err(i.admit(&hash(&code), &code, CodeKind::Contract, &v));
        assert!(matches!(r, WasmError::Compile(_)), "{r:?}");
        assert!(v.get(&hash(&code)).is_none());
        assert_eq!(count(&metrics, Outcome::SpawnFailed), 1);
    }

    #[test]
    fn a_failing_startup_probe_keeps_the_node_available_and_says_so() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let (i, metrics) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::missing_for_tests(),
            small_policy(),
        );
        i.probe();
        assert_eq!(count(&metrics, Outcome::ProbeFailed), 1);
        assert!(i.is_degraded());
        // The gauge, for telemetry, and the node status flag.
        assert_eq!(metrics.snapshot().telemetry().compile_isolation_degraded, 1);
        assert!(crate::node::network_status::compile_isolation_degraded());
        let v = verdict_cache();
        let code = valid();
        // Off for the run: the module goes to the node's own compile, counted.
        assert!(i.admit(&hash(&code), &code, CodeKind::Contract, &v).is_ok());
        assert!(i.admit(&hash(&code), &code, CodeKind::Contract, &v).is_ok());
        assert!(count(&metrics, Outcome::Degraded) >= 2);
        // A probe that works leaves it on.
        let (i, m) = iso(CompileIsolationMode::Enforce, false, None);
        i.probe();
        assert_eq!(count(&m, Outcome::ProbeFailed), 0);
        assert!(!i.is_degraded());
        assert_eq!(m.snapshot().telemetry().compile_isolation_degraded, 0);
    }

    /// A probe failure under the default mode is logged once, at warning level,
    /// however many compiles then go unchecked; a mode the operator chose keeps
    /// the error. The gauge and the node status are set either way.
    #[test]
    fn a_degraded_default_warns_once_and_a_chosen_mode_logs_an_error() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let run = |explicit: bool| {
            let metrics = Arc::new(CompileMetrics::default());
            let i = Isolation::build(
                &IsolationConfig {
                    mode: CompileIsolationMode::Enforce,
                    explicit,
                    ..IsolationConfig::default()
                },
                engine_id(),
                Some(Launcher::missing_for_tests()),
                small_policy(),
                limits(),
                metrics.clone(),
            );
            let v = verdict_cache();
            let code = valid();
            let (logs, guard) = crate::util::test_log_capture::install();
            i.probe();
            for _ in 0..3 {
                assert!(i.admit(&hash(&code), &code, CodeKind::Contract, &v).is_ok());
            }
            drop(guard);
            assert!(i.is_degraded());
            assert_eq!(metrics.snapshot().telemetry().compile_isolation_degraded, 1);
            assert!(crate::node::network_status::compile_isolation_degraded());
            assert_eq!(count(&metrics, Outcome::Degraded), 4);
            let logs = logs.lock().unwrap().clone();
            let at = |level: &str| {
                logs.iter()
                    .filter(|l| l.starts_with(level) && l.contains("compile isolation"))
                    .count()
            };
            (at("WARN"), at("ERROR"), logs)
        };
        let (warn, error, logs) = run(false);
        assert_eq!((warn, error), (1, 0), "default mode: {logs:?}");
        let (warn, error, logs) = run(true);
        assert_eq!((warn, error), (0, 1), "chosen mode: {logs:?}");
    }

    /// A binary that never registered the worker entry point (a program
    /// embedding the library) cannot start a worker. The default mode then runs
    /// as `off` without a probe; a chosen mode is degraded without starting
    /// anything.
    #[test]
    fn without_the_worker_entry_point_the_default_runs_as_off() {
        use super::super::isolation::{WithoutEntryPoint, without_entry_point};
        use CompileIsolationMode::{DryRun, Enforce, Off};
        for mode in [Off, DryRun, Enforce] {
            for explicit in [false, true] {
                assert_eq!(
                    without_entry_point(mode, explicit, true),
                    WithoutEntryPoint::Unchanged
                );
            }
        }
        assert_eq!(
            without_entry_point(Off, true, false),
            WithoutEntryPoint::Unchanged
        );
        for mode in [DryRun, Enforce] {
            assert_eq!(
                without_entry_point(mode, false, false),
                WithoutEntryPoint::RunAsOff
            );
            assert_eq!(
                without_entry_point(mode, true, false),
                WithoutEntryPoint::Degraded
            );
        }

        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let node = |explicit: bool| {
            let metrics = Arc::new(CompileMetrics::default());
            let i = Isolation::for_node_with_entry(
                None,
                &IsolationConfig {
                    mode: CompileIsolationMode::Enforce,
                    explicit,
                    ..IsolationConfig::default()
                },
                engine_id(),
                metrics.clone(),
                false,
            );
            (i, metrics)
        };
        let v = verdict_cache();
        let code = valid();

        let (i, metrics) = node(false);
        assert!(!i.is_degraded());
        assert_eq!(count(&metrics, Outcome::ProbeFailed), 0);
        assert!(i.admit(&hash(&code), &code, CodeKind::Contract, &v).is_ok());
        // Off: the compile is not counted at all, not even as unchecked.
        assert_eq!(count(&metrics, Outcome::Degraded), 0);
        assert_eq!(metrics.snapshot().telemetry().compile_isolation_degraded, 0);

        let (i, metrics) = node(true);
        assert!(i.is_degraded());
        assert_eq!(count(&metrics, Outcome::ProbeFailed), 1);
        assert_eq!(metrics.snapshot().telemetry().compile_isolation_degraded, 1);
    }

    /// Less than the floor under the service limit means no worker can ever run:
    /// that is a probe failure, not a node that refuses every new contract.
    #[test]
    fn too_little_memory_at_the_probe_is_a_probe_failure() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let (i, metrics) = iso_on(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(None),
            small_policy(),
            // A 2 GiB unit whose node is already at 1.7 GiB.
            Arc::new(|| HostLimits {
                memory_limit: 2 * GIB,
                node_rss: GIB * 17 / 10,
                cores: None,
                limit_unreadable: false,
            }),
        );
        i.probe();
        assert_eq!(count(&metrics, Outcome::ProbeFailed), 1);
        assert!(i.is_degraded());
    }

    /// The probe judges the node at its expected size (at least 1.5 GiB), not at
    /// the small size of a node that has just started: a 2 GiB unit cannot hold a
    /// grown node and the floor of a worker, so it is marked degraded at startup
    /// instead of flapping later; a 4 GiB unit passes.
    #[test]
    fn the_probe_judges_a_small_unit_at_the_nodes_expected_size() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let at = |limit: u64| {
            let (i, m) = iso_on(
                CompileIsolationMode::Enforce,
                false,
                Launcher::for_tests(None),
                Policy::default(),
                // A node that has just started.
                Arc::new(move || HostLimits {
                    memory_limit: limit,
                    node_rss: 300 * MIB,
                    cores: None,
                    limit_unreadable: false,
                }),
            );
            i.probe();
            (i.is_degraded(), count(&m, Outcome::ProbeFailed))
        };
        assert_eq!(at(2 * GIB), (true, 1));
        assert_eq!(at(4 * GIB), (false, 0));
    }

    /// The startup probe enforces each thread-scaled floor against the node's
    /// expected size (1.5 GiB): at 2600 MiB (`usable - 1536 = 804 MiB`), 1T
    /// (624 MiB) and 2T (756 MiB) pass while 3T (888 MiB) and 4T (1020 MiB)
    /// mark isolation degraded.
    #[test]
    fn the_probe_respects_thread_scaled_data_floor() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetDegradedOnDrop;
        impl Drop for ResetDegradedOnDrop {
            fn drop(&mut self) {
                crate::node::network_status::set_compile_isolation_degraded(false, false);
            }
        }
        let _reset = ResetDegradedOnDrop;
        let at_threads = |threads: usize| {
            let (i, m) = iso_on(
                CompileIsolationMode::Enforce,
                false,
                Launcher::for_tests(None),
                Policy::for_threads(threads),
                Arc::new(|| HostLimits {
                    memory_limit: 2600 * MIB,
                    node_rss: 300 * MIB,
                    cores: None,
                    limit_unreadable: false,
                }),
            );
            i.probe();
            (i.is_degraded(), count(&m, Outcome::ProbeFailed))
        };
        assert_eq!(at_threads(1), (false, 0));
        assert_eq!(at_threads(2), (false, 0));
        assert_eq!(at_threads(3), (true, 1));
        assert_eq!(at_threads(4), (true, 1));
    }

    /// Too little headroom at runtime is reported, not only counted: the gauge and
    /// banner go up, the refusal is transient and not remembered, and the next
    /// grant clears the report.
    #[test]
    fn too_little_memory_under_the_service_limit_is_a_transient_refusal_and_is_reported() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        // The startup-probe test leaves the process-wide fail-open flag set.
        crate::node::network_status::set_compile_isolation_degraded(false, false);
        crate::node::network_status::set_compile_isolation_refusing_for_memory(false);
        let rss = Arc::new(std::sync::atomic::AtomicU64::new(GIB * 8 / 5));
        let rss2 = rss.clone();
        let (i, metrics) = iso_on(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(None),
            small_policy(),
            // A 2 GiB unit whose node is at 1.6 GiB right now.
            Arc::new(move || HostLimits {
                memory_limit: 2 * GIB,
                node_rss: rss2.load(std::sync::atomic::Ordering::SeqCst),
                cores: None,
                limit_unreadable: false,
            }),
        );
        let v = verdict_cache();
        let code = valid();
        let r = compile_err(i.admit(&hash(&code), &code, CodeKind::Contract, &v));
        assert!(matches!(r, WasmError::Compile(_)));
        assert_eq!(count(&metrics, Outcome::Busy), 1);
        // Isolation stays on: only the refusing-for-memory state is raised, never
        // the startup fail-open one (which says compiles are unchecked).
        let t = metrics.snapshot().telemetry();
        assert_eq!(t.compile_isolation_refusing_for_memory, 1);
        assert_eq!(t.compile_isolation_degraded, 0);
        assert!(crate::node::network_status::compile_isolation_refusing_for_memory());
        assert!(!crate::node::network_status::compile_isolation_degraded());
        assert!(v.get(&hash(&code)).is_none(), "not remembered");
        assert!(
            !i.in_backoff_for_tests(&hash(&code)),
            "the module is not at fault"
        );
        // The refusal opened the breaker: an immediate retry costs nothing.
        let again = compile_err(i.admit(&hash(&code), &code, CodeKind::Contract, &v));
        assert!(matches!(again, WasmError::Compile(_)));
        // The node's memory falls and the breaker's first second passes.
        rss.store(0, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(1_500));
        i.admit(&hash(&code), &code, CodeKind::Contract, &v)
            .expect("granted once there is headroom")
            .finish(true);
        assert_eq!(
            metrics
                .snapshot()
                .telemetry()
                .compile_isolation_refusing_for_memory,
            0
        );
        assert!(!crate::node::network_status::compile_isolation_refusing_for_memory());
    }

    /// A caller queued for a slot must recheck the global breaker once it has a
    /// reservation: callers waiting when the breaker opens start no worker.
    #[test]
    fn callers_queued_when_the_breaker_opens_start_no_worker() {
        let (i, metrics) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::missing_for_tests(),
            small_policy(),
        );
        // Both slots held, so every caller below waits in acquire_worker.
        let held: Vec<_> = (0..2)
            .map(|_| {
                i.budget()
                    .acquire_worker(Duration::from_secs(1))
                    .expect("slot")
            })
            .collect();
        let v = Arc::new(verdict_cache());
        let waiters: Vec<_> = (0..4u8)
            .map(|n| {
                let i = i.clone();
                let v = v.clone();
                std::thread::spawn(move || {
                    let code = valid_variant(n);
                    i.admit(&hash(&code), &code, CodeKind::Contract, &v).is_ok()
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(400));
        i.breaker_trip_for_tests();
        drop(held);
        for w in waiters {
            assert!(!w.join().expect("join"), "refused during the cooldown");
        }
        assert_eq!(
            count(&metrics, Outcome::SpawnFailed),
            0,
            "no worker was launched"
        );
    }

    fn degraded_state_agrees(i: &Isolation) -> bool {
        let flag = i.refusing_for_memory_for_tests();
        flag == crate::node::network_status::compile_isolation_refusing_for_memory()
    }

    /// Interleave a degrade and a recovery: the recovery lands while the degrade
    /// is between its flag change and its publication. The published state must
    /// end up equal to the flag.
    #[test]
    fn headroom_transitions_cannot_leave_the_published_state_stale() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let (i, metrics) = iso(CompileIsolationMode::Enforce, false, None);
        let entered = Arc::new(std::sync::Barrier::new(2));
        let e2 = entered.clone();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let f2 = fired.clone();
        super::super::isolation::tests_hook::set(
            i.id_for_tests(),
            Some(Arc::new(move || {
                if !f2.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    e2.wait();
                    std::thread::sleep(Duration::from_millis(300));
                }
            })),
        );
        let a = i.clone();
        let degrade = std::thread::spawn(move || a.headroom_degraded_for_tests(1));
        entered.wait();
        let b = i.clone();
        let recover = std::thread::spawn(move || b.headroom_recovered_for_tests());
        degrade.join().expect("join");
        recover.join().expect("join");
        super::super::isolation::tests_hook::set(i.id_for_tests(), None);
        assert!(degraded_state_agrees(&i));
        assert_eq!(
            metrics
                .snapshot()
                .telemetry()
                .compile_isolation_refusing_for_memory,
            u64::from(i.refusing_for_memory_for_tests())
        );
    }

    /// Many concurrent transitions end with the published state equal to the flag.
    #[test]
    fn concurrent_headroom_transitions_end_consistent() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let (i, _metrics) = iso(CompileIsolationMode::Enforce, false, None);
        let threads: Vec<_> = (0..8)
            .map(|n| {
                let i = i.clone();
                std::thread::spawn(move || {
                    for k in 0..200 {
                        if (n + k) % 2 == 0 {
                            i.headroom_degraded_for_tests(1);
                        } else {
                            i.headroom_recovered_for_tests();
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().expect("join");
        }
        assert!(degraded_state_agrees(&i));
    }

    /// Nothing about the environment is held against the module: a worker that
    /// cannot start opens the global breaker, so every module is refused
    /// transiently for a while, and no module is put in back-off.
    #[test]
    fn a_failed_spawn_opens_a_global_breaker_and_never_backs_off_the_module() {
        let (i, metrics) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::missing_for_tests(),
            small_policy(),
        );
        let v = verdict_cache();
        let a = valid();
        let mut b = valid();
        b.extend_from_slice(&[0, 1, 0]);
        let e = compile_err(i.admit(&hash(&a), &a, CodeKind::Contract, &v));
        assert!(matches!(e, WasmError::Compile(_)), "{e:?}");
        assert_eq!(count(&metrics, Outcome::SpawnFailed), 1);
        assert!(!i.in_backoff_for_tests(&hash(&a)));
        // Another module is refused without a start being attempted.
        let e = compile_err(i.admit(&hash(&b), &b, CodeKind::Contract, &v));
        assert!(matches!(e, WasmError::Compile(_)), "{e:?}");
        assert_eq!(count(&metrics, Outcome::SpawnFailed), 1, "no second start");
        assert_eq!(count(&metrics, Outcome::BackoffSkip), 0);
        assert_eq!(i.backoff_len_for_tests(), 0);
    }

    /// A memory refusal covers the granted cap, smaller caps, and routine
    /// 4 KiB RSS jitter, while a genuinely larger cap triggers a fresh judgement.
    #[test]
    fn a_memory_refusal_is_remembered_per_granted_cap() {
        let rss = Arc::new(std::sync::atomic::AtomicU64::new(600 * MIB));
        let rss2 = rss.clone();
        let mut p = small_policy();
        p.data_floor = 200 * MIB;
        p.data_ceiling = 512 * MIB;
        let (i, m) = iso_on(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(Some("alloc")),
            p,
            Arc::new(move || HostLimits {
                memory_limit: GIB,
                node_rss: rss2.load(std::sync::atomic::Ordering::SeqCst),
                cores: None,
                limit_unreadable: false,
            }),
        );
        let v = verdict_cache();
        let code = valid();
        let over = |r: Result<_, WasmError>| {
            assert!(
                matches!(
                    r.err(),
                    Some(WasmError::CompileRefused(CompileRefusal::OverMemory))
                ),
                "expected OverMemory"
            );
        };
        // First refusal at node_rss = 600 MiB (~321 MiB cap).
        over(
            i.admit(&hash(&code), &code, CodeKind::Contract, &v)
                .map(drop),
        );
        // Same cap hits the cache.
        over(
            i.admit(&hash(&code), &code, CodeKind::Contract, &v)
                .map(drop),
        );
        assert_eq!(
            count(&m, Outcome::OverMemory),
            1,
            "same cap: from the cache"
        );
        assert_eq!(count(&m, Outcome::CachedOverMemory), 1);
        // Routine 4 KiB RSS drop (cap +4 KiB) still hits the cache.
        rss.store(600 * MIB - 4096, std::sync::atomic::Ordering::SeqCst);
        over(
            i.admit(&hash(&code), &code, CodeKind::Contract, &v)
                .map(drop),
        );
        assert_eq!(
            count(&m, Outcome::OverMemory),
            1,
            "4 KiB RSS jitter must still hit the verdict cache"
        );
        assert_eq!(count(&m, Outcome::CachedOverMemory), 2);
        // Higher RSS (smaller cap, ~221 MiB) still hits the cache.
        rss.store(700 * MIB, std::sync::atomic::Ordering::SeqCst);
        over(
            i.admit(&hash(&code), &code, CodeKind::Contract, &v)
                .map(drop),
        );
        assert_eq!(
            count(&m, Outcome::OverMemory),
            1,
            "smaller cap cannot fix OverMemory and must hit the cache"
        );
        assert_eq!(count(&m, Outcome::CachedOverMemory), 3);
        // Genuinely lower RSS (cap rises to data_ceiling = 512 MiB) triggers a fresh judgement.
        rss.store(0, std::sync::atomic::Ordering::SeqCst);
        over(
            i.admit(&hash(&code), &code, CodeKind::Contract, &v)
                .map(drop),
        );
        assert_eq!(count(&m, Outcome::OverMemory), 2, "larger cap: asked again");
        assert_eq!(count(&m, Outcome::CachedOverMemory), 3);
        // Once OverMemory is cached at data_ceiling (512 MiB), even if host
        // headroom drops below data_floor (peek_worker_cap() == None), the
        // cached refusal is served immediately without tripping the breaker.
        rss.store(GIB, std::sync::atomic::Ordering::SeqCst);
        over(
            i.admit(&hash(&code), &code, CodeKind::Contract, &v)
                .map(drop),
        );
        assert_eq!(count(&m, Outcome::OverMemory), 2);
        assert_eq!(count(&m, Outcome::CachedOverMemory), 4);
        assert_eq!(count(&m, Outcome::Busy), 0);
    }

    /// A worker that cannot install a limit it was asked for (here a hard limit
    /// inherited from the node, below the requested one) judged nothing: that is
    /// an infrastructure failure, never a refusal of the module.
    #[test]
    fn a_limit_that_cannot_be_installed_is_an_infrastructure_failure_not_a_refusal() {
        let l = Launcher::for_tests(None).with_inherited_cpu_hard_limit(10);
        let c = caps(20_000, GIB, 60_000);
        let r = run_worker_once(&l, &identity(), &c, &valid()).expect("the worker starts");
        assert_eq!(
            classify(&r, &c),
            Verdict::Busy(BusyReason::LimitsNotInstalled),
            "{r:?}"
        );
        // Through the decision layer: transient, counted as infrastructure, and
        // not remembered.
        let (i, m) = iso_with(CompileIsolationMode::Enforce, false, l, small_policy());
        let v = verdict_cache();
        let code = valid();
        let e = compile_err(i.admit(&hash(&code), &code, CodeKind::Contract, &v));
        assert!(matches!(e, WasmError::Compile(_)), "{e:?}");
        assert!(v.get(&hash(&code)).is_none());
        assert_eq!(count(&m, Outcome::InfraFailure), 1);
        assert_eq!(count(&m, Outcome::OverCpu), 0);
        assert!(
            !i.in_backoff_for_tests(&hash(&code)),
            "not the module's fault"
        );
        // Such a worker also fails the startup probe: isolation is off, loudly.
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        i.probe();
        assert!(i.is_degraded());
    }

    /// A module over the large-module size, valid, that the worker accepts.
    fn large_valid() -> Vec<u8> {
        let mut m = valid();
        let payload = vec![0u8; (1 << 20) + 4096];
        // A custom section: id 0, size (LEB128), name length 1, name "p", payload.
        let mut body = vec![1u8, b'p'];
        body.extend_from_slice(&payload);
        m.push(0);
        let mut n = body.len();
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                m.push(byte);
                break;
            }
            m.push(byte | 0x80);
        }
        m.extend_from_slice(&body);
        m
    }

    /// An accepted module is not free: its in-process compile still reserves
    /// memory from the same budget as a worker.
    #[test]
    fn a_module_skipping_the_worker_still_takes_the_memory_budget() {
        let (i, m) = iso(CompileIsolationMode::Enforce, false, None);
        let v = verdict_cache();
        let big = large_valid();
        let t = i.admit(&hash(&big), &big, CodeKind::Contract, &v).unwrap();
        assert_eq!(i.budget().reserved(), small_policy().data_ceiling);
        t.finish(true);
        assert_eq!(i.budget().reserved(), 0, "released with the ticket");
        // Second request: accepted, no worker, and the budget is still taken.
        let t = i.admit(&hash(&big), &big, CodeKind::Contract, &v).unwrap();
        assert_eq!(count(&m, Outcome::AcceptedSkip), 1);
        assert_eq!(count(&m, Outcome::Accepted), 1);
        assert_eq!(i.budget().reserved(), small_policy().data_floor);
        t.finish(true);
        assert_eq!(i.budget().reserved(), 0);
    }

    fn range_policy() -> Policy {
        Policy {
            data_floor: 100 * MIB,
            data_ceiling: 400 * MIB,
            ..small_policy()
        }
    }

    /// An accepted module of any size reserves what was recorded when it was
    /// accepted; a record with no figure reserves the ceiling.
    #[test]
    fn an_accepted_modules_recompile_reserves_its_recorded_requirement() {
        let (i, _) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(None),
            range_policy(),
        );
        let v = verdict_cache();
        let small = valid();
        let big = large_valid();
        // Accepted by a worker: the figure comes from its reported peak.
        for code in [&small, &big] {
            i.admit(&hash(code), code, CodeKind::Contract, &v)
                .unwrap()
                .finish(true);
            let mib = i.requirement_for_tests(&hash(code)).expect("remembered");
            assert!(mib >= 1, "a worker's peak is recorded, not 'unknown'");
            let t = i.admit(&hash(code), code, CodeKind::Contract, &v).unwrap();
            let want = (u64::from(mib) * MIB).clamp(100 * MIB, 400 * MIB);
            assert_eq!(i.budget().reserved(), want, "{} bytes", code.len());
            t.finish(true);
            assert_eq!(i.budget().reserved(), 0);
        }
        // A recorded figure between floor and ceiling is reserved as it is.
        let mid = [7u8; 32];
        i.accept_for_tests(mid, 250);
        let t = i.admit(&mid, &small, CodeKind::Contract, &v).unwrap();
        assert_eq!(i.budget().reserved(), 250 * MIB);
        t.finish(true);
        // One below the floor reserves the floor.
        let low = [8u8; 32];
        i.accept_for_tests(low, 3);
        let t = i.admit(&low, &small, CodeKind::Contract, &v).unwrap();
        assert_eq!(i.budget().reserved(), 100 * MIB);
        t.finish(true);
    }

    #[test]
    fn an_accepted_record_without_a_figure_reserves_the_ceiling() {
        let (i, _) = iso_with(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(None),
            range_policy(),
        );
        let v = verdict_cache();
        let small = valid();
        let legacy = [9u8; 32];
        i.accept_for_tests(legacy, 0);
        let t = i.admit(&legacy, &small, CodeKind::Contract, &v).unwrap();
        assert_eq!(i.budget().reserved(), 400 * MIB);
        t.finish(true);
        assert_eq!(i.budget().reserved(), 0);
    }

    /// Without the headroom for the recorded requirement the compile is a
    /// transient refusal and nothing is reserved, for a module of any size.
    #[test]
    fn insufficient_headroom_for_an_accepted_module_is_busy_and_reserves_nothing() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let rss = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let rss2 = rss.clone();
        let (i, m) = iso_on(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(None),
            range_policy(),
            Arc::new(move || HostLimits {
                memory_limit: 2 * GIB,
                node_rss: rss2.load(std::sync::atomic::Ordering::SeqCst),
                cores: None,
                limit_unreadable: false,
            }),
        );
        let v = verdict_cache();
        let small = valid();
        let h = [5u8; 32];
        i.accept_for_tests(h, 0);
        // Usable share is less than 2 GiB; leave under the ceiling free.
        rss.store(2 * GIB - 300 * MIB, std::sync::atomic::Ordering::SeqCst);
        let before = count(&m, Outcome::Busy);
        let e = compile_err(i.admit(&h, &small, CodeKind::Contract, &v));
        assert!(matches!(e, WasmError::Compile(_)), "{e:?}");
        assert_eq!(count(&m, Outcome::Busy), before + 1);
        assert_eq!(i.budget().reserved(), 0);
    }

    /// Repeated requests for refused bytes are counted, under the reason.
    #[test]
    fn refusals_answered_from_the_verdict_cache_are_counted() {
        let (i, m) = iso(CompileIsolationMode::Enforce, false, Some("alloc"));
        let v = verdict_cache();
        let code = valid();
        for _ in 0..4 {
            assert!(matches!(
                i.admit(&hash(&code), &code, CodeKind::Contract, &v),
                Err(WasmError::CompileRefused(CompileRefusal::OverMemory))
            ));
        }
        assert_eq!(count(&m, Outcome::OverMemory), 1, "one worker verdict");
        assert_eq!(count(&m, Outcome::CachedOverMemory), 3, "three repeats");
    }

    /// Where the budget cannot cover a large accepted module's compile it is not
    /// compiled beside the node: a transient refusal, as for a worker.
    #[test]
    fn a_large_accepted_module_is_refused_transiently_when_memory_is_gone() {
        let _status = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        let rss = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let rss2 = rss.clone();
        let (i, _) = iso_on(
            CompileIsolationMode::Enforce,
            false,
            Launcher::for_tests(None),
            small_policy(),
            Arc::new(move || HostLimits {
                memory_limit: 2 * GIB,
                node_rss: rss2.load(std::sync::atomic::Ordering::SeqCst),
                cores: None,
                limit_unreadable: false,
            }),
        );
        let v = verdict_cache();
        let big = large_valid();
        i.admit(&hash(&big), &big, CodeKind::Contract, &v)
            .unwrap()
            .finish(true);
        // The node grows until nothing is left for a compile.
        rss.store(2 * GIB, std::sync::atomic::Ordering::SeqCst);
        let e = compile_err(i.admit(&hash(&big), &big, CodeKind::Contract, &v));
        assert!(matches!(e, WasmError::Compile(_)), "{e:?}");
    }

    /// The worker's parent-death signal follows the thread that started it, so
    /// every worker is started from one thread that lives as long as the node.
    #[test]
    fn a_worker_outlives_the_thread_that_asked_for_it() {
        let l = Launcher::for_tests(Some("sleep"));
        let mut child = std::thread::spawn(move || {
            super::super::supervisor::spawn_child(l.command()).expect("spawned")
        })
        .join()
        .expect("the requesting thread ended");
        std::thread::sleep(Duration::from_millis(1_500));
        assert!(
            child.try_wait().expect("wait").is_none(),
            "the worker died with the thread that requested it"
        );
        let pid = child.id() as libc::pid_t;
        // It leads a process group of its own, which is what the supervisor kills.
        // SAFETY: plain syscalls on our own child.
        assert_eq!(unsafe { libc::getpgid(pid) }, pid);
        // SAFETY: as above.
        unsafe { libc::kill(-pid, libc::SIGKILL) };
        drop(child.wait());
    }

    #[test]
    fn the_engine_path_checks_contract_code_and_keeps_delegate_code_unchanged() {
        use crate::wasm_runtime::RuntimeConfig;
        let cfg = |hosted| RuntimeConfig {
            compile_isolation: CompileIsolationMode::Enforce,
            compile_isolation_delegates: hosted,
            compile_worker_test: Some((Launcher::for_tests(Some("alloc-big")), small_policy())),
            ..RuntimeConfig::default()
        };
        let code = valid();
        // Every worker runs out of memory, so anything checked is refused.
        let mut e = WasmtimeEngine::new(&cfg(false), false).unwrap();
        let r = e.compile_contract(&code);
        assert!(
            matches!(
                r,
                Err(WasmError::CompileRefused(CompileRefusal::OverMemory))
            ),
            "{:?}",
            r.err()
        );
        assert!(
            e.compile(&code).is_ok(),
            "non-hosted delegate code is not checked"
        );
        let mut e = WasmtimeEngine::new(&cfg(true), false).unwrap();
        assert!(matches!(
            e.compile(&code),
            Err(WasmError::CompileRefused(CompileRefusal::OverMemory))
        ));
    }

    // -----------------------------------------------------------------------
    // Real compiles under tight caps: nothing here depends on how a module is
    // shaped beyond its size.
    // -----------------------------------------------------------------------

    /// A large ordinary module: straight-line integer arithmetic in many
    /// functions, `ops` operations in each.
    fn large_arithmetic_module(functions: usize, ops: usize) -> Vec<u8> {
        let mut wat = String::from("(module\n");
        for f in 0..functions {
            wat.push_str("(func (param i32) (result i32) local.get 0\n");
            for k in 0..ops {
                let c = (f * 31 + k * 7) as i32 & 0xffff;
                match k % 4 {
                    0 => wat.push_str(&format!("i32.const {c} i32.add\n")),
                    1 => wat.push_str(&format!("i32.const {c} i32.xor\n")),
                    2 => wat.push_str(&format!("i32.const {c} i32.mul\n")),
                    _ => wat.push_str(&format!("i32.const {c} i32.sub\n")),
                }
            }
            wat.push_str(")\n");
        }
        wat.push(')');
        wat::parse_str(&wat).expect("valid text")
    }

    /// A module of a few MiB: under a CPU cap far below what the real artifacts
    /// need, the real compile in the worker ends as `OverCpu` within the wall
    /// bound.
    #[test]
    fn a_large_ordinary_module_under_a_tight_cpu_cap_is_over_cpu() {
        let code = large_arithmetic_module(150, 8_000);
        assert!(code.len() > 3 * 1024 * 1024, "{}", code.len());
        let scan = crate::wasm_runtime::engine::compile_limits::check_module(&code);
        assert!(
            scan.is_ok(),
            "an ordinary module passes the scan: {:?}",
            scan.err()
        );
        let started = Instant::now();
        let (r, v) = run(None, caps(1_000, GIB, 60_000), &code);
        assert_eq!(v, Verdict::Refused(CompileRefusal::OverCpu), "{r:?}");
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "{:?}",
            started.elapsed()
        );
        assert_parent_healthy();
    }

    /// The bundled River chat delegate under a data cap far below its need: the
    /// real compile runs out of memory and is classified as such, not as a crash.
    ///
    /// The worker runs one compile thread. The private memory the compile needs
    /// grows with how many pool threads work at once, which the scheduler
    /// decides (measured on a 16-core host with glibc: about 70 MiB when all
    /// four run, 40 to 44 MiB with one, and a cap between the two was refused
    /// on an idle host and accepted on a loaded one: 5 of 96 compiles at load
    /// 41 under 64 MiB). With one thread the need is the one-thread figure on
    /// every host.
    ///
    /// One thread also keeps the result independent of the test binary's
    /// allocator (#6836). The test binary is the worker, and it runs on
    /// jemalloc when a feature such as `jemalloc-prof` (in `--all-features`)
    /// links `tikv-jemalloc-sys` into the lib, on glibc otherwise. Under
    /// jemalloc, a pool thread starting after `RLIMIT_DATA` is installed sets
    /// up its own allocator state, and when that `mmap` fails jemalloc
    /// dereferences NULL: the worker dies with `SIGSEGV` and no stderr, so a
    /// four-thread worker under a cap just above its startup footprint is
    /// `Crashed` whatever the module (also with the node's `narenas:4`).
    /// Measured on an 8-core host at 88075dc2d, 3 runs per cell: with four
    /// threads, jemalloc crashed at 24, 28 and 32 MiB and glibc never did;
    /// with one thread neither ever crashed, the small module was accepted
    /// from 24 MiB (jemalloc) and 16 MiB (glibc), and the delegate was
    /// `OverMemory` up to 48 MiB (jemalloc) and 36 MiB (glibc, accepted at 40;
    /// 40 to 44 MiB on the 16-core host above). 32 MiB sits 8 MiB above the
    /// jemalloc start and 4 to 8 MiB below the glibc need.
    ///
    /// What this gives up: a real compile running out of memory across
    /// several pool threads (the #6757 glibc TLS-destructor abort) is no
    /// longer exercised here. It was only ever reached when the scheduler ran
    /// several threads at once, and its classification stays pinned by the
    /// stderr table in `supervisor::tests` and by the four-thread `burst` fault.
    ///
    /// The production worker is the node binary, on jemalloc with its own
    /// `malloc_conf`. Its pool also starts under the cap, but the cap is at
    /// least 624 MiB, far above the cost of starting a thread, and
    /// `tests/compile_worker_binary.rs` runs that binary on the delegate at
    /// the production caps.
    #[test]
    fn the_bundled_chat_delegate_under_a_tight_data_cap_is_over_memory_not_a_crash() {
        const CAP: u64 = 32 * MIB;
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data/compile_worker/chat_delegate.wasm");
        let code = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let run_one_thread = |code: &[u8]| {
            let l = Launcher::for_tests(None).with_compile_threads(1);
            let c = caps(60_000, CAP, 60_000);
            let r = run_worker_once(&l, &identity(), &c, code).expect("the worker starts");
            let v = classify(&r, &c);
            (r, v)
        };
        // The worker itself starts and compiles a small module under the same
        // cap, so the refusal below is the delegate's compile running out.
        let (r, v) = run_one_thread(&valid());
        assert!(matches!(v, Verdict::Accepted { .. }), "{v:?} {r:?}");
        let (r, v) = run_one_thread(&code);
        assert_eq!(v, Verdict::Refused(CompileRefusal::OverMemory), "{r:?}");
        assert_parent_healthy();
    }

    /// The worker's compile pool never exceeds the thread count its data floor
    /// was sized for, even when the host offers more CPUs than that.
    #[test]
    fn the_worker_caps_its_compile_threads_at_the_launchers_value() {
        use crate::wasm_runtime::engine::wasmtime_engine::compile_threads;
        let threads = |l: Launcher| -> String {
            let c = caps(20_000, GIB, 60_000);
            let r = run_worker_once(&l, &identity(), &c, &valid()).expect("the worker starts");
            r.response.expect("replied").reason
        };
        // Uncapped: the worker sees what the host offers.
        assert_eq!(
            threads(Launcher::for_tests(Some("report-threads"))),
            format!("threads={}", compile_threads())
        );
        // Capped at 1: one thread, however many CPUs the host has.
        assert_eq!(
            threads(Launcher::for_tests(Some("report-threads")).with_compile_threads(1)),
            "threads=1"
        );
        // A cap above the host's CPUs does not raise the count.
        assert_eq!(
            threads(Launcher::for_tests(Some("report-threads")).with_compile_threads(64)),
            format!("threads={}", compile_threads())
        );
    }

    #[test]
    fn production_launcher_sets_allocator_env_for_rlimit_and_harden() {
        let launcher = Launcher::production_at(std::path::PathBuf::from("/bin/true"), 3);
        let cmd = launcher.command();
        let envs: Vec<_> = cmd
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?, v?.to_str()?)))
            .collect();
        #[cfg(target_env = "musl")]
        assert_eq!(
            envs,
            vec![
                ("FNCW_COMPILE_THREADS", "3"),
                ("MIMALLOC_ARENA_EAGER_COMMIT", "0")
            ],
            "musl compile worker must disable mimalloc eager arena commit for RLIMIT_DATA"
        );
        #[cfg(target_env = "gnu")]
        assert_eq!(
            envs,
            vec![
                ("FNCW_COMPILE_THREADS", "3"),
                ("MALLOC_CONF", "background_thread:false")
            ],
            "gnu compile worker must disable jemalloc background_thread before sys::harden"
        );
    }

    /// The worker has to build the node's engine on the node's backend. If it
    /// used its own default, the startup probe would fail and the node would
    /// compile contract code without the worker's limits.
    #[test]
    fn isolation_works_on_every_wasm_backend() {
        use crate::config::WasmBackend;
        for backend in WasmBackend::ALL.into_iter().filter(|b| b.is_available()) {
            let cfg = crate::wasm_runtime::RuntimeConfig {
                wasm_backend: backend,
                compile_isolation: CompileIsolationMode::Enforce,
                compile_isolation_explicit: true,
                compile_worker_test: Some((Launcher::for_tests(None), Policy::default())),
                ..crate::wasm_runtime::RuntimeConfig::default()
            };
            // A failing probe sets the process-wide degraded flag.
            let _flag = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
            let time = Arc::new(crate::util::time_source::InstantTimeSrc::new());
            let node = WasmtimeEngine::create_backend_engine(&cfg, time).expect("node engine");
            assert_eq!(node.engine().is_pulley(), backend == WasmBackend::Pulley);
            assert!(!node.isolation_is_degraded_for_tests(), "{backend}");
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn worker_accepts_delegate_large_reservation_flag_and_rejects_mismatched_identity() {
        use super::super::protocol::{FLAG_CONSUME_FUEL, FLAG_LARGE_MEMORY_RESERVATION};
        use crate::wasm_runtime::engine::wasmtime_engine::MemoryReservation;

        let delegate_engine = WasmtimeEngine::create_worker_engine_with_reservation(
            false,
            MemoryReservation::GuardElided,
        )
        .expect("delegate worker engine");
        let delegate_id = engine_compat_id(&delegate_engine);
        assert_ne!(
            delegate_id,
            engine_id(),
            "guard-elided delegate engine must have a distinct engine_compat_id"
        );

        let launcher = Launcher::for_tests(None);
        let good_id = Identity {
            engine_compat_id: delegate_id,
            build_id: worker::build_id(),
            flags: FLAG_LARGE_MEMORY_RESERVATION,
        };
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data/compile_worker/chat_delegate.wasm");
        let chat_delegate =
            std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let report = run_worker_once(
            &launcher,
            &good_id,
            &caps(30_000, GIB, 60_000),
            &chat_delegate,
        )
        .expect("worker runs");
        let verdict = classify(&report, &caps(30_000, GIB, 60_000));
        assert!(
            matches!(verdict, Verdict::Accepted { .. }),
            "chat_delegate.wasm must be accepted under FLAG_LARGE_MEMORY_RESERVATION: {verdict:?} {report:?}"
        );

        // Combined flags: FLAG_CONSUME_FUEL | FLAG_LARGE_MEMORY_RESERVATION must
        // match a fuel-metered GuardElided worker engine.
        let metered_delegate_engine = WasmtimeEngine::create_worker_engine_with_reservation(
            true,
            MemoryReservation::GuardElided,
        )
        .expect("metered delegate worker engine");
        let metered_delegate_id = engine_compat_id(&metered_delegate_engine);
        assert_ne!(metered_delegate_id, delegate_id);
        let combined_id = Identity {
            engine_compat_id: metered_delegate_id,
            build_id: worker::build_id(),
            flags: FLAG_CONSUME_FUEL | FLAG_LARGE_MEMORY_RESERVATION,
        };
        let report = run_worker_once(
            &launcher,
            &combined_id,
            &caps(20_000, GIB, 60_000),
            &valid(),
        )
        .expect("worker runs");
        assert!(
            matches!(
                classify(&report, &caps(20_000, GIB, 60_000)),
                Verdict::Accepted { .. }
            ),
            "combined fuel + large-reservation flags must be accepted: {report:?}"
        );

        // Mismatch: delegate flag paired with contract engine_compat_id must be VersionMismatch.
        let wrong_id = Identity {
            engine_compat_id: engine_id(),
            build_id: worker::build_id(),
            flags: FLAG_LARGE_MEMORY_RESERVATION,
        };
        let report = run_worker_once(&launcher, &wrong_id, &caps(20_000, GIB, 60_000), &valid())
            .expect("worker runs");
        assert_eq!(
            classify(&report, &caps(20_000, GIB, 60_000)),
            Verdict::Busy(BusyReason::VersionMismatch),
            "mismatched flag and engine_compat_id must fail handshake"
        );

        // Unknown flag bits must be rejected specifically by the unknown-flag check
        // (not vacuously by engine_compat_id mismatch), for both contract and
        // delegate compat IDs.
        for (compat_id, flags) in [
            (engine_id(), 0x80),
            (delegate_id, FLAG_LARGE_MEMORY_RESERVATION | 0x80),
        ] {
            let unknown_flag = Identity {
                engine_compat_id: compat_id,
                build_id: worker::build_id(),
                flags,
            };
            let report = run_worker_once(
                &launcher,
                &unknown_flag,
                &caps(20_000, GIB, 60_000),
                &valid(),
            )
            .expect("worker runs");
            assert_eq!(
                classify(&report, &caps(20_000, GIB, 60_000)),
                Verdict::Busy(BusyReason::VersionMismatch),
                "unknown identity flag bit {flags:#x} must fail handshake"
            );
            let reason = report
                .response
                .as_ref()
                .map(|r| r.reason.as_str())
                .unwrap_or("");
            assert!(
                reason.contains("unknown identity flags"),
                "expected unknown identity flags reason for flags {flags:#x}, got: {reason:?}"
            );
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn derived_delegate_isolation_shares_budget_and_keeps_both_accepted_files() {
        use super::super::accepted::file_name;
        use super::super::protocol::FLAG_LARGE_MEMORY_RESERVATION;
        use crate::wasm_runtime::engine::wasmtime_engine::MemoryReservation;

        let _lock = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetDegradedOnDrop;
        impl Drop for ResetDegradedOnDrop {
            fn drop(&mut self) {
                crate::node::network_status::set_compile_isolation_degraded(false, false);
            }
        }
        let _reset_status = ResetDegradedOnDrop;
        let tmp = tempfile::tempdir().expect("tempdir");
        let accepted_dir = tmp.path().join("compile-accepted");
        let contract_id = engine_id();
        let delegate_id = engine_compat_id(
            &WasmtimeEngine::create_worker_engine_with_reservation(
                false,
                MemoryReservation::GuardElided,
            )
            .expect("delegate engine"),
        );

        let metrics = Arc::new(CompileMetrics::default());
        let contract_iso = Isolation::for_node(
            Some((Launcher::for_tests(None), Policy::default())),
            &IsolationConfig {
                mode: CompileIsolationMode::Enforce,
                explicit: true,
                isolate_delegates: true,
                accepted_dir: Some(accepted_dir.clone()),
                engine_flags: 0,
                keep_engine_ids: vec![delegate_id],
            },
            contract_id,
            metrics.clone(),
        );
        let delegate_iso = contract_iso
            .try_derive_for_engine(delegate_id, FLAG_LARGE_MEMORY_RESERVATION)
            .expect("delegate isolation derived");

        assert!(!contract_iso.is_degraded());
        assert!(!delegate_iso.is_degraded());
        assert_eq!(metrics.snapshot().accepted_set_size, 0);
        assert!(
            std::ptr::eq(contract_iso.budget(), delegate_iso.budget()),
            "contract and delegate isolations must share one MemoryBudget"
        );

        let c_verdicts = CompileVerdictCache::new(
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            contract_id,
        );
        let d_verdicts = CompileVerdictCache::new(
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            delegate_id,
        );
        let c_bytes = valid_variant(1);
        let d_bytes = valid_variant(2);
        let c_hash = *blake3::hash(&c_bytes).as_bytes();
        let d_hash = *blake3::hash(&d_bytes).as_bytes();

        let t1 = contract_iso
            .admit(&c_hash, &c_bytes, CodeKind::Contract, &c_verdicts)
            .expect("contract admitted");
        t1.finish(true);
        assert_eq!(metrics.snapshot().accepted_set_size, 1);

        let t2 = delegate_iso
            .admit(&d_hash, &d_bytes, CodeKind::Delegate, &d_verdicts)
            .expect("delegate admitted");
        t2.finish(true);
        assert_eq!(
            metrics.snapshot().accepted_set_size,
            2,
            "accepted_set_size gauge must sum both contract and delegate engines"
        );

        assert_eq!(contract_iso.accepted_len(), 1);
        assert_eq!(delegate_iso.accepted_len(), 1);
        assert!(accepted_dir.join(file_name(contract_id)).exists());
        assert!(accepted_dir.join(file_name(delegate_id)).exists());

        // Simulated restart: contract isolation opens first and must not prune delegate file.
        let metrics_2 = Arc::new(CompileMetrics::default());
        let contract_iso_2 = Isolation::for_node(
            Some((Launcher::for_tests(None), Policy::default())),
            &IsolationConfig {
                mode: CompileIsolationMode::Enforce,
                explicit: true,
                isolate_delegates: true,
                accepted_dir: Some(accepted_dir.clone()),
                engine_flags: 0,
                keep_engine_ids: vec![delegate_id],
            },
            contract_id,
            metrics_2.clone(),
        );
        let delegate_iso_2 = contract_iso_2
            .try_derive_for_engine(delegate_id, FLAG_LARGE_MEMORY_RESERVATION)
            .expect("delegate isolation 2 derived");
        assert_eq!(contract_iso_2.accepted_len(), 1);
        assert_eq!(delegate_iso_2.accepted_len(), 1);
        assert_eq!(metrics_2.snapshot().accepted_set_size, 2);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn derived_delegate_isolation_skips_disk_and_probe_on_non_hosted_enforce() {
        use super::super::accepted::file_name;
        use crate::wasm_runtime::engine::wasmtime_engine::MemoryReservation;

        let _lock = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetDegradedOnDrop;
        impl Drop for ResetDegradedOnDrop {
            fn drop(&mut self) {
                crate::node::network_status::set_compile_isolation_degraded(false, false);
            }
        }
        let _reset_status = ResetDegradedOnDrop;
        let tmp = tempfile::tempdir().expect("tempdir");
        let accepted_dir = tmp.path().join("compile-accepted");
        let contract_id = engine_id();
        let delegate_id = engine_compat_id(
            &WasmtimeEngine::create_worker_engine_with_reservation(
                false,
                MemoryReservation::GuardElided,
            )
            .expect("delegate engine"),
        );

        let metrics = Arc::new(CompileMetrics::default());
        let contract_iso = Isolation::for_node(
            Some((Launcher::for_tests(None), Policy::default())),
            &IsolationConfig {
                mode: CompileIsolationMode::Enforce,
                explicit: false,
                isolate_delegates: false,
                accepted_dir: Some(accepted_dir.clone()),
                engine_flags: 0,
                keep_engine_ids: Vec::new(),
            },
            contract_id,
            metrics.clone(),
        );
        assert!(!contract_iso.is_degraded());

        // Pass an intentionally invalid flag (0x80): if try_derive_for_engine
        // ran a probe on a non-hosted Enforce node, the worker would reject the
        // handshake and return None.
        let delegate_iso = contract_iso
            .try_derive_for_engine(delegate_id, 0x80)
            .expect("non-hosted Enforce must skip delegate startup probe");
        assert!(!delegate_iso.is_degraded());
        assert!(!contract_iso.is_degraded());
        assert_eq!(
            metrics.snapshot().outcome(Outcome::ProbeFailed),
            0,
            "non-hosted Enforce must not spawn a delegate startup probe"
        );
        assert!(
            !accepted_dir.join(file_name(delegate_id)).exists(),
            "non-hosted Enforce must not create an unused delegate accepted-modules file"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn derived_delegate_probe_failure_fails_closed_without_degrading_contract_and_skips_when_parent_degraded()
     {
        use super::super::accepted::file_name;
        use super::super::protocol::FLAG_LARGE_MEMORY_RESERVATION;
        use crate::wasm_runtime::engine::wasmtime_engine::MemoryReservation;

        let _lock = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetDegradedOnDrop;
        impl Drop for ResetDegradedOnDrop {
            fn drop(&mut self) {
                crate::node::network_status::set_compile_isolation_degraded(false, false);
            }
        }
        let _reset_status = ResetDegradedOnDrop;
        let tmp = tempfile::tempdir().expect("tempdir");
        let accepted_dir = tmp.path().join("compile-accepted");
        let contract_id = engine_id();
        let delegate_id = engine_compat_id(
            &WasmtimeEngine::create_worker_engine_with_reservation(
                false,
                MemoryReservation::GuardElided,
            )
            .expect("delegate engine"),
        );

        // 1. A delegate-specific probe failure (simulated via an unknown flag
        //    0x80) must return None so SharedBackend::for_delegates falls back
        //    to the healthy Bounded engine instead of running delegates
        //    unisolated, without poisoning contract isolation, metrics, or
        //    creating an empty delegate accepted-modules file.
        let metrics = Arc::new(CompileMetrics::default());
        let contract_iso = Isolation::for_node(
            Some((Launcher::for_tests(None), Policy::default())),
            &IsolationConfig {
                mode: CompileIsolationMode::Enforce,
                explicit: true,
                isolate_delegates: true,
                accepted_dir: Some(accepted_dir.clone()),
                engine_flags: 0,
                keep_engine_ids: Vec::new(),
            },
            contract_id,
            metrics.clone(),
        );
        assert!(!contract_iso.is_degraded());
        assert!(
            contract_iso
                .try_derive_for_engine(delegate_id, 0x80)
                .is_none(),
            "failed derived delegate probe must return None for fail-closed Bounded fallback"
        );
        assert!(
            !contract_iso.is_degraded(),
            "delegate probe failure must not disable contract compile isolation"
        );
        assert_eq!(metrics.snapshot().outcome(Outcome::ProbeFailed), 0);
        assert_eq!(metrics.snapshot().isolation_degraded, 0);
        assert!(
            !accepted_dir.join(file_name(delegate_id)).exists(),
            "failed derived probe must not create a delegate accepted-modules file"
        );
        let c_verdicts = CompileVerdictCache::new(
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            contract_id,
        );
        let c_bytes = valid_variant(3);
        let c_hash = *blake3::hash(&c_bytes).as_bytes();
        let t = contract_iso
            .admit(&c_hash, &c_bytes, CodeKind::Contract, &c_verdicts)
            .expect("contract isolation must still admit via worker");
        t.finish(true);
        assert_eq!(contract_iso.accepted_len(), 1);

        // 2. When the parent probe already failed, try_derive_for_engine must
        //    inherit degraded state without running a duplicate probe.
        let degraded_metrics = Arc::new(CompileMetrics::default());
        let degraded_parent = Isolation::for_node(
            Some((Launcher::for_tests(Some("abort")), Policy::default())),
            &IsolationConfig {
                mode: CompileIsolationMode::Enforce,
                explicit: true,
                isolate_delegates: true,
                accepted_dir: None,
                engine_flags: 0,
                keep_engine_ids: Vec::new(),
            },
            contract_id,
            degraded_metrics.clone(),
        );
        assert!(degraded_parent.is_degraded());
        assert_eq!(degraded_metrics.snapshot().outcome(Outcome::ProbeFailed), 1);
        let degraded_child = degraded_parent
            .try_derive_for_engine(delegate_id, FLAG_LARGE_MEMORY_RESERVATION)
            .expect("degraded parent must not re-probe or refuse derivation");
        assert!(degraded_child.is_degraded());
        assert_eq!(
            degraded_metrics.snapshot().outcome(Outcome::ProbeFailed),
            1,
            "try_derive_for_engine must not run a duplicate probe when parent is already degraded"
        );

        // 3. End-to-end SharedBackend::for_delegates fail-closed fallback:
        //    when the derived delegate probe fails while the contract backend
        //    is healthy, it must return Ok with the exact Bounded contract
        //    Engine, keep contract isolation non-degraded, and NOT leak the
        //    discarded GuardElided Engine into epoch_engine_registry.
        let cfg = crate::wasm_runtime::RuntimeConfig {
            compile_isolation: CompileIsolationMode::Enforce,
            compile_isolation_explicit: true,
            compile_isolation_delegates: true,
            compile_worker_test: Some((Launcher::for_tests(None), Policy::default())),
            ..crate::wasm_runtime::RuntimeConfig::default()
        };
        let time: crate::util::time_source::DynTimeSource =
            Arc::new(crate::util::time_source::InstantTimeSrc::new());
        let reg_before_create =
            crate::wasm_runtime::engine::wasmtime_engine::SharedBackend::epoch_register_calls_on_this_thread_for_tests();
        let contract_backend =
            WasmtimeEngine::create_backend_engine(&cfg, time.clone()).expect("contract backend");
        assert!(!contract_backend.isolation_is_degraded_for_tests());
        let reg_after_create =
            crate::wasm_runtime::engine::wasmtime_engine::SharedBackend::epoch_register_calls_on_this_thread_for_tests();
        assert_eq!(
            reg_after_create,
            reg_before_create + 1,
            "positive control: create_backend_engine must register its Engine for epoch ticking"
        );
        let fallback_backend = contract_backend
            .for_delegates_with_flags_for_tests(time, MemoryReservation::GuardElided, 0x80)
            .expect("failed delegate probe must fall back cleanly instead of returning Err");
        assert_eq!(
            fallback_backend.memory_reservation_for_tests(),
            MemoryReservation::Bounded
        );
        assert!(
            fallback_backend.same_engine_for_tests(&contract_backend),
            "failed delegate probe must reuse the exact healthy Bounded contract Engine"
        );
        assert!(!contract_backend.isolation_is_degraded_for_tests());
        assert!(!fallback_backend.isolation_is_degraded_for_tests());
        let reg_after_fallback =
            crate::wasm_runtime::engine::wasmtime_engine::SharedBackend::epoch_register_calls_on_this_thread_for_tests();
        assert_eq!(
            reg_after_fallback, reg_after_create,
            "discarded GuardElided Engine must not call register_engine_for_epoch"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn derived_delegate_isolation_works_in_dry_run_mode_and_updates_gauge() {
        use super::super::accepted::file_name;
        use super::super::protocol::FLAG_LARGE_MEMORY_RESERVATION;
        use crate::wasm_runtime::engine::wasmtime_engine::MemoryReservation;

        let _lock = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetDegradedOnDrop;
        impl Drop for ResetDegradedOnDrop {
            fn drop(&mut self) {
                crate::node::network_status::set_compile_isolation_degraded(false, false);
            }
        }
        let _reset_status = ResetDegradedOnDrop;
        let tmp = tempfile::tempdir().expect("tempdir");
        let accepted_dir = tmp.path().join("compile-accepted");
        let contract_id = engine_id();
        let delegate_id = engine_compat_id(
            &WasmtimeEngine::create_worker_engine_with_reservation(
                false,
                MemoryReservation::GuardElided,
            )
            .expect("delegate engine"),
        );

        let metrics = Arc::new(CompileMetrics::default());
        let contract_iso = Isolation::for_node(
            Some((Launcher::for_tests(None), Policy::default())),
            &IsolationConfig {
                mode: CompileIsolationMode::DryRun,
                explicit: true,
                isolate_delegates: false,
                accepted_dir: Some(accepted_dir.clone()),
                engine_flags: 0,
                keep_engine_ids: vec![delegate_id],
            },
            contract_id,
            metrics.clone(),
        );
        let delegate_iso = contract_iso
            .try_derive_for_engine(delegate_id, FLAG_LARGE_MEMORY_RESERVATION)
            .expect("dry-run must derive delegate isolation even when isolate_delegates is false");

        let c_verdicts = CompileVerdictCache::new(
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            contract_id,
        );
        let d_verdicts = CompileVerdictCache::new(
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            delegate_id,
        );
        let c_bytes = valid_variant(20);
        let d_bytes = valid_variant(21);
        let c_hash = *blake3::hash(&c_bytes).as_bytes();
        let d_hash = *blake3::hash(&d_bytes).as_bytes();

        contract_iso
            .admit(&c_hash, &c_bytes, CodeKind::Contract, &c_verdicts)
            .unwrap()
            .finish(true);
        contract_iso.wait_for_dry_runs();
        delegate_iso
            .admit(&d_hash, &d_bytes, CodeKind::Delegate, &d_verdicts)
            .unwrap()
            .finish(true);
        delegate_iso.wait_for_dry_runs();

        assert_eq!(contract_iso.accepted_len(), 1);
        assert_eq!(delegate_iso.accepted_len(), 1);
        assert_eq!(metrics.snapshot().accepted_set_size, 2);
        assert!(accepted_dir.join(file_name(contract_id)).exists());
        assert!(accepted_dir.join(file_name(delegate_id)).exists());
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn end_to_end_backend_restart_preserves_delegate_accepted_file() {
        use super::super::accepted::file_name;
        use crate::wasm_runtime::RuntimeConfig;
        use crate::wasm_runtime::engine::WasmEngine;
        use crate::wasm_runtime::engine::wasmtime_engine::{
            MIN_RLIMIT_AS_FOR_GUARD_ELIDED, MemoryReservation, delegate_memory_reservation,
        };

        // Only skip if the host's live RLIMIT_AS is genuinely below 64 GiB;
        // if RLIMIT_AS is unlimited or >= 64 GiB, delegate_memory_reservation()
        // must select GuardElided (fail loudly if it regresses to Bounded).
        let mut rlim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `getrlimit` writes into `rlim` synchronously.
        let rc = unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut rlim) };
        if rc == 0
            && rlim.rlim_cur != libc::RLIM_INFINITY
            && rlim.rlim_cur < MIN_RLIMIT_AS_FOR_GUARD_ELIDED
        {
            return;
        }
        assert_eq!(
            delegate_memory_reservation(),
            MemoryReservation::GuardElided,
            "unconstrained 64-bit Linux host must select GuardElided"
        );

        let _lock = STATUS_FLAG.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetDegradedOnDrop;
        impl Drop for ResetDegradedOnDrop {
            fn drop(&mut self) {
                crate::node::network_status::set_compile_isolation_degraded(false, false);
            }
        }
        let _reset_status = ResetDegradedOnDrop;
        let time: crate::util::time_source::DynTimeSource =
            Arc::new(crate::util::time_source::InstantTimeSrc::new());

        for (mode, isolate_delegates, enable_metering, variant_base) in [
            (CompileIsolationMode::Enforce, true, false, 10u8),
            (CompileIsolationMode::Enforce, true, true, 30u8),
            (CompileIsolationMode::DryRun, false, false, 50u8),
        ] {
            let tmp = tempfile::tempdir().expect("tempdir");
            let cache_dir = tmp.path().join("wasmtime-cache");
            let accepted_dir = tmp.path().join("compile-accepted");
            let make_cfg = || RuntimeConfig {
                wasmtime_cache_dir: Some(cache_dir.clone()),
                enable_metering,
                compile_isolation: mode,
                compile_isolation_explicit: true,
                compile_isolation_delegates: isolate_delegates,
                compile_worker_test: Some((Launcher::for_tests(None), Policy::default())),
                ..RuntimeConfig::default()
            };
            let cfg = make_cfg();
            let contract_backend = WasmtimeEngine::create_backend_engine(&cfg, time.clone())
                .expect("contract backend");
            let delegate_backend = contract_backend
                .for_delegates(time.clone())
                .expect("delegate backend");
            assert!(!contract_backend.isolation_is_degraded_for_tests());
            assert!(!delegate_backend.isolation_is_degraded_for_tests());
            let contract_id = contract_backend.engine_compat_id_for_tests();
            let delegate_id = delegate_backend.engine_compat_id_for_tests();
            assert_ne!(contract_id, delegate_id);

            let c_backend_ref = contract_backend.clone();
            let d_backend_ref = delegate_backend.clone();
            let mut contract_eng =
                WasmtimeEngine::new_with_shared_backend(&cfg, false, contract_backend).unwrap();
            let mut delegate_eng =
                WasmtimeEngine::new_with_shared_backend(&cfg, false, delegate_backend).unwrap();
            let c_bytes = valid_variant(variant_base);
            let d_bytes = valid_variant(variant_base + 1);
            contract_eng.compile_contract(&c_bytes).unwrap();
            if mode == CompileIsolationMode::DryRun {
                // DRY_RUN_MAX_INFLIGHT == 1 is shared across both engines, so wait
                // for the contract dry-run slot before starting the delegate one.
                c_backend_ref.wait_for_dry_runs_for_tests();
            }
            delegate_eng.compile(&d_bytes).unwrap();
            if mode == CompileIsolationMode::DryRun {
                d_backend_ref.wait_for_dry_runs_for_tests();
            }
            assert!(accepted_dir.join(file_name(contract_id)).exists());
            assert!(accepted_dir.join(file_name(delegate_id)).exists());
            drop(contract_eng);
            drop(delegate_eng);
            drop(c_backend_ref);
            drop(d_backend_ref);

            // Simulated restart: creating the contract backend first must keep
            // `<delegate_id>.bin` via create_isolation's keep_engine_ids (in
            // both hosted Enforce and DryRun modes), and both backends must
            // reload their persisted accepted record (not rewrite empty).
            let cfg2 = make_cfg();
            let contract_backend_2 = WasmtimeEngine::create_backend_engine(&cfg2, time.clone())
                .expect("contract backend 2");
            assert!(
                accepted_dir.join(file_name(delegate_id)).exists(),
                "create_isolation must preserve the delegate accepted-modules file across \
                 restarts (mode={mode:?}, metering={enable_metering})"
            );
            let delegate_backend_2 = contract_backend_2
                .for_delegates(time.clone())
                .expect("delegate backend 2");
            assert_eq!(
                contract_backend_2.isolation_accepted_len_for_tests(),
                1,
                "contract accepted record must reload after restart \
                 (mode={mode:?}, metering={enable_metering})"
            );
            assert_eq!(
                delegate_backend_2.isolation_accepted_len_for_tests(),
                1,
                "delegate accepted record must reload after restart \
                 (mode={mode:?}, metering={enable_metering})"
            );
        }
    }
}
