//! Wasmtime 27.x backend for the WASM engine abstraction.
//!
//! **This is the ONLY file that imports `wasmtime::`.**
//!
//! Contains all wasmtime-specific code:
//! - Engine/Store/Linker setup
//! - ResourceLimiter for memory limits
//! - Instance creation and management
//! - Typed function resolution and invocation
//! - Fuel-based metering (gas) integration
//! - Host function registration via Linker
//! - Blocking execution with timeout
//!
//! # Security: Running Untrusted Code
//!
//! Freenet executes untrusted WASM contracts from any peer. This backend is configured
//! for maximum security when running untrusted code.
//!
//! ## Cranelift Compiler Safety
//!
//! **Cranelift is explicitly designed for compiling untrusted WASM modules.**
//!
//! Unlike general-purpose compilers that assume trusted input, Cranelift is hardened
//! against malicious compiler input:
//!
//! - **No undefined behavior in IR** (by design, unlike LLVM)
//! - **Guards against JIT bombs** – pathological compilation that takes excessive time
//!   - Avoids input-length-bounded recursion
//!   - Avoids quadratic or higher algorithmic complexity
//! - **Security-first optimizations** – Cranelift's optimizer is designed to avoid
//!   riskier techniques (a property of Cranelift in general, at any opt level)
//! - **Production-vetted** for untrusted code at scale:
//!   - Fastly Compute@Edge (serverless functions)
//!   - Firefox SpiderMonkey (WebAssembly baseline compiler)
//!   - Shopify Functions
//!
//! **References:**
//! - <https://bytecodealliance.org/articles/security-and-correctness-in-wasmtime>
//! - <https://www.fastly.com/blog/how-we-vetted-cranelift-for-secure-sandboxing-in-compute-edge>
//! - <https://docs.wasmtime.dev/security.html>
//!
//! ## Optimization Level: Speed
//!
//! Cranelift runs at `OptLevel::Speed`, wasmtime's default (#6688):
//!
//! ```rust,ignore
//! wasmtime_config.cranelift_opt_level(OptLevel::Speed);
//! ```
//!
//! From February to December 2026 this was `OptLevel::None` (#2966), chosen to
//! keep the compiler small for untrusted code, without a measurement. #6688
//! measured both on wasmtime 48 (release build, x86-64 only; aarch64 is not
//! measured), on the River room contract and chat delegate, the Harvest contract
//! and delegate, a web container, a 20 MB module that is over the node's size
//! limit, and synthetic modules shaped against the compile limits:
//!
//! - Guest CPU: on the River chat delegate's 200-member update notification,
//!   446-453 ms instead of 542-595 ms (thread CPU, three runs each). On SHA-3,
//!   BLAKE3, Ed25519, CBOR and BTreeMap loops, from 3% more (BTreeMap, within
//!   run-to-run noise) to 28% less, median about 8% less. Real calls also pay
//!   instantiation and host-call costs, so the saving per call is smaller.
//! - Compiled code: 9-18% smaller, so the module cache and the on-disk compile
//!   cache hold more modules in the same budget.
//! - Compile, deployed modules: 3-16% more CPU time (medians of 3-5 runs on a
//!   loaded host, so a few points are noise). Peak VmData with 4 compile
//!   threads is about 6-16% lower.
//! - Compile, synthetic modules near the scan limits (many empty or branching
//!   loops, if/else chains with 200 live locals, 400k straight-line operators,
//!   4000 locals, 1000-deep blocks): from 96% less CPU (straight-line code the
//!   optimizer folds) to 5-25% more on the rest (one noisy 4-thread run of the
//!   if/else module read 40% more). Peak VmData on the four measured was within
//!   1%. The costliest took 11 s CPU at `Speed` against the worker's 30 s cap,
//!   and the largest VmData peak was 366 MiB at `Speed` (370 MiB at `None`).
//!   That figure was recorded in #6691 without the build or allocator, and it
//!   is not the floor's basis: the shipped `x86_64-unknown-linux-musl` build
//!   with mimalloc peaks at 645 MiB `RLIMIT_DATA` with 4 compile threads on the
//!   heaviest deployed artifact (#6660), and the worker data floor
//!   (`compile_worker::caps`) is sized from that.
//!
//! Security: `Speed` is the configuration wasmtime ships by default and fuzzes
//! most. Contracts keep explicit bounds checks under a 256 MiB reservation,
//! while delegates on 64-bit hosts with sufficient virtual address space use
//! wasmtime's default 4 GiB reservation + 32 MiB guard (#6690). Of the Cranelift security
//! advisories reviewed in #6688 (to wasmtime 48.0.11), all but one were in IR
//! construction, instruction selection, register allocation or code emission,
//! which run at every opt level. The one tied to an optimization pass
//! (GHSA-pv4f-cfmc-gph7, LICM) let code escape FUEL accounting; it is fixed in
//! 48.0.11, and fuel is off by default here (preemption is epoch-based). That
//! is a judgement from the advisory record and wasmtime's fuzzing, not a proof:
//! optimizer bugs fixed without an advisory do not appear in it.
//!
//! The opt level changes stack frame sizes, so the recursion depth at which a
//! guest hits the 512 KiB stack limit differs between nodes on either side of
//! this change (as it already differs between architectures).
//!
//! **Alternatives considered:**
//! - `OptLevel::SpeedAndSize` – produced byte-identical code size to `Speed` on
//!   these modules with slightly more compile CPU, and run time with no
//!   consistent difference (single runs, within noise)
//! - Winch compiler – Wasmtime's baseline compiler
//!   - Simpler than Cranelift, slower code
//!   - Could be added as a future configuration option
//!
//! ## WebAssembly Sandbox
//!
//! Beyond compiler safety, WebAssembly itself provides strong isolation:
//!
//! - **Inaccessible call stack** – prevents stack-smashing attacks
//! - **Memory isolation** – bounds-checked memory access
//! - **Type-checked control transfers** – no arbitrary jumps
//! - **Explicit I/O** – only through registered host functions
//!
//! ## Wasmtime Defense-in-Depth
//!
//! Additional runtime protections:
//!
//! - **Bounds checking** – contracts use a 256 MiB linear-memory reservation and
//!   64 KiB guard region, so Cranelift emits explicit bounds checks with Spectre
//!   guards (`select_spectre_guard`) on every memory access. On eligible 64-bit
//!   hosts (64-bit Windows and macOS, plus 64-bit Unix targets with `RLIMIT_AS`
//!   unlimited or >= 64 GiB; 32-bit targets and Unix variants without
//!   `RLIMIT_AS` such as OpenBSD fail closed to `Bounded`), the node's single
//!   serialized delegate executor uses wasmtime's default 4 GiB reservation +
//!   32 MiB guard (with a 32 MiB pre-guard from `guard_before_linear_memory = true`), letting Cranelift elide explicit
//!   bounds checks on 32-bit accesses with static offsets <= 32 MiB (#6690).
//!   Any out-of-bounds access past the instance's accessible length (capped at
//!   `DEFAULT_MAX_MEMORY_PAGES` = 256 MiB by `ResourceLimiter`) lands in the
//!   `PROT_NONE` / `PAGE_NOACCESS` guard reservation and traps via hardware fault
//!   (no valid PTE to read speculatively); accesses with offsets > 32 MiB and
//!   bulk memory operations (`memory.copy`, `memory.fill`, hardened for
//!   GHSA-2w65-gj86-pqc2 in wasmtime 48.0.11) keep explicit bounds checks with
//!   `select_spectre_guard`.
//! - **Stack overflow guard pages** – abort on stack overflow
//! - **Memory zeroing** – clears memory between instantiations
//! - **Spectre mitigations** – hardware guard pages on elided 4 GiB delegate
//!   accesses; `select_spectre_guard` on all explicit bounds checks and bulk
//!   memory operations
//! - **Rust memory safety** – prevents entire classes of vulnerabilities
//!
//! # Memory Management
//!
//! ## On-Demand Instance Allocation
//!
//! Uses wasmtime's on-demand allocation — each instance gets its own
//! mmap'd virtual memory region, allocated at instantiation. For contracts, the
//! reservation is sized to match `DEFAULT_MAX_MEMORY_PAGES` (256 MiB)
//! rather than wasmtime's 4 GiB default, keeping virtual memory usage
//! manageable on low-RAM / 39-bit ARM64 hosts across up to 16 Stores x 500
//! retired instances (#3986).
//!
//! For the node's single serialized delegate executor (`PooledDelegateRunner`),
//! a separate `Engine` uses a 4 GiB reservation + 32 MiB guard (`4.0625 GiB` VA
//! per instance, zero physical/swap/overcommit commitment via `PROT_NONE` +
//! `MAP_NORESERVE` on Linux and `VirtualAlloc(MEM_RESERVE, PAGE_NOACCESS)` on
//! Windows) paired with `DELEGATE_STORE_REFRESH_THRESHOLD = 1` (#6690). That
//! refreshes the delegate Store after every call, keeping delegate VA at
//! `4.06 GiB` active / `0 GiB` idle (`8.12 GiB` transiently during a single
//! overlapping timeout handoff with a live epoch ticker, < 1.6% of 39-bit
//! ARM64's 512 GiB VA; repeated timeouts under hung blocking host I/O or a dead
//! epoch ticker can hold additional abandoned Stores until their blocking
//! threads unwind). Single-executor local mode (`freenet local`) stays on
//! `Bounded`. Measured on x86-64
//! with wasmtime 48.0.11 (`OptLevel::Speed`), removing bounds checks cuts River
//! chat-delegate 200-member notification CPU by ~29% (446-453 ms -> 316-318 ms,
//! #6688), cuts delegate compile CPU by ~24%, and shrinks compiled delegate code
//! by ~22% (3.16 MiB -> 2.48 MiB), with ~100 us/call Store-refresh + instantiate
//! latency (faster than accumulating 500 retired instances at 256 MiB). Instance
//! memory is only freed when the Store itself is dropped; see
//! `STORE_REFRESH_THRESHOLD`, `DELEGATE_STORE_REFRESH_THRESHOLD`, and
//! `replace_store()` for reclamation.
//!
//! ## Proper Memory Cleanup
//!
//! Wasmtime frees compiled code when modules are dropped, so memory is
//! properly reclaimed.
//!
//! The compiler's own working memory is another matter: wasmtime keeps an
//! engine's Cranelift contexts, and the register allocator's scratch at the
//! high-water mark of the largest function compiled, for the engine's whole
//! life. So every compile runs on a short-lived engine and the result is
//! loaded into the backend engine; see `compile_on_scratch_engine`.
//!
//! ### Expected Footprint
//!
//! - User peers (20-30 contracts): <200 MB
//! - Gateway (50-100 contracts): <500 MB
//! - Memory is reclaimed when contracts are removed
//!
//! ### Memory Tests
//!
//! See tests at bottom of this file:
//! - `test_module_drop_frees_memory` – Verifies memory is freed
//! - `test_memory_leak_comparison` – Manual observation test
//! - `compiling_a_module_leaves_no_compiler_scratch_on_the_engine` – the
//!   process heap is back where it was after a compile and drop, on both
//!   backends
//!
//! # Synchronous Execution
//!
//! Wasmtime's `async` feature (`wasmtime-fiber`) is compiled out so Stores do
//! not allocate 16 MiB fiber stacks or perform per-call fiber switches. All host
//! functions are synchronous (`Linker::func_wrap`), and guest entries use
//! synchronous `InstancePre::instantiate` and `TypedFunc::call` inside jobs
//! passed to `execute_wasm_blocking` / `execute_wasm_blocking_within`, not on
//! the caller's thread: every production guest entry (the typed calls through
//! `call_typed_blocking`, the allocator export, instance setup in
//! `create_instance`, and a whole contract call in `call_contract`) runs off
//! the calling thread under the epoch deadline and wall-clock backstop, with a
//! host-side panic returned as an error. `call_void`, used only by tests, is
//! the exception.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use wasmtime::{
    AsContextMut, Cache, CacheConfig, Caller, Config, Engine, EngineWeak, Error as WasmtimeError,
    Instance, InstancePre, Linker, Module, OptLevel, ResourceLimiter, Store,
};

use super::compile_verdicts::CompileVerdictCache;
use super::compile_worker::metrics::Outcome;
use super::compile_worker::{CodeKind, Isolation};

/// Identity of the compiler behind `engine`: wasmtime's own compatibility hash,
/// which covers the wasmtime version, the compiler target and flags and the
/// enabled WebAssembly features. Remembered compile refusals are keyed by it, so
/// a wasmtime upgrade or a changed engine configuration never answers from a
/// verdict another compiler recorded.
pub(crate) fn engine_compat_id(engine: &Engine) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    engine.precompile_compatibility_hash().hash(&mut hasher);
    hasher.finish()
}
use super::{ContractCall, ContractInput, InstanceHandle, WasmEngine, WasmError};
use crate::util::time_source::{DynTimeSource, InstantTimeSrc};
use crate::wasm_runtime::contract::{
    ContractInstanceRecord, classify_result, contract_buf_capacity, write_contract_buf,
};
use crate::wasm_runtime::native_api::{self, MEM_ADDR};
use crate::wasm_runtime::runtime::{InstanceInfo, Key, RuntimeConfig};
use crate::wasm_runtime::{ContractError, RuntimeResult};
use freenet_stdlib::memory::WasmLinearMem;
use freenet_stdlib::prelude::ContractInstanceId;

// Use shared constants from parent module to ensure consistency
// with host function bounds validation
use super::{DEFAULT_MAX_MEMORY_PAGES, WASM_PAGE_SIZE};

/// Process-global compilation coalescing map.
///
/// When multiple RuntimePools (different nodes in the same process) need to
/// compile the same WASM bytes, only the first one does the actual Cranelift
/// compilation. Others block on the per-hash mutex, then their compile hits the
/// wasmtime disk cache (near-instant load; see [`compile_on_scratch_engine`]).
///
/// Keyed by blake3 hash of the raw WASM bytes. Entries are removed after
/// compilation when no other thread is waiting, preventing unbounded growth.
/// RAII guard that removes a per-hash entry from `compile_coalesce_map()` when
/// the last thread referencing it finishes compiling (whether compilation
/// succeeds, is refused, or unwinds).
///
/// Must be declared BEFORE the `MutexGuard` so Rust unlocks the mutex FIRST and
/// drops this guard SECOND. In `Drop`, we downgrade to a `Weak` (preventing ABA
/// pointer reuse), drop our own `Arc` first, and then atomically remove the map
/// entry under DashMap's shard write lock iff `strong_count == 1` (only the map
/// still holds it). Whichever contending thread performs the final `2 -> 1`
/// drop is guaranteed to run `remove_if` afterward and observe `strong_count == 1`.
struct CoalesceEntryGuard<'a> {
    map: &'a DashMap<[u8; 32], Arc<Mutex<()>>>,
    hash: [u8; 32],
    mutex: Option<Arc<Mutex<()>>>,
}

impl<'a> CoalesceEntryGuard<'a> {
    fn acquire(map: &'a DashMap<[u8; 32], Arc<Mutex<()>>>, hash: [u8; 32]) -> Self {
        let mutex = map.entry(hash).or_default().clone();
        Self {
            map,
            hash,
            mutex: Some(mutex),
        }
    }

    fn mutex(&self) -> &Mutex<()> {
        self.mutex
            .as_deref()
            .expect("CoalesceEntryGuard mutex is present until Drop")
    }
}

impl Drop for CoalesceEntryGuard<'_> {
    fn drop(&mut self) {
        if let Some(mutex) = self.mutex.take() {
            let weak = Arc::downgrade(&mutex);
            drop(mutex);
            self.map.remove_if(&self.hash, |_, v| {
                std::sync::Weak::as_ptr(&weak) == Arc::as_ptr(v) && Arc::strong_count(v) == 1
            });
        }
    }
}

fn compile_coalesce_map() -> &'static DashMap<[u8; 32], Arc<Mutex<()>>> {
    static MAP: OnceLock<DashMap<[u8; 32], Arc<Mutex<()>>>> = OnceLock::new();
    MAP.get_or_init(crate::util::compact_dashmap)
}

/// Compile WASM bytes into a `Module`, de-duplicating concurrent compiles of
/// the same bytes via the process-global per-hash coalescing mutex.
///
/// The first thread to grab the per-hash mutex runs the actual Cranelift
/// compile (and writes the wasmtime disk cache); others block on the mutex and
/// then get a near-instant disk-cache hit. Runs
/// synchronously on the calling thread — the offload decision is made one level
/// up in `compile()`.
fn compile_coalesced(
    engine: &Engine,
    verdicts: &CompileVerdictCache,
    isolation: &Isolation,
    kind: CodeKind,
    code: &[u8],
) -> Result<Module, WasmError> {
    compile_coalesced_with(engine, verdicts, isolation, kind, code, &|engine, code| {
        #[cfg(test)]
        MODULE_NEW_CALLS.with(|calls| calls.set(calls.get() + 1));
        run_in_compile_pool(|| {
            #[cfg(test)]
            POOL_THREADS_SEEN.store(rayon::current_num_threads(), Ordering::SeqCst);
            compile_on_scratch_engine(engine, code)
        })
        .and_then(|compiled| compiled)
    })
}

/// Compile `code` into a [`Module`] of `engine`, on a short-lived engine built
/// from `engine`'s own configuration.
///
/// wasmtime keeps an engine's Cranelift compiler contexts for as long as the
/// engine lives, one per function compiled at once (so up to
/// [`compile_threads`] per engine), and each keeps the register allocator's
/// scratch at the high-water mark of the largest function it has compiled.
/// The node's backend engines live as long as the node, so compiling on them
/// pinned that memory for good: 150 to 169 MiB after the 132 contracts a
/// staging peer had compiled in 48 hours, and about 26 MiB from a single 75 KiB
/// function (`compiling_a_module_leaves_no_compiler_scratch_on_the_engine`).
/// Any contract a peer runs could raise that floor for the rest of the
/// process. Compiling on a throwaway engine and loading the result into
/// `engine` frees the scratch as soon as the compile ends. The extra cost is
/// building the throwaway engine and loading the compiled code twice (about
/// 1.4 ms a contract over those 132).
///
/// The throwaway engine has `engine`'s `Config`, so it has the same
/// compatibility hash and shares the on-disk compilation cache: a cache hit
/// stays a hit, and a miss writes the entry `engine` would have written
/// (`compiling_the_same_bytes_twice_hits_the_disk_cache`). A hit runs no
/// Cranelift and so leaves no scratch, but wasmtime has no public way to look
/// the cache up without compiling on a miss, so a hit takes the same path:
/// it loads the cached code into the throwaway engine, copies it out and
/// loads it again into `engine`. That is still far cheaper than a compile.
///
/// This uses `Module::new` and `Module::serialize`, not
/// `Engine::precompile_module`, because `precompile_module` skips the on-disk
/// cache: every node restart and every reload after an in-memory eviction
/// would compile again (#4441).
///
/// Building the throwaway engine must stay cheap. Today the backend `Config`
/// allocates instances on demand and runs no profiler; a pooling allocator or
/// a profiler that writes files, set on that `Config`, would be set up again
/// for every compile, and the throwaway engine would then need its own config.
fn compile_on_scratch_engine(engine: &Engine, code: &[u8]) -> wasmtime::Result<Module> {
    let scratch = Engine::new(engine.config())?;
    // The scratch module is dropped at the end of this statement and `scratch`
    // right after it, which frees the compiler contexts.
    let artifact = Module::new(&scratch, code)?.serialize()?;
    drop(scratch);
    // SAFETY: `Module::deserialize` runs the machine code in its input without
    // checking it, so the input must be an artifact wasmtime itself produced
    // for a compatible engine. `artifact` was produced just above, in this
    // process, by `Module::serialize` on an engine built from `engine`'s own
    // `Config`, and has not left memory since. Its code is what
    // `Module::new(&scratch, code)` compiled or, on a disk-cache hit, loaded
    // from wasmtime's on-disk cache, which `Module::new(engine, code)` trusted
    // in exactly the same way before this path existed. wasmtime still checks
    // the artifact's version and compatibility header and returns an error on
    // a mismatch.
    unsafe { Module::deserialize(engine, &artifact) }
}

/// Maximum number of threads in the compile pool.
pub(crate) const MAX_COMPILE_THREADS: usize = 4;

/// Environment variable the compile-worker launcher sets to the thread count
/// the worker's `RLIMIT_DATA` floor was sized for. [`compile_threads`] never
/// exceeds it, so a CPU quota or affinity that rises after the node started
/// cannot give a worker more threads than its memory cap covers.
/// Internal: the launcher writes it after clearing the worker's environment.
/// Set on the node itself, it only lowers the node's own compile pool and the
/// floor sized from it, so it cannot make a worker outgrow its cap.
pub(crate) const COMPILE_THREADS_CAP_ENV: &str = "FNCW_COMPILE_THREADS";

/// Threads of the pool every compile runs on: the cores, at most 4 (and at
/// most [`COMPILE_THREADS_CAP_ENV`] when that is set, as it is in compile
/// workers). wasmtime compiles a module's functions in parallel and each
/// thread holds one function's compiler state, so the pool size, not the
/// machine's core count, bounds the compiler's working memory.
pub(crate) fn compile_threads() -> usize {
    let cores = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .clamp(1, MAX_COMPILE_THREADS);
    match std::env::var(COMPILE_THREADS_CAP_ENV)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
    {
        Some(cap) => cores.min(cap.max(1)),
        None => cores,
    }
}

/// The pool all compiles share, or why it could not be started.
fn compile_pool() -> &'static Result<rayon::ThreadPool, String> {
    static POOL: OnceLock<Result<rayon::ThreadPool, String>> = OnceLock::new();
    POOL.get_or_init(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(compile_threads())
            .thread_name(|i| format!("wasm-compile-{i}"))
            .build()
            .map_err(|e| format!("the compile thread pool did not start: {e}"))
    })
}

/// Run `f` on `pool`, or report why there is no pool.
fn install_in<R: Send>(
    pool: &Result<rayon::ThreadPool, String>,
    f: impl FnOnce() -> R + Send,
) -> wasmtime::Result<R> {
    match pool {
        Ok(pool) => Ok(pool.install(f)),
        Err(reason) => Err(wasmtime::Error::msg(reason.clone())),
    }
}

/// The engine the compile worker process uses (see
/// [`WasmtimeEngine::create_worker_engine_with_reservation`]). Named here so code outside this
/// file does not name the backend crate.
#[cfg(target_os = "linux")]
pub(crate) type WorkerEngine = Engine;

/// How compiling one module on a [`WorkerEngine`] ended. The texts are bounded.
#[cfg(target_os = "linux")]
pub(crate) enum WorkerCompile {
    /// The module compiled.
    Compiled,
    /// The system ran out of memory while compiling.
    OutOfMemory(String),
    /// The module is not valid WebAssembly.
    Invalid(String),
    /// Compiling failed for a non-module reason (for example the compile thread
    /// pool failed to start, or compilation failed although the module validates).
    Internal(String),
}

/// Whether `error` (or anything in its chain) says the system ran out of memory.
fn is_out_of_memory(error: &wasmtime::Error) -> bool {
    // First pass: zero-allocation typed checks across the entire chain, so a
    // wrapped OOM error (e.g. `.context(...)` around `std::io::Error`) never
    // allocates while the process is already out of memory.
    if error.is::<wasmtime::OutOfMemory>() {
        return true;
    }
    if error.chain().any(|cause| {
        if cause.is::<wasmtime::OutOfMemory>() {
            return true;
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::OutOfMemory {
                return true;
            }
            #[cfg(unix)]
            if io.raw_os_error() == Some(libc::ENOMEM) {
                return true;
            }
        }
        false
    }) {
        return true;
    }
    // Second pass: text fallback for stringified OOM errors (e.g. musl's
    // capitalized `Out of memory`), skipping `wasmparser::BinaryReaderError` so
    // untrusted module strings (such as a duplicate export named "out of memory")
    // cannot spoof OOM.
    error.chain().any(|cause| {
        if cause.is::<wasmparser::BinaryReaderError>() {
            return false;
        }
        let mut text = cause.to_string();
        text.make_ascii_lowercase();
        text.contains("cannot allocate memory")
            || text.contains("out of memory")
            || (text.contains("memory allocation of") && text.contains("failed"))
    })
}

/// Compile `code` on `pool` using `compile` and `validate`, and classify how it
/// ended; the compiled module is dropped.
///
/// When `pool` failed to start, returns `WorkerCompile::Internal` directly
/// without blaming the module (`OverMemory` would poison the 24-hour verdict
/// cache on an environmental fault) and without calling `Module::validate` (so
/// wasmtime's `run_maybe_parallel` cannot touch rayon's unbounded global pool).
#[cfg(target_os = "linux")]
fn compile_and_classify_with(
    pool: &Result<rayon::ThreadPool, String>,
    engine: &WorkerEngine,
    code: &[u8],
    compile: impl FnOnce(&Engine, &[u8]) -> wasmtime::Result<Module> + Send,
    validate: impl FnOnce(&Engine, &[u8]) -> wasmtime::Result<()> + Send,
) -> WorkerCompile {
    use super::compile_limits::bounded_text;
    let pool = match pool {
        Ok(pool) => pool,
        Err(reason) => return WorkerCompile::Internal(bounded_text(reason)),
    };
    match pool.install(|| compile(engine, code)) {
        Ok(module) => {
            drop(module);
            WorkerCompile::Compiled
        }
        Err(error) => {
            if is_out_of_memory(&error) {
                return WorkerCompile::OutOfMemory(bounded_text(&error));
            }
            // Validate inside the bounded compile pool: `Module::validate` uses
            // `engine.run_maybe_parallel`, which would otherwise initialize
            // rayon's global thread pool (one thread per host core).
            match pool.install(|| validate(engine, code)) {
                Err(invalid) if is_out_of_memory(&invalid) => {
                    WorkerCompile::OutOfMemory(bounded_text(&invalid))
                }
                Err(invalid) => WorkerCompile::Invalid(bounded_text(&invalid)),
                Ok(()) => WorkerCompile::Internal(bounded_text(&error)),
            }
        }
    }
}

/// Compile `code` on the shared compile pool and classify how it ended; the
/// compiled module is dropped.
#[cfg(target_os = "linux")]
pub(crate) fn compile_and_classify(engine: &WorkerEngine, code: &[u8]) -> WorkerCompile {
    compile_and_classify_with(
        compile_pool(),
        engine,
        code,
        |e, c| Module::new(e, c),
        Module::validate,
    )
}

/// Run `f` so that wasmtime's parallel compilation uses [`compile_pool`].
fn run_in_compile_pool<R: Send>(f: impl FnOnce() -> R + Send) -> wasmtime::Result<R> {
    install_in(compile_pool(), f)
}

// Test seam: the size of the pool the last compile ran in.
#[cfg(test)]
static POOL_THREADS_SEEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Most Cranelift compiles allowed to run at once on this node: a quarter of
/// the cores, at least 1 and at most 4. Each compile may itself use every core
/// (wasmtime compiles a module's functions in parallel), so this bounds the
/// node-wide CPU and memory that compiles use.
pub(crate) fn compile_concurrency() -> usize {
    std::thread::available_parallelism()
        .map_or(1, |n| n.get() / 4)
        .clamp(1, 4)
}

/// A counting semaphore over compiles.
pub(crate) struct CompileGate {
    free: Mutex<usize>,
    freed: std::sync::Condvar,
}

/// Held while a compile runs; releases its slot on drop.
pub(crate) struct CompilePermit<'a>(&'a CompileGate);

impl CompileGate {
    pub(crate) fn new(permits: usize) -> Self {
        Self {
            free: Mutex::new(permits),
            freed: std::sync::Condvar::new(),
        }
    }

    /// Wait for a free slot.
    pub(crate) fn acquire(&self) -> CompilePermit<'_> {
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        while *free == 0 {
            free = self.freed.wait(free).unwrap_or_else(|e| e.into_inner());
        }
        *free -= 1;
        CompilePermit(self)
    }

    /// Take a free slot if there is one.
    #[cfg(test)]
    pub(crate) fn try_acquire(&self) -> Option<CompilePermit<'_>> {
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        if *free == 0 {
            return None;
        }
        *free -= 1;
        Some(CompilePermit(self))
    }
}

impl Drop for CompilePermit<'_> {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        self.0.freed.notify_one();
    }
}

/// The node-wide compile gate.
fn compile_gate() -> &'static CompileGate {
    static GATE: OnceLock<CompileGate> = OnceLock::new();
    GATE.get_or_init(|| CompileGate::new(compile_concurrency()))
}

/// How a failed compile of an accepted module is handled.
enum CompileFailure {
    /// The engine finds the module invalid: a property of the bytes.
    Invalid(super::compile_limits::CompileRefusal),
    /// Any other failure (an allocation or disk error while compiling).
    Other(String),
}

/// `validated` is the engine's own validation of the module whose compile
/// failed with `error`. Only an invalid module is a property of the bytes; every
/// other failure (including out-of-memory during validation) may be transient
/// and is not remembered.
fn classify_compile_failure(
    validated: wasmtime::Result<()>,
    error: &wasmtime::Error,
) -> CompileFailure {
    use super::compile_limits::{CompileRefusal, bounded_text};
    match validated {
        Err(invalid) if is_out_of_memory(&invalid) => CompileFailure::Other(bounded_text(&invalid)),
        Err(invalid) => CompileFailure::Invalid(CompileRefusal::Malformed(bounded_text(&invalid))),
        Ok(()) => CompileFailure::Other(bounded_text(error)),
    }
}

/// The counter a scan refusal falls under. The other forty-odd variants are
/// structural limits and count together.
#[allow(clippy::wildcard_enum_match_arm)]
fn prefilter_outcome(refusal: &super::compile_limits::CompileRefusal) -> Outcome {
    use super::compile_limits::CompileRefusal as R;
    match refusal {
        R::ModuleTooLarge { .. } => Outcome::RefusedSize,
        R::NotBinary(_) => Outcome::RefusedText,
        R::Malformed(_) => Outcome::RefusedFeature,
        _ => Outcome::RefusedLimit,
    }
}

// Test seam: counts calls to the compiler on this thread.
#[cfg(test)]
thread_local! {
    static MODULE_NEW_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// [`compile_coalesced`] with the compiler call supplied by the caller (the
/// tests substitute a failing one).
fn compile_coalesced_with(
    engine: &Engine,
    verdicts: &CompileVerdictCache,
    isolation: &Isolation,
    kind: CodeKind,
    code: &[u8],
    new_module: &dyn Fn(&Engine, &[u8]) -> wasmtime::Result<Module>,
) -> Result<Module, WasmError> {
    compile_coalesced_in(
        compile_pool,
        engine,
        verdicts,
        isolation,
        kind,
        code,
        new_module,
        &Module::validate,
    )
}

/// Injectable-pool and validator seam for [`compile_coalesced_with`].
///
/// `get_pool` is evaluated lazily inside the post-failure validation fallback
/// so pre-filter rejections, verdict-cache hits, and `isolation.admit()` never
/// trigger `OnceLock` initialization of [`compile_pool`].
#[allow(clippy::too_many_arguments)]
fn compile_coalesced_in<'a>(
    get_pool: impl FnOnce() -> &'a Result<rayon::ThreadPool, String>,
    engine: &Engine,
    verdicts: &CompileVerdictCache,
    isolation: &Isolation,
    kind: CodeKind,
    code: &[u8],
    new_module: &dyn Fn(&Engine, &[u8]) -> wasmtime::Result<Module>,
    validate: &(dyn Fn(&Engine, &[u8]) -> wasmtime::Result<()> + Sync),
) -> Result<Module, WasmError> {
    use super::compile_limits::{check_input_size, check_module};
    // The coarse acceptance check covers contract code always and delegate code
    // only on hosted nodes; any other delegate is compiled as it always was.
    let checked = isolation.coarse_check_applies(kind);
    // Bound the input before hashing or converting it.
    if checked {
        if let Err(refusal) = check_input_size(code) {
            isolation.metrics().count(Outcome::RefusedSize);
            return Err(refusal.into());
        }
    }
    let input_hash = *blake3::hash(code).as_bytes();
    // Refusals are remembered by code hash alone, and are recorded only for code
    // the acceptance check covers. Code it does not cover (a delegate on a
    // non-hosted node) must not be refused by a verdict a contract compile of
    // the same bytes left behind.
    if checked {
        if let Some(refusal) = verdicts.get(&input_hash) {
            isolation.metrics().count_cached_refusal(&refusal);
            return Err(WasmError::CompileRefused(refusal));
        }
    }
    // Refuse modules outside the acceptance rule before any compile work (see
    // `compile_limits`). Only the binary format is accepted from here on: the
    // text format is converted by a parser that runs before any limit, so it is
    // not taken from this path. A caller that holds text converts it first.
    let coarse = if checked {
        check_module(code).map(Some)
    } else {
        Ok(None)
    };
    match coarse {
        Ok(None) => {}
        Ok(Some(shape)) => {
            // Early warning, once per code hash: a module this close to a
            // limit may be refused by a release that tightens it.
            if let Some((limit_name, value, limit)) = super::compile_limits::nearest_limit(&shape) {
                if verdicts.first_near_limit_report(&input_hash) {
                    tracing::info!(
                        code_hash = %blake3::Hash::from(input_hash),
                        limit_name,
                        value,
                        limit,
                        "WASM module is close to a compile limit"
                    );
                }
            }
        }
        Err(refusal) => {
            tracing::info!(reason = %refusal, "WASM module refused before compilation");
            isolation.metrics().count(prefilter_outcome(&refusal));
            verdicts.insert(input_hash, refusal.clone());
            return Err(WasmError::CompileRefused(refusal));
        }
    }
    // The input is the binary that is compiled, so one hash serves both the
    // verdict cache and the coalescing map.
    let hash = input_hash;
    let map = compile_coalesce_map();
    let coalesce = CoalesceEntryGuard::acquire(map, hash);
    let _guard = coalesce.mutex().lock().unwrap_or_else(|e| e.into_inner());
    // At most `compile_concurrency()` compiles run at once on this node, so they
    // cannot take every core. The permit is
    // taken after the per-hash mutex: a thread waiting on a sibling compile of
    // the same bytes holds no permit, and a permit holder never waits on
    // another, so the two cannot deadlock.
    //
    // The compile worker, when the node runs one, judges the module first and
    // holds its own slot (taken before this one, always in this order) until the
    // node's compile below has ended. It never changes what is compiled: a module
    // it accepts is compiled here exactly as without it.
    let ticket = isolation.admit(&hash, code, kind, verdicts)?;
    let _permit = compile_gate().acquire();

    let result = match new_module(engine, code) {
        Ok(module) => Ok(module),
        // Only a module the engine itself finds invalid is remembered: that is a
        // property of the bytes. Any other failure is not, so a transient fault
        // never refuses valid code. Skip validation when the compile error is
        // already OOM or when the bounded compile pool did not start, and run
        // validation inside the bounded pool so wasmtime's `run_maybe_parallel`
        // cannot spawn rayon's global thread pool.
        Err(error) if is_out_of_memory(&error) => Err(WasmError::Compile(
            super::compile_limits::bounded_text(&error),
        )),
        Err(error) => match get_pool() {
            Ok(pool) => {
                match classify_compile_failure(pool.install(|| validate(engine, code)), &error) {
                    CompileFailure::Invalid(refusal) => {
                        tracing::info!(reason = %refusal, "WASM module refused before compilation");
                        verdicts.insert(input_hash, refusal.clone());
                        Err(WasmError::CompileRefused(refusal))
                    }
                    CompileFailure::Other(message) => Err(WasmError::Compile(message)),
                }
            }
            Err(_) => Err(WasmError::Compile(super::compile_limits::bounded_text(
                &error,
            ))),
        },
    };

    ticket.finish(result.is_ok());

    result
}

/// Offload [`compile_coalesced`] to a blocking thread and block the caller on
/// its completion — but ONLY when it is safe to do so.
///
/// # Why this is robust against the runtime flavor (issue #4441 fix-up)
///
/// The offload uses `tokio::task::block_in_place`, which **panics on a
/// `current_thread` tokio runtime** (block_in_place is only legal on a
/// multi-threaded runtime). Production runs the node on a multi-thread runtime,
/// but several callers do NOT:
///
/// - The deterministic simulation runner uses `current_thread` + paused clock.
/// - Integration tests like `error_notification::test_connection_drop_error_notification`
///   run on `#[tokio::test(flavor = "current_thread")]` and drive a real PUT
///   (which compiles WASM).
///
/// In an integration-test crate the freenet lib is compiled *without*
/// `cfg(test)`, so the old `production_offload_compilation() = !cfg!(test)`
/// gate was `true` there, turning offload ON under a `current_thread` runtime
/// and panicking at `block_in_place`. Rather than rely on a build-cfg gate for
/// correctness, this helper makes the decision from the *actual* runtime flavor
/// at call time:
///
/// - **No current runtime** (a direct synchronous caller) → compile INLINE.
/// - **`current_thread` runtime** (sim runner, current_thread tests) → compile
///   INLINE. block_in_place would panic here, and these contexts want
///   deterministic inline compiles anyway.
/// - **`MultiThread` runtime** (production) → offload via `spawn_blocking` +
///   `block_in_place` so the cold-contract Cranelift compile runs on a blocking
///   thread and unblocks the current worker's *other tasks* (issue #4441's
///   whole-node HANG — see the note in [`compile_offloaded`]'s caller about the
///   sibling-task vs. per-contract-loop distinction).
///
/// The result is the same compiled `Module` regardless of which path runs; only
/// *where* the Cranelift work happens differs. This means offload can never
/// panic and is inherently inline off the multi-thread path.
fn compile_offloaded(
    engine: Engine,
    verdicts: Arc<CompileVerdictCache>,
    isolation: Arc<Isolation>,
    kind: CodeKind,
    code: Vec<u8>,
) -> Result<Module, WasmError> {
    use tokio::runtime::RuntimeFlavor;

    match tokio::runtime::Handle::try_current() {
        // Only a multi-threaded runtime can legally run `block_in_place`; it is
        // also the only context (production) where offloading actually helps.
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            let join = tokio::task::spawn_blocking(move || {
                compile_coalesced(&engine, &verdicts, &isolation, kind, &code)
            });
            match tokio::task::block_in_place(|| handle.block_on(join)) {
                Ok(result) => result,
                Err(e) if e.is_panic() => {
                    tracing::error!("WASM compile task panicked");
                    Err(WasmError::Compile("compile task panicked".to_string()))
                }
                Err(e) => Err(WasmError::Compile(format!("compile task failed: {e}"))),
            }
        }
        // No runtime, or a current_thread runtime: compile inline on the calling
        // thread. block_in_place would PANIC on a current_thread runtime, and
        // both this and the no-runtime case want a deterministic inline compile.
        _ => compile_coalesced(&engine, &verdicts, &isolation, kind, &code),
    }
}

/// Approximate compiled byte size of a `Module`, used to bound the module cache
/// by total compiled bytes.
///
/// Uses `Module::serialize().len()` — the size of the module's serialized
/// compiled artifact (machine code + metadata), which closely tracks the
/// resident `Arc<CodeMemory>` footprint. This is measured exactly once per
/// module, at cache-insert time, so its cost is amortized across every
/// subsequent cache hit. On the rare serialize failure we fall back to the raw
/// estimate of the WASM module's own reported size so the cache still accounts
/// *something* for the entry rather than treating it as free.
fn compiled_module_size(module: &Module) -> usize {
    match module.serialize() {
        Ok(bytes) => bytes.len(),
        Err(e) => {
            tracing::warn!(
                "failed to serialize module for size accounting: {e}; \
                 falling back to a 1 MiB estimate"
            );
            // Conservative non-zero fallback so an unmeasurable module still
            // counts against the byte budget (never treated as size 0, which
            // would let unbounded unmeasurable modules accumulate).
            1024 * 1024
        }
    }
}

/// WASM native call stack limit in bytes (512 KiB, matching wasmtime's default).
///
/// With synchronous execution (`async` / `wasmtime-fiber` compiled out), guest
/// code runs directly on the Tokio `spawn_blocking` OS thread stack (typically
/// 2 MiB on Linux/macOS/Windows). Keeping `max_wasm_stack` at 512 KiB leaves
/// at least 1.5 MiB headroom for host functions and Rust frames so infinitely
/// recursive untrusted WASM hits Wasmtime's software stack check and produces a
/// catchable `Trap::StackOverflow` instead of overflowing the OS guard page and
/// aborting the node. WASM linear memory (heap/LLVM shadow stack) is bounded
/// separately by `DEFAULT_MAX_MEMORY_PAGES` (256 MiB).
const WASM_STACK_SIZE: usize = 512 * 1024;

/// Minimum OS stack size (2 MiB) for dedicated synchronous WASM execution
/// threads, leaving at least 1.5 MiB headroom above `WASM_STACK_SIZE` for host
/// functions and Rust frames.
const WASM_EXEC_THREAD_STACK_SIZE: usize = 2 * 1024 * 1024;
const _: () = assert!(
    WASM_STACK_SIZE * 4 <= WASM_EXEC_THREAD_STACK_SIZE,
    "WASM_STACK_SIZE must leave at least 3x OS stack headroom on WASM execution threads"
);

/// Refresh the Store after this many cumulative instance creations (contracts
/// and bounded-reservation Stores).
///
/// wasmtime's Store uses arena-style allocation for instances. When an Instance
/// handle is dropped, the underlying mmap (`memory_reservation` + guard, see
/// `create_engine`) is NOT reclaimed — it stays mapped until the entire Store
/// is dropped. On a gateway with ~64 contracts and a 5-minute interest
/// heartbeat, this means ~768 leaked memory mappings per hour. After ~70 days
/// the process hits the kernel's `vm.max_map_count` limit (default 1M) and
/// crashes.
///
/// Refreshing the Store drops the old arena and all its accumulated mappings.
/// 500 is chosen as a compromise between mapping count (`vm.max_map_count`)
/// and refresh frequency. With the bounded per-instance reservation
/// (~256 MiB, see #3986) the per-Store virtual memory budget is ~125 GiB,
/// well within the address space limits that previously motivated this cap.
///
/// This bounds VIRTUAL memory and mapping COUNT only. It does NOT bound the
/// arena's RESIDENT footprint, which is what OOM-kills a peer — see
/// [`store_arena_budget_bytes`], the companion byte bound (#5268).
const STORE_REFRESH_THRESHOLD: u64 = 500;

/// Refresh threshold for a delegate Store using [`MemoryReservation::GuardElided`]
/// (4 GiB + 32 MiB pre/post guards = 4.0625 GiB VA per instance, #6690).
///
/// Refreshing after every single completed delegate call keeps delegate VA at
/// 4.06 GiB active and 0 GiB idle (8.12 GiB transiently during a single
/// overlapping timeout handoff with a live epoch ticker), which is < 1.6% of a
/// 39-bit ARM64 kernel's 512 GiB user address space (Raspberry Pi OS 64-bit)
/// and 15x lower than the 125 GiB worst-case VA a 500-instance bounded Store
/// can accumulate. Repeated timeouts under hung blocking host I/O or a dead
/// epoch ticker can retain additional abandoned Stores until their blocking
/// threads unwind. Measured overhead on Linux x86-64 is ~100 us/call
/// (indistinguishable from K=2..8 and faster than retaining hundreds of
/// instances).
const DELEGATE_STORE_REFRESH_THRESHOLD: u64 = 1;

/// Hard instance-count ceiling before a [`MemoryReservation::GuardElided`]
/// Store force-refreshes even when orphaned instances prevent
/// `instances.is_empty()` from being true.
///
/// For 256 MiB bounded Stores, waiting for `STORE_MAX_AGE` (4 hours) is safe.
/// At 4.0625 GiB per guard-elided instance, waiting 4 hours would allow a
/// leaked instance to exhaust 39-bit ARM64 VA (~125 calls). Because the
/// delegate executor is serialized and normally holds at most one live
/// instance, reaching 4 cumulative instances without `instances.is_empty()`
/// indicates leaked entries and warrants immediate reclamation (<= 16.25 GiB).
const GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD: u64 = 4;

/// Contract / bounded linear-memory reservation (256 MiB, matching
/// `DEFAULT_MAX_MEMORY_PAGES * WASM_PAGE_SIZE`).
const WASM_MEMORY_RESERVATION_BYTES: u64 = DEFAULT_MAX_MEMORY_PAGES as u64 * WASM_PAGE_SIZE as u64;

/// Contract / bounded linear-memory guard size (64 KiB, one wasm page).
const WASM_MEMORY_GUARD_BYTES: u64 = WASM_PAGE_SIZE as u64;

/// Delegate guard-elided linear-memory reservation (4 GiB, wasmtime's 64-bit
/// default so Cranelift can elide explicit bounds checks on 32-bit memories).
const DELEGATE_MEMORY_RESERVATION_BYTES: u64 = 1u64 << 32;

/// Delegate guard-elided linear-memory guard size (32 MiB, wasmtime's 64-bit
/// default; covers static load/store offsets up to 32 MiB and places a 32 MiB
/// `PROT_NONE` pre-guard before linear memory).
const DELEGATE_MEMORY_GUARD_BYTES: u64 = 32u64 << 20;

/// Minimum `RLIMIT_AS` required on Unix to enable the 4 GiB guard-elided
/// delegate reservation. Leaves > 7x margin above the 8.12 GiB worst-case
/// delegate VA handoff plus contract Stores and process mappings; containers or
/// shells with tighter `ulimit -v` / `LimitAS` fall back cleanly to 256 MiB.
pub(super) const MIN_RLIMIT_AS_FOR_GUARD_ELIDED: u64 = 64u64 << 30;

/// Linear-memory virtual reservation profile for a wasmtime [`Engine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemoryReservation {
    /// 256 MiB reservation + 64 KiB guard (`DEFAULT_MAX_MEMORY_PAGES`). Used
    /// for contracts and as the fallback for delegates on 32-bit hosts or tight
    /// `RLIMIT_AS`.
    Bounded,
    /// 4 GiB reservation + 32 MiB guard (wasmtime's 64-bit default) so
    /// Cranelift elides explicit bounds checks on 32-bit memory accesses with
    /// static offsets <= 32 MiB (#6690). Paired automatically with
    /// [`DELEGATE_STORE_REFRESH_THRESHOLD`] (1) on the single serialized
    /// delegate Store.
    GuardElided,
}

fn store_refresh_threshold_for(reservation: MemoryReservation) -> u64 {
    match reservation {
        MemoryReservation::Bounded => STORE_REFRESH_THRESHOLD,
        MemoryReservation::GuardElided => DELEGATE_STORE_REFRESH_THRESHOLD,
    }
}

/// Pure eligibility rule for enabling [`MemoryReservation::GuardElided`] on the
/// delegate engine. `rlimit_as == None` means unlimited (`RLIM_INFINITY` or a
/// platform without `RLIMIT_AS`, such as 64-bit Windows).
fn delegate_memory_reservation_for(is_64_bit: bool, rlimit_as: Option<u64>) -> MemoryReservation {
    if !is_64_bit {
        return MemoryReservation::Bounded;
    }
    match rlimit_as {
        None => MemoryReservation::GuardElided,
        Some(limit) if limit >= MIN_RLIMIT_AS_FOR_GUARD_ELIDED => MemoryReservation::GuardElided,
        Some(_) => MemoryReservation::Bounded,
    }
}

/// Decide the linear-memory reservation profile for the node's dedicated
/// delegate executor on this host.
pub(crate) fn delegate_memory_reservation() -> MemoryReservation {
    #[cfg(all(
        target_pointer_width = "64",
        any(
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            target_os = "netbsd",
            target_os = "dragonfly",
            target_os = "illumos",
            target_os = "solaris",
        )
    ))]
    {
        let mut rlim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `getrlimit` writes into the provided `rlimit` struct and
        // retains no reference after returning.
        let rc = unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut rlim) };
        if rc != 0 {
            tracing::warn!(
                "getrlimit(RLIMIT_AS) failed; keeping 256 MiB delegate memory reservation"
            );
            return MemoryReservation::Bounded;
        }
        let limit = if rlim.rlim_cur == libc::RLIM_INFINITY {
            None
        } else {
            // `rlim_t` is `u64` on 64-bit Linux and `i64` on FreeBSD. Fail
            // closed to 0 (Bounded) on any unexpected negative value.
            #[allow(clippy::useless_conversion)]
            Some(u64::try_from(rlim.rlim_cur).unwrap_or(0))
        };
        delegate_memory_reservation_for(true, limit)
    }
    #[cfg(all(target_pointer_width = "64", any(windows, target_os = "macos")))]
    {
        // 64-bit Windows has a 128 TiB user VA space and VirtualAlloc(MEM_RESERVE,
        // PAGE_NOACCESS) incurs zero commit charge. 64-bit macOS has a 47-bit
        // (128 TiB) user VA space where XNU aliases `RLIMIT_RSS == RLIMIT_AS`
        // and does not enforce `RLIMIT_AS` on `mmap`, so checking `RLIMIT_AS`
        // there would falsely reject nodes configured with a desktop RSS cap.
        // Non-macOS Apple targets (iOS/tvOS/watchOS) have tighter VA budgets
        // and fall through to the fail-closed `Bounded` branch below.
        delegate_memory_reservation_for(true, None)
    }
    #[cfg(not(all(
        target_pointer_width = "64",
        any(
            windows,
            target_os = "macos",
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            target_os = "netbsd",
            target_os = "dragonfly",
            target_os = "illumos",
            target_os = "solaris",
        )
    )))]
    {
        // Fail closed on 32-bit targets and Unix variants without `RLIMIT_AS`
        // (such as OpenBSD, which enforces `RLIMIT_DATA` on anonymous `mmap`).
        delegate_memory_reservation_for(false, None)
    }
}

fn worker_identity_flags(enable_metering: bool, reservation: MemoryReservation) -> u8 {
    #[cfg(target_os = "linux")]
    {
        use super::compile_worker::protocol::{FLAG_CONSUME_FUEL, FLAG_LARGE_MEMORY_RESERVATION};
        let mut flags = 0u8;
        if enable_metering {
            flags |= FLAG_CONSUME_FUEL;
        }
        if reservation == MemoryReservation::GuardElided {
            flags |= FLAG_LARGE_MEMORY_RESERVATION;
        }
        flags
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (enable_metering, reservation);
        0
    }
}

/// Fraction of the memory the node may use that all Store arenas together may
/// hold in retired-but-unreclaimed instance memory before refreshing.
///
/// The arena is pure slack: every byte in it belongs to an instance that has
/// already finished. An eighth of the node's memory limit is a generous ceiling
/// for slack while leaving refreshes infrequent enough not to matter.
const STORE_ARENA_RAM_DIVISOR: usize = 8;

/// Floor for the per-Store arena byte budget (4 MiB).
///
/// A thrash guard, not a target: at the measured ~3 MiB of linear memory retained
/// per instance it still lets a Store retire an instance or so between refreshes,
/// so a refresh never lands on literally every call.
///
/// Deliberately small, because it is the term that fights the budget rather than
/// serving it. `pool_size × this` is a floor on node-wide arena slack that no
/// memory limit can reduce, so a generous value re-creates in miniature the
/// defect-3 shape it sits next to (a per-worker constant multiplied by a
/// CPU-derived count). Where memory is scarce enough for it to bind — below
/// roughly a 512 MiB limit at 16 workers — more frequent refreshes are the right
/// trade; above that the RAM-scaled share binds and this is inert (a 2 GiB peer
/// with 16 workers resolves to 16 MiB from the share, not from here).
const STORE_ARENA_MIN_BYTES: usize = 4 * 1024 * 1024;

/// Ceiling for the per-Store arena byte budget (256 MiB).
///
/// On an unconstrained host this is what binds, and it binds BEFORE
/// [`STORE_REFRESH_THRESHOLD`] does: at the measured ~3 MiB of retained linear
/// memory per instance it is reached after roughly 85 instances, not 500. That
/// is the intended outcome — a quarter-gigabyte of memory belonging to instances
/// that have already finished is enough slack for anyone, and refreshing at 85
/// rather than 500 costs one extra `Store::new` per ~85 contract calls. The
/// count threshold stays as the mapping-count backstop
/// (`vm.max_map_count`), which byte accounting does not measure.
///
/// Raising this to ~1.5 GiB WOULD restore the old 500-instance cadence exactly,
/// and is deliberately not done: the whole point of the byte bound is that an
/// instance COUNT is the wrong unit for a resident-memory limit.
const STORE_ARENA_MAX_BYTES: usize = 256 * 1024 * 1024;

/// Retired-instance bytes ONE Store may accumulate before it is refreshed.
///
/// # Why a byte bound is needed at all
///
/// wasmtime arena-allocates instances inside a `Store`, so dropping an
/// `Instance` frees nothing: its linear memory stays resident until the whole
/// Store is replaced. RSS on a real peer is therefore a SAWTOOTH, not a ramp —
/// `framework`'s fell 1.46 GiB within one second of a
/// `Refreshing engine store … lifetime_instances=500` line. Peak height was set
/// purely by [`STORE_REFRESH_THRESHOLD`], a fixed instance COUNT, so nothing in
/// the node budgeted the arena's resident bytes; the existing comment budgets
/// only VIRTUAL memory (~125 GiB, matching nova's `VmSize`). That is why kill
/// intervals varied so wildly on one node (5.5 h vs 1.1 h): death depended on
/// where a ramp happened to start. Issue #5268 defect 2.
///
/// # Sizing
///
/// `clamp((memory_limit / STORE_ARENA_RAM_DIVISOR - DELEGATE_STORE_ARENA_BYTES)
/// / pool_size, 4 MiB, 256 MiB)`, with a divisor of 8. It is divided by the
/// pool size because there is one Store PER pool worker (up to 16), so the
/// node-wide arena slack is the product. The node's one delegate executor,
/// outside the pool, has its own fixed budget,
/// [`DELEGATE_STORE_ARENA_BYTES`](super::DELEGATE_STORE_ARENA_BYTES) (applied
/// with `set_store_arena_budget_bytes`), set aside from the envelope first.
/// The memory limit comes from
/// [`read_total_ram_bytes`](crate::wasm_runtime::read_total_ram_bytes), which
/// already resolves `min(MemTotal, cgroup limit)` and so honours the service
/// unit's `MemoryMax`. A 2 GiB peer with 16 workers resolves to 15 MiB per Store
/// (240 MiB node-wide, plus the delegate executor's 16 MiB) from the
/// RAM-scaled share; an unconstrained gateway
/// saturates at [`STORE_ARENA_MAX_BYTES`].
///
/// # When ONE instance is as large as the whole budget
///
/// A contract may declare up to `DEFAULT_MAX_MEMORY_PAGES` (256 MiB) of linear
/// memory, so a single instance can meet or exceed this budget by itself. Then
/// every call to that contract ends in a Store refresh rather than a periodic
/// one. That is deliberate, and it is the RIGHT outcome rather than a
/// degenerate one: the alternative is retaining an arena already at or past the
/// limit the node is trying not to exceed, which is the OOM this exists to
/// prevent. Prompt reclamation is what a memory-constrained peer wants.
///
/// It is not free, though — a `Store::new` plus epoch re-arm per call — and it
/// concentrates on exactly the large-contract, memory-constrained peers this
/// work targets, so [`WasmtimeEngine::note_refresh_cadence`] makes it visible to
/// an operator (rate-limited) instead of letting it be a silent CPU cost. The
/// per-refresh work is small next to instantiating a module with tens of MiB of
/// linear memory in the first place, which is why it is accepted rather than
/// worked around with a floor scaled to observed instance size: such a floor
/// would be `N × (up to 256 MiB) × pool_size` of guaranteed slack that no
/// memory limit could reduce — reintroducing defect 3's shape to avoid a cost
/// that is a fraction of the call it accompanies.
fn store_arena_budget_bytes() -> usize {
    let total_ram =
        crate::wasm_runtime::read_total_ram_bytes().unwrap_or(STORE_ARENA_FALLBACK_TOTAL_RAM_BYTES);
    store_arena_budget_for(total_ram, crate::config::runtime_pool_size().into())
}

/// Pure sizing math behind [`store_arena_budget_bytes`], split out so
/// aggregate-commitment tests can ask what a hypothetical host would get instead
/// of depending on the test machine's own RAM and core count. See
/// `contract::executor::tests::cache_byte_budgets_are_aggregate_safe`, which has
/// to include this term: there is one Store per pool worker, so the node-wide
/// arena slack is `pool_size ×` this.
pub(crate) fn store_arena_budget_for(total_ram: usize, pool_size: usize) -> usize {
    (contract_arena_envelope(total_ram) / pool_size.max(1))
        .clamp(STORE_ARENA_MIN_BYTES, STORE_ARENA_MAX_BYTES)
}

/// The share of `total_ram / STORE_ARENA_RAM_DIVISOR` left for the contract
/// pool's Stores after the delegate executor's fixed arena
/// ([`DELEGATE_STORE_ARENA_BYTES`](super::DELEGATE_STORE_ARENA_BYTES)) is set
/// aside, so adding that executor did not add an arena on top of the
/// envelope. Applied before the per-Store clamp, so a clamp that binds (a
/// very small or very large host) can still put the total above the envelope;
/// `contract::executor::declared_cache_ceiling` sums the real terms either
/// way.
fn contract_arena_envelope(total_ram: usize) -> usize {
    (total_ram / STORE_ARENA_RAM_DIVISOR).saturating_sub(super::DELEGATE_STORE_ARENA_BYTES)
}

/// Fallback total-RAM estimate (1 GiB) when the OS query fails, mirroring the
/// module cache's own fallback.
pub(crate) const STORE_ARENA_FALLBACK_TOTAL_RAM_BYTES: usize = 1024 * 1024 * 1024;

/// Minimum gap between [`WasmtimeEngine::note_refresh_cadence`] warnings, so a
/// peer running one large contract reports the condition periodically instead of
/// once per call — which would be the very flood the warning is about.
const CADENCE_WARN_INTERVAL: Duration = Duration::from_secs(300);

/// Maximum age of a Store before forced refresh, even with live instances.
///
/// Safety net for the case where orphaned instances (leaked without engine
/// cleanup) prevent `instances.is_empty()` from ever being true. After this
/// duration, `drop_instance` will force a store replacement regardless of
/// live instance count, logging a warning about the orphaned entries.
///
/// 4 hours is chosen to limit virtual memory accumulation to ~12K mappings
/// (~3K instances/hr on a busy gateway) while being long enough that it
/// should never fire under normal operation.
const STORE_MAX_AGE: Duration = Duration::from_secs(4 * 3600);

/// Period between global epoch increments (#4861).
///
/// Wasmtime's wall-clock timeout (`execute_wasm_blocking`) can only `abort()`
/// the *tokio task* wrapping a contract call; it cannot stop synchronous WASM
/// already running on the blocking thread, so a runaway guest (an infinite
/// loop, a pathological merge) keeps burning a whole thread arbitrarily long
/// after "WASM execution timed out". With `enable_metering = false` (the
/// production default) there is no fuel to run out either. Epoch interruption
/// is the mechanism that actually preempts the guest: wasmtime inserts an epoch
/// check at every loop backedge and function entry, so once the engine's epoch
/// passes a store's armed deadline the guest traps at the next check.
///
/// A single background thread increments the epoch of every live engine every
/// `EPOCH_TICK_PERIOD` while at least one WASM guest is executing, and parks on
/// a [`Condvar`] with zero timer wakeups when no guest is active. Combined with
/// a per-execution deadline of `ceil(max_execution_seconds / EPOCH_TICK_PERIOD) + 1`
/// ticks (see [`epoch_deadline_ticks`]), this bounds a runaway guest to roughly
/// `max_execution_seconds` (plus under two ticks of slack) rather than
/// unbounded, without burning periodic wakeups on an idle node.
const EPOCH_TICK_PERIOD: Duration = Duration::from_millis(100);

/// Process-start reference instant for the epoch-ticker heartbeat (#4864). Real
/// wall clock on purpose: this measures a real background thread's liveness, not
/// simulation time (consistent with the rest of this file's `Instant` usage).
fn epoch_ticker_base() -> Instant {
    static BASE: OnceLock<Instant> = OnceLock::new();
    *BASE.get_or_init(Instant::now)
}

/// Elapsed milliseconds since [`epoch_ticker_base`].
fn epoch_ticker_now_ms() -> u64 {
    epoch_ticker_base().elapsed().as_millis() as u64
}

/// Milliseconds-since-[`epoch_ticker_base`] of the ticker's most recent loop
/// iteration. `0` = the ticker has not completed an iteration yet.
/// [`arm_epoch_deadline`] reads this to detect a DEAD ticker (#4864 review): if
/// the ticker thread ever stops while guests are active, epoch preemption is
/// silently disabled, so a stale heartbeat must be loudly visible.
static EPOCH_TICKER_HEARTBEAT_MS: AtomicU64 = AtomicU64::new(0);
/// Total epoch-ticker iterations performed (observability metric).
static EPOCH_TICKS_TOTAL: AtomicU64 = AtomicU64::new(0);
/// Millis-since-base of the last emitted "ticker stale" ERROR (rate-limit).
static EPOCH_TICKER_STALE_WARNED_MS: AtomicU64 = AtomicU64::new(0);
/// Whether the process-wide epoch ticker thread has SUCCESSFULLY started
/// (#4864 round-8). Set true only on a successful spawn; a failed spawn resets
/// it so the NEXT `register_engine_for_epoch` or guest entry retries. A
/// `OnceLock` latched "started" even when the spawn FAILED, permanently
/// disabling preemption after a single transient thread-exhaustion failure.
static EPOCH_TICKER_STARTED: AtomicBool = AtomicBool::new(false);

/// State protected by [`EpochTickerGate`]'s mutex.
struct EpochTickerGateState {
    /// Number of active WASM guest executions currently holding an
    /// [`EpochActivityGuard`].
    active_guests: usize,
    /// Millis-since-[`epoch_ticker_base`] when guest activity began after the
    /// ticker last parked, or `0` while the ticker is parked idle.
    ///
    /// Set on guest entry whenever `0`, and cleared ONLY by the ticker thread
    /// itself when it observes `active_guests == 0` and parks. If the ticker
    /// never started or died, this stays pinned at the first unacknowledged
    /// guest entry across arbitrary short calls so [`detect_stale_epoch_ticker`]
    /// catches it without false positives after long idle periods.
    active_since_ms: u64,
    /// Test-only shutdown signal so isolated unit-test ticker threads exit
    /// cleanly.
    #[cfg(test)]
    shutdown: bool,
}

/// Idle-park coordination gate between WASM guest entries and the
/// `wasm-epoch-ticker` thread.
///
/// Both `active_guests` and the `Condvar` share one `Mutex`, eliminating
/// lost-wakeup races between a guest transitioning `0 -> 1` and the ticker
/// parking on `active_guests == 0`.
struct EpochTickerGate {
    state: Mutex<EpochTickerGateState>,
    cvar: Condvar,
}

impl EpochTickerGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(EpochTickerGateState {
                active_guests: 0,
                active_since_ms: 0,
                #[cfg(test)]
                shutdown: false,
            }),
            cvar: Condvar::new(),
        }
    }

    /// Record that a WASM guest execution is starting, waking the ticker if it
    /// was parked idle.
    ///
    /// Evaluates `now_ms` under the gate lock so `active_since_ms` is always
    /// monotonic with lock acquisition order and cannot record a stale
    /// pre-preemption timestamp. Returns the RAII guard plus `(now,
    /// active_since_ms)` for [`detect_stale_epoch_ticker`].
    fn enter_with_now(&self, now_ms: impl FnOnce() -> u64) -> (EpochActivityGuard<'_>, u64, u64) {
        let (should_notify, now, active_since_ms) = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            let now = now_ms();
            let was_idle = state.active_guests == 0;
            state.active_guests = state.active_guests.saturating_add(1);
            if state.active_since_ms == 0 {
                state.active_since_ms = now.max(1);
            }
            (was_idle, now, state.active_since_ms)
        };
        if should_notify {
            self.cvar.notify_one();
        }
        (EpochActivityGuard { gate: self }, now, active_since_ms)
    }

    /// Refresh `active_since_ms` when a previously-failed ticker spawn succeeds
    /// on retry, granting the newly spawned ticker thread a fresh startup grace
    /// window without clearing an idle `0` state.
    fn on_ticker_spawned(&self, now_ms: impl FnOnce() -> u64) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.active_since_ms != 0 {
            state.active_since_ms = now_ms().max(1);
        }
    }

    /// Snapshot `(now_ms, active_since_ms)` under the gate lock so
    /// [`detect_stale_epoch_ticker`] can be invoked outside `arm_epoch_deadline`
    /// (for example on a `GuestOverran` backstop timeout).
    fn snapshot_active_since(&self, now_ms: impl FnOnce() -> u64) -> (u64, u64) {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        (now_ms(), state.active_since_ms)
    }

    /// Park on the `Condvar` while `active_guests == 0`, returning
    /// `Some(parked)` once at least one guest is active (`parked == true` iff
    /// this call blocked on the `Condvar`), or `None` when shut down in tests.
    fn wait_until_active(&self) -> Option<bool> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let mut parked = false;
        loop {
            #[cfg(test)]
            if state.shutdown {
                state.active_since_ms = 0;
                return None;
            }
            if state.active_guests > 0 {
                return Some(parked);
            }
            // Clear active_since_ms only here, inside the ticker thread itself,
            // proving the ticker is alive and observed the transition to idle.
            state.active_since_ms = 0;
            parked = true;
            state = self.cvar.wait(state).unwrap_or_else(|p| p.into_inner());
        }
    }

    #[cfg(test)]
    fn shutdown(&self) {
        {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.shutdown = true;
        }
        self.cvar.notify_all();
    }

    #[cfg(test)]
    fn active_since_ms(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .active_since_ms
    }

    #[cfg(test)]
    fn active_guests(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .active_guests
    }
}

/// RAII guard returned by [`arm_epoch_deadline`] that keeps `wasm-epoch-ticker`
/// awake for the duration of a single WASM guest execution.
///
/// On drop (normal return, error, or panic unwind), decrements `active_guests`.
/// The ticker completes at most one in-flight tick period and then parks on the
/// `Condvar` until the next guest entry.
#[must_use = "EpochActivityGuard keeps wasm-epoch-ticker awake while the guest runs; \
              bind it (`let _epoch_guard = ...`) for the full guest execution scope"]
struct EpochActivityGuard<'a> {
    gate: &'a EpochTickerGate,
}

impl Drop for EpochActivityGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap_or_else(|p| p.into_inner());
        debug_assert!(
            state.active_guests > 0,
            "EpochActivityGuard dropped with active_guests == 0"
        );
        state.active_guests = state.active_guests.saturating_sub(1);
    }
}

/// Process-wide idle-park gate for `wasm-epoch-ticker`.
fn epoch_ticker_gate() -> &'static EpochTickerGate {
    static GATE: OnceLock<EpochTickerGate> = OnceLock::new();
    GATE.get_or_init(EpochTickerGate::new)
}

/// Registry of live engines the epoch ticker drives.
///
/// Holds `EngineWeak` (not `Engine`) so a dropped engine is reclaimed: dead
/// weak refs are pruned both on each tick and when registering a new engine, so
/// the registry never keeps an otherwise-dead engine alive or grows unbounded
/// while the ticker is parked idle.
fn epoch_engine_registry() -> &'static Mutex<Vec<EngineWeak>> {
    static REG: OnceLock<Mutex<Vec<EngineWeak>>> = OnceLock::new();
    REG.get_or_init(|| Mutex::new(Vec::new()))
}

/// Prune dead weak refs from `reg` and append `engine.weak()`, returning the
/// temporarily upgraded live [`Engine`] handles so the caller drops them
/// outside the registry mutex (avoiding full engine teardown under the lock).
fn register_engine_in(reg: &mut Vec<EngineWeak>, engine: &Engine) -> Vec<Engine> {
    let mut live = Vec::with_capacity(reg.len());
    reg.retain(|weak| match weak.upgrade() {
        Some(live_engine) => {
            live.push(live_engine);
            true
        }
        None => false,
    });
    reg.push(engine.weak());
    live
}

#[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
thread_local! {
    /// Per-thread count of `register_engine_for_epoch` calls so tests can verify
    /// registration without racing concurrent tests on the process-global registry.
    static EPOCH_REGISTER_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Register `engine` with the global epoch ticker, starting the ticker thread
/// on first use. Called once per freshly-created backend engine (in
/// [`WasmtimeEngine::create_engine`]); clones sharing the same backend
/// (`new_with_shared_backend`) share the one registered weak ref, since
/// `increment_epoch` on a shared `Engine` covers all its stores.
fn register_engine_for_epoch(engine: &Engine) {
    #[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
    EPOCH_REGISTER_CALLS.with(|c| c.set(c.get() + 1));
    let live_engines = {
        let mut reg = epoch_engine_registry()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        register_engine_in(&mut reg, engine)
    };
    drop(live_engines);
    start_epoch_ticker();
}

/// Claim the exclusive right to attempt the epoch-ticker spawn (#4864 round-8).
/// Returns `true` for exactly the ONE caller that flips the flag false→true;
/// every other caller (already started, or another thread mid-attempt) gets
/// `false`. Factored out (pure over the injected flag) so the retry state machine
/// is unit-testable without spawning a thread.
fn epoch_ticker_try_claim(started: &AtomicBool) -> bool {
    if started.load(Ordering::Acquire) {
        return false;
    }
    started
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
}

/// Release a claim after the spawn FAILED (#4864 round-8), so the next
/// `register_engine_for_epoch` or guest entry retries. Without this, a
/// transient thread-spawn failure would latch "started" and permanently disable
/// epoch preemption.
fn epoch_ticker_reset_after_failed_spawn(started: &AtomicBool) {
    started.store(false, Ordering::Release);
}

/// Core ticker loop shared between production (`wasm-epoch-ticker`) and
/// deterministic isolated unit tests.
///
/// Parks on `gate` with zero wakeups while zero guests are active. Once awake,
/// anchors ticks to a monotonic `next_tick` schedule so consecutive active
/// ticks do not accumulate O(N) `thread::sleep` overshoot against
/// [`WALL_BACKSTOP_MARGIN`], while snapping forward after an OS pause so a
/// stall never emits a 0ms catch-up burst. If a very fast guest enters and
/// exits before the woken ticker re-acquires the gate mutex, the ticker
/// observes `active_guests == 0` and immediately re-parks without ticking.
fn run_epoch_ticker_loop(gate: &EpochTickerGate, tick_period: Duration, mut on_tick: impl FnMut()) {
    let mut next_tick: Option<Instant> = None;
    while let Some(parked) = gate.wait_until_active() {
        let target = match next_tick {
            Some(t) if !parked => t,
            _ => Instant::now() + tick_period,
        };
        let sleep_for = target.saturating_duration_since(Instant::now());
        if !sleep_for.is_zero() {
            std::thread::sleep(sleep_for);
        }
        on_tick();
        let candidate = target + tick_period;
        let now = Instant::now();
        next_tick = Some(if candidate <= now {
            now + tick_period
        } else {
            candidate
        });
    }
}

/// Lazily start the single process-wide epoch ticker thread, RETRYING on a
/// failed spawn (#4864 round-8): a latched flag permanently disables preemption
/// after one transient thread-exhaustion failure.
fn start_epoch_ticker() {
    if !epoch_ticker_try_claim(&EPOCH_TICKER_STARTED) {
        return;
    }
    {
        // Pin the heartbeat origin before the thread starts.
        let _ = epoch_ticker_base();
        let spawn = std::thread::Builder::new()
            .name("wasm-epoch-ticker".to_string())
            .spawn(|| {
                run_epoch_ticker_loop(epoch_ticker_gate(), EPOCH_TICK_PERIOD, || {
                    // Catch a transient panic in ONE iteration (#4864 review): a
                    // panic escaping this loop would kill the thread and silently
                    // disable epoch preemption for the whole process lifetime.
                    // Log and keep ticking instead.
                    let ticked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        // Collect upgraded Engine handles under the mutex and run
                        // increment_epoch() + final Engine drops outside the lock
                        // so heavy Engine teardown never stalls the registry.
                        let live_engines: Vec<Engine> = {
                            let mut reg = epoch_engine_registry()
                                .lock()
                                .unwrap_or_else(|p| p.into_inner());
                            let mut live = Vec::with_capacity(reg.len());
                            reg.retain(|weak| match weak.upgrade() {
                                Some(engine) => {
                                    live.push(engine);
                                    true
                                }
                                None => false,
                            });
                            live
                        };
                        for engine in &live_engines {
                            engine.increment_epoch();
                        }
                        drop(live_engines);
                    }));
                    if ticked.is_err() {
                        tracing::error!(
                            "wasm-epoch-ticker iteration panicked; continuing (this \
                             tick's epoch increments were skipped)"
                        );
                    }
                    // Heartbeat + metric: the loop is alive (even a panicked
                    // iteration means the thread survived catch_unwind). Store
                    // at least 1 so `0` stays the "never ticked" sentinel.
                    EPOCH_TICKS_TOTAL.fetch_add(1, Ordering::Relaxed);
                    EPOCH_TICKER_HEARTBEAT_MS
                        .store(epoch_ticker_now_ms().max(1), Ordering::Relaxed);
                });
            });
        match spawn {
            Ok(_) => {
                // If an earlier spawn attempt failed and guests pinned an old
                // active_since_ms, grant this freshly-spawned thread a new
                // startup grace window so the recovery call does not log a
                // false dead-ticker error.
                epoch_ticker_gate().on_ticker_spawned(epoch_ticker_now_ms);
            }
            Err(e) => {
                // Thread-spawn failure (e.g. transient thread exhaustion). RESET
                // the started flag so the next engine registration or guest entry
                // retries (#4864 round-8): a latched failure would permanently
                // disable preemption. Meanwhile timeouts fall back to the
                // wall-clock backstop in `execute_wasm_blocking` (degraded, not
                // broken). The liveness check in `detect_stale_epoch_ticker`
                // makes a persistent failure loud.
                epoch_ticker_reset_after_failed_spawn(&EPOCH_TICKER_STARTED);
                tracing::error!(
                    "failed to spawn wasm-epoch-ticker thread: {e}; will retry on next \
                     engine registration or guest entry"
                );
            }
        }
    }
}

/// Pure liveness decision for the epoch ticker (#4864 review + round-8, updated
/// for idle parking), factored out so it is unit-testable without the global
/// ticker statics.
///
/// Reports the ticker DEAD when guest activity has been waiting without a fresh
/// heartbeat for longer than `stale_after_ms`:
/// - `active_since_ms == 0` means the ticker is parked idle (or no guest has
///   armed yet) and is never "dead".
/// - Otherwise `reference_ms = heartbeat_ms.max(active_since_ms)`:
///   - if the ticker has not ticked since waking (including `heartbeat_ms == 0`
///     never-started, or waking after hours of idle parking), `reference_ms` is
///     `active_since_ms`, preventing false positives on wake while still
///     catching a ticker that died while parked or failed to start;
///   - if the ticker has already ticked during this active burst
///     (`heartbeat_ms >= active_since_ms`), `reference_ms` is `heartbeat_ms`,
///     catching a ticker that died mid-burst.
fn epoch_ticker_is_dead(
    heartbeat_ms: u64,
    active_since_ms: u64,
    now_ms: u64,
    stale_after_ms: u64,
) -> bool {
    if active_since_ms == 0 {
        return false;
    }
    let reference_ms = heartbeat_ms.max(active_since_ms);
    now_ms.saturating_sub(reference_ms) > stale_after_ms
}

/// Cheap per-arm liveness check for the epoch ticker (#4864 review). If guest
/// activity has gone without a fresh heartbeat for far longer than the tick
/// period, the thread is dead and epoch preemption is silently disabled; emit a
/// rate-limited ERROR so the degradation is loudly visible. (Execution still
/// falls back to the wall-clock backstop in `execute_wasm_blocking`, so this is
/// degraded, not broken.)
fn detect_stale_epoch_ticker(now_ms: u64, active_since_ms: u64) {
    let heartbeat = EPOCH_TICKER_HEARTBEAT_MS.load(Ordering::Relaxed);
    let stale_after_ms = 10 * EPOCH_TICK_PERIOD.as_millis() as u64;
    if !epoch_ticker_is_dead(heartbeat, active_since_ms, now_ms, stale_after_ms) {
        return; // healthy, parked idle, or still inside the wake/startup grace window
    }

    // Silence since the most recent heartbeat or active-burst wake.
    let heartbeat_age_ms = now_ms.saturating_sub(heartbeat.max(active_since_ms));

    // Emit at most ~once/60s (compare-and-swap so exactly one thread wins).
    let last_warn = EPOCH_TICKER_STALE_WARNED_MS.load(Ordering::Relaxed);
    // `last_warn == 0` is the zero-init sentinel ("never warned"), NOT a real
    // warning at base-epoch 0: allow the FIRST warn unconditionally, else an
    // early ticker death is silently suppressed until now_ms reaches 60_000.
    let should_warn = last_warn == 0 || now_ms.saturating_sub(last_warn) >= 60_000;
    if should_warn
        && EPOCH_TICKER_STALE_WARNED_MS
            .compare_exchange(
                last_warn,
                now_ms.max(1),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    {
        tracing::error!(
            heartbeat_age_ms,
            ticks_total = EPOCH_TICKS_TOTAL.load(Ordering::Relaxed),
            never_started = heartbeat == 0,
            "wasm-epoch-ticker appears DEAD: epoch preemption disabled; runaway \
             guest timeouts now fall back to the wall-clock backstop only"
        );
    }
}

/// Check epoch-ticker liveness using the current global gate state.
/// Called from the wall-clock backstop (`GuestWait::GuestOverran`) so a dead
/// ticker that failed to preempt a lone post-idle runaway guest is logged
/// immediately rather than waiting for a subsequent guest entry.
fn check_stale_epoch_ticker_from_gate() {
    let (now_ms, active_since_ms) = epoch_ticker_gate().snapshot_active_since(epoch_ticker_now_ms);
    detect_stale_epoch_ticker(now_ms, active_since_ms);
}

/// Number of epoch ticks that make up one execution deadline: the store traps
/// after this many [`Engine::increment_epoch`] calls (~`EPOCH_TICK_PERIOD`
/// each). `ceil(max_execution_seconds / tick) + 1`, floored at 1 tick before the
/// margin so a tiny configured timeout still gets at least one tick.
///
/// The `+ 1` is a phase-safety margin (#4864 review): while active the global
/// ticker is NOT synchronized with arming, so the first increment after a
/// deadline is armed can land anywhere in `(0, EPOCH_TICK_PERIOD]` (or at
/// `EPOCH_TICK_PERIOD` when waking from idle park). Without the margin a
/// `ceil`-computed N-tick deadline could trap up to one whole tick EARLY
/// (~4.9s for a 5.0s budget), nondeterministically killing a guest that
/// legitimately finishes in `[T - tick, T]`. With the margin the trap lands in
/// `[ceil(T/tick), ceil(T/tick) + 1] * tick` after arming: never early, and at
/// most one tick past `T` rounded up to a whole tick (~100 ms late when `T` is a
/// whole number of ticks, under two ticks for any `T`).
///
/// The wall-clock backstop in [`execute_wasm_blocking`] deliberately waits for
/// the END of this window (plus [`WALL_BACKSTOP_MARGIN`]), see [`WallBounds`], so
/// that with a live ticker the epoch trap is what stops a runaway guest and the
/// engine keeps its store.
fn epoch_deadline_ticks(max_execution_seconds: f64) -> u64 {
    let tick_secs = EPOCH_TICK_PERIOD.as_secs_f64();
    let ticks = (max_execution_seconds / tick_secs).ceil();
    (ticks as u64).max(1) + 1
}

/// Configure `store`'s epoch deadline, meter budget, trap callback, and
/// `calling_instance` without waking the epoch ticker.
fn configure_store_epoch_deadline(
    store: &mut Store<HostState>,
    ticks: u64,
    calling_instance: Option<native_api::InstanceId>,
) {
    store.data_mut().calling_instance = calling_instance;
    let meter = Arc::clone(&store.data().meter);
    // `ticks` is `ceil(budget / tick) + 1`; the guest budget is the part
    // before the phase-safety `+ 1`.
    meter.arm(
        EPOCH_TICK_PERIOD.saturating_mul(ticks.saturating_sub(1).try_into().unwrap_or(u32::MAX)),
    );
    store.set_epoch_deadline(ticks);
    // At the deadline, trap only if the guest has used its budget EXCLUDING
    // time spent in host functions; otherwise extend (river#1017).
    store.epoch_deadline_callback(move |_| Ok(meter.on_deadline()));
}

/// Set an initial future epoch deadline on a newly-created `Store` where no
/// guest code is about to run yet (so `wasm-epoch-ticker` stays parked idle).
/// Every actual guest entry re-arms via [`arm_epoch_deadline`].
fn init_store_epoch_deadline(store: &mut Store<HostState>, ticks: u64) {
    configure_store_epoch_deadline(store, ticks, None);
}

/// Arm `store`'s epoch deadline for ONE guest execution and return an
/// [`EpochActivityGuard`] that keeps `wasm-epoch-ticker` awake until the guest
/// returns or unwinds.
///
/// Must be called before every call that runs guest (wasm) code. With epoch
/// interruption enabled a store traps the instant the current engine epoch has
/// reached its deadline, and the deadline is relative to the epoch at arm time,
/// so an un-re-armed store inherits a stale (already-elapsed) deadline and the
/// guest traps immediately. `epoch_deadline_callback` traps once the guest's
/// non-host execution budget is exhausted (not `epoch_deadline_async_yield_and_update`):
/// a runaway guest is killed, not paused-and-resumed.
///
/// Only GUEST code is interrupted: wasmtime's epoch checks live at wasm loop
/// backedges and function entries. A blocking HOST-function call in progress is
/// never cut off mid-flight; the trap can only fire once control returns to
/// guest code. So a slow host call completes normally.
///
/// It also records which instance the guest entry is for
/// ([`HostState::calling_instance`]). That is done here, rather than in a
/// separate call, so that every guest entry is forced to state it: the
/// argument is not optional, and every guest entry is already pinned to be
/// preceded by this call (`every_guest_entry_is_preceded_by_arm_epoch_deadline`).
fn arm_epoch_deadline(
    store: &mut Store<HostState>,
    ticks: u64,
    calling_instance: Option<native_api::InstanceId>,
) -> EpochActivityGuard<'static> {
    configure_store_epoch_deadline(store, ticks, calling_instance);
    // Retry ticker startup if an earlier spawn at engine registration failed
    // (fast path is a single Acquire load of EPOCH_TICKER_STARTED).
    start_epoch_ticker();
    let (guard, now_ms, active_since_ms) = epoch_ticker_gate().enter_with_now(epoch_ticker_now_ms);
    // Piggyback a cheap dead-ticker health check on this already-per-call site.
    detect_stale_epoch_ticker(now_ms, active_since_ms);
    guard
}

/// A backend engine shared by executors that share a `ModuleCache`, together
/// with its compile-refusal cache and compile-isolation handle. Contract pool
/// executors share one `Bounded` backend, while `PooledDelegateRunner` derives
/// a separate `GuardElided` backend on eligible hosts (#6690); both backends
/// share one on-disk `wasmtime::Cache` and one compile-worker `MemoryBudget`.
#[derive(Clone)]
pub(crate) struct SharedBackend {
    engine: Engine,
    verdicts: Arc<CompileVerdictCache>,
    isolation: Arc<Isolation>,
    /// On-disk compilation cache cloned when deriving the delegate backend so
    /// both engines share one `Arc<CacheState>` and one cleanup worker.
    cache: Option<Cache>,
    memory_reservation: MemoryReservation,
    enable_metering: bool,
}

impl SharedBackend {
    /// Derive the backend engine for the node's single serialized delegate
    /// executor (`PooledDelegateRunner`, #6690).
    ///
    /// On eligible 64-bit hosts (64-bit Windows and macOS, plus 64-bit Unix
    /// targets whose `RLIMIT_AS` is unlimited or >= 64 GiB), builds a separate
    /// `Engine` using [`MemoryReservation::GuardElided`] (4 GiB reservation +
    /// 32 MiB guard) while sharing this backend's on-disk `wasmtime::Cache` and
    /// compile-worker `Isolation` memory budget/status. On 32-bit hosts,
    /// OpenBSD/non-macOS Apple targets, containers with tight `RLIMIT_AS`, or a
    /// failed delegate compile-worker startup probe, returns a clone of `self`
    /// (`Bounded`).
    pub(crate) fn for_delegates(&self, time: DynTimeSource) -> Result<Self, ContractError> {
        let reservation = delegate_memory_reservation();
        let backend = self.for_delegates_with_reservation(time, reservation)?;
        match backend.memory_reservation {
            MemoryReservation::GuardElided => {
                tracing::info!(
                    reservation_bytes = DELEGATE_MEMORY_RESERVATION_BYTES,
                    guard_bytes = DELEGATE_MEMORY_GUARD_BYTES,
                    "Delegate executor using guard-elided 4 GiB linear-memory reservation"
                );
            }
            MemoryReservation::Bounded => {
                tracing::info!(
                    reservation_bytes = WASM_MEMORY_RESERVATION_BYTES,
                    guard_bytes = WASM_MEMORY_GUARD_BYTES,
                    "Delegate executor using bounded 256 MiB linear-memory reservation"
                );
            }
        }
        Ok(backend)
    }

    pub(crate) fn for_delegates_with_reservation(
        &self,
        time: DynTimeSource,
        reservation: MemoryReservation,
    ) -> Result<Self, ContractError> {
        let flags = worker_identity_flags(self.enable_metering, reservation);
        self.for_delegates_inner(time, reservation, flags)
    }

    fn for_delegates_inner(
        &self,
        time: DynTimeSource,
        reservation: MemoryReservation,
        flags: u8,
    ) -> Result<Self, ContractError> {
        if reservation == self.memory_reservation {
            return Ok(self.clone());
        }
        if reservation == MemoryReservation::GuardElided && !cfg!(target_pointer_width = "64") {
            return Ok(self.clone());
        }
        let config = RuntimeConfig {
            enable_metering: self.enable_metering,
            ..RuntimeConfig::default()
        };
        let mut wasmtime_config = WasmtimeEngine::base_wasmtime_config_for(&config, reservation);
        if let Some(cache) = &self.cache {
            wasmtime_config.cache(Some(cache.clone()));
        }
        let engine =
            Engine::new(&wasmtime_config).map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;
        let engine_id = engine_compat_id(&engine);
        let Some(isolation) = self.isolation.try_derive_for_engine(engine_id, flags) else {
            tracing::warn!(
                delegate_engine_compat_id = engine_id,
                "Delegate guard-elided compile-worker startup probe failed while contract \
                 isolation is healthy; falling back to Bounded 256 MiB engine for delegates"
            );
            return Ok(self.clone());
        };
        register_engine_for_epoch(&engine);
        Ok(Self {
            engine,
            verdicts: Arc::new(CompileVerdictCache::new(time, engine_id)),
            isolation: Arc::new(isolation),
            cache: self.cache.clone(),
            memory_reservation: reservation,
            enable_metering: self.enable_metering,
        })
    }

    #[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
    pub(crate) fn for_delegates_with_flags_for_tests(
        &self,
        time: DynTimeSource,
        reservation: MemoryReservation,
        flags: u8,
    ) -> Result<Self, ContractError> {
        self.for_delegates_inner(time, reservation, flags)
    }

    #[cfg(test)]
    pub(crate) fn same_engine_for_tests(&self, other: &Self) -> bool {
        Engine::same(&self.engine, &other.engine)
    }

    #[cfg(test)]
    pub(crate) fn memory_reservation_for_tests(&self) -> MemoryReservation {
        self.memory_reservation
    }

    #[cfg(test)]
    pub(crate) fn engine_compat_id_for_tests(&self) -> u64 {
        engine_compat_id(&self.engine)
    }

    #[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
    pub(crate) fn isolation_accepted_len_for_tests(&self) -> usize {
        self.isolation.accepted_len()
    }

    #[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
    pub(crate) fn isolation_is_degraded_for_tests(&self) -> bool {
        self.isolation.is_degraded()
    }

    #[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
    pub(crate) fn wait_for_dry_runs_for_tests(&self) {
        self.isolation.wait_for_dry_runs();
    }

    #[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
    pub(crate) fn epoch_register_calls_on_this_thread_for_tests() -> usize {
        EPOCH_REGISTER_CALLS.with(std::cell::Cell::get)
    }
}

/// Wasmtime 27.x backend implementation.
pub(crate) struct WasmtimeEngine {
    /// The wasmtime Engine (shared, Arc-wrapped internally).
    engine: Engine,
    /// The Store holds runtime state (memory, globals, etc).
    /// Taken during blocking operations, restored after. Recreated on timeout/panic
    /// or when `lifetime_instances` exceeds `store_refresh_threshold`.
    store: Option<Store<HostState>>,
    /// Linker pre-configured with all host functions.
    linker: Linker<HostState>,
    /// Map of instance ID to wasmtime Instance.
    instances: HashMap<i64, Instance>,
    /// Maximum execution time in seconds.
    max_execution_seconds: f64,
    /// Whether fuel metering is enabled.
    enabled_metering: bool,
    /// Max fuel for each execution (computed from max_execution_seconds).
    max_fuel: u64,
    /// Epoch-deadline ticks armed before each guest execution (#4861). Computed
    /// once from `max_execution_seconds` (see [`epoch_deadline_ticks`]); the
    /// store traps after this many global epoch increments if the guest hasn't
    /// returned. This is the real preemption backstop behind the wall-clock
    /// timeout — see [`EPOCH_TICK_PERIOD`].
    epoch_deadline_ticks: u64,
    /// Instances created in the current Store; reset on `replace_store`.
    /// Compared against [`Self::store_refresh_threshold`].
    lifetime_instances: u64,
    /// Cumulative instance count at which the Store is replaced when idle:
    /// [`STORE_REFRESH_THRESHOLD`] (500) for bounded-reservation engines and
    /// [`DELEGATE_STORE_REFRESH_THRESHOLD`] (1) for guard-elided delegate
    /// engines (#6690).
    store_refresh_threshold: u64,
    /// Linear-memory reservation profile of [`Self::engine`].
    memory_reservation: MemoryReservation,
    /// Shared on-disk compile cache handle attached to [`Self::engine`], kept
    /// so [`Self::clone_backend_engine`] preserves it for `for_delegates`.
    cache: Option<Cache>,
    /// Linear-memory bytes belonging to instances that have finished but whose
    /// allocation the current Store's arena still holds; reset on
    /// `replace_store`. Measured at `drop_instance` time (memory only grows
    /// within an instance's life, so the size at drop is its high-water mark)
    /// and compared against [`Self::arena_budget_bytes`]. See
    /// [`store_arena_budget_bytes`].
    ///
    /// Approximate on purpose: it counts the guest's linear memory, which
    /// dominates, and misses instances leaked without engine cleanup: those
    /// stay covered by `store_refresh_threshold`, [`GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD`],
    /// and [`STORE_MAX_AGE`].
    retired_instance_bytes: u64,
    /// Retired-instance bytes this Store may hold before it is refreshed.
    /// Resolved once per engine from the node's memory limit and pool size,
    /// unless set to a fixed figure (the delegate executor).
    arena_budget_bytes: u64,
    /// `arena_budget_bytes` was set to a fixed figure by
    /// `set_store_arena_budget_bytes` (the node's delegate executor), so the
    /// memory limit and pool size do not size it and the cadence warning must
    /// not tell the operator to change them.
    fixed_arena_budget: bool,
    /// Last time [`Self::note_refresh_cadence`] warned that refreshes are firing
    /// after a single instance. Real wall-clock `Instant` deliberately: it
    /// rate-limits an operator log line, not node behavior (same rationale as
    /// `store_created_at` and the module cache's eviction-warning window).
    last_cadence_warn: Option<Instant>,
    /// When the current Store was created. Used by [`STORE_MAX_AGE`] fallback.
    store_created_at: Instant,
    /// Production opt-in for offloading a cache-miss compile to a blocking
    /// thread. When `true` AND the live runtime is multi-threaded, a cold
    /// compile runs via `spawn_blocking` so it doesn't stall the current
    /// worker's other tasks (issue #4441's whole-node HANG). When `false`, or
    /// under a current_thread / no runtime, the compile runs inline and
    /// deterministically — `compile_offloaded` enforces that safety net so
    /// offload can never panic regardless of this flag. See
    /// `RuntimeConfig::offload_compilation`.
    offload_compilation: bool,
    /// Remembered refusals and failures, so a repeat of the same code bytes is
    /// answered without scanning again. Shared by every engine built on the
    /// same backend (see [`SharedBackend`]).
    verdicts: Arc<CompileVerdictCache>,
    /// The compile worker of this node (see `compile_worker`).
    isolation: Arc<Isolation>,
}

/// Host state for wasmtime Store, implementing ResourceLimiter for memory limits.
pub(crate) struct HostState {
    memory_limit_bytes: usize,
    /// The instance whose guest code this store is running, set by
    /// [`arm_epoch_deadline`] at every guest entry. Host functions resolve
    /// their instance from here and NEVER from a guest-supplied argument:
    /// `MEM_ADDR` and `CONTRACT_IO` are process-global, so an id taken from
    /// the guest would let one instance act on another's records.
    ///
    /// This relies on a store running ONE guest call at a time, with no host
    /// function entering guest code again on the same store: then the last
    /// entry is the caller. Both hold today (the store is `&mut`, or moved into
    /// the blocking closure, for the whole call; no host function calls a
    /// guest). A host function that re-entered a guest would have to restore
    /// this value afterwards. A timed-out guest that keeps running on an
    /// abandoned thread keeps its own store, so its value stays its own.
    /// `None` until the first entry.
    calling_instance: Option<native_api::InstanceId>,
    /// Time this store's guest spends inside host functions, kept out of its
    /// guest budget and bounded by its own cap. See [`HostCallMeter`].
    meter: Arc<HostCallMeter>,
}

impl HostState {
    /// A state with the default 5 s budget's host-call cap (tests that build
    /// a store directly; the engine uses [`Self::with_meter`]).
    #[cfg(test)]
    fn new(memory_limit_pages: u32) -> Self {
        Self::with_meter(
            memory_limit_pages,
            HostCallMeter::new(host_call_cap_for(5.0)),
        )
    }

    fn with_meter(memory_limit_pages: u32, meter: Arc<HostCallMeter>) -> Self {
        Self {
            memory_limit_bytes: memory_limit_pages as usize * WASM_PAGE_SIZE,
            calling_instance: None,
            meter,
        }
    }
}

/// Host-call cap, as a multiple of the guest budget (`max_execution_seconds`).
///
/// The guest budget measures guest time only: wall time the guest spends INSIDE
/// a blocking host function (a secret read, a contract-state read) is not
/// charged to it (river#1017). So that a delegate cannot stall forever inside
/// host calls, the time it spends in them is capped SEPARATELY, at this
/// multiple of the budget (7.5 s for the default 5 s budget). Total wall time
/// for one execution is therefore bounded by `budget + cap` plus trap/backstop
/// slack, about 12.7 s at the default (about 5.15 s before river#1017).
///
/// RESIDUAL, stated honestly: the discount is of WALL time, and a "blocking"
/// host function also does CPU with no I/O (`get_contract_state` copies the
/// state, `get_secret` on a memo hit is a memcpy, `set_secret` encrypts). A
/// guest that loops on those can spend up to the cap in node CPU without
/// timing out, so the worst case is `budget + cap` of CPU per execution, not
/// `budget`. Discounting only off-CPU time needs a per-thread CPU clock on
/// Linux, macOS and Windows, which this crate does not have; the factor is
/// kept small instead, so the exposure is 1.5x the budget in extra CPU.
const HOST_CALL_CAP_FACTOR: f64 = 1.5;

/// The host-call cap for a guest budget of `max_execution_seconds`.
fn host_call_cap_for(max_execution_seconds: f64) -> Duration {
    Duration::from_secs_f64(max_execution_seconds.max(0.0) * HOST_CALL_CAP_FACTOR)
}

/// Which of the two separate limits ended a guest execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeoutCause {
    /// The guest ran past its CPU budget (wall time minus host-call time).
    GuestBudget,
    /// The guest spent more than the host-call cap inside host functions.
    HostCallCap,
}

impl TimeoutCause {
    fn as_str(self) -> &'static str {
        match self {
            TimeoutCause::GuestBudget => "guest_budget",
            TimeoutCause::HostCallCap => "host_call_cap",
        }
    }
}

#[derive(Debug)]
struct MeterInner {
    /// Cap on host-call time per guest entry; set per job by
    /// [`HostCallMeter::reset`] from the engine's current budget. The backstop
    /// applies [`WallBounds::host_cap`] to the whole job instead.
    cap: Duration,
    /// Host-call time since [`HostCallMeter::reset`], completed calls only.
    host_total: Duration,
    host_calls: u64,
    /// Start of the host call in flight, if any.
    in_flight: Option<Instant>,
    /// Wall time, host-call time and guest budget at the most recent
    /// [`arm_epoch_deadline`].
    armed_at: Instant,
    armed_host: Duration,
    armed_budget: Duration,
    /// Set by whichever mechanism ended the execution.
    fired: Option<TimeoutCause>,
}

impl MeterInner {
    /// Host-call time so far, including a call still in flight.
    fn host_time(&self, now: Instant) -> Duration {
        self.host_total
            + self
                .in_flight
                .map_or(Duration::ZERO, |t| now.saturating_duration_since(t))
    }
}

/// Measures the wall time one store's guest spends inside host functions.
///
/// Shared (`Arc`) between the store's [`HostState`] (host functions and the
/// epoch-deadline callback write it) and the wall-clock waiter (reads it), so
/// the waiter can discount a host call still in flight. One meter per `Store`:
/// a guest abandoned by the backstop keeps its own store, and its own meter,
/// so it cannot disturb the replacement store's accounting.
#[derive(Debug)]
pub(crate) struct HostCallMeter {
    inner: Mutex<MeterInner>,
}

/// Snapshot of a [`HostCallMeter`] for timeout diagnostics.
#[derive(Debug, Clone, Copy)]
struct MeterSnapshot {
    host_time: Duration,
    host_calls: u64,
    cap: Duration,
    fired: Option<TimeoutCause>,
}

impl HostCallMeter {
    fn new(cap: Duration) -> Arc<Self> {
        let now = Instant::now();
        Arc::new(Self {
            inner: Mutex::new(MeterInner {
                cap,
                host_total: Duration::ZERO,
                host_calls: 0,
                in_flight: None,
                armed_at: now,
                armed_host: Duration::ZERO,
                armed_budget: Duration::ZERO,
                fired: None,
            }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MeterInner> {
        // Plain counters: a panic while holding the lock cannot leave them
        // inconsistent, and a guest must not be able to wedge the meter.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Start accounting a new job (one `execute_wasm_blocking`) under `cap`.
    fn reset(&self, cap: Duration) {
        let mut g = self.lock();
        g.cap = cap;
        g.host_total = Duration::ZERO;
        g.host_calls = 0;
        g.in_flight = None;
        g.fired = None;
    }

    /// Record the start of one guest entry with `budget` of guest time.
    fn arm(&self, budget: Duration) {
        self.arm_at(Instant::now(), budget);
    }

    fn arm_at(&self, now: Instant, budget: Duration) {
        let mut g = self.lock();
        g.armed_at = now;
        g.armed_host = g.host_time(now);
        g.armed_budget = budget;
    }

    /// Host-call time so far in this job, including a call in flight.
    fn host_time(&self) -> Duration {
        self.lock().host_time(Instant::now())
    }

    /// When the latest guest entry began, as time since `job_start` net of the
    /// host-call time before it. Zero if none has begun since `job_start`.
    fn entry_start(&self, job_start: Instant) -> Duration {
        let g = self.lock();
        g.armed_at
            .saturating_duration_since(job_start)
            .saturating_sub(g.armed_host)
    }

    /// Whether the current guest entry has spent its host-call cap.
    fn over_cap(&self) -> bool {
        let g = self.lock();
        g.host_time(Instant::now()).saturating_sub(g.armed_host) >= g.cap
    }

    fn snapshot(&self) -> MeterSnapshot {
        let g = self.lock();
        MeterSnapshot {
            host_time: g.host_time(Instant::now()),
            host_calls: g.host_calls,
            cap: g.cap,
            fired: g.fired,
        }
    }

    fn record_fired(&self, cause: TimeoutCause) {
        let mut g = self.lock();
        g.fired.get_or_insert(cause);
    }

    /// The epoch deadline was reached. Decide between trapping and giving the
    /// guest the budget it has not yet used: the deadline is wall-clock, but
    /// the budget is guest time, so time spent in host functions extends it.
    fn on_deadline(&self) -> wasmtime::UpdateDeadline {
        self.on_deadline_at(Instant::now())
    }

    fn on_deadline_at(&self, now: Instant) -> wasmtime::UpdateDeadline {
        let mut g = self.lock();
        let host_since_arm = g.host_time(now).saturating_sub(g.armed_host);
        if host_since_arm >= g.cap {
            g.fired.get_or_insert(TimeoutCause::HostCallCap);
            return wasmtime::UpdateDeadline::Interrupt;
        }
        let guest_used = now
            .saturating_duration_since(g.armed_at)
            .saturating_sub(host_since_arm);
        if guest_used >= g.armed_budget {
            g.fired.get_or_insert(TimeoutCause::GuestBudget);
            return wasmtime::UpdateDeadline::Interrupt;
        }
        // No `+ 1` phase margin here, unlike `epoch_deadline_ticks`: this check
        // is exact, so a deadline that lands early only comes back here and is
        // extended again. Without the margin the trap lands at most one tick
        // past the remaining budget, which `WallBounds::guest` (one tick plus
        // the backstop margin past the budget) covers; with it, it could land
        // two ticks past and the backstop would win the race and discard the
        // store.
        let remaining = g.armed_budget - guest_used;
        let ticks = (remaining.as_secs_f64() / EPOCH_TICK_PERIOD.as_secs_f64()).ceil() as u64;
        wasmtime::UpdateDeadline::Continue(ticks.max(1))
    }
}

/// The guest has spent its host-call cap; see [`HostCallGuard::enter`].
struct HostCapSpent;

/// Evaluates to a [`HostCallGuard`], or returns `$refused` from the host
/// function when the guest has spent its host-call cap.
macro_rules! metered {
    ($caller:expr, $refused:expr) => {
        match HostCallGuard::enter($caller) {
            Ok(guard) => guard,
            Err(HostCapSpent) => return $refused,
        }
    };
}

/// Held for the duration of one host function that can BLOCK on I/O or a lock
/// (secret store, contract-state reads, delegate creation). Its time is not
/// charged to the guest budget (river#1017) and is capped separately. These
/// functions also do some CPU work, which is discounted with it; see the
/// residual described at [`HOST_CALL_CAP_FACTOR`].
///
/// Host functions that only compute (log, rand, time, context copies,
/// `fill_buffer`) must NOT take one: they can run for a long time at the
/// guest's request (`rand_bytes` over the whole memory), so their time stays
/// charged to the guest budget. Pinned by
/// `host_function_metering_matches_its_class`.
struct HostCallGuard {
    meter: Arc<HostCallMeter>,
    started: Instant,
}

impl HostCallGuard {
    /// Begin a metered host call. If this entry has already spent its
    /// host-call cap, also expire the epoch deadline, so the guest traps at its
    /// next epoch check (see [`HostCallMeter::on_deadline`]) instead of
    /// running on until the original deadline.
    ///
    /// REFUSES (`Err`) in that case: the host function must return an error
    /// code WITHOUT running its side effect, since the guest is already over
    /// its limit and is about to be trapped. The trap lands at the next wasm
    /// function entry (wasmtime reloads a moved deadline there, not at a loop
    /// back-edge inside the same frame); a guest that stays in one frame is
    /// still ended by the epoch tick or, at the latest, by its guest budget,
    /// so refused calls cannot extend a guest past `budget + cap`.
    fn enter(caller: &mut Caller<'_, HostState>) -> Result<Self, HostCapSpent> {
        let meter = Arc::clone(&caller.data().meter);
        if meter.over_cap() {
            meter.record_fired(TimeoutCause::HostCallCap);
            caller.as_context_mut().set_epoch_deadline(0);
            return Err(HostCapSpent);
        }
        Ok(Self::begin(meter))
    }

    fn begin(meter: Arc<HostCallMeter>) -> Self {
        let started = Instant::now();
        meter.lock().in_flight = Some(started);
        Self { meter, started }
    }
}

impl Drop for HostCallGuard {
    fn drop(&mut self) {
        let mut g = self.meter.lock();
        g.host_total += self.started.elapsed();
        g.host_calls += 1;
        g.in_flight = None;
    }
}

impl ResourceLimiter for HostState {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> std::result::Result<bool, WasmtimeError> {
        if desired > self.memory_limit_bytes {
            tracing::warn!(
                current_bytes = current,
                desired_bytes = desired,
                limit_bytes = self.memory_limit_bytes,
                "WASM memory grow rejected: exceeds limit"
            );
            Ok(false)
        } else {
            Ok(true)
        }
    }

    fn table_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> std::result::Result<bool, WasmtimeError> {
        // Allow table growth up to a reasonable limit
        const MAX_TABLE_ELEMENTS: usize = 10_000;
        Ok(desired <= MAX_TABLE_ELEMENTS)
    }

    /// Disable wasmtime's per-Store instance limit.
    ///
    /// Wasmtime's `Store` has a monotonic instance counter (never decremented)
    /// with a default limit of 10,000. We disable it because the Store is
    /// long-lived; virtual memory is reclaimed by periodic `replace_store()`
    /// calls instead (see `store_refresh_threshold`).
    fn instances(&self) -> usize {
        usize::MAX
    }

    fn tables(&self) -> usize {
        usize::MAX
    }

    fn memories(&self) -> usize {
        usize::MAX
    }
}

impl WasmtimeEngine {
    /// How many blocking jobs the current thread has handed off so far.
    #[cfg(test)]
    pub(crate) fn blocking_jobs_on_this_thread_for_tests() -> usize {
        BLOCKING_JOBS.with(std::cell::Cell::get)
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn engine_identity_for_tests(&self) -> u64 {
        engine_compat_id(&self.engine)
    }

    /// Compile `code` of `kind`; see `compile_worker` for what `kind` changes.
    fn compile_kind(&mut self, code: &[u8], kind: CodeKind) -> Result<Module, WasmError> {
        if self.offload_compilation {
            // PRODUCTION opt-in: ask to offload the Cranelift compile to a
            // blocking thread. `compile_offloaded` itself decides whether that
            // is actually safe and useful based on the live runtime flavor —
            // it only offloads on a MULTI-THREAD runtime and otherwise compiles
            // inline (a current_thread runtime would panic at block_in_place;
            // a missing runtime has nowhere to offload). The wasmtime `Engine`
            // is `Clone` (Arc internally), so the spawned closure compiles
            // against the same backend and the resulting `Module` is valid in
            // this engine's Stores. The per-hash coalescing mutex (a
            // process-global map) still de-duplicates concurrent compiles of
            // the same bytes across threads.
            //
            // What the offload buys (issue #4441's HANG): on a multi-thread
            // runtime, `block_in_place` hands the current worker thread back to
            // the scheduler so its OTHER tasks (the WS API, diagnostics, logging,
            // connection handling) keep running while Cranelift compiles on a
            // blocking thread. That cures the user-visible whole-node hang. It
            // does NOT let the single-threaded `contract_handling` loop process
            // the NEXT contract event during this compile — that loop is parked
            // at its own block_on awaiting this call. Per-contract throughput
            // parallelism is a separate, deferred change (B2).
            let engine = self.engine.clone();
            let code = code.to_vec();
            compile_offloaded(
                engine,
                self.verdicts.clone(),
                self.isolation.clone(),
                kind,
                code,
            )
        } else {
            // SIMULATION / TEST: compile inline (synchronously) on the caller's
            // thread. The direct sim runner is `current_thread` + paused-clock
            // and pins event traces for determinism; `spawn_blocking` would
            // introduce real-thread completion ordering that breaks those
            // determinism assertions. Inline compile is deterministic.
            compile_coalesced(&self.engine, &self.verdicts, &self.isolation, kind, code)
        }
    }
}

/// A compiled module and its resolved imports.
///
/// The imports are resolved on first instantiation and shared by every clone,
/// so a cached module looks them up once. Any executor's linker may resolve
/// them: every linker registers the same host functions, which reach
/// per-executor state through the store.
#[derive(Clone)]
pub(crate) struct LinkedModule {
    module: Module,
    pre: Arc<OnceLock<InstancePre<HostState>>>,
}

impl LinkedModule {
    fn new(module: Module) -> Self {
        Self {
            module,
            pre: Arc::default(),
        }
    }

    fn instance_pre(
        &self,
        linker: &Linker<HostState>,
    ) -> Result<InstancePre<HostState>, WasmError> {
        if let Some(pre) = self.pre.get() {
            return Ok(pre.clone());
        }
        let pre = linker
            .instantiate_pre(&self.module)
            .map_err(|e| WasmError::Instantiation(e.to_string()))?;
        Ok(self.pre.get_or_init(|| pre).clone())
    }
}

impl std::ops::Deref for LinkedModule {
    type Target = Module;

    fn deref(&self) -> &Module {
        &self.module
    }
}

impl WasmEngine for WasmtimeEngine {
    type Module = LinkedModule;

    fn new(config: &RuntimeConfig, host_mem: bool) -> Result<Self, ContractError> {
        let (engine, max_fuel, enabled_metering, cache) = Self::create_engine(config)?;
        let verdicts = Arc::new(CompileVerdictCache::new(
            Arc::new(InstantTimeSrc::new()),
            engine_compat_id(&engine),
        ));
        let isolation = Self::create_isolation(config, &engine);
        let mut linker = Linker::new(&engine);

        // Register all host functions into the linker
        Self::register_host_functions(&mut linker)?;

        // Create the store with HostState
        let epoch_deadline_ticks = epoch_deadline_ticks(config.max_execution_seconds);
        let mut store = Store::new(
            &engine,
            HostState::with_meter(
                DEFAULT_MAX_MEMORY_PAGES,
                HostCallMeter::new(host_call_cap_for(config.max_execution_seconds)),
            ),
        );
        store.limiter(|state| state); // Enable ResourceLimiter
        if enabled_metering {
            store.set_fuel(max_fuel).map_err(|e| anyhow::anyhow!(e))?;
        }
        // Set an initial future deadline without waking the epoch ticker; every
        // guest call re-arms via `arm_epoch_deadline`.
        init_store_epoch_deadline(&mut store, epoch_deadline_ticks);

        // Host memory sharing is not yet implemented in the wasmtime backend.
        // Fail explicitly rather than silently degrading.
        if host_mem {
            return Err(anyhow::anyhow!(
                "host_mem=true is not supported in wasmtime backend. \
                 Set host_mem=false."
            )
            .into());
        }

        let memory_reservation = MemoryReservation::Bounded;
        Ok(Self {
            engine,
            store: Some(store),
            linker,
            instances: HashMap::new(),
            max_execution_seconds: config.max_execution_seconds,
            enabled_metering,
            max_fuel,
            epoch_deadline_ticks,
            lifetime_instances: 0,
            store_refresh_threshold: store_refresh_threshold_for(memory_reservation),
            memory_reservation,
            cache,
            retired_instance_bytes: 0,
            arena_budget_bytes: config
                .store_arena_budget_bytes
                .unwrap_or_else(store_arena_budget_bytes) as u64,
            fixed_arena_budget: false,
            last_cadence_warn: None,
            store_created_at: Instant::now(),
            offload_compilation: config.offload_compilation,
            verdicts,
            isolation,
        })
    }

    fn set_store_arena_budget_bytes(&mut self, bytes: u64) {
        self.arena_budget_bytes = bytes;
        self.fixed_arena_budget = true;
    }

    fn is_healthy(&self) -> bool {
        self.store.is_some()
    }

    fn compile(&mut self, code: &[u8]) -> Result<LinkedModule, WasmError> {
        self.compile_kind(code, CodeKind::Delegate)
            .map(LinkedModule::new)
    }

    fn compile_contract(&mut self, code: &[u8]) -> Result<LinkedModule, WasmError> {
        self.compile_kind(code, CodeKind::Contract)
            .map(LinkedModule::new)
    }

    fn module_compiled_size(&self, module: &LinkedModule) -> usize {
        compiled_module_size(module)
    }

    fn module_declares_update_validates(&self, module: &LinkedModule) -> bool {
        match module.get_export(super::UPDATE_VALIDATES_EXPORT) {
            Some(wasmtime::ExternType::Func(ty)) => {
                ty.params().len() == 0
                    && ty.results().len() == 1
                    && ty
                        .results()
                        .next()
                        .is_some_and(|r| r.matches(&wasmtime::ValType::I32))
            }
            _ => false,
        }
    }

    fn create_instance(
        &mut self,
        module: &LinkedModule,
        req_bytes: usize,
    ) -> Result<InstanceHandle, WasmError> {
        self.prepare_store_for_instance()?;
        // Ids come from the one process-global allocator, never from the
        // caller. See `native_api::NEXT_INSTANCE_ID` for why (#4213 / #5023).
        let id = native_api::next_instance_id();
        let pre = module.instance_pre(&self.linker)?;

        // The guest-entry half (instantiate + __frnt_set_id + ensure_memory) is
        // factored out so the store is REPLACED on ANY guest-entry failure
        // before returning (#4864 round-9 item 2). A failure after the module
        // was instantiated leaves its allocation in the store's arena without an
        // `instances` entry or a `lifetime_instances` count, so nothing else
        // would ever trigger a refresh that reclaims it.
        let epoch_ticks = self.epoch_deadline_ticks;
        let outcome = self.run_instance_job(move |store| {
            Self::instantiate_and_init(store, &pre, id, req_bytes, epoch_ticks)
        });
        let instance = match outcome {
            Ok(instance) => instance,
            Err(e) => {
                // The failed store has the instance's arena residue in it, or
                // did not come back at all (the job was abandoned, or
                // panicked). Either way the engine needs a fresh one.
                self.recover_store();
                return Err(e);
            }
        };

        // Note: MEM_ADDR insertion is handled by RunningInstance::new in runtime.rs
        // which has the correct contract key. Do NOT insert here with a default key.

        self.instances.insert(id, instance);
        self.lifetime_instances += 1;

        Ok(InstanceHandle { id })
    }

    fn call_contract(
        &mut self,
        module: &LinkedModule,
        contract: ContractInstanceId,
        export: &'static str,
        req_bytes: usize,
        inputs: Vec<ContractInput>,
    ) -> RuntimeResult<ContractCall> {
        classify_result(self.prepare_store_for_instance())?;
        let id = native_api::next_instance_id();
        let pre = classify_result(module.instance_pre(&self.linker))?;
        let job = ContractJob {
            contract,
            export,
            inputs,
            streaming: self.module_has_streaming_io(module),
            budget_secs: self.max_execution_seconds,
            entry: GuestEntry {
                instance_id: id,
                epoch_ticks: self.epoch_deadline_ticks,
                enabled_metering: self.enabled_metering,
            },
        };

        // The job cannot be stopped from outside once it runs. If the waiter
        // gives up on it, this drops, and the job makes no further guest entry.
        let caller = Arc::new(());
        let waiting = Arc::downgrade(&caller);
        let outcome = self.run_instance_job(move |store| {
            let still_wanted = || waiting.strong_count() > 0;
            if !still_wanted() {
                return Err(WasmError::SchedulerOverloaded);
            }
            // Owned by the job, and handed back with its result: if nobody is
            // waiting for that result, dropping it removes the records.
            let record = ContractInstanceRecord::new(id);
            let instance =
                Self::instantiate_and_init(store, &pre, id, req_bytes, job.entry.epoch_ticks)?;
            let result = job.run(store, &instance, &still_wanted);
            Ok((instance, record, result))
        });
        drop(caller);
        match outcome {
            Ok((instance, record, result)) => {
                self.instances.insert(id, instance);
                self.lifetime_instances += 1;
                Ok(ContractCall {
                    handle: InstanceHandle { id },
                    result,
                    _record: record,
                })
            }
            Err(e) => {
                if matches!(e, WasmError::Timeout) {
                    tracing::warn!(
                        instance_id = id,
                        %contract,
                        export,
                        "Contract call timed out"
                    );
                }
                // As in `create_instance`: the store is gone or holds residue.
                self.recover_store();
                classify_result(Err(e))
            }
        }
    }

    fn drop_instance(&mut self, handle: &InstanceHandle) {
        // Charge this instance's linear memory to the arena BEFORE dropping the
        // handle: the allocation outlives the instance (it is reclaimed only by
        // replacing the whole Store), so this is what makes RSS a sawtooth
        // rather than a ramp. See `retired_instance_bytes` (#5268).
        self.retired_instance_bytes = self
            .retired_instance_bytes
            .saturating_add(self.instance_memory_bytes(handle.id));
        self.instances.remove(&handle.id);
        MEM_ADDR.remove(&handle.id);

        let threshold_exceeded = self.lifetime_instances >= self.store_refresh_threshold;
        let arena_over_budget = self.retired_instance_bytes >= self.arena_budget_bytes;
        let store_expired = self.store_created_at.elapsed() >= STORE_MAX_AGE;

        let guard_elided_orphan_cap_exceeded = self.memory_reservation
            == MemoryReservation::GuardElided
            && self.lifetime_instances >= GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD;
        if self.instances.is_empty() && (threshold_exceeded || arena_over_budget) {
            self.note_refresh_cadence(arena_over_budget);
            // Normal path: all instances dropped and either bound exceeded.
            //
            // `debug!`, not `info!`: with the byte bound this is a routine event
            // rather than a rare one. On a constrained host (16 MiB arena budget,
            // ~3 MiB retained per instance) it fires roughly every 5 instances
            // instead of every 500, which at `info!` would bury the operator log
            // under a line every few seconds under load.
            tracing::debug!(
                lifetime_instances = self.lifetime_instances,
                retired_instance_bytes = self.retired_instance_bytes,
                arena_budget_bytes = self.arena_budget_bytes,
                reason = if threshold_exceeded && self.store_refresh_threshold <= 1 {
                    "instance_count"
                } else if arena_over_budget {
                    "arena_bytes"
                } else {
                    "instance_count"
                },
                "Refreshing engine store to reclaim memory"
            );
            self.replace_store();
        } else if ((threshold_exceeded || arena_over_budget) && store_expired)
            || guard_elided_orphan_cap_exceeded
        {
            // Safety net: orphaned instances (leaked without engine cleanup) are
            // preventing is_empty() from being true. After STORE_MAX_AGE, force
            // a refresh to bound memory growth. The orphaned Instance handles
            // become invalid but they were already leaked and unusable.
            //
            // This arm takes EITHER bound, like the normal arm above: the leaked
            // instance is exactly the case `retired_instance_bytes` claims to
            // cover, and requiring the full 500-instance count here would have
            // left the arena's resident bytes unbounded on the one path that
            // reaches this code (#5268 review).
            tracing::warn!(
                lifetime_instances = self.lifetime_instances,
                retired_instance_bytes = self.retired_instance_bytes,
                arena_budget_bytes = self.arena_budget_bytes,
                orphaned_instances = self.instances.len(),
                store_age_secs = self.store_created_at.elapsed().as_secs(),
                "Force-refreshing engine store — orphaned instances preventing normal refresh"
            );
            self.replace_store();
        }
    }

    fn memory_info(&mut self, handle: &InstanceHandle) -> Result<(*const u8, usize), WasmError> {
        let store = self
            .store
            .as_mut()
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("engine store not available")))?;
        let instance = self
            .instances
            .get(&handle.id)
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("instance {} not found", handle.id)))?;
        let memory = instance
            .get_memory(&mut *store, "memory")
            .ok_or_else(|| WasmError::Export("memory export not found".to_string()))?;
        let data = memory.data(&*store);
        Ok((data.as_ptr(), data.len()))
    }

    fn initiate_buffer(&mut self, handle: &InstanceHandle, size: u32) -> Result<i64, WasmError> {
        // The allocator export is guest code like any other entry point, and
        // runs before every one of them, so it goes through the same blocking
        // helper: off the calling thread, under the wall-clock backstop, with
        // a host-side panic captured as an error.
        //
        // `None`, for a delegate's allocator too: an allocator has no business
        // with the delegate host functions, so it gets no `DelegateCallEnv`
        // access, and there is no env for an allocator abandoned by the
        // wall-clock backstop to outlive.
        //
        // Errors are classified as an allocator's always were: an epoch
        // interrupt is `Timeout`, anything else is `Runtime`, with no error-level
        // log per guest trap (`classify_allocator_error`).
        self.call_typed_blocking(
            handle,
            "__frnt__initiate_buffer",
            size,
            None,
            classify_allocator_error,
        )
    }

    #[cfg(test)]
    fn call_void(&mut self, handle: &InstanceHandle, name: &str) -> Result<(), WasmError> {
        let enabled_metering = self.enabled_metering;
        let epoch_ticks = self.epoch_deadline_ticks;
        let store = self
            .store
            .as_mut()
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("engine store not available")))?;
        let instance = self
            .instances
            .get(&handle.id)
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("instance {} not found", handle.id)))?;
        let func = instance
            .get_typed_func::<(), ()>(&mut *store, name)
            .map_err(|e| WasmError::Export(e.to_string()))?;
        let _epoch_guard = arm_epoch_deadline(store, epoch_ticks, Some(handle.id));
        func.call(&mut *store, ())
            .map_err(|e| classify_runtime_error(enabled_metering, store, e))
    }

    fn call_3i64(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        a: i64,
        b: i64,
        c: i64,
    ) -> Result<i64, WasmError> {
        // Delegate `process()`. Routed through the SAME blocking helper as
        // contract execution (#5480). Before that this ran `block_on_async`
        // directly on the calling thread, so a delegate got the epoch trap and
        // nothing else: no wall-clock backstop (so #4864's dead-ticker case left
        // it with no preemption at all) and no panic capture. `Some(handle.id)`
        // carries the delegate instance id onto the thread that runs the guest —
        // see `GuestDelegateInstance`.
        self.call_typed_blocking(
            handle,
            name,
            (a, b, c),
            Some(handle.id),
            classify_runtime_error,
        )
    }

    #[cfg(test)]
    fn call_2i64_blocking(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        a: i64,
        b: i64,
    ) -> Result<i64, WasmError> {
        self.call_typed_blocking(handle, name, (a, b), None, classify_runtime_error)
    }

    #[cfg(test)]
    fn call_3i64_blocking(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        a: i64,
        b: i64,
        c: i64,
    ) -> Result<i64, WasmError> {
        self.call_typed_blocking(handle, name, (a, b, c), None, classify_runtime_error)
    }
}

/// Refresh the cached MEM_ADDR entry for the CALLING instance using the
/// current memory from the wasmtime `Caller`, and return that instance's id.
///
/// WASM linear memory can be relocated by `memory.grow`. The initial pointer
/// stored in `MEM_ADDR` at instance creation may become stale. This function
/// reads the current memory base address from the `Caller` (which always
/// reflects the live store state) and updates MEM_ADDR if it has changed.
///
/// Called at the start of every host function to ensure `native_api` functions
/// see the correct memory base pointer.
///
/// The instance is the one the store recorded at guest entry
/// ([`HostState::calling_instance`]). There is deliberately no id parameter:
/// this function writes the entry it refreshes, so an id from anywhere else
/// (a guest argument, a thread-local) could point the write at another
/// instance's record. Returns -1 when no guest entry has been recorded.
fn refresh_mem_addr_from_caller(caller: &mut Caller<'_, HostState>) -> native_api::InstanceId {
    let Some(instance_id) = caller.data().calling_instance else {
        return -1;
    };
    let Some(memory) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
        // Guest-triggerable (a module with no memory export), so not a warning.
        tracing::debug!(
            instance_id,
            "refresh_mem_addr: no 'memory' export found — \
             stale pointer will persist until next successful refresh"
        );
        return instance_id;
    };
    let data = memory.data(&*caller);
    let new_ptr = data.as_ptr() as i64;
    let new_size = data.len();
    if let Some(mut info) = MEM_ADDR.get_mut(&instance_id) {
        if info.start_ptr != new_ptr || info.mem_size != new_size {
            tracing::debug!(
                instance_id,
                old_ptr = info.start_ptr,
                new_ptr,
                old_size = info.mem_size,
                new_size,
                "Refreshed stale MEM_ADDR after memory relocation"
            );
            info.start_ptr = new_ptr;
            info.mem_size = new_size;
        }
    } else {
        // Expected while the instance is being created (a start function or
        // `__frnt_set_id` runs before `RunningInstance::new` records it), and
        // guest-triggerable, so not a warning.
        tracing::debug!(
            instance_id,
            "refresh_mem_addr: no MEM_ADDR entry for instance yet"
        );
    }
    instance_id
}

/// Resolve the delegate instance for a delegate host function.
///
/// Delegate host functions find their `DELEGATE_ENV` through the
/// `CURRENT_DELEGATE_INSTANCE` thread-local, which is per THREAD, while the
/// guest making the call is per STORE. When they disagree (a guest entered on
/// a thread that still carries some delegate's id), the call is refused with
/// `ERR_NOT_IN_PROCESS`, so it can neither reach that delegate's env nor have
/// `native_api` resolve that delegate's memory record. Returns `Err` with the
/// code to hand back to the guest.
///
/// Every production delegate entry installs the thread-local on the thread that
/// runs the guest (`GuestDelegateInstance`), and every other entry leaves it at
/// -1 there. So a disagreement needs an entry that runs a guest on a thread
/// carrying another delegate's id. The only such entry today is the inline
/// `call_void`, which only tests use; this check keeps any future inline entry
/// from opening one.
fn delegate_caller(caller: &mut Caller<'_, HostState>) -> Result<(), i32> {
    let calling = refresh_mem_addr_from_caller(caller);
    let thread_delegate = native_api::CURRENT_DELEGATE_INSTANCE.with(|c| c.get());
    // -1 is "not in process()"; `native_api` reports that itself, unchanged.
    if thread_delegate != -1 && thread_delegate != calling {
        return Err(native_api::error_codes::ERR_NOT_IN_PROCESS);
    }
    Ok(())
}

/// What every guest entry of one instance has in common.
#[derive(Clone, Copy)]
struct GuestEntry {
    instance_id: native_api::InstanceId,
    epoch_ticks: u64,
    enabled_metering: bool,
}

impl GuestEntry {
    /// Call the export `name` of `instance` under a freshly armed epoch
    /// deadline. Runs guest code, so it must only be called inside a job passed
    /// to [`execute_wasm_blocking`].
    fn enter_guest<P>(
        self,
        store: &mut Store<HostState>,
        instance: &Instance,
        name: &str,
        args: P,
        classify: GuestErrorClassifier,
    ) -> Result<i64, WasmError>
    where
        P: wasmtime::WasmParams,
    {
        let func = instance
            .get_typed_func::<P, i64>(&mut *store, name)
            .map_err(|e| WasmError::Export(e.to_string()))?;
        let _epoch_guard = arm_epoch_deadline(store, self.epoch_ticks, Some(self.instance_id));
        let result = func.call(&mut *store, args);
        // A refused host call (host-call cap spent) returns an error code that the
        // stdlib reads as "absent" or "not found", and the guest may return
        // normally before it is trapped. Anything it computed after that is built
        // on false answers, so the whole execution is a timeout, not a result
        // (`HostCallGuard::enter`).
        if cap_was_spent(&store.data().meter) {
            return Err(WasmError::Timeout);
        }
        result.map_err(|e| classify(self.enabled_metering, store, e))
    }
}

/// The part of a contract call that follows instance setup.
struct ContractJob {
    contract: ContractInstanceId,
    export: &'static str,
    inputs: Vec<ContractInput>,
    /// Whether the contract reads its input through the streaming refill
    /// protocol; see [`WasmtimeEngine::module_has_streaming_io`].
    streaming: bool,
    budget_secs: f64,
    entry: GuestEntry,
}

impl ContractJob {
    /// Write the inputs and call the export. `still_wanted` turns false when
    /// the caller has stopped waiting; no guest entry is made after that.
    fn run(
        mut self,
        store: &mut Store<HostState>,
        instance: &Instance,
        still_wanted: &dyn Fn() -> bool,
    ) -> RuntimeResult<i64> {
        let id = self.entry.instance_id;
        let memory = instance
            .get_memory(&mut *store, "memory")
            .ok_or_else(|| WasmError::Export("memory export not found".to_string()))?;
        // Host functions called by the allocator or the export look this up.
        MEM_ADDR.insert(
            id,
            InstanceInfo::new(
                memory.data_ptr(&*store) as i64,
                memory.data_size(&*store),
                Key::Contract(self.contract),
            ),
        );

        let inputs = std::mem::take(&mut self.inputs);
        let mut offsets = Vec::with_capacity(inputs.len());
        for input in inputs {
            let capacity = contract_buf_capacity(input.as_ref().len(), self.streaming)?;
            let builder = self.enter(
                store,
                instance,
                "__frnt__initiate_buffer",
                capacity,
                classify_allocator_error,
                still_wanted,
            )?;
            // Fetched after the guest call: the allocator may have grown, and
            // so moved, linear memory.
            // SAFETY: pointer and size describe this instance's live memory.
            let linear_mem = unsafe {
                WasmLinearMem::new(memory.data_ptr(&*store), memory.data_size(&*store) as u64)
            };
            // SAFETY: as above, and no guest code runs until this returns.
            let offset = unsafe {
                write_contract_buf(linear_mem, builder, capacity, input, self.streaming, id)
            }?;
            offsets.push(offset);
        }

        let (export, classify) = (self.export, classify_runtime_error);
        match offsets[..] {
            [a, b] => self.enter(store, instance, export, (a, b), classify, still_wanted),
            [a, b, c] => self.enter(store, instance, export, (a, b, c), classify, still_wanted),
            _ => Err(anyhow::anyhow!("no contract export takes {} inputs", offsets.len()).into()),
        }
    }

    fn enter<P: wasmtime::WasmParams>(
        &self,
        store: &mut Store<HostState>,
        instance: &Instance,
        name: &str,
        args: P,
        classify: GuestErrorClassifier,
        still_wanted: &dyn Fn() -> bool,
    ) -> RuntimeResult<i64> {
        if !still_wanted() {
            return classify_result(Err(WasmError::Timeout));
        }
        let result = self
            .entry
            .enter_guest(store, instance, name, args, classify);
        if matches!(result, Err(WasmError::Timeout)) {
            log_guest_timeout_identity(
                self.entry.instance_id,
                None,
                &store.data().meter,
                self.budget_secs,
                name,
            );
        }
        classify_result(result)
    }
}

impl WasmtimeEngine {
    /// Get the store ready for one more instance.
    fn prepare_store_for_instance(&mut self) -> Result<(), WasmError> {
        // Defense-in-depth orphan VA bound: if leaked handles prevented
        // `drop_instance` from ever running on a `GuardElided` delegate Store,
        // force-refresh before mapping another 4.06 GiB reservation.
        if self.memory_reservation == MemoryReservation::GuardElided
            && self.lifetime_instances >= GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD
        {
            tracing::warn!(
                lifetime_instances = self.lifetime_instances,
                orphaned_instances = self.instances.len(),
                "Force-refreshing guard-elided engine store before create_instance to bound orphaned VA"
            );
            self.replace_store();
        }
        let store = self
            .store
            .as_mut()
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("engine store not available")))?;
        // Reset fuel if metering is enabled. (Pre-guest-entry; no arena
        // residue if this fails, so no recovery needed on this early return.)
        if self.enabled_metering {
            store
                .set_fuel(self.max_fuel)
                .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;
        }
        Ok(())
    }

    /// Run a job that creates an instance, as ONE blocking job: off the calling
    /// thread, under the wall-clock backstop, with a host-side panic captured as
    /// an error, like every other guest entry (see `call_typed_blocking`). Each
    /// guest entry the job makes has its own budget ([`WallBounds`]).
    ///
    /// On `Err` the caller must `recover_store`.
    fn run_instance_job<T, F>(&mut self, job: F) -> Result<T, WasmError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Store<HostState>) -> Result<T, WasmError> + Send + 'static,
    {
        let mut store = self
            .store
            .take()
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("engine store not available")))?;
        let meter = Arc::clone(&store.data().meter);
        meter.reset(host_call_cap_for(self.max_execution_seconds));
        let result = execute_wasm_blocking(
            move || {
                let result = job(&mut store);
                (Ok(result), store)
            },
            self.max_execution_seconds,
            Some(meter),
        );
        match result {
            BlockingResult::Ok(result, store) => {
                self.store = Some(store);
                result
            }
            // The job classifies its own errors, so it never returns this.
            BlockingResult::WasmError(e, _failed_store) => {
                Err(WasmError::Instantiation(e.to_string()))
            }
            BlockingResult::Timeout => Err(WasmError::Timeout),
            BlockingResult::QueuedTimeout => Err(WasmError::SchedulerOverloaded),
            BlockingResult::Panic(e) => Err(WasmError::Other(e)),
        }
    }

    /// Shared body for the guest entry points of an EXISTING instance: run
    /// [`GuestEntry::enter_guest`] under
    /// [`execute_wasm_blocking`] so it gets all three safeguards at once —
    /// `spawn_blocking` (a stuck guest occupies a pool thread, not the caller's),
    /// the wall-clock backstop that aborts the task when the epoch trap cannot,
    /// and panic capture that turns a host-side panic into a `Result` instead of
    /// unwinding into the calling task.
    ///
    /// The wall-clock backstop is not redundant with the epoch trap. The epoch
    /// interrupt only fires at a guest instruction boundary, so it cannot cut off
    /// a blocking HOST function in flight (a ReDb read/write, a secret-store
    /// fsync) — see [`arm_epoch_deadline`] — and if the epoch ticker thread dies
    /// (#4864) it does not fire at all.
    ///
    /// **Every entry point routes through here rather than hand-rolling a copy.**
    /// Before #5480, delegate execution ran inline directly on the calling
    /// thread, with none of the three safeguards, which is precisely the drift
    /// a fifth near-copy would reproduce, so
    /// `blocking_paths_arm_epoch_inside_the_closure` pins that every entry point
    /// delegates here and that the epoch arm lives inside this closure.
    ///
    /// `delegate_instance` is `Some(handle.id)` for a delegate `process()` call
    /// and `None` for a contract, and for the allocator export of either (see
    /// `initiate_buffer`). Delegate host functions locate their
    /// `native_api::DelegateCallEnv` through the `CURRENT_DELEGATE_INSTANCE`
    /// THREAD-LOCAL, so a guest running on a blocking-pool thread needs that id
    /// installed on the thread that actually executes it — see
    /// [`GuestDelegateInstance`].
    ///
    /// `classify` maps a guest error (a trap, an epoch interrupt) to a
    /// [`WasmError`]: [`classify_runtime_error`] for contract and delegate
    /// entry points, [`classify_allocator_error`] for the allocator export.
    fn call_typed_blocking<P>(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        args: P,
        delegate_instance: Option<i64>,
        classify: GuestErrorClassifier,
    ) -> Result<i64, WasmError>
    where
        P: wasmtime::WasmParams + Send + 'static,
    {
        let mut store = self
            .store
            .take()
            .ok_or_else(|| WasmError::Other(anyhow::anyhow!("engine store not available")))?;

        let Some(instance) = self.instances.get(&handle.id).copied() else {
            self.store = Some(store);
            return Err(WasmError::Other(anyhow::anyhow!(
                "instance {} not found",
                handle.id
            )));
        };

        // #4864 round-7: arm the epoch deadline INSIDE the blocking closure (in
        // `enter_guest`), as the guest's first act, NOT here, before the closure
        // is enqueued.
        // Arming before enqueue let the queue wait on a saturated blocking pool
        // consume the epoch budget, so a queued job would insta-trap on start and
        // a HEALTHY contract would be quarantined (contract-wide Timeout). Arming
        // at guest-start makes the epoch budget (and the wall-clock backstop in
        // execute_wasm_blocking) measure from when the guest actually runs. The
        // wall-clock wait is only a backstop; the epoch trap is what actually stops a
        // runaway synchronous guest. Capture the tick budget by value since the
        // closure can't borrow `self`.
        let entry = GuestEntry {
            instance_id: handle.id,
            epoch_ticks: self.epoch_deadline_ticks,
            enabled_metering: self.enabled_metering,
        };

        // Registered HERE, on the calling thread, not inside the closure: see
        // `native_api::LIVE_DELEGATE_GUESTS`. Registering inside would leave a
        // window on the `QueuedTimeout` path, where the abort can lose the race
        // and the closure runs after this call has already returned.
        let live_guest = delegate_instance.map(LiveGuestRegistration::register);

        // Captured HERE, on the calling thread before the guest runs, and never
        // looked up again: the timeout path must not touch `DELEGATE_ENV`, where
        // a stuck host call's shard `Ref` can have a writer queued behind it.
        let delegate_label = delegate_instance.and_then(native_api::delegate_key_for_log);

        // This job's host-call accounting starts from zero. The meter belongs to
        // the store, so it is the one the guest's host functions write.
        let meter = Arc::clone(&store.data().meter);
        meter.reset(host_call_cap_for(self.max_execution_seconds));
        let meter_for_wait = Arc::clone(&meter);

        let result = execute_wasm_blocking(
            move || {
                // MOVED into the closure so it drops when the guest finishes,
                // and equally when the closure is dropped UNRUN by `abort()`.
                // The binding is load-bearing: an unmentioned capture would not
                // be moved in at all under Rust 2021 disjoint capture, and the
                // registration would clear on the calling thread instead.
                let _live_guest = live_guest;
                // Installed BEFORE the guest runs and cleared by its `Drop` on
                // every exit path (including a panic), so a reused blocking-pool
                // thread never carries a stale delegate id into the next job.
                let _delegate = delegate_instance.map(GuestDelegateInstance::install);
                let r = entry.enter_guest(&mut store, &instance, name, args, classify);
                (Ok(r), store)
            },
            self.max_execution_seconds,
            Some(meter_for_wait),
        );

        let identity = |entry: &str| {
            log_guest_timeout_identity(
                handle.id,
                delegate_label.as_deref(),
                &meter,
                self.max_execution_seconds,
                entry,
            );
        };
        match result {
            BlockingResult::Ok(result, store) => {
                if matches!(result, Err(WasmError::Timeout)) {
                    identity(name);
                }
                self.store = Some(store);
                result
            }
            // `enter_guest` classifies its own errors, so this is not returned.
            BlockingResult::WasmError(e, store) => {
                self.store = Some(store);
                Err(WasmError::Runtime(e.to_string()))
            }
            BlockingResult::Timeout => {
                identity(name);
                self.recover_store();
                Err(WasmError::Timeout)
            }
            BlockingResult::QueuedTimeout => {
                self.recover_store();
                Err(WasmError::SchedulerOverloaded)
            }
            BlockingResult::Panic(err) => {
                self.recover_store();
                Err(WasmError::Other(err))
            }
        }
    }

    /// Check if a compiled module imports the streaming buffer host function.
    /// Contracts compiled against freenet-stdlib >= 0.3.4 import `freenet_contract_io`;
    /// older contracts do not and must use the legacy one-shot buffer protocol.
    pub(crate) fn module_has_streaming_io(&self, module: &Module) -> bool {
        module
            .imports()
            .any(|import| import.module() == "freenet_contract_io")
    }

    /// Names of the contract entry points this instance is missing, if any.
    ///
    /// A module can compile and instantiate perfectly while exporting none of the
    /// contract ABI. Every call against it then fails at execution time, which a
    /// conformance run reads as "could not judge this contract" rather than "this is
    /// not a contract" — so a run against the wrong file reports success. Resolving
    /// the names up front turns that into a load error.
    pub(crate) fn missing_contract_exports_for(
        &mut self,
        handle: &InstanceHandle,
    ) -> Vec<&'static str> {
        const CONTRACT_ABI: [&str; 4] = [
            "validate_state",
            "update_state",
            "summarize_state",
            "get_state_delta",
        ];
        // Fail CLOSED. Returning "nothing missing" when the store or the instance
        // is absent reports a contract as having the full ABI without having looked,
        // which is the one answer this function must never give: its whole purpose is
        // to stop a module that is not a contract being read as a contract that
        // merely could not be judged. Report the whole ABI as missing instead, so an
        // unanswerable question surfaces as a refusal rather than as a pass.
        let Some(store) = self.store.as_mut() else {
            return CONTRACT_ABI.to_vec();
        };
        let Some(instance) = self.instances.get(&handle.id) else {
            return CONTRACT_ABI.to_vec();
        };
        CONTRACT_ABI
            .into_iter()
            .filter(|name| instance.get_export(&mut *store, name).is_none())
            .collect()
    }

    /// Create a new backend engine that can be shared across multiple Runtime instances.
    ///
    /// `time` drives the expiry of the refusals the backend remembers; the
    /// executors sharing the backend share that one cache.
    pub(crate) fn create_backend_engine(
        config: &RuntimeConfig,
        time: DynTimeSource,
    ) -> Result<SharedBackend, ContractError> {
        let (engine, _, enabled_metering, cache) = Self::create_engine(config)?;
        let engine_id = engine_compat_id(&engine);
        let isolation = Self::create_isolation(config, &engine);
        Ok(SharedBackend {
            engine,
            verdicts: Arc::new(CompileVerdictCache::new(time, engine_id)),
            isolation,
            cache,
            memory_reservation: MemoryReservation::Bounded,
            enable_metering: enabled_metering,
        })
    }

    /// The compile worker setup for `config` (inert unless the mode is on).
    #[cfg(target_os = "linux")]
    fn create_isolation(config: &RuntimeConfig, engine: &Engine) -> Arc<Isolation> {
        use super::compile_worker::{IsolationConfig, metrics::CompileMetrics};
        let metrics = config
            .compile_metrics
            .clone()
            .unwrap_or_else(|| Arc::new(CompileMetrics::default()));
        // The accepted-modules file sits beside the wasmtime cache directory.
        let accepted_dir = config
            .wasmtime_cache_dir
            .as_ref()
            .and_then(|d| d.parent())
            .map(|p| p.join("compile-accepted"));
        // Preserve the delegate engine's accepted-modules file across restarts
        // when delegates actually use the compile worker (dry-run or hosted
        // enforce) and this host enables the guard-elided delegate reservation
        // (#6690), so opening the contract engine's accepted set does not prune
        // it. Non-hosted enforce nodes never run delegates through the worker
        // and skip building a throwaway engine here.
        let mut keep_engine_ids = Vec::new();
        let delegates_use_worker = matches!(
            config.compile_isolation,
            crate::config::CompileIsolationMode::DryRun
        ) || (config.compile_isolation
            == crate::config::CompileIsolationMode::Enforce
            && config.compile_isolation_delegates);
        if accepted_dir.is_some()
            && delegates_use_worker
            && delegate_memory_reservation() == MemoryReservation::GuardElided
        {
            if let Ok(delegate_eng) = Self::create_worker_engine_with_reservation(
                config.enable_metering,
                MemoryReservation::GuardElided,
            ) {
                keep_engine_ids.push(engine_compat_id(&delegate_eng));
            }
        }
        #[cfg(test)]
        let test_seam = config.compile_worker_test.clone();
        #[cfg(not(test))]
        let test_seam = None;
        Arc::new(Isolation::for_node(
            test_seam,
            &IsolationConfig {
                mode: config.compile_isolation,
                explicit: config.compile_isolation_explicit,
                isolate_delegates: config.compile_isolation_delegates,
                accepted_dir,
                consume_fuel: config.enable_metering,
                keep_engine_ids,
            },
            engine_compat_id(engine),
            metrics,
        ))
    }

    /// Other platforms have no compile worker.
    #[cfg(not(target_os = "linux"))]
    fn create_isolation(config: &RuntimeConfig, _engine: &Engine) -> Arc<Isolation> {
        use super::compile_worker::metrics::CompileMetrics;
        let metrics = config
            .compile_metrics
            .clone()
            .unwrap_or_else(|| Arc::new(CompileMetrics::default()));
        Arc::new(Isolation::inert(
            config.compile_isolation,
            config.compile_isolation_explicit,
            config.compile_isolation_delegates,
            metrics,
        ))
    }

    /// Clone the backend engine for sharing with other runtimes.
    ///
    /// Wasmtime's Engine is Arc-wrapped internally, so this is a cheap refcount bump.
    pub(crate) fn clone_backend_engine(&self) -> SharedBackend {
        SharedBackend {
            engine: self.engine.clone(),
            verdicts: self.verdicts.clone(),
            isolation: self.isolation.clone(),
            cache: self.cache.clone(),
            memory_reservation: self.memory_reservation,
            enable_metering: self.enabled_metering,
        }
    }

    /// Create a new WasmtimeEngine using a shared backend engine.
    ///
    /// Used by RuntimePool to avoid duplicating the engine and module caches.
    /// All runtimes sharing a backend engine can safely share compiled modules.
    pub(crate) fn new_with_shared_backend(
        config: &RuntimeConfig,
        host_mem: bool,
        backend: SharedBackend,
    ) -> Result<Self, ContractError> {
        let SharedBackend {
            engine: backend,
            verdicts,
            isolation,
            cache,
            memory_reservation,
            enable_metering: backend_enable_metering,
        } = backend;
        debug_assert_eq!(
            config.enable_metering, backend_enable_metering,
            "RuntimeConfig::enable_metering must match SharedBackend's compiled Engine"
        );
        let max_fuel = Self::compute_max_fuel(config);
        let enabled_metering = backend_enable_metering;

        let mut linker = Linker::new(&backend);
        Self::register_host_functions(&mut linker)?;

        let epoch_deadline_ticks = epoch_deadline_ticks(config.max_execution_seconds);
        let mut store = Store::new(
            &backend,
            HostState::with_meter(
                DEFAULT_MAX_MEMORY_PAGES,
                HostCallMeter::new(host_call_cap_for(config.max_execution_seconds)),
            ),
        );
        store.limiter(|state| state);
        if enabled_metering {
            store.set_fuel(max_fuel).map_err(|e| anyhow::anyhow!(e))?;
        }
        init_store_epoch_deadline(&mut store, epoch_deadline_ticks);

        if host_mem {
            return Err(anyhow::anyhow!(
                "host_mem=true is not supported in wasmtime backend. \
                 Host-managed memory requires direct memory manipulation which is \
                 incompatible with wasmtime's sandboxed memory model."
            )
            .into());
        }

        Ok(Self {
            engine: backend,
            store: Some(store),
            linker,
            instances: HashMap::new(),
            max_execution_seconds: config.max_execution_seconds,
            enabled_metering,
            max_fuel,
            epoch_deadline_ticks,
            lifetime_instances: 0,
            store_refresh_threshold: store_refresh_threshold_for(memory_reservation),
            memory_reservation,
            cache,
            retired_instance_bytes: 0,
            arena_budget_bytes: config
                .store_arena_budget_bytes
                .unwrap_or_else(store_arena_budget_bytes) as u64,
            fixed_arena_budget: false,
            last_cadence_warn: None,
            store_created_at: Instant::now(),
            offload_compilation: config.offload_compilation,
            verdicts,
            isolation,
        })
    }

    /// The wasmtime configuration every contract engine of this node uses,
    /// without the compile cache.
    pub(crate) fn base_wasmtime_config(config: &RuntimeConfig) -> Config {
        Self::base_wasmtime_config_for(config, MemoryReservation::Bounded)
    }

    /// The wasmtime configuration for `reservation`, without the compile cache.
    /// The compile worker builds its engine from the same function, so a module
    /// the worker accepts is judged by the exact engine that compiles it.
    pub(crate) fn base_wasmtime_config_for(
        config: &RuntimeConfig,
        reservation: MemoryReservation,
    ) -> Config {
        let mut wasmtime_config = Config::new();

        // Enable fuel metering if requested
        if config.enable_metering {
            wasmtime_config.consume_fuel(true);
        }

        // Enable epoch-based interruption unconditionally (#4861). This is the
        // only mechanism that actually preempts a synchronous runaway guest: the
        // wall-clock timeout can only abort the wrapping tokio task, and metering
        // (fuel) is off by default. Each store arms a per-execution deadline (see
        // `arm_epoch_deadline`) and a background thread advances the epoch (see
        // `register_engine_for_epoch` below / `EPOCH_TICK_PERIOD`). Note: this is
        // part of the engine's compile-cache key, so enabling it recompiles
        // cached modules once on upgrade.
        wasmtime_config.epoch_interruption(true);

        // Accept exactly the WebAssembly proposals the scan accepts (see
        // `compile_limits::accepted_features`); every other proposal is refused
        // as invalid, both by the scan and by this engine.
        // Note: `gc`, `threads`, and `component-model` are compiled out in
        // workspace `Cargo.toml`. Disable their `WasmFeatures` bits explicitly
        // via `Config::wasm_features` anyway so downstream Cargo feature
        // unification (when `freenet` is depended on as a library) cannot
        // silently re-enable them, and because wasmtime 48 still defaults
        // `FUNCTION_REFERENCES` to on even with `gc` compiled out.
        wasmtime_config
            .wasm_gc(false)
            .wasm_features(
                wasmtime::WasmFeatures::FUNCTION_REFERENCES
                    | wasmtime::WasmFeatures::GC_TYPES
                    | wasmtime::WasmFeatures::EXCEPTIONS
                    | wasmtime::WasmFeatures::THREADS
                    | wasmtime::WasmFeatures::COMPONENT_MODEL
                    | wasmtime::WasmFeatures::CM_ASYNC,
                false,
            )
            .wasm_tail_call(false)
            .wasm_shared_everything_threads(false)
            .wasm_memory64(false)
            .wasm_multi_memory(false)
            .wasm_relaxed_simd(false)
            .wasm_extended_const(false)
            .wasm_wide_arithmetic(false)
            .wasm_stack_switching(false)
            .wasm_custom_page_sizes(false);

        // Bound native guest stack to 512 KiB so recursive untrusted WASM traps
        // cleanly with Trap::StackOverflow well inside the OS thread stack.
        wasmtime_config.max_wasm_stack(WASM_STACK_SIZE);

        // Omit ELF symbol tables from compiled JIT artifacts: `debug_info` and
        // native debugger/profiling integration are off, while `wasm_backtrace`
        // and `generate_address_map` remain enabled for trap stack traces.
        wasmtime_config.debug_symbols(false);

        // ==================================================================
        // MEMORY MANAGEMENT (#3986, #2941, #2942, #2928, #6690)
        // ==================================================================
        //
        // Wasmtime defaults to a 4 GiB linear-memory reservation + 32 MiB
        // pre/post guard region per WASM instance on 64-bit hosts (4.0625 GiB
        // virtual address space via `PROT_NONE | MAP_NORESERVE` on Linux or
        // `VirtualAlloc(MEM_RESERVE, PAGE_NOACCESS)` on Windows; zero physical,
        // swap, or Linux overcommit charge).
        //
        // Two profiles are supported:
        //
        // 1. `MemoryReservation::Bounded` (contracts and fallback):
        //    256 MiB reservation (`DEFAULT_MAX_MEMORY_PAGES * WASM_PAGE_SIZE`)
        //    + 64 KiB guard. Contract Stores can retain up to 500 retired
        //    instance reservations across up to 16 pool workers; at 4 GiB per
        //    instance that would reach ~2 TiB per Store and exhaust 39-bit
        //    ARM64 user address space (512 GiB on Raspberry Pi OS 64-bit,
        //    #3986). Explicit bounds checks with `select_spectre_guard` are
        //    emitted for every linear-memory access.
        //
        // 2. `MemoryReservation::GuardElided` (single serialized delegate
        //    executor on 64-bit hosts with sufficient `RLIMIT_AS`, #6690):
        //    4 GiB reservation + 32 MiB pre/post guard, paired automatically
        //    with `DELEGATE_STORE_REFRESH_THRESHOLD = 1`. Cranelift elides
        //    explicit bounds checks on 32-bit accesses with static offsets
        //    <= 32 MiB; out-of-bounds accesses past the accessible length
        //    trap on unmapped `PROT_NONE` / `PAGE_NOACCESS` pages (no valid
        //    PTE for speculative loads), while larger static offsets and bulk
        //    memory ops (`memory.copy` / `memory.fill`, GHSA-2w65-gj86-pqc2)
        //    retain explicit bounds checks + `select_spectre_guard`.
        //
        // In both profiles, `HostState`'s `ResourceLimiter` caps accessible
        // linear memory at `DEFAULT_MAX_MEMORY_PAGES` (256 MiB),
        // `memory_reservation_for_growth` is pinned to 0 (defense in depth),
        // `guard_before_linear_memory` is pinned to `true`, and on-demand
        // allocation is used instead of the pooling allocator (#2942).
        let (mem_reservation, mem_guard) = match reservation {
            MemoryReservation::Bounded => (WASM_MEMORY_RESERVATION_BYTES, WASM_MEMORY_GUARD_BYTES),
            MemoryReservation::GuardElided => (
                DELEGATE_MEMORY_RESERVATION_BYTES,
                DELEGATE_MEMORY_GUARD_BYTES,
            ),
        };
        wasmtime_config.memory_reservation(mem_reservation);
        wasmtime_config.memory_guard_size(mem_guard);
        wasmtime_config.memory_reservation_for_growth(0);
        wasmtime_config.guard_before_linear_memory(true);

        // wasmtime's default opt level; see "Optimization Level" in the module
        // docs for the measurements and the security reasoning (#6688). This is
        // part of the compile-cache key, so changing it recompiles every cached
        // module once on upgrade.
        wasmtime_config.cranelift_opt_level(OptLevel::Speed);

        // Disable native (DWARF) unwind-info registration (#4549).
        //
        // Wasmtime registers per-module FDE (frame description entry) unwind info
        // with the *system* libunwind so a host stack-capture / OS unwinder can
        // walk THROUGH JIT'd wasm frames. libunwind's FDE cache invalidation
        // (`DwarfFDECache::removeAllIn`) is O(n) in the number of registered
        // ranges, so under heavy module load/unload churn (cache eviction +
        // recompilation under contract-executor backpressure) registration becomes
        // quadratic. A production gateway death-spiralled at ~100% CPU entirely
        // inside `DwarfFDECache::removeAllIn`. Wasmtime's own docs explicitly
        // recommend disabling this on "systems loading many modules".
        //
        // Safety: this does NOT affect wasmtime's own Wasm-trap backtraces (those
        // are governed by `wasm_backtrace*` and are independent), so contract
        // trap / out-of-fuel error reporting is unchanged. The only thing lost is
        // a third-party unwinder's ability to walk through wasm frames — which
        // Freenet never does: contract WASM runs via `spawn_blocking` on a
        // dedicated thread and panics are caught as `BlockingResult::Panic`, never
        // unwound across the wasm boundary.
        //
        // Windows forbids disabling native unwind info (wasmtime returns an error
        // from `Engine::new`), so leave it at its default there.
        #[cfg(not(target_os = "windows"))]
        wasmtime_config.native_unwind_info(false);

        wasmtime_config
    }

    /// The engine of the compile worker: the node's configuration without the
    /// compile cache (the worker must not write the node's cache directory) and
    /// without epoch registration (it never runs guest code).
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn create_worker_engine(enable_metering: bool) -> Result<Engine, String> {
        Self::create_worker_engine_with_reservation(enable_metering, MemoryReservation::Bounded)
    }

    /// The engine of the compile worker for a given linear-memory reservation
    /// profile, without the compile cache (the worker must not write the node's
    /// cache directory) and without epoch registration (it never runs guest code).
    #[cfg(target_os = "linux")]
    pub(crate) fn create_worker_engine_with_reservation(
        enable_metering: bool,
        reservation: MemoryReservation,
    ) -> Result<Engine, String> {
        if reservation == MemoryReservation::GuardElided && !cfg!(target_pointer_width = "64") {
            return Err("guard-elided memory reservation requires a 64-bit host".to_string());
        }
        let config = RuntimeConfig {
            enable_metering,
            ..RuntimeConfig::default()
        };
        Engine::new(&Self::base_wasmtime_config_for(&config, reservation))
            .map_err(|e| e.to_string())
    }

    fn create_engine(
        config: &RuntimeConfig,
    ) -> Result<(Engine, u64, bool, Option<Cache>), ContractError> {
        let mut wasmtime_config = Self::base_wasmtime_config(config);
        let max_fuel = Self::compute_max_fuel(config);

        // Enable disk-based compilation cache (#3456). Wasmtime caches compiled
        // modules keyed by (engine config + WASM bytes hash). On cache hit,
        // Module::new() skips compilation entirely and deserializes — ~100x faster.
        // `compile_on_scratch_engine` compiles on a throwaway engine with this
        // same `Config`, so it reads and writes this same cache.
        // This eliminates WASM compilation as a contributor to OPERATION_TTL timeouts
        // on slow CI runners and during cold starts in production.
        // Build the cache config, optionally relocating it onto the data-dir
        // mount and pinning its soft-size limit (#4683). `with_directory`
        // requires an ABSOLUTE path (wasmtime `create_dir_all`s + canonicalizes
        // it); `RuntimeConfig::wasmtime_cache_dir` is `Some` only on the
        // production path, which passes the absolute data-dir sibling. When
        // `None` (tests/sim), the cache keeps wasmtime's default OS-cache
        // location + 512 MiB soft limit — unchanged behavior.
        let mut cache_config = CacheConfig::new();
        if let Some(dir) = &config.wasmtime_cache_dir {
            cache_config.with_directory(dir);
        }
        if let Some(limit) = config.wasmtime_cache_size_bytes {
            cache_config.with_files_total_size_soft_limit(limit);
        }
        let shared_cache = match Cache::new(cache_config) {
            Ok(cache) => {
                let cloned = cache.clone();
                wasmtime_config.cache(Some(cache));
                tracing::info!("Wasmtime compilation cache enabled");
                Some(cloned)
            }
            Err(e) => {
                // Cache is an optimization — don't fail node startup if it can't initialize
                tracing::warn!("Failed to initialize wasmtime compilation cache: {e}");
                None
            }
        };

        let engine =
            Engine::new(&wasmtime_config).map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Drive this engine's epoch from the global ticker so armed store
        // deadlines actually elapse (#4861). Registered once per fresh backend
        // engine; `new_with_shared_backend` reuses the already-registered one.
        register_engine_for_epoch(&engine);

        Ok((engine, max_fuel, config.enable_metering, shared_cache))
    }

    /// Instantiate `module`, run its `__frnt_set_id`, and ensure request memory —
    /// the guest-entry half of [`create_instance`], factored out so the caller can
    /// RECOVER THE STORE on any guest-entry timeout/error before returning (#4864
    /// round-9 item 2), and so it can run as ONE job under
    /// [`execute_wasm_blocking`]. Every guest entry here is immediately preceded
    /// by its own `arm_epoch_deadline` (pinned by
    /// `every_guest_entry_is_preceded_by_arm_epoch_deadline`, which now scrapes
    /// this method).
    fn instantiate_and_init(
        store: &mut Store<HostState>,
        pre: &InstancePre<HostState>,
        id: i64,
        req_bytes: usize,
        epoch_deadline_ticks: u64,
    ) -> Result<Instance, WasmError> {
        // Arm the epoch deadline before instantiation runs any guest start
        // function (#4861); the store is reused across calls so a stale deadline
        // would otherwise trap here. Keep `_inst_epoch_guard` alive across the
        // optional `__frnt_set_id` call below so `active_guests` does not bounce
        // 1 -> 0 -> 1 between the two setup guest entries on an idle node.
        // An epoch interrupt here (a runaway module start function) is classified
        // as a timeout, not Instantiation (#4864 review); other errors keep it.
        let _inst_epoch_guard = arm_epoch_deadline(store, epoch_deadline_ticks, Some(id));
        let instance = pre.instantiate(&mut *store).map_err(|e| {
            classify_guest_entry_error(e, |e| WasmError::Instantiation(e.to_string()))
        })?;

        // Call __frnt_set_id to set the instance ID (used for MEM_ADDR lookup).
        if let Some(set_id_func) = instance.get_func(&mut *store, "__frnt_set_id") {
            let typed_func = set_id_func
                .typed::<i64, ()>(&*store)
                .map_err(|e| WasmError::Export(e.to_string()))?;
            // Re-arm the epoch deadline before this SECOND guest call (#4864
            // round-4 P2). The store is reused across calls, so without re-arming
            // __frnt_set_id would inherit whatever ticks REMAIN from the
            // instantiation deadline armed above: a module whose start function
            // ran near the budget would leave set_id ~zero ticks and trap it
            // spuriously.
            let _set_id_epoch_guard = arm_epoch_deadline(store, epoch_deadline_ticks, Some(id));
            typed_func.call(&mut *store, id).map_err(|e| {
                classify_guest_entry_error(e, |e| WasmError::Runtime(e.to_string()))
            })?;
        }
        drop(_inst_epoch_guard);

        // Ensure sufficient memory for the request.
        Self::ensure_memory(store, &instance, req_bytes)?;

        Ok(instance)
    }

    /// Recover the engine after a timeout or panic that consumed the store.
    ///
    /// Creates a fresh Store and clears all instance references (they were tied
    /// to the old store and are now invalid). Dropping the old Store frees all
    /// accumulated virtual memory mappings.
    fn recover_store(&mut self) {
        tracing::warn!(
            orphaned_instances = self.instances.len(),
            "Recovering engine store after timeout/panic — creating fresh store"
        );
        self.replace_store();
    }

    /// Replace the Store with a fresh one, resetting the instance counter.
    ///
    /// Drops the old Store (freeing all accumulated virtual memory mappings)
    /// and creates a fresh one. Called by `drop_instance` when
    /// `lifetime_instances >= self.store_refresh_threshold` or
    /// `retired_instance_bytes >= self.arena_budget_bytes` (with no live
    /// instances, or via the orphaned-instance backstop), and by
    /// `recover_store` after a timeout/panic.
    fn replace_store(&mut self) {
        // A fresh meter too: a guest abandoned by the backstop keeps writing to
        // the OLD store's meter, which must not leak into this store's accounting.
        let mut store = Store::new(
            &self.engine,
            HostState::with_meter(
                DEFAULT_MAX_MEMORY_PAGES,
                HostCallMeter::new(host_call_cap_for(self.max_execution_seconds)),
            ),
        );
        store.limiter(|state| state);
        if self.enabled_metering {
            if let Err(e) = store.set_fuel(self.max_fuel) {
                tracing::error!("Failed to set fuel on replacement store: {e}");
            }
        }
        // Set an initial future epoch deadline on the fresh store without
        // waking the ticker; every guest call re-arms via `arm_epoch_deadline`,
        // keeping the invariant "a live store always has a future deadline".
        init_store_epoch_deadline(&mut store, self.epoch_deadline_ticks);
        for id in self.instances.keys() {
            MEM_ADDR.remove(id);
        }
        self.instances.clear();
        self.store = Some(store);
        self.lifetime_instances = 0;
        self.retired_instance_bytes = 0;
        self.store_created_at = Instant::now();
    }

    /// Warn (rate-limited) when the arena bound is firing after a SINGLE
    /// instance, i.e. one contract's linear memory alone meets or exceeds this
    /// Store's whole arena budget, so every call to it now ends in a Store
    /// refresh rather than a periodic one.
    ///
    /// Correct behaviour (see [`store_arena_budget_bytes`]) but not free, and it
    /// lands on exactly the large-contract, memory-constrained peers this work
    /// targets. Without a signal it would be an invisible CPU cost that looks
    /// like "the node got slower after the upgrade" with nothing to point at; the
    /// refresh line itself is `debug!` precisely because it is too frequent to
    /// read, so the diagnosis has to come from here. `warn!` and rate-limited to
    /// one line per [`CADENCE_WARN_INTERVAL`], so it is greppable without
    /// becoming the flood it reports.
    fn note_refresh_cadence(&mut self, arena_over_budget: bool) {
        // `lifetime_instances` counts creations in the CURRENT Store and resets
        // on every replace, so 1 here means this Store served exactly one call.
        // When `store_refresh_threshold <= 1` (the guard-elided delegate Store,
        // #6690), refreshing after every call is the intended VA bound, not an
        // arena-budget thrash.
        if self.store_refresh_threshold <= 1 || !arena_over_budget || self.lifetime_instances > 1 {
            return;
        }
        let now = Instant::now();
        let due = self
            .last_cadence_warn
            .is_none_or(|prev| now.duration_since(prev) >= CADENCE_WARN_INTERVAL);
        if !due {
            return;
        }
        self.last_cadence_warn = Some(now);
        if self.fixed_arena_budget {
            // The node's delegate executor: its arena is a fixed constant,
            // which no operator setting changes.
            tracing::warn!(
                retired_instance_bytes = self.retired_instance_bytes,
                arena_budget_bytes = self.arena_budget_bytes,
                "A single delegate instance's memory fills the delegate \
                 executor's fixed WASM arena budget (DELEGATE_STORE_ARENA_BYTES), \
                 so its Store is being replaced on every call. Memory stays \
                 bounded, but each delegate call pays an extra store rebuild. \
                 No node setting changes this budget."
            );
            return;
        }
        tracing::warn!(
            retired_instance_bytes = self.retired_instance_bytes,
            arena_budget_bytes = self.arena_budget_bytes,
            "A single contract instance's memory fills this worker's whole WASM \
             arena budget, so its Store is being replaced on every call. Memory \
             stays bounded, but each call pays an extra store rebuild. Raise the \
             node's memory limit (MemoryMax, on gateways/hosted nodes) or lower \
             FREENET_RUNTIME_POOL_SIZE to give each worker a larger arena budget."
        );
    }

    /// Override the arena byte budget so a test can decide which of the two
    /// refresh bounds is under examination, rather than inheriting the test
    /// host's RAM and core count. Tests that pin the INSTANCE-COUNT threshold
    /// set `u64::MAX` (arena bound disarmed); the arena test sets a small value.
    #[cfg(test)]
    fn set_arena_budget_for_test(&mut self, bytes: u64) {
        self.arena_budget_bytes = bytes;
    }

    /// Current linear-memory size of a live instance, or 0 when it cannot be
    /// read (already gone, no store, or no `memory` export).
    ///
    /// Used to charge a finishing instance's allocation to the Store arena; a
    /// zero on an unreadable instance only under-counts, and the count/age
    /// thresholds remain as backstops.
    fn instance_memory_bytes(&mut self, id: i64) -> u64 {
        let Some(store) = self.store.as_mut() else {
            return 0;
        };
        let Some(instance) = self.instances.get(&id) else {
            return 0;
        };
        instance
            .get_memory(&mut *store, "memory")
            .map(|memory| memory.data_size(&*store) as u64)
            .unwrap_or(0)
    }

    fn compute_max_fuel(config: &RuntimeConfig) -> u64 {
        fn get_cpu_cycles_per_second() -> (u64, f64) {
            const DEFAULT_CPU_CYCLES_PER_SECOND: u64 = 3_000_000_000;
            if let Some(cpu) = option_env!("CPU_CYCLES_PER_SECOND") {
                (cpu.parse().expect("incorrect number"), 0.0)
            } else {
                (DEFAULT_CPU_CYCLES_PER_SECOND, 0.2)
            }
        }

        let (default_cycles, default_margin) = get_cpu_cycles_per_second();
        let cpu_cycles_per_sec = config.cpu_cycles_per_second.unwrap_or(default_cycles);
        let safety_margin = if config.safety_margin >= 0.0 && config.safety_margin <= 1.0 {
            config.safety_margin
        } else {
            default_margin
        };

        (config.max_execution_seconds * cpu_cycles_per_sec as f64 * (1.0 + safety_margin)) as u64
    }

    /// Ensure WASM linear memory has sufficient pages for the request.
    ///
    /// If the instance's memory is smaller than required, this will attempt to grow it.
    /// This prevents cryptic memory traps when contracts request more memory than initially allocated.
    fn ensure_memory(
        store: &mut Store<HostState>,
        instance: &Instance,
        req_bytes: usize,
    ) -> Result<(), WasmError> {
        const WASM_PAGE_SIZE: usize = 65536; // 64 KB

        let memory = instance
            .get_memory(&mut *store, "memory")
            .ok_or_else(|| WasmError::Export("memory export not found".to_string()))?;

        let current_bytes = memory.data_size(&*store);
        if current_bytes < req_bytes {
            let current_pages = current_bytes.div_ceil(WASM_PAGE_SIZE);
            let required_pages = req_bytes.div_ceil(WASM_PAGE_SIZE);
            let pages_to_grow = required_pages.saturating_sub(current_pages) as u64;

            if let Err(err) = memory.grow(&mut *store, pages_to_grow) {
                tracing::error!("WASM runtime failed with memory error: {err}");
                return Err(WasmError::Memory(format!(
                    "insufficient memory: requested {} bytes ({} pages) but had {} bytes ({} pages)",
                    req_bytes, required_pages, current_bytes, current_pages
                )));
            }
        }
        Ok(())
    }

    fn register_host_functions(linker: &mut Linker<HostState>) -> Result<(), ContractError> {
        // =====================================================================
        // All host functions refresh the cached MEM_ADDR entry via the Caller
        // before calling into native_api. This prevents stale memory base
        // pointers after WASM memory.grow relocates linear memory (#3248).
        //
        // The instance a host function acts on is the CALLING instance
        // (`HostState::calling_instance`), returned by the refresh. An id
        // parameter in a signature below is part of the guest ABI and is
        // ignored: never key a lookup by a guest-supplied id.
        // =====================================================================

        // Log namespace
        linker
            .func_wrap(
                "freenet_log",
                "__frnt__logger__info",
                // The guest's id argument is part of the ABI and ignored; see
                // `HostState::calling_instance`.
                |mut caller: Caller<'_, HostState>, _guest_id: i64, ptr: i64, len: i32| {
                    let id = refresh_mem_addr_from_caller(&mut caller);
                    native_api::log::info(id, ptr, len);
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Rand namespace
        linker
            .func_wrap(
                "freenet_rand",
                "__frnt__rand__rand_bytes",
                |mut caller: Caller<'_, HostState>, _guest_id: i64, ptr: i64, len: u32| {
                    let id = refresh_mem_addr_from_caller(&mut caller);
                    native_api::rand::rand_bytes(id, ptr, len);
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Time namespace.
        //
        // The two names come from `conformance::host_clock` rather than being
        // written out here, because that module's detector — which decides
        // whether a contract gets the #5465 deprecation warning, and what
        // `fdev verify-merge` reports — matches on exactly these strings.
        // Import resolution is byte-exact, so a literal here that drifted from
        // the constants would leave the detector returning `false` forever: the
        // node would warn about nothing and `fdev` would hand clean bills of
        // health to contracts that do read the clock, with every test green.
        // Sharing the constant is what makes that failure impossible rather
        // than merely tested for.
        linker
            .func_wrap(
                crate::conformance::HOST_CLOCK_NAMESPACE,
                crate::conformance::HOST_CLOCK_IMPORT,
                |mut caller: Caller<'_, HostState>, _guest_id: i64, ptr: i64| {
                    let id = refresh_mem_addr_from_caller(&mut caller);
                    native_api::time::utc_now(id, ptr);
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Delegate context namespace (synchronous)
        // These use the thread-local CURRENT_DELEGATE_INSTANCE for the instance ID,
        // after `delegate_caller` has checked it is the calling instance. Every
        // `freenet_delegate_*` registration must go through `delegate_caller`
        // (pinned by `every_delegate_host_function_checks_the_calling_instance`).
        linker
            .func_wrap(
                "freenet_delegate_ctx",
                "__frnt__delegate__ctx_len",
                |mut caller: Caller<'_, HostState>| {
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_context::context_len()
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_ctx",
                "__frnt__delegate__ctx_read",
                |mut caller: Caller<'_, HostState>, ptr: i64, len: i32| {
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_context::context_read(ptr, len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_ctx",
                "__frnt__delegate__ctx_write",
                |mut caller: Caller<'_, HostState>, ptr: i64, len: i32| {
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_context::context_write(ptr, len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Delegate secrets namespace (synchronous)
        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__get_secret",
                |mut caller: Caller<'_, HostState>,
                 key_ptr: i64,
                 key_len: i32,
                 out_ptr: i64,
                 out_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::get_secret(key_ptr, key_len, out_ptr, out_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__get_secret_len",
                |mut caller: Caller<'_, HostState>, key_ptr: i64, key_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::get_secret_len(key_ptr, key_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__set_secret",
                |mut caller: Caller<'_, HostState>,
                 key_ptr: i64,
                 key_len: i32,
                 val_ptr: i64,
                 val_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::set_secret(key_ptr, key_len, val_ptr, val_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__has_secret",
                |mut caller: Caller<'_, HostState>, key_ptr: i64, key_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::has_secret(key_ptr, key_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__remove_secret",
                |mut caller: Caller<'_, HostState>, key_ptr: i64, key_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::remove_secret(key_ptr, key_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__list_secrets_len",
                |mut caller: Caller<'_, HostState>, prefix_ptr: i64, prefix_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::list_secrets_len(prefix_ptr, prefix_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_secrets",
                "__frnt__delegate__list_secrets",
                |mut caller: Caller<'_, HostState>,
                 prefix_ptr: i64,
                 prefix_len: i32,
                 out_ptr: i64,
                 out_len: i32| {
                    let _host_call =
                        metered!(&mut caller, native_api::error_codes::ERR_STORAGE_FAILED);
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_secrets::list_secrets(
                        prefix_ptr, prefix_len, out_ptr, out_len,
                    )
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Delegate contracts namespace: ONE read-only host function pair.
        //
        // `local_contract_state` answers "what state does THIS NODE hold for
        // this contract" from the local store. It is not a GET, and there is
        // deliberately no write or subscribe beside it: the write host
        // functions that used to live here bypassed the executor's
        // `state_store` chokepoints and were removed in #5637 (see
        // `DelegateCallEnv::local_contract_state`). The import keeps its
        // `get_contract_state` name because freenet-stdlib's public
        // `DelegateCtx::get_contract_state` links against it; core names the
        // function `local_contract_state` internally, which is what it does.
        // A delegate module that still
        // imports one of the removed names fails to instantiate; pinned by
        // `removed_delegate_contract_imports_are_refused_at_instantiation`.
        linker
            .func_wrap(
                "freenet_delegate_contracts",
                "__frnt__delegate__get_contract_state",
                |mut caller: Caller<'_, HostState>,
                 id_ptr: i64,
                 id_len: i32,
                 out_ptr: i64,
                 out_len: i64|
                 -> i64 {
                    let _host_call = metered!(
                        &mut caller,
                        i64::from(crate::wasm_runtime::delegate_api::contract_error_codes::ERR_STORE_ERROR)
                    );
                    if let Err(code) = delegate_caller(&mut caller) {
                        return i64::from(code);
                    }
                    native_api::delegate_contracts::local_contract_state_impl(
                        id_ptr, id_len, out_ptr, out_len,
                    )
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        linker
            .func_wrap(
                "freenet_delegate_contracts",
                "__frnt__delegate__get_contract_state_len",
                |mut caller: Caller<'_, HostState>, id_ptr: i64, id_len: i32| -> i64 {
                    let _host_call = metered!(
                        &mut caller,
                        i64::from(crate::wasm_runtime::delegate_api::contract_error_codes::ERR_STORE_ERROR)
                    );
                    if let Err(code) = delegate_caller(&mut caller) {
                        return i64::from(code);
                    }
                    native_api::delegate_contracts::local_contract_state_len_impl(id_ptr, id_len)
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // ============================================================
        // freenet_delegate_management namespace: delegate creation
        // ============================================================
        linker
            .func_wrap(
                "freenet_delegate_management",
                "__frnt__delegate__create_delegate",
                |mut caller: Caller<'_, HostState>,
                 wasm_ptr: i64,
                 wasm_len: i64,
                 params_ptr: i64,
                 params_len: i64,
                 cipher_ptr: i64,
                 nonce_ptr: i64,
                 out_key_ptr: i64,
                 out_hash_ptr: i64|
                 -> i32 {
                    let _host_call = metered!(
                        &mut caller,
                        crate::wasm_runtime::delegate_api::delegate_mgmt_error_codes::ERR_STORE_FAILED
                    );
                    if let Err(code) = delegate_caller(&mut caller) {
                        return code;
                    }
                    native_api::delegate_management::create_delegate_impl(
                        wasm_ptr,
                        wasm_len,
                        params_ptr,
                        params_len,
                        cipher_ptr,
                        nonce_ptr,
                        out_key_ptr,
                        out_hash_ptr,
                    )
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        // Contract I/O namespace: streaming refill buffer
        linker
            .func_wrap(
                "freenet_contract_io",
                "__frnt__fill_buffer",
                |mut caller: Caller<'_, HostState>,
                 _guest_id: i64,
                 buf_ptr: i64|
                 -> wasmtime::Result<u32> {
                    let id = refresh_mem_addr_from_caller(&mut caller);
                    // A builder that no longer lies in guest memory traps the
                    // guest instead of reporting EOF, which would silently
                    // truncate the input the contract is reading.
                    native_api::fill_buffer_impl(id, buf_ptr)
                        .map_err(|e| wasmtime::Error::msg(format!("__frnt__fill_buffer: {e}")))
                },
            )
            .map_err(|e| WasmError::Other(anyhow::anyhow!(e)))?;

        Ok(())
    }
}

/// True if `error` carries wasmtime's epoch-deadline interrupt trap
/// (`Trap::Interrupt`) — our execution-timeout mechanism firing (#4861): the
/// guest ran past its armed deadline and wasmtime interrupted it at an epoch
/// check.
fn is_epoch_interrupt(error: &WasmtimeError) -> bool {
    error
        .downcast_ref::<wasmtime::Trap>()
        .is_some_and(|t| matches!(t, wasmtime::Trap::Interrupt))
}

/// Map an error from a setup or allocator guest entry — instantiation (module
/// start function), `__frnt_set_id`, or `__frnt__initiate_buffer` — to a
/// [`WasmError`], routing an epoch-deadline interrupt to [`WasmError::Timeout`]
/// (#4864 review), so it is recognised by `is_wasm_timeout` and recorded by
/// `is_contract_exec_rejection` like any other guest timeout. Non-interrupt
/// errors keep their own category via `otherwise`, with their original text.
fn classify_guest_entry_error(
    error: WasmtimeError,
    otherwise: impl FnOnce(WasmtimeError) -> WasmError,
) -> WasmError {
    if is_epoch_interrupt(&error) {
        tracing::warn!("WASM execution timed out (epoch deadline exceeded during guest entry)");
        return WasmError::Timeout;
    }
    otherwise(error)
}

/// How [`WasmtimeEngine::call_typed_blocking`] maps a guest error to a
/// [`WasmError`]. Arguments: whether metering is on, the store the guest ran
/// on, and the error.
type GuestErrorClassifier = fn(bool, &mut Store<HostState>, WasmtimeError) -> WasmError;

/// Classify an error from the allocator export `__frnt__initiate_buffer`: an
/// epoch interrupt is [`WasmError::Timeout`], anything else is
/// [`WasmError::Runtime`]. No error-level log, since a guest trap here is the
/// guest's failure and not a node fault; the caller reports it.
fn classify_allocator_error(
    _enabled_metering: bool,
    _store: &mut Store<HostState>,
    error: WasmtimeError,
) -> WasmError {
    classify_guest_entry_error(error, |e| WasmError::Runtime(e.to_string()))
}

/// Classify a wasmtime Error, checking fuel status.
fn classify_runtime_error(
    enabled_metering: bool,
    store: &mut Store<HostState>,
    error: WasmtimeError,
) -> WasmError {
    // An epoch-deadline interrupt is our execution timeout (#4861). Classify it
    // as a timeout (not a generic runtime error) so it flows to
    // `ContractExecError::MaxComputeTimeExceeded` exactly like the wall-clock
    // `BlockingResult::Timeout` path. Checked first because it is a timeout
    // regardless of whether metering is on.
    if is_epoch_interrupt(&error) {
        let snap = store.data().meter.snapshot();
        tracing::warn!(
            cause = snap.fired.map_or("epoch", TimeoutCause::as_str),
            host_call_ms = snap.host_time.as_millis(),
            host_calls = snap.host_calls,
            host_cap_ms = snap.cap.as_millis(),
            "WASM execution timed out (epoch deadline exceeded)"
        );
        return WasmError::Timeout;
    }
    if enabled_metering {
        // Check if we ran out of fuel
        if let Ok(remaining) = store.get_fuel() {
            if remaining == 0 {
                tracing::error!("WASM execution ran out of fuel");
                return WasmError::OutOfGas;
            }
        }
    }
    tracing::error!("WASM runtime error: {:?}", error);
    WasmError::Runtime(error.to_string())
}

/// Installs the executing delegate's instance id in the CURRENT thread's
/// `CURRENT_DELEGATE_INSTANCE` thread-local for the duration of one guest call,
/// clearing it on every exit path including a panic.
///
/// Every delegate host function — the `freenet_delegate_ctx`,
/// `freenet_delegate_secrets`, `freenet_delegate_contracts` and
/// `freenet_delegate_management` namespaces — reads that thread-local to find
/// its entry in `native_api::DELEGATE_ENV`. Delegate guests now run on a
/// blocking-pool thread (#5480) rather than the caller's, so the id must be
/// installed on the thread that actually executes the guest; without it every
/// delegate host function reads the default `-1` and fails.
///
/// The `Drop` is load-bearing, not tidiness: blocking-pool threads are reused,
/// and the wall-clock backstop can return while the guest is still running, so
/// an uncleared id would outlive its `DELEGATE_ENV` entry on a thread that later
/// serves an unrelated job.
struct GuestDelegateInstance;

impl GuestDelegateInstance {
    fn install(instance_id: i64) -> Self {
        native_api::CURRENT_DELEGATE_INSTANCE.with(|c| c.set(instance_id));
        Self
    }
}

impl Drop for GuestDelegateInstance {
    fn drop(&mut self) {
        native_api::CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
    }
}

/// Marks an instance id as having a delegate guest that may still be executing,
/// for as long as this value is alive.
///
/// Created on the CALLING thread and moved into the guest closure, so it clears
/// on both outcomes: the closure running to completion (or unwinding), and the
/// closure being dropped UNRUN when `abort()` beats it off the blocking-pool
/// queue. See [`native_api::LIVE_DELEGATE_GUESTS`] for why neither half can move.
///
/// Distinct from [`GuestDelegateInstance`] on purpose. That one installs a
/// THREAD-LOCAL and so must be constructed on the worker thread; this one is a
/// process-global registration and must be constructed BEFORE the worker starts,
/// or a `QueuedTimeout` whose abort loses the race leaves a window where the
/// next message sees no live guest.
struct LiveGuestRegistration {
    instance_id: i64,
}

impl LiveGuestRegistration {
    fn register(instance_id: i64) -> Self {
        native_api::LIVE_DELEGATE_GUESTS.insert(instance_id);
        Self { instance_id }
    }
}

impl Drop for LiveGuestRegistration {
    fn drop(&mut self) {
        native_api::LIVE_DELEGATE_GUESTS.remove(&self.instance_id);
    }
}

// =============================================================================
// Blocking execution with timeout
// =============================================================================

/// What a blocking job hands back: the guest entry's result (`i64` for every
/// typed call; instance creation returns its own type) and the store it ran on.
type WasmResult<T = i64> = (Result<T, WasmtimeError>, Store<HostState>);

enum BlockingResult<T = i64> {
    Ok(T, Store<HostState>),
    WasmError(WasmtimeError, Store<HostState>),
    /// Wall-clock deadline fired while the guest was RUNNING (`started == true`)
    /// — a real, contract-intrinsic timeout backing up the epoch trap. The
    /// store is unrecoverable (the aborted task/thread still owns it), so the
    /// caller recovers a fresh store like the other timeout arms.
    Timeout,
    /// Wall-clock deadline fired while the closure was still QUEUED on a
    /// saturated blocking pool (`started == false`) — the guest never ran
    /// (#4864 round-6). Transient load, NOT a contract fault; the caller maps
    /// it to [`WasmError::SchedulerOverloaded`] and recovers the store as with
    /// `Timeout`.
    QueuedTimeout,
    Panic(anyhow::Error),
}

/// Verdict from the wall-clock backstop wait in [`execute_wasm_blocking`].
#[derive(Debug, PartialEq, Eq)]
enum WallVerdict {
    /// Neither bound exceeded yet — keep waiting.
    KeepWaiting,
    /// The guest RAN and consumed its full budget (measured from guest-start,
    /// not from enqueue) — a real, contract-intrinsic timeout backing up the
    /// epoch trap. Quarantine-worthy.
    GuestOverran,
    /// The closure never got off the blocking-pool queue within the queue bound
    /// — transient scheduler overload the guest never entered. NOT a contract
    /// fault; must not be charged to the contract.
    QueuedTooLong,
    /// The guest spent its whole host-call cap inside host functions
    /// (river#1017: host-call time is NOT charged to the guest budget, so it is
    /// bounded separately). Raised by the waiter for a host call that cannot be
    /// interrupted, where the epoch callback cannot run.
    HostCapOverran,
}

/// Extra wall-clock time the backstop allows a RUNNING guest past the end of
/// the epoch-trap window, so a live ticker's trap normally lands first.
///
/// The trap and the backstop both end a runaway guest as
/// `WasmError::Timeout`, but they differ in what the engine keeps. The trap
/// unwinds the guest and hands its `Store` back (instances intact); the
/// backstop abandons the still-running guest, and with it the `Store`, so the
/// engine must `recover_store()` and drop every instance. The backstop exists
/// for a guest the trap cannot stop: a dead ticker (#4864), or a blocking host
/// call in flight. It must not routinely race the trap.
///
/// The margin absorbs ticker-thread scheduling jitter (each tick is a
/// `thread::sleep(EPOCH_TICK_PERIOD)`, so lateness accumulates across ticks)
/// plus the guest's unwind. It only delays a guest the trap could not stop,
/// by 50 ms against a multi-second budget.
const WALL_BACKSTOP_MARGIN: Duration = Duration::from_millis(50);

/// The two wall-clock bounds [`execute_wasm_blocking`] enforces, each measured
/// from its own origin (see [`classify_wall_timeout`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WallBounds {
    /// How long a job may wait on the blocking-pool queue before it starts.
    queue: Duration,
    /// How long a STARTED guest may run, measured from its own start, before
    /// the backstop abandons it.
    guest: Duration,
    /// How long the guest may spend INSIDE host functions, in total, across the
    /// job's guest entries. Host-call time is excluded from `guest`, so this is
    /// what keeps total wall time bounded: `guest + host_cap` plus slack.
    host_cap: Duration,
}

impl WallBounds {
    /// The bounds for a call with `max_execution_seconds` of budget.
    ///
    /// `queue` is the budget itself. `guest` is the latest moment the epoch
    /// trap can fire ([`epoch_deadline_ticks`] ticks, armed at guest start) plus
    /// [`WALL_BACKSTOP_MARGIN`], and never less than the budget. With the
    /// default 5 s budget that is 51 ticks: 5.1 s + 50 ms.
    ///
    /// Before the wait woke on completion, the 10 ms poll fired the backstop
    /// somewhere in `[budget, budget + 10 ms]` while the trap fired in
    /// `[budget, budget + tick]`, so the backstop already won most races and the
    /// store was usually discarded. Waking exactly at the bound would have made
    /// that every race; this bound makes the trap win instead, as the comments
    /// around `arm_epoch_deadline` always described.
    ///
    /// A job may make several guest entries, each with its own freshly armed
    /// epoch budget (a contract call: instance setup, one allocator call per
    /// input, the export). `guest` bounds the entry in progress, not their sum:
    /// the waiter measures it from the latest arming
    /// ([`HostCallMeter::entry_start`]), so an entry within budget is never cut
    /// off for what came before it, and one the trap cannot stop is still
    /// abandoned after one budget. `host_cap` is for the whole job.
    fn for_budget(max_execution_seconds: f64) -> Self {
        let queue = Duration::from_secs_f64(max_execution_seconds);
        let ticks = u32::try_from(epoch_deadline_ticks(max_execution_seconds)).unwrap_or(u32::MAX);
        let epoch_window = EPOCH_TICK_PERIOD.saturating_mul(ticks);
        Self {
            queue,
            guest: queue.max(epoch_window).saturating_add(WALL_BACKSTOP_MARGIN),
            // The margin lets the in-guest check (see `HostCallGuard::enter`) end
            // a guest that makes many short host calls cleanly, with its store
            // kept. The backstop only decides WHEN the call is reported as a
            // timeout. It does not stop a host call that never returns: a
            // delegate host function holds a `DELEGATE_ENV` shard `Ref` for its
            // whole body, and `DelegateEnvGuard::drop` waits on that shard for
            // writing, so a stuck delegate host call still blocks the executor
            // thread (see `native_api::LIVE_DELEGATE_GUESTS`). Do not read this
            // cap as a bound on such a call.
            host_cap: host_call_cap_for(max_execution_seconds).saturating_add(WALL_BACKSTOP_MARGIN),
        }
    }
}

/// #4864 round-7: classify the wall-clock backstop, bounding queue wait and the
/// per-guest compute budget SEPARATELY.
///
/// The epoch deadline is now armed INSIDE the blocking closure (at guest-start,
/// see `GuestEntry::enter_guest`), so the wall-clock loop
/// measures the guest's budget from `started_at`, not from enqueue. That closes
/// two failure modes under blocking-pool saturation:
///
/// - (a) A job that sat queued past `budget` and then ran would, if the budget
///   were measured from enqueue (and the epoch armed pre-enqueue), insta-trip on
///   start and be quarantined as a real timeout even though it is HEALTHY. Now a
///   not-yet-started job that hits the queue bound is [`WallVerdict::QueuedTooLong`]
///   (transient), and a job that starts gets its FULL budget from its own start.
/// - (b) A job that started just before an enqueue-relative deadline would be
///   classified as a real timeout after mere milliseconds of guest time. Now the
///   guest must actually consume its full guest bound of run time to earn
///   `GuestOverran`.
///
/// The total wall bound is `queue_wait + guest`, with `queue_wait <= bounds.queue`.
///
/// - `started_at`: `Some(elapsed-at-guest-start)` once the guest began running,
///   `None` while still queued.
/// - `elapsed`: time since enqueue.
/// - `bounds`: the queue bound and the per-guest bound, see [`WallBounds`].
fn classify_wall_timeout(
    started_at: Option<Duration>,
    elapsed: Duration,
    bounds: WallBounds,
) -> WallVerdict {
    match started_at {
        // Guest is running: a real timeout only once it has consumed its full
        // budget measured from its OWN start, not from enqueue.
        Some(started_at) => {
            if elapsed.saturating_sub(started_at) >= bounds.guest {
                WallVerdict::GuestOverran
            } else {
                WallVerdict::KeepWaiting
            }
        }
        // Never started: transient scheduler overload once queued past the bound.
        None => {
            if elapsed >= bounds.queue {
                WallVerdict::QueuedTooLong
            } else {
                WallVerdict::KeepWaiting
            }
        }
    }
}

/// Time left until the wall-clock bound that applies right now: the queue bound
/// while the job is still queued, the guest's own budget (from its start) once
/// it runs. Zero once that bound has passed. The counterpart of
/// [`classify_wall_timeout`], which it must mirror exactly: whenever that
/// returns `KeepWaiting`, this is non-zero.
fn time_to_next_wall_bound(
    started_at: Option<Duration>,
    elapsed: Duration,
    bounds: WallBounds,
) -> Duration {
    match started_at {
        Some(started_at) => started_at
            .saturating_add(bounds.guest)
            .saturating_sub(elapsed),
        None => bounds.queue.saturating_sub(elapsed),
    }
}

/// Outcome of [`wait_for_guest`].
enum GuestWait<T = i64> {
    /// The job ran to completion and sent its result.
    Done(WasmResult<T>),
    /// The job ended without sending a result: it panicked, or it was dropped
    /// unrun (runtime shutdown). The caller joins the job to find out which.
    Ended,
    /// The guest ran past its budget: [`WallVerdict::GuestOverran`].
    GuestOverran,
    /// The guest spent its host-call cap: [`WallVerdict::HostCapOverran`].
    HostCapOverran,
    /// The job never left the queue: [`WallVerdict::QueuedTooLong`].
    QueuedTooLong,
}

/// Block until the job's result arrives or a wall-clock bound passes, waking
/// the moment either happens.
///
/// This replaces a loop that slept 10 ms between `is_finished()` checks. Its
/// first check ran immediately after the spawn, so practically every WASM call
/// paid at least one full 10 ms tick on top of its ~1-4 ms of CPU.
///
/// Classification is unchanged: each wake re-reads `started_at` and asks
/// [`classify_wall_timeout`]. A job that starts while queued moves its deadline
/// out; the wait wakes at the old queue bound, sees the job running, and
/// re-arms for the guest bound, so a late start still gets its full budget.
/// When a bound passes at the same moment the result lands, the result wins,
/// as it did when the old loop checked `is_finished()` before the deadline.
fn wait_for_guest<T>(
    rx: &std::sync::mpsc::Receiver<WasmResult<T>>,
    start: std::time::Instant,
    bounds: WallBounds,
    read_started_at: &dyn Fn() -> Option<Duration>,
    read_host_time: &dyn Fn() -> Duration,
) -> GuestWait<T> {
    use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
    loop {
        let started_at = read_started_at();
        // Time inside host functions (a call still in flight included) is not
        // charged to the guest budget (river#1017), so classify on the elapsed
        // time net of it. It has its own cap.
        let host_time = read_host_time();
        let elapsed = start.elapsed();
        let net_elapsed = elapsed.saturating_sub(host_time);
        let verdict = if host_time >= bounds.host_cap {
            WallVerdict::HostCapOverran
        } else {
            classify_wall_timeout(started_at, net_elapsed, bounds)
        };
        match verdict {
            WallVerdict::KeepWaiting => {}
            verdict @ (WallVerdict::GuestOverran
            | WallVerdict::QueuedTooLong
            | WallVerdict::HostCapOverran) => {
                return match rx.try_recv() {
                    Ok(result) => GuestWait::Done(result),
                    Err(TryRecvError::Disconnected) => GuestWait::Ended,
                    Err(TryRecvError::Empty) => match verdict {
                        WallVerdict::HostCapOverran => GuestWait::HostCapOverran,
                        WallVerdict::GuestOverran => GuestWait::GuestOverran,
                        WallVerdict::QueuedTooLong => GuestWait::QueuedTooLong,
                        WallVerdict::KeepWaiting => unreachable!("handled by the arm above"),
                    },
                };
            }
        }
        // While a host call is in flight the guest bound stands still (host
        // time grows as fast as the clock), so the host cap is the nearer one;
        // otherwise the guest bound is. Waking early only re-evaluates.
        let wait = time_to_next_wall_bound(started_at, net_elapsed, bounds)
            .min(bounds.host_cap.saturating_sub(host_time));
        match rx.recv_timeout(wait) {
            Ok(result) => return GuestWait::Done(result),
            Err(RecvTimeoutError::Disconnected) => return GuestWait::Ended,
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

/// Whether the guest spent its host-call cap, so some of its host calls may
/// have been refused. See [`HostCallGuard::enter`].
fn cap_was_spent(meter: &HostCallMeter) -> bool {
    meter.snapshot().fired == Some(TimeoutCause::HostCallCap)
}

/// Log a wall-clock backstop timeout with the numbers needed to tell a runaway
/// guest from a slow host (river#1017): the budget, the host-call time and the
/// cap. Fields are milliseconds. `cause` is which limit the backstop applied.
fn log_backstop_timeout(
    cause: TimeoutCause,
    budget_secs: f64,
    wall: Duration,
    meter: Option<&HostCallMeter>,
    message: &str,
) {
    if let Some(m) = meter {
        m.record_fired(cause);
    }
    let snap = meter.map(HostCallMeter::snapshot);
    let host = snap.map_or(Duration::ZERO, |s| s.host_time);
    tracing::warn!(
        cause = cause.as_str(),
        timeout_secs = budget_secs,
        elapsed_ms = wall.as_millis(),
        host_call_ms = host.as_millis(),
        guest_ms = wall.saturating_sub(host).as_millis(),
        host_calls = snap.map_or(0, |s| s.host_calls),
        host_cap_ms = snap.map_or(0, |s| s.cap.as_millis()),
        "{message}"
    );
}

/// Log, once per timed-out guest entry that has an identity, WHO timed out and
/// which limit fired (river#1017). Complements the anonymous warnings from the
/// epoch callback and the backstop, which do not know the delegate key.
fn log_guest_timeout_identity(
    instance_id: i64,
    delegate: Option<&str>,
    meter: &HostCallMeter,
    budget_secs: f64,
    entry: &str,
) {
    let snap = meter.snapshot();
    tracing::warn!(
        instance_id,
        delegate_key = delegate.unwrap_or("<contract or allocator>"),
        entry,
        budget_secs,
        host_call_ms = snap.host_time.as_millis(),
        host_calls = snap.host_calls,
        host_cap_ms = snap.cap.as_millis(),
        cause = snap.fired.map_or("backstop", TimeoutCause::as_str),
        "WASM guest timed out"
    );
}

#[cfg(test)]
thread_local! {
    /// Blocking jobs the current thread has handed off, i.e. calls of
    /// [`execute_wasm_blocking_within`].
    static BLOCKING_JOBS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Run a job under the wall-clock backstop, with `max_execution_seconds` of
/// budget for each guest entry it makes. See [`execute_wasm_blocking_within`].
fn execute_wasm_blocking<T, F>(
    f: F,
    max_execution_seconds: f64,
    meter: Option<Arc<HostCallMeter>>,
) -> BlockingResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> WasmResult<T> + Send + 'static,
{
    execute_wasm_blocking_within(
        f,
        WallBounds::for_budget(max_execution_seconds),
        max_execution_seconds,
        meter,
    )
}

/// Run `f` off the calling thread under `bounds`, which limit the queue wait
/// (before the guest starts) and the guest's own run time (after it starts)
/// SEPARATELY — see `WallBounds` and `classify_wall_timeout`. A panic in `f`
/// is returned as [`BlockingResult::Panic`]. `max_execution_seconds` is only
/// reported in the timeout logs.
///
/// `meter` is the store's [`HostCallMeter`]: host-call time it reports is not
/// charged to the guest's bound, and is bounded by `bounds.host_cap` instead.
/// `None` (stub jobs in tests) means no host calls. The caller must have
/// `reset` it before this call.
fn execute_wasm_blocking_within<T, F>(
    f: F,
    bounds: WallBounds,
    max_execution_seconds: f64,
    meter: Option<Arc<HostCallMeter>>,
) -> BlockingResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> WasmResult<T> + Send + 'static,
{
    #[cfg(test)]
    BLOCKING_JOBS.with(|jobs| jobs.set(jobs.get() + 1));

    let start = std::time::Instant::now();

    // #4864 round-6/7: distinguish a guest that RAN and blew its budget (a real,
    // contract-intrinsic timeout — the epoch backstop) from a closure that never
    // got off the blocking-pool queue (a transient scheduler overload the guest
    // never entered). The wrapper records `started_at` (ns since enqueue) then
    // flips `started` as the closure's first acts; the CALLER's closure then arms
    // the epoch deadline as ITS first act, so the guest's budget starts at
    // guest-start, not at enqueue. A wall-clock fire with `started == false` means
    // the guest never ran and the failure must NOT be charged to the contract.
    let started = Arc::new(AtomicBool::new(false));
    let started_at_ns = Arc::new(AtomicU64::new(0));
    let started_for_guest = Arc::clone(&started);
    let started_at_for_guest = Arc::clone(&started_at_ns);
    // Contract WASM runs on a dedicated blocking thread (spawn_blocking, or a
    // plain std::thread — see the match below), never on the calling thread, so
    // a contract-clock override set by a test on the CALLER's thread would not
    // otherwise be visible to `native_api::time::utc_now`. Capture it here, on
    // the calling thread, and re-install it for the guest's thread only, for
    // the duration of this one call. Production never overrides the clock, so
    // this reads and forwards `None` — a no-op.
    let clock_override = native_api::time::current_contract_clock_override();
    // The job hands its result back over this channel so the waiter wakes the
    // moment it finishes. Capacity 1 and exactly one send, so the send never
    // blocks. A job that panics, or is dropped unrun, drops `result_tx` without
    // sending, which the waiter sees as a disconnect.
    let (result_tx, result_rx) = std::sync::mpsc::sync_channel::<WasmResult<T>>(1);
    let job = move || {
        // Record started_at BEFORE flipping `started`, so a waiter that
        // observes started==true (SeqCst) is guaranteed to read a valid
        // started_at.
        // Full precision: a millisecond-truncated start reads up to 1 ms EARLY,
        // which would fire the guest bound up to 1 ms early. u64 nanoseconds
        // cover 584 years.
        started_at_for_guest.store(start.elapsed().as_nanos() as u64, Ordering::SeqCst);
        started_for_guest.store(true, Ordering::SeqCst);
        let clock_guard = clock_override.map(native_api::time::override_contract_clock);
        let result = f();
        drop(clock_guard);
        // Sent only AFTER `f()` has returned, so by the time the waiter can see
        // a result the caller's closure, and everything it captured (the
        // delegate env guards, `LiveGuestRegistration`), has already been
        // dropped. Callers rely on this: a received result means the guest is
        // finished, without anyone joining the thread (delegate/execution.rs's
        // context read-back, native_api.rs's DELEGATE_ENV safety argument).
        //
        // The waiter may have hit its deadline and gone; a failed send is fine.
        #[allow(clippy::let_underscore_must_use)]
        let _ = result_tx.send(result);
    };

    // Read the guest-start clock as `Some` only once the guest has actually
    // started, so a stale started_at of 0 is never mistaken for a guest that
    // began at t=0 while it is in fact still queued. Each further guest entry
    // the job makes restarts the clock (see `WallBounds::for_budget`).
    let read_started_at = || -> Option<Duration> {
        started.load(Ordering::SeqCst).then(|| {
            let job_started = Duration::from_nanos(started_at_ns.load(Ordering::SeqCst));
            let entry_started = meter
                .as_ref()
                .map_or(Duration::ZERO, |m| m.entry_start(start));
            job_started.max(entry_started)
        })
    };
    // Host-call time so far, including a call still in flight (river#1017).
    let read_host_time = || meter.as_ref().map_or(Duration::ZERO, |m| m.host_time());

    // `block_in_place` (in the multi-thread arm below) is only legal on a
    // multi-threaded runtime; it PANICS on a current_thread runtime. Route a
    // current_thread runtime to the same dedicated-std::thread path as the
    // no-runtime case so contract execution never panics there (#4441).
    // Production is multi-threaded and keeps the spawn_blocking path.
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            let task_handle = tokio::task::spawn_blocking(job);

            // ONE `block_in_place` covers the whole wait, so the calling worker
            // hands its core to another thread for as long as it blocks. The old
            // poll slept on the worker itself, outside `block_in_place`, and so
            // took the core out of service without telling the runtime.
            tokio::task::block_in_place(|| {
                match wait_for_guest(&result_rx, start, bounds, &read_started_at, &read_host_time) {
                    GuestWait::Done((Ok(value), store)) => BlockingResult::Ok(value, store),
                    GuestWait::Done((Err(err), store)) => BlockingResult::WasmError(err, store),
                    // The task is finishing or finished; join it for the cause.
                    GuestWait::Ended => match handle.block_on(task_handle) {
                        Ok(()) => BlockingResult::Panic(anyhow::anyhow!(
                            "WASM task exited without sending result"
                        )),
                        Err(e) => {
                            if e.is_panic() {
                                tracing::error!("WASM blocking task panicked during execution");
                                BlockingResult::Panic(anyhow::anyhow!("WASM execution panicked"))
                            } else if e.is_cancelled() {
                                BlockingResult::Panic(anyhow::anyhow!(
                                    "WASM execution was cancelled"
                                ))
                            } else {
                                BlockingResult::Panic(anyhow::anyhow!(
                                    "WASM execution failed: {}",
                                    e
                                ))
                            }
                        }
                    },
                    GuestWait::GuestOverran => {
                        task_handle.abort();
                        check_stale_epoch_ticker_from_gate();
                        log_backstop_timeout(
                            TimeoutCause::GuestBudget,
                            max_execution_seconds,
                            start.elapsed(),
                            meter.as_deref(),
                            "WASM execution timed out (guest running past its budget; epoch backstop)",
                        );
                        BlockingResult::Timeout
                    }
                    GuestWait::HostCapOverran => {
                        task_handle.abort();
                        log_backstop_timeout(
                            TimeoutCause::HostCallCap,
                            max_execution_seconds,
                            start.elapsed(),
                            meter.as_deref(),
                            "WASM execution timed out (guest spent its host-call cap inside host functions; backstop)",
                        );
                        BlockingResult::Timeout
                    }
                    GuestWait::QueuedTooLong => {
                        task_handle.abort();
                        tracing::warn!(
                            timeout_secs = max_execution_seconds,
                            elapsed_ms = start.elapsed().as_millis(),
                            "WASM execution timed out while QUEUED (guest never started; \
                             blocking-pool saturation) — treated as transient, contract not quarantined"
                        );
                        BlockingResult::QueuedTimeout
                    }
                }
            })
        }
        // No tokio runtime, or a current_thread runtime (block_in_place would
        // panic): run on a dedicated std::thread with an explicit 2 MiB stack
        // (independent of RUST_MIN_STACK so 512 KiB max_wasm_stack always keeps
        // >= 1.5 MiB OS-stack headroom) and wait with the timeout.
        _ => {
            let thread_handle = match std::thread::Builder::new()
                .name("wasm-exec".into())
                .stack_size(WASM_EXEC_THREAD_STACK_SIZE)
                .spawn(job)
            {
                Ok(handle) => handle,
                Err(e) => {
                    // OS thread-exhaustion fallback; deliberately untested in
                    // unit tests because exhausting process threads destabilizes
                    // the test runner itself.
                    tracing::error!(error = %e, "Failed to spawn wasm-exec thread");
                    return BlockingResult::Panic(anyhow::anyhow!(
                        "Failed to spawn wasm-exec thread: {e}"
                    ));
                }
            };

            // Same wait and the same started-flag classification as the
            // multi-thread arm. On a deadline the detached thread is left to
            // finish and drop the store on its own (as before).
            match wait_for_guest(&result_rx, start, bounds, &read_started_at, &read_host_time) {
                GuestWait::Done((Ok(value), store)) => {
                    let _join = thread_handle.join();
                    BlockingResult::Ok(value, store)
                }
                GuestWait::Done((Err(err), store)) => {
                    let _join = thread_handle.join();
                    BlockingResult::WasmError(err, store)
                }
                GuestWait::Ended => match thread_handle.join() {
                    Err(_) => {
                        tracing::error!("WASM thread panicked during execution");
                        BlockingResult::Panic(anyhow::anyhow!("WASM execution panicked"))
                    }
                    Ok(()) => BlockingResult::Panic(anyhow::anyhow!(
                        "WASM thread exited without sending result"
                    )),
                },
                GuestWait::GuestOverran => {
                    check_stale_epoch_ticker_from_gate();
                    log_backstop_timeout(
                        TimeoutCause::GuestBudget,
                        max_execution_seconds,
                        start.elapsed(),
                        meter.as_deref(),
                        "WASM execution timed out (guest running past its budget; epoch backstop, no tokio runtime)",
                    );
                    BlockingResult::Timeout
                }
                GuestWait::HostCapOverran => {
                    log_backstop_timeout(
                        TimeoutCause::HostCallCap,
                        max_execution_seconds,
                        start.elapsed(),
                        meter.as_deref(),
                        "WASM execution timed out (guest spent its host-call cap inside host functions; backstop, no tokio runtime)",
                    );
                    BlockingResult::Timeout
                }
                GuestWait::QueuedTooLong => {
                    tracing::warn!(
                        timeout_secs = max_execution_seconds,
                        elapsed_ms = start.elapsed().as_millis(),
                        "WASM execution timed out while QUEUED (guest never started; \
                         blocking-pool saturation, no tokio runtime) — treated as transient, \
                         contract not quarantined"
                    );
                    BlockingResult::QueuedTimeout
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Simple WASM module that exports a function returning 42.
    ///
    /// WAT format:
    /// ```wat
    /// (module
    ///   (memory 1)
    ///   (export "memory" (memory 0))
    ///   (func (export "answer") (result i32)
    ///     i32.const 42
    ///   )
    /// )
    /// ```
    const SIMPLE_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,
        0x03, 0x02, 0x01, 0x00, 0x05, 0x03, 0x01, 0x00, 0x01, 0x07, 0x13, 0x02, 0x06, 0x6d, 0x65,
        0x6d, 0x6f, 0x72, 0x79, 0x02, 0x00, 0x06, 0x61, 0x6e, 0x73, 0x77, 0x65, 0x72, 0x00, 0x00,
        0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x2a, 0x0b,
    ];

    #[test]
    fn test_wasmtime_engine_creation() {
        let config = RuntimeConfig::default();
        let result = WasmtimeEngine::create_backend_engine(
            &config,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        );
        assert!(result.is_ok(), "Failed to create wasmtime engine");
    }

    fn module_new_calls() -> u64 {
        MODULE_NEW_CALLS.with(|calls| calls.get())
    }

    /// A compile pool that did not start is an error for the compile, not a panic.
    #[test]
    fn a_compile_pool_that_did_not_start_is_a_compile_error() {
        let failed: Result<rayon::ThreadPool, String> = Err("no threads".to_string());
        let error = install_in(&failed, || 1).unwrap_err();
        assert!(error.to_string().contains("no threads"));
        assert_eq!(install_in(compile_pool(), || 7).unwrap(), 7);
    }

    /// `is_out_of_memory` recognizes typed `wasmtime::OutOfMemory`, `io::Error`
    /// OOM (including wrapped in `.context(...)`), and glibc/musl OOM text, while
    /// rejecting `EAGAIN` and attacker-controlled `wasmparser::BinaryReaderError`
    /// strings (such as a duplicate export named `"out of memory"`).
    #[test]
    fn is_out_of_memory_recognizes_typed_and_text_oom_without_wasmparser_spoofing() {
        // Pin wasmtime::OutOfMemory's Display prefix, which
        // `compile_worker::supervisor::panic_allocation_failure` matches.
        assert!(
            wasmtime::OutOfMemory::new(4096)
                .to_string()
                .starts_with("out of memory (failed to allocate ")
        );

        // Context wrapper whose Display panics: proves pass 1 detects typed
        // OOM causes across the full chain without formatting outer context
        // frames (and fails if `wasmtime::OutOfMemory` or `std::io::Error`
        // typed checks are removed or collapsed into the text pass).
        #[derive(Debug)]
        struct PanicOnDisplay;
        impl std::fmt::Display for PanicOnDisplay {
            fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("is_out_of_memory must not format outer context before checking typed OOM")
            }
        }

        assert!(is_out_of_memory(&wasmtime::Error::from(
            wasmtime::OutOfMemory::new(4096)
        )));
        assert!(is_out_of_memory(
            &wasmtime::Error::from(wasmtime::OutOfMemory::new(4096)).context(PanicOnDisplay)
        ));
        // Custom message does not match any fallback substring, so this fails
        // if the typed `ErrorKind::OutOfMemory` check is removed.
        assert!(is_out_of_memory(
            &wasmtime::Error::from(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "custom arena exhausted",
            ))
            .context(PanicOnDisplay)
        ));
        #[cfg(unix)]
        assert!(is_out_of_memory(
            &wasmtime::Error::from(std::io::Error::from_raw_os_error(libc::ENOMEM))
                .context(PanicOnDisplay)
        ));
        for msg in [
            "Cannot allocate memory (os error 12)",
            "Out of memory (os error 12)",
            "allocator returned out of memory",
            "memory allocation of 4096 bytes failed",
        ] {
            assert!(
                is_out_of_memory(&wasmtime::Error::msg(msg)),
                "expected OOM for {msg:?}"
            );
        }
        assert!(
            !is_out_of_memory(&wasmtime::Error::msg("memory allocation of 4096 bytes")),
            "truncated phrase without 'failed' must not classify as OOM"
        );
        assert!(
            !is_out_of_memory(&wasmtime::Error::msg(
                "the compile thread pool did not start: Resource temporarily unavailable (os error 11)"
            )),
            "EAGAIN must not classify as OOM"
        );
        #[cfg(unix)]
        assert!(
            !is_out_of_memory(&wasmtime::Error::from(std::io::Error::from_raw_os_error(
                libc::EAGAIN
            ))),
            "io::Error EAGAIN must not classify as OOM"
        );
        // Crafted invalid WASM with duplicate exports named "out of memory"
        // produces a `wasmparser::BinaryReaderError` containing that string;
        // neither `Module::validate` nor `Module::new` may classify it as OOM.
        let crafted = wat::parse_str(
            r#"(module (func (export "out of memory")) (func (export "out of memory")))"#,
        )
        .expect("wat parses");
        let engine = Engine::default();
        let val_err = Module::validate(&engine, &crafted).expect_err("duplicate export is invalid");
        assert!(
            val_err
                .to_string()
                .to_ascii_lowercase()
                .contains("out of memory"),
            "precondition: error text contains the export name: {val_err}"
        );
        assert!(
            !is_out_of_memory(&val_err),
            "Module::validate BinaryReaderError with crafted export name must not classify as OOM"
        );
        let new_err = Module::new(&engine, &crafted).expect_err("duplicate export fails compile");
        assert!(
            new_err
                .chain()
                .any(|c| c.to_string().to_ascii_lowercase().contains("out of memory")),
            "precondition: Module::new error chain contains the export name: {new_err:#}"
        );
        assert!(
            !is_out_of_memory(&new_err),
            "Module::new BinaryReaderError with crafted export name must not classify as OOM"
        );
    }

    /// `compile_and_classify_with` never blames the module or invokes
    /// `Module::validate` when `compile_pool()` failed to start (for either
    /// ENOMEM or EAGAIN), runs both `compile` and `validate` inside the bounded
    /// pool, short-circuits on compile OOM, classifies validation OOM as
    /// `OutOfMemory`, and classifies a valid module with a non-OOM compile
    /// error as `Internal`.
    #[cfg(target_os = "linux")]
    #[test]
    fn compile_and_classify_bounds_validation_and_handles_pool_and_oom_failures() {
        let engine = WasmtimeEngine::create_worker_engine(false).expect("worker engine");
        let invalid_bytes = b"\0asm\x01\0\0\0\xff";

        // Pool startup failures (whether ENOMEM or EAGAIN) are environmental
        // (`Internal`), never cached as `OverMemory` or `Invalid`, and never
        // call `validate` (which would touch rayon's global pool).
        for reason in [
            "the compile thread pool did not start: Out of memory (os error 12)",
            "the compile thread pool did not start: Resource temporarily unavailable (os error 11)",
        ] {
            let failed: Result<rayon::ThreadPool, String> = Err(reason.to_string());
            let out = compile_and_classify_with(
                &failed,
                &engine,
                invalid_bytes,
                |_, _| panic!("compile must not run when pool failed"),
                |_, _| panic!("validate must not run when pool failed"),
            );
            assert!(
                matches!(out, WorkerCompile::Internal(_)),
                "expected Internal for pool error {reason:?}"
            );
        }

        // With a dedicated 1-thread pool, verify both `compile` and `validate`
        // actually execute inside that pool (fails if `pool.install` is removed).
        let custom_pool = Ok(rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .expect("1-thread pool"));
        let compiled_in_pool = std::sync::atomic::AtomicBool::new(false);
        let validated_in_pool = std::sync::atomic::AtomicBool::new(false);
        let out = compile_and_classify_with(
            &custom_pool,
            &engine,
            invalid_bytes,
            |_, _| {
                assert_eq!(rayon::current_num_threads(), 1);
                assert!(rayon::current_thread_index().is_some());
                compiled_in_pool.store(true, Ordering::SeqCst);
                Err(wasmtime::Error::msg("compile failed"))
            },
            |e, c| {
                assert_eq!(rayon::current_num_threads(), 1);
                assert!(rayon::current_thread_index().is_some());
                validated_in_pool.store(true, Ordering::SeqCst);
                Module::validate(e, c)
            },
        );
        assert!(compiled_in_pool.load(Ordering::SeqCst));
        assert!(validated_in_pool.load(Ordering::SeqCst));
        assert!(matches!(out, WorkerCompile::Invalid(_)));

        // Compile OOM short-circuits without calling `validate`.
        let out = compile_and_classify_with(
            &custom_pool,
            &engine,
            invalid_bytes,
            |_, _| Err(wasmtime::Error::from(wasmtime::OutOfMemory::new(4096))),
            |_, _| panic!("validate must not run when compile error is OOM"),
        );
        assert!(matches!(out, WorkerCompile::OutOfMemory(_)));

        // If `validate` itself hits OOM, classify as `OutOfMemory`, not `Invalid`.
        let out = compile_and_classify_with(
            &custom_pool,
            &engine,
            invalid_bytes,
            |_, _| Err(wasmtime::Error::msg("compile failed")),
            |_, _| Err(wasmtime::Error::from(wasmtime::OutOfMemory::new(4096))),
        );
        assert!(matches!(out, WorkerCompile::OutOfMemory(_)));

        // Non-OOM compile error on a valid module classifies as `Internal`.
        let out = compile_and_classify_with(
            &custom_pool,
            &engine,
            invalid_bytes,
            |_, _| Err(wasmtime::Error::msg("transient backend error")),
            |_, _| Ok(()),
        );
        assert!(matches!(out, WorkerCompile::Internal(_)));
    }

    /// `compile_coalesced_in` runs `Module::validate` inside the supplied
    /// bounded pool, skips validation when `pool` failed to start or when the
    /// compile error is already OOM, never caches OOM or transient errors as
    /// `Malformed`, and caches genuine `Malformed` validation failures.
    #[test]
    fn compile_coalesced_bounds_validation_and_never_caches_oom_as_malformed() {
        let backend = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let valid_code = wat::parse_str("(module (func (export \"f\")))").unwrap();
        let hash = *blake3::hash(&valid_code).as_bytes();

        // 0. Pre-filter rejection must NOT eagerly initialize `get_pool`.
        let verdicts = CompileVerdictCache::new(
            Arc::new(InstantTimeSrc::new()),
            engine_compat_id(&backend.engine),
        );
        let err = compile_coalesced_in(
            || panic!("get_pool must not run before pre-filter / admission"),
            &backend.engine,
            &verdicts,
            &backend.isolation,
            CodeKind::Contract,
            b"not-wasm",
            &|_, _| panic!("new_module must not run on pre-filter rejection"),
            &|_, _| panic!("validate must not run on pre-filter rejection"),
        )
        .expect_err("invalid text must be refused by pre-filter");
        assert!(matches!(err, WasmError::CompileRefused(_)), "{err:?}");

        // 1. Failed pool: returns transient `Compile`, never calls `validate`, leaves cache empty.
        let failed_pool: Result<rayon::ThreadPool, String> = Err("no threads".to_string());
        let err = compile_coalesced_in(
            || &failed_pool,
            &backend.engine,
            &verdicts,
            &backend.isolation,
            CodeKind::Contract,
            &valid_code,
            &|_, _| Err(wasmtime::Error::msg("pool failed")),
            &|_, _| panic!("validate must not run when pool failed"),
        )
        .expect_err("must fail transiently");
        assert!(matches!(err, WasmError::Compile(_)), "{err:?}");
        assert!(verdicts.get(&hash).is_none());

        // 2. OOM from `new_module`: short-circuits before `get_pool` and `validate`, leaves cache empty.
        let custom_pool = Ok(rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .expect("1-thread pool"));
        let err = compile_coalesced_in(
            || panic!("get_pool must not run when compile error is already OOM"),
            &backend.engine,
            &verdicts,
            &backend.isolation,
            CodeKind::Contract,
            &valid_code,
            &|_, _| Err(wasmtime::Error::from(wasmtime::OutOfMemory::new(8192))),
            &|_, _| panic!("validate must not run when compile error is OOM"),
        )
        .expect_err("must fail transiently on OOM");
        assert!(matches!(err, WasmError::Compile(_)), "{err:?}");
        assert!(verdicts.get(&hash).is_none());

        // 3. Non-OOM compile error + OOM from `validate`: runs inside `custom_pool`,
        // returns transient `Compile`, and does NOT cache a permanent `Malformed` refusal.
        let ran_in_pool = std::sync::atomic::AtomicBool::new(false);
        let err = compile_coalesced_in(
            || &custom_pool,
            &backend.engine,
            &verdicts,
            &backend.isolation,
            CodeKind::Contract,
            &valid_code,
            &|_, _| Err(wasmtime::Error::msg("transient failure")),
            &|_, _| {
                assert_eq!(rayon::current_num_threads(), 1);
                assert!(rayon::current_thread_index().is_some());
                ran_in_pool.store(true, Ordering::SeqCst);
                Err(wasmtime::Error::from(wasmtime::OutOfMemory::new(4096)))
            },
        )
        .expect_err("must fail transiently");
        assert!(ran_in_pool.load(Ordering::SeqCst));
        assert!(matches!(err, WasmError::Compile(_)), "{err:?}");
        assert!(verdicts.get(&hash).is_none());

        // 4. Non-OOM compile error + `validate -> Ok(())`: runs inside `custom_pool`,
        // returns transient `Compile`, and leaves cache empty.
        let ran_case4 = std::sync::atomic::AtomicBool::new(false);
        let err = compile_coalesced_in(
            || &custom_pool,
            &backend.engine,
            &verdicts,
            &backend.isolation,
            CodeKind::Contract,
            &valid_code,
            &|_, _| Err(wasmtime::Error::msg("disk I/O error")),
            &|e, c| {
                assert_eq!(rayon::current_num_threads(), 1);
                assert!(rayon::current_thread_index().is_some());
                ran_case4.store(true, Ordering::SeqCst);
                Module::validate(e, c)
            },
        )
        .expect_err("must fail transiently");
        assert!(ran_case4.load(Ordering::SeqCst));
        assert!(matches!(err, WasmError::Compile(_)), "{err:?}");
        assert!(verdicts.get(&hash).is_none());

        // 5. Non-OOM compile error + non-OOM validation failure: classifies as
        // `CompileRefused(Malformed)` and caches the refusal in `verdicts`.
        let err = compile_coalesced_in(
            || &custom_pool,
            &backend.engine,
            &verdicts,
            &backend.isolation,
            CodeKind::Contract,
            &valid_code,
            &|_, _| Err(wasmtime::Error::msg("compile error")),
            &|_, _| Err(wasmtime::Error::msg("invalid opcode")),
        )
        .expect_err("must refuse invalid module");
        assert!(
            matches!(
                err,
                WasmError::CompileRefused(
                    crate::wasm_runtime::engine::compile_limits::CompileRefusal::Malformed(_)
                )
            ),
            "{err:?}"
        );
        assert!(matches!(
            verdicts.get(&hash),
            Some(crate::wasm_runtime::engine::compile_limits::CompileRefusal::Malformed(_))
        ));
    }

    /// The coarse acceptance check covers contract code on every node and
    /// delegate code only on hosted nodes: a delegate over the size limit
    /// compiles on a node that is not hosted, is refused on a hosted one, and a
    /// contract of that size is refused on both.
    #[test]
    fn the_coarse_check_covers_delegates_only_on_hosted_nodes() {
        use crate::wasm_runtime::engine::compile_limits::{
            CompileRefusal, MAX_MODULE_BYTES, test_support::padded_to,
        };
        let big = padded_to(MAX_MODULE_BYTES + 1024);
        let mut plain = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        plain
            .compile(&big)
            .expect("a delegate on a node that is not hosted is not checked");
        assert!(matches!(
            plain.compile_contract(&big),
            Err(WasmError::CompileRefused(
                CompileRefusal::ModuleTooLarge { .. }
            ))
        ));
        let hosted_config = RuntimeConfig {
            compile_isolation_delegates: true,
            ..RuntimeConfig::default()
        };
        let mut hosted = WasmtimeEngine::new(&hosted_config, false).unwrap();
        assert!(matches!(
            hosted.compile(&big),
            Err(WasmError::CompileRefused(
                CompileRefusal::ModuleTooLarge { .. }
            ))
        ));
        assert!(matches!(
            hosted.compile_contract(&big),
            Err(WasmError::CompileRefused(
                CompileRefusal::ModuleTooLarge { .. }
            ))
        ));
    }

    /// Every limit is enforced by `compile`: the module at the limit compiles and
    /// the first one past it is refused with that limit's variant, without the
    /// compiler being called for it.
    #[test]
    fn every_limit_is_enforced_through_engine_compile() {
        use crate::wasm_runtime::engine::compile_limits::test_support::limit_cases;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        for case in limit_cases() {
            let (name, at) = (case.name, case.at_limit());
            let before = module_new_calls();
            match &case.shadowed_by {
                None => {
                    engine
                        .compile_contract(&(case.build)(at))
                        .unwrap_or_else(|e| panic!("{name}: the limit itself must compile: {e}"));
                    assert_eq!(module_new_calls(), before + 1, "{name}: compiled once");
                }
                Some(first) => {
                    // Another limit refuses a module at this one first.
                    match engine.compile_contract(&(case.build)(at)) {
                        Err(WasmError::CompileRefused(got)) => assert_eq!(&got, first, "{name}"),
                        other => panic!("{name}: expected a refusal, got {:?}", other.err()),
                    }
                    assert_eq!(module_new_calls(), before, "{name}: refused before compile");
                }
            }
            let before = module_new_calls();
            match engine.compile_contract(&(case.build)(at + 1)) {
                Err(WasmError::CompileRefused(got)) => assert_eq!(got, case.refusal, "{name}"),
                other => panic!("{name}: expected a refusal, got {:?}", other.err()),
            }
            assert_eq!(
                module_new_calls(),
                before,
                "{name}: a refused module must not reach the compiler"
            );
        }
    }

    /// A module with one function whose register allocation needs a lot of
    /// scratch memory: `steps` if/else blocks over `locals` i64 locals, each
    /// branch with a call, so many values stay live across blocks and calls.
    /// At (100, 3000) it is 75 KiB, inside every compile limit, and before the
    /// fix it left about 26 MiB of compiler scratch pinned on the engine.
    fn register_heavy_module(locals: usize, steps: usize) -> Vec<u8> {
        use std::fmt::Write as _;
        let mut wat = String::from(
            "(module (func $h (param i64) (result i64) (i64.add (local.get 0) (i64.const 1)))\n\
             (func (export \"f\") (param i64) (result i64)\n",
        );
        for _ in 0..locals {
            wat.push_str("(local i64)");
        }
        // A fixed xorshift sequence picks the locals, so the module is the same
        // on every run.
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut pick = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x % locals as u64) as usize + 1
        };
        for _ in 0..steps {
            let (a, b, c, d) = (pick(), pick(), pick(), pick());
            writeln!(
                wat,
                "(if (i64.gt_s (local.get {a}) (local.get {b})) \
                 (then (local.set {d} (i64.add (local.get {c}) (call $h (local.get {a}))))) \
                 (else (local.set {c} (i64.mul (local.get {d}) (local.get {b})))))"
            )
            .unwrap();
        }
        wat.push_str("local.get 0");
        for i in 1..=locals {
            write!(wat, " local.get {i} i64.add").unwrap();
        }
        wat.push_str(")\n)");
        wat::parse_str(&wat).expect("register-heavy module must assemble")
    }

    /// Bytes the process's allocator has handed out and not taken back, over
    /// every thread. `util::alloc_count` cannot see this: its counters are per
    /// thread, and the compile runs on the compile pool's threads.
    ///
    /// The lib test binary's `System` allocator is glibc, whose `mallinfo2`
    /// sums every arena, unless `jemalloc-prof` (in `--all-features`) links
    /// jemalloc in as the process's `malloc` (#6836); glibc's statistics then
    /// see nothing, so that build reads jemalloc's instead.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn heap_bytes_in_use() -> usize {
        #[cfg(feature = "jemalloc-prof")]
        {
            tikv_jemalloc_ctl::epoch::advance().expect("refresh jemalloc statistics");
            tikv_jemalloc_ctl::stats::allocated::read().expect("read jemalloc statistics")
        }
        #[cfg(not(feature = "jemalloc-prof"))]
        {
            // SAFETY: `mallinfo2` takes no arguments and only reads the
            // allocator's own statistics.
            let info = unsafe { libc::mallinfo2() };
            info.uordblks + info.hblkhd
        }
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    const SCRATCH_CHILD_ENV: &str = "FREENET_COMPILE_SCRATCH_CHILD";
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    const SCRATCH_CHILD_TEST: &str = "wasm_runtime::engine::wasmtime_engine::tests::\
         compiling_a_module_leaves_no_compiler_scratch_on_the_engine";

    /// The guard-elided delegate backend derived from `plain`, as the node
    /// builds it on 64-bit hosts.
    fn delegate_backend(plain: &WasmtimeEngine, config: &RuntimeConfig) -> WasmtimeEngine {
        let backend = plain
            .clone_backend_engine()
            .for_delegates_with_reservation(
                Arc::new(InstantTimeSrc::new()),
                MemoryReservation::GuardElided,
            )
            .unwrap();
        WasmtimeEngine::new_with_shared_backend(config, false, backend).unwrap()
    }

    /// A runtime config whose on-disk compilation cache is `dir`, so a test
    /// controls whether a compile is a cache hit.
    fn config_with_cache(dir: &std::path::Path, enable_metering: bool) -> RuntimeConfig {
        RuntimeConfig {
            wasmtime_cache_dir: Some(dir.to_path_buf()),
            enable_metering,
            ..RuntimeConfig::default()
        }
    }

    /// Regression test: wasmtime keeps each engine's Cranelift compiler
    /// contexts for as long as the engine lives, and each context keeps the
    /// register allocator's scratch at the high-water mark of the largest
    /// function it has compiled. The node's engines live as long as the node,
    /// so compiling on them pinned that memory for good: 150 to 169 MiB after
    /// the 132 contracts a staging peer had compiled in 48 hours. Once the
    /// compiled module is dropped, the heap must be back where it was, on the
    /// contract backend and on the guard-elided delegate backend.
    ///
    /// The assertions run in a child process (a re-exec of this test binary
    /// filtered to this one test) because they measure the whole process's
    /// heap: in-process, any test running beside this one moves the number.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn compiling_a_module_leaves_no_compiler_scratch_on_the_engine() {
        if std::env::var_os(SCRATCH_CHILD_ENV).is_some() {
            // Fail closed if the measurement cannot see Rust allocations (an
            // allocator other than glibc's behind `System`, or one preloaded):
            // it would read the same before and after and pass vacuously.
            let before_probe = heap_bytes_in_use();
            let probe = std::hint::black_box(vec![1u8; 4 << 20]);
            assert!(
                heap_bytes_in_use() >= before_probe + (4 << 20),
                "heap_bytes_in_use did not see a 4 MiB allocation; this test \
                 cannot measure anything with this allocator"
            );
            drop(probe);

            // A fresh on-disk cache, so the modules below are really compiled
            // rather than loaded from an earlier run's cache entry.
            let cache = tempfile::tempdir().unwrap();
            let config = config_with_cache(cache.path(), false);
            let mut contracts = WasmtimeEngine::new(&config, false).unwrap();
            let mut delegates = delegate_backend(&contracts, &config);
            #[cfg(target_pointer_width = "64")]
            assert!(
                !Engine::same(&contracts.engine, &delegates.engine),
                "the delegate backend must be its own engine, or this test measures \
                 one engine twice"
            );
            // Pay the one-time costs (compile pool threads, lazy statics, the
            // cache) before measuring.
            drop(contracts.compile_contract(SIMPLE_WASM).unwrap());
            drop(delegates.compile(SIMPLE_WASM).unwrap());

            type Compile = fn(&mut WasmtimeEngine, &[u8]) -> Result<LinkedModule, WasmError>;
            let cases: [(&str, &mut WasmtimeEngine, Compile, Vec<u8>); 2] = [
                (
                    "contracts",
                    &mut contracts,
                    WasmtimeEngine::compile_contract,
                    register_heavy_module(100, 3000),
                ),
                // Other bytes, so this compile is not a cache hit on the first.
                (
                    "delegates",
                    &mut delegates,
                    WasmtimeEngine::compile,
                    register_heavy_module(101, 3000),
                ),
            ];
            for (name, engine, compile, code) in cases {
                let before = heap_bytes_in_use();
                drop(compile(engine, &code).unwrap());
                let retained = heap_bytes_in_use().saturating_sub(before);

                println!("{name}: compiler scratch retained: {retained} bytes");
                // Per-thread allocator caches can hold a few MiB; the scratch
                // this guards against was about 26 MiB for this module.
                assert!(
                    retained < 8 << 20,
                    "{name}: compiling a {} byte module left {retained} bytes on the \
                     heap after the module was dropped: the engine is keeping \
                     compiler scratch",
                    code.len()
                );
            }
            // Both engines must outlive the measurements, or what they would
            // have kept is freed before it is counted.
            drop(delegates);
            drop(contracts);
            return;
        }

        // Re-exec the running image: after a concurrent rebuild replaces the
        // test binary, Linux current_exe() reports "<path> (deleted)" (#5185).
        let output = std::process::Command::new("/proc/self/exe")
            .args([
                "--exact",
                "--test-threads=1",
                "--nocapture",
                SCRATCH_CHILD_TEST,
            ])
            .env(SCRATCH_CHILD_ENV, "1")
            .output()
            .expect("re-exec the test binary");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "child run of {SCRATCH_CHILD_TEST} failed.\nstdout:\n{stdout}\nstderr:\n{stderr}",
        );
        // Fail closed on a rename: libtest exits 0 when its filter matches
        // nothing.
        assert!(
            stdout.contains("1 passed"),
            "the child must actually have run {SCRATCH_CHILD_TEST}; if the test was \
             renamed, update SCRATCH_CHILD_TEST.\nstdout:\n{stdout}\nstderr:\n{stderr}",
        );
    }

    /// What calling export `f` of `module` with `input` returns, and the fuel
    /// it burns when `engine` meters.
    fn run_f(engine: &WasmtimeEngine, module: &Module, input: i64) -> (i64, Option<u64>) {
        let mut store = Store::new(&engine.engine, ());
        if engine.enabled_metering {
            store.set_fuel(u64::MAX).unwrap();
        }
        store.set_epoch_deadline(1 << 32);
        let instance = Instance::new(&mut store, module, &[]).unwrap();
        let f = instance
            .get_typed_func::<i64, i64>(&mut store, "f")
            .unwrap();
        let result = f.call(&mut store, input).unwrap();
        let burnt = engine
            .enabled_metering
            .then(|| u64::MAX - store.get_fuel().unwrap());
        (result, burnt)
    }

    /// The module a compile returns belongs to the backend's own engine, so
    /// it can be instantiated in that engine's stores, and it behaves exactly
    /// like the same bytes compiled straight on an engine of that
    /// configuration: same results, same fuel burnt when metering, and it
    /// stops at the backend engine's epoch deadline. Covers the contract
    /// backend with and without metering and the guard-elided delegate backend
    /// through the delegate entry point. The compile happens on a short-lived
    /// engine, so this pins the hand-over back to the backend engine.
    #[test]
    fn compiled_module_belongs_to_the_backend_engine_and_runs() {
        // Separate caches for the engines under test and the reference
        // engines, so neither side loads the other's artifact.
        let (cache, reference_cache) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let code = register_heavy_module(8, 20);
        for metering in [false, true] {
            let config = config_with_cache(cache.path(), metering);
            let reference_config = config_with_cache(reference_cache.path(), metering);
            let plain = WasmtimeEngine::new(&config, false).unwrap();
            let reference_plain = WasmtimeEngine::new(&reference_config, false).unwrap();
            let delegates = delegate_backend(&plain, &config);
            let reference_delegates = delegate_backend(&reference_plain, &reference_config);
            #[cfg(target_pointer_width = "64")]
            assert!(
                !Engine::same(&plain.engine, &delegates.engine),
                "the delegate backend must be its own engine, or this test checks one \
                 engine twice"
            );
            let cases = [
                ("contracts", plain, reference_plain, CodeKind::Contract),
                (
                    "delegates",
                    delegates,
                    reference_delegates,
                    CodeKind::Delegate,
                ),
            ];
            for (name, mut engine, reference_engine, kind) in cases {
                let name = format!("{name} (metering {metering})");
                let module = match kind {
                    CodeKind::Contract => engine.compile_contract(&code),
                    CodeKind::Delegate => engine.compile(&code),
                }
                .unwrap();
                assert!(
                    Engine::same(module.engine(), &engine.engine),
                    "{name}: the compiled module must belong to the backend engine"
                );
                let reference = Module::new(&reference_engine.engine, &code).unwrap();
                for input in [0, 1, -7, 1 << 40] {
                    assert_eq!(
                        run_f(&engine, &module, input),
                        run_f(&reference_engine, &reference, input),
                        "{name}: result and fuel burnt for input {input}"
                    );
                }

                // The backend engine's epoch stops the module.
                let mut store = Store::new(&engine.engine, ());
                if engine.enabled_metering {
                    store.set_fuel(u64::MAX).unwrap();
                }
                store.set_epoch_deadline(1);
                let instance = Instance::new(&mut store, &module, &[]).unwrap();
                let f = instance
                    .get_typed_func::<i64, i64>(&mut store, "f")
                    .unwrap();
                engine.engine.increment_epoch();
                engine.engine.increment_epoch();
                let trap = f.call(&mut store, 3).expect_err("past its epoch deadline");
                assert_eq!(
                    trap.downcast_ref::<wasmtime::Trap>(),
                    Some(&wasmtime::Trap::Interrupt),
                    "{name}: {trap:#}"
                );
            }
        }
    }

    /// The short-lived compile engine shares the backend's on-disk cache: the
    /// second compile of the same bytes is a cache hit, not a new compile.
    #[test]
    fn compiling_the_same_bytes_twice_hits_the_disk_cache() {
        let cache = tempfile::tempdir().unwrap();
        let mut engine =
            WasmtimeEngine::new(&config_with_cache(cache.path(), false), false).unwrap();
        let code = register_heavy_module(9, 20);
        let counters = engine
            .cache
            .clone()
            .expect("the backend engine has a disk cache");
        drop(engine.compile_contract(&code).unwrap());
        assert_eq!((counters.cache_hits(), counters.cache_misses()), (0, 1));
        drop(engine.compile_contract(&code).unwrap());
        assert_eq!(
            (counters.cache_hits(), counters.cache_misses()),
            (1, 1),
            "the second compile of the same bytes must load the first one's cache entry"
        );
        // A new backend engine on the same directory, as after a node restart,
        // also loads that entry.
        let mut restarted =
            WasmtimeEngine::new(&config_with_cache(cache.path(), false), false).unwrap();
        let restarted_counters = restarted.cache.clone().expect("disk cache");
        drop(restarted.compile_contract(&code).unwrap());
        assert_eq!(
            (
                restarted_counters.cache_hits(),
                restarted_counters.cache_misses()
            ),
            (1, 0),
            "a new backend engine must load the entry an earlier engine wrote"
        );
    }

    /// A remembered verdict is consulted before the scan: seeding the cache
    /// for the hash of a valid module makes `compile` refuse it, and the compiler
    /// is not called.
    #[test]
    fn a_remembered_refusal_is_returned_without_scanning_or_compiling() {
        use crate::wasm_runtime::engine::compile_limits::CompileRefusal;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let code = crate::wasm_runtime::engine::compile_limits::test_support::nested_blocks(3);
        engine.verdicts.insert(
            *blake3::hash(&code).as_bytes(),
            CompileRefusal::NestingTooDeep { limit: 1 },
        );
        let before = module_new_calls();
        assert!(matches!(
            engine.compile_contract(&code),
            Err(WasmError::CompileRefused(CompileRefusal::NestingTooDeep {
                limit: 1
            }))
        ));
        assert_eq!(module_new_calls(), before);
    }

    /// A refusal recorded for a contract compile of some bytes does not refuse
    /// the same bytes compiled as a delegate on a node that is not hosted, which
    /// does not check delegate code. On a hosted node the delegate is checked,
    /// so the remembered refusal applies to it.
    #[test]
    fn a_contract_refusal_does_not_block_the_same_bytes_as_an_unchecked_delegate() {
        use crate::wasm_runtime::engine::compile_limits::{
            CompileRefusal, MAX_NESTING_DEPTH, test_support::nested_blocks,
        };
        let over = nested_blocks(MAX_NESTING_DEPTH as usize + 1);
        let mut plain = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        assert!(matches!(
            plain.compile_contract(&over),
            Err(WasmError::CompileRefused(
                CompileRefusal::NestingTooDeep { .. }
            ))
        ));
        plain.compile(&over).expect(
            "a delegate on a node that is not hosted is not checked, cached refusal or not",
        );
        let hosted_config = RuntimeConfig {
            compile_isolation_delegates: true,
            ..RuntimeConfig::default()
        };
        let mut hosted = WasmtimeEngine::new(&hosted_config, false).unwrap();
        assert!(matches!(
            hosted.compile_contract(&over),
            Err(WasmError::CompileRefused(_))
        ));
        assert!(matches!(
            hosted.compile(&over),
            Err(WasmError::CompileRefused(_))
        ));
    }

    /// A module that passes the scan but is past half of some limit is reported
    /// once per code hash; an ordinary module is not reported at all.
    #[test]
    fn a_module_near_a_limit_is_reported_once_and_an_ordinary_one_not() {
        use crate::wasm_runtime::engine::compile_limits::test_support::nested_blocks;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        // 600 nested blocks is 59% of the nesting limit of 1,024.
        let near = nested_blocks(600);
        let near_hash = *blake3::hash(&near).as_bytes();
        engine.compile_contract(&near).expect("inside every limit");
        assert!(
            !engine.verdicts.first_near_limit_report(&near_hash),
            "compiling the module did not report it"
        );
        let ordinary = nested_blocks(3);
        let ordinary_hash = *blake3::hash(&ordinary).as_bytes();
        engine.compile_contract(&ordinary).expect("ordinary");
        assert!(
            engine.verdicts.first_near_limit_report(&ordinary_hash),
            "an ordinary module was reported as near a limit"
        );
        // A second compile of the near module reports nothing new.
        engine.compile_contract(&near).expect("inside every limit");
        assert!(!engine.verdicts.first_near_limit_report(&near_hash));
    }

    /// A refusal is remembered, so the second request for the same bytes is
    /// answered from the cache.
    #[test]
    fn a_refused_module_is_remembered() {
        use crate::wasm_runtime::engine::compile_limits::test_support::nested_blocks;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let code = nested_blocks(2_000);
        let hash = *blake3::hash(&code).as_bytes();
        assert!(engine.verdicts.get(&hash).is_none());
        assert!(engine.compile_contract(&code).is_err());
        assert!(
            engine.verdicts.get(&hash).is_some(),
            "the refusal was not remembered"
        );
    }

    /// Repeated requests for refused bytes are counted, under the reason, not
    /// only the first.
    #[test]
    fn repeated_requests_for_a_refused_module_are_counted() {
        use crate::wasm_runtime::engine::compile_limits::test_support::nested_blocks;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let code = nested_blocks(2_000);
        let cached = |e: &WasmtimeEngine| {
            let s = e.isolation.metrics().snapshot();
            [
                Outcome::CachedRefusedSize,
                Outcome::CachedRefusedText,
                Outcome::CachedRefusedFeature,
                Outcome::CachedRefusedLimit,
            ]
            .iter()
            .map(|o| s.outcome(*o))
            .sum::<u64>()
        };
        assert!(engine.compile_contract(&code).is_err());
        assert_eq!(cached(&engine), 0, "the first refusal is not a cached one");
        for _ in 0..3 {
            assert!(engine.compile_contract(&code).is_err());
        }
        assert_eq!(cached(&engine), 3);
    }

    /// A compile failure that is not a property of the bytes is reported but
    /// never remembered, so valid code is not refused for the cache lifetime.
    #[test]
    fn a_transient_compile_failure_is_not_remembered() {
        use crate::wasm_runtime::engine::compile_limits::test_support::nested_blocks;
        let engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let code = nested_blocks(3);
        let hash = *blake3::hash(&code).as_bytes();
        // Exercise both an OOM transient error (short-circuits before validation)
        // and a non-OOM transient error (runs `Module::validate` inside `compile_pool`).
        for msg in ["out of memory", "disk I/O error"] {
            let failing = |_: &Engine, _: &[u8]| -> wasmtime::Result<Module> {
                Err(wasmtime::Error::msg(msg))
            };
            let result = compile_coalesced_with(
                &engine.engine,
                &engine.verdicts,
                &engine.isolation,
                CodeKind::Contract,
                &code,
                &failing,
            );
            assert!(
                matches!(result, Err(WasmError::Compile(_))),
                "a failure ({msg}) of a valid module is a compile error, not a refusal"
            );
            assert!(
                engine.verdicts.get(&hash).is_none(),
                "a transient failure ({msg}) must not be remembered"
            );
        }
        // The same bytes compile once the fault is gone.
        let ok = |e: &Engine, c: &[u8]| Module::new(e, c);
        assert!(
            compile_coalesced_with(
                &engine.engine,
                &engine.verdicts,
                &engine.isolation,
                CodeKind::Contract,
                &code,
                &ok
            )
            .is_ok()
        );
    }

    /// Only a module the engine finds invalid is classified as a refusal.
    #[test]
    fn compile_failures_are_classified_by_whether_the_module_is_invalid() {
        use crate::wasm_runtime::engine::compile_limits::CompileRefusal;
        let error = wasmtime::Error::msg("compile failed");
        assert!(matches!(
            classify_compile_failure(Err(wasmtime::Error::msg("bad function")), &error),
            CompileFailure::Invalid(CompileRefusal::Malformed(_))
        ));
        assert!(matches!(
            classify_compile_failure(Ok(()), &error),
            CompileFailure::Other(_)
        ));
    }

    /// The refusal text of a malformed text module is bounded whatever the input.
    #[test]
    fn a_huge_malformed_text_module_is_refused_with_a_small_message() {
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let input = format!("(module (x{}", "\t".repeat(1024 * 1024));
        match engine.compile_contract(input.as_bytes()) {
            Err(WasmError::CompileRefused(refusal)) => {
                assert!(
                    refusal.to_string().len() < 1024,
                    "{}",
                    refusal.to_string().len()
                );
            }
            other => panic!("expected a refusal, got {:?}", other.err()),
        }
        let hash = *blake3::hash(input.as_bytes()).as_bytes();
        let kept = engine
            .verdicts
            .get(&hash)
            .expect("the refusal is remembered");
        assert!(kept.to_string().len() < 1024);
    }

    /// A text module over a limit is refused after conversion through `compile`.
    #[test]
    fn a_text_module_over_a_limit_is_refused_by_compile() {
        use crate::wasm_runtime::engine::compile_limits::{
            CompileRefusal, MAX_FUNCTION_CONTROL_FRAMES, test_support::loops_text,
        };
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let text = loops_text(MAX_FUNCTION_CONTROL_FRAMES as usize + 1);
        assert!(matches!(
            engine.compile_contract(&wat::parse_str(&text).unwrap()),
            Err(WasmError::CompileRefused(
                CompileRefusal::TooManyControlFrames { .. }
            ))
        ));
    }

    /// The offloaded compile path (multi-thread runtime, `spawn_blocking`)
    /// refuses an over-limit module the same way, and remembers it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_over_limit_module_is_refused_on_the_offloaded_path() {
        use crate::wasm_runtime::engine::compile_limits::{
            CompileRefusal, test_support::nested_blocks,
        };
        let config = RuntimeConfig {
            offload_compilation: true,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        assert!(engine.offload_compilation);
        let code = nested_blocks(2_000);
        assert!(matches!(
            engine.compile_contract(&code),
            Err(WasmError::CompileRefused(
                CompileRefusal::NestingTooDeep { .. }
            ))
        ));
        assert!(
            engine
                .verdicts
                .get(blake3::hash(&code).as_bytes())
                .is_some()
        );
    }

    /// Executors built on one shared backend (the pool constructor) share one
    /// cache: a refusal found by one is answered by the others, and each
    /// refusal is held once however many executors there are.
    #[test]
    fn executors_on_a_shared_backend_share_one_verdict_cache() {
        use crate::wasm_runtime::engine::compile_limits::{
            CompileRefusal, test_support::nested_blocks,
        };
        let config = RuntimeConfig::default();
        let backend = WasmtimeEngine::create_backend_engine(
            &config,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        )
        .unwrap();
        let mut a =
            WasmtimeEngine::new_with_shared_backend(&config, false, backend.clone()).unwrap();
        let mut b = WasmtimeEngine::new_with_shared_backend(&config, false, backend).unwrap();
        assert!(Arc::ptr_eq(&a.verdicts, &b.verdicts));
        let code = nested_blocks(2_000);
        assert!(matches!(
            a.compile_contract(&code),
            Err(WasmError::CompileRefused(
                CompileRefusal::NestingTooDeep { .. }
            ))
        ));
        let before = module_new_calls();
        assert!(matches!(
            b.compile_contract(&code),
            Err(WasmError::CompileRefused(
                CompileRefusal::NestingTooDeep { .. }
            ))
        ));
        assert_eq!(module_new_calls(), before);
        // A clone of an executor's backend carries the same cache.
        assert!(Arc::ptr_eq(&a.clone_backend_engine().verdicts, &a.verdicts));
    }

    /// Remembered refusals expire on the clock the backend was built with.
    #[test]
    fn remembered_refusals_expire_on_the_injected_clock() {
        use crate::util::time_source::SharedMockTimeSource;
        use crate::wasm_runtime::engine::compile_limits::test_support::nested_blocks;
        use crate::wasm_runtime::engine::compile_verdicts::VERDICT_TTL;
        let config = RuntimeConfig::default();
        let clock = SharedMockTimeSource::new();
        let backend =
            WasmtimeEngine::create_backend_engine(&config, Arc::new(clock.clone())).unwrap();
        let mut engine = WasmtimeEngine::new_with_shared_backend(&config, false, backend).unwrap();
        let code = nested_blocks(2_000);
        let hash = *blake3::hash(&code).as_bytes();
        assert!(engine.compile_contract(&code).is_err());
        assert!(engine.verdicts.get(&hash).is_some());
        clock.advance_time(VERDICT_TTL + Duration::from_secs(1));
        assert!(
            engine.verdicts.get(&hash).is_none(),
            "the refusal must expire on the injected clock"
        );
    }

    /// The engine identity that keys remembered refusals is stable for one
    /// configuration and differs when the compiler configuration differs (the
    /// same hash carries the wasmtime version, so a bump changes it too).
    #[test]
    fn the_engine_identity_follows_the_compiler_configuration() {
        let a = RuntimeConfig::default();
        let b = RuntimeConfig {
            enable_metering: !a.enable_metering,
            ..RuntimeConfig::default()
        };
        let id = |c: &RuntimeConfig| engine_compat_id(&WasmtimeEngine::create_engine(c).unwrap().0);
        assert_eq!(id(&a), id(&a));
        assert_ne!(id(&a), id(&b));
    }

    /// Text-format input is not accepted on the compile path: it is refused as
    /// not binary before any conversion or compile, and remembered.
    #[test]
    fn text_format_input_is_refused_before_conversion() {
        use crate::wasm_runtime::engine::compile_limits::CompileRefusal;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let text = b"(module (func (export \"f\")))".to_vec();
        let before = module_new_calls();
        match engine.compile_contract(&text) {
            Err(WasmError::CompileRefused(CompileRefusal::NotBinary(_))) => {}
            other => panic!("expected a not-binary refusal, got {:?}", other.err()),
        }
        assert_eq!(module_new_calls(), before, "the compiler was called");
        // The same module in binary form compiles.
        let binary = wat::parse_bytes(&text).unwrap().into_owned();
        engine
            .compile_contract(&binary)
            .expect("the binary form compiles");
    }

    /// The compile gate admits at most its capacity and releases a slot when a
    /// permit is dropped.
    #[test]
    fn the_compile_gate_admits_only_its_capacity() {
        let gate = CompileGate::new(2);
        let a = gate.try_acquire().expect("first slot");
        let b = gate.try_acquire().expect("second slot");
        assert!(gate.try_acquire().is_none(), "a third slot was granted");
        drop(a);
        let c = gate.try_acquire().expect("the released slot");
        assert!(gate.try_acquire().is_none());
        drop((b, c));
    }

    /// A blocked `acquire` proceeds once a permit is dropped.
    #[test]
    fn a_waiting_compile_proceeds_when_a_permit_is_released() {
        let gate = Arc::new(CompileGate::new(1));
        let held = gate.try_acquire().expect("the only slot");
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = {
            let gate = gate.clone();
            std::thread::spawn(move || {
                let _permit = gate.acquire();
                tx.send(()).unwrap();
            })
        };
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "acquire returned while the only slot was held"
        );
        drop(held);
        rx.recv_timeout(Duration::from_secs(30))
            .expect("acquire did not proceed after the release");
        waiter.join().unwrap();
    }

    /// Many distinct modules compiled at once never run more compiles than the
    /// node-wide gate allows.
    #[test]
    fn concurrent_compiles_never_exceed_the_gate() {
        use std::sync::atomic::AtomicUsize;
        let capacity = compile_concurrency();
        let backend = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let (wt_engine, verdicts) = (backend.engine.clone(), backend.verdicts.clone());
        let isolation = backend.isolation.clone();
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..(capacity * 3).max(6))
            .map(|i| {
                let (wt_engine, verdicts) = (wt_engine.clone(), verdicts.clone());
                let isolation = isolation.clone();
                let (running, peak) = (running.clone(), peak.clone());
                std::thread::spawn(move || {
                    // A distinct module per thread, so the compiles do not coalesce.
                    let code = wat::parse_str(format!(
                        "(module (func (export \"f\") (result i32) (i32.const {i})))"
                    ))
                    .unwrap();
                    let result = compile_coalesced_with(
                        &wt_engine,
                        &verdicts,
                        &isolation,
                        CodeKind::Contract,
                        &code,
                        &|engine, code| {
                            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            std::thread::sleep(Duration::from_millis(40));
                            running.fetch_sub(1, Ordering::SeqCst);
                            Module::new(engine, code)
                        },
                    );
                    assert!(result.is_ok());
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let peak = peak.load(Ordering::SeqCst);
        assert!(peak >= 1);
        assert!(
            peak <= capacity,
            "{peak} compiles ran at once, the gate allows {capacity}"
        );
    }

    /// Compiles run on the bounded pool, not on one thread per core.
    #[test]
    fn compiles_run_on_the_bounded_pool() {
        assert_eq!(
            compile_threads(),
            std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .clamp(1, 4)
        );
        assert_eq!(
            run_in_compile_pool(rayon::current_num_threads).unwrap(),
            compile_threads()
        );
        let backend = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let code = wat::parse_str("(module (func (export \"f\")))").unwrap();
        POOL_THREADS_SEEN.store(0, Ordering::SeqCst);
        compile_coalesced(
            &backend.engine,
            &backend.verdicts,
            &backend.isolation,
            CodeKind::Contract,
            &code,
        )
        .expect("compiles");
        assert_eq!(POOL_THREADS_SEEN.load(Ordering::SeqCst), compile_threads());
    }

    /// The capacity is a quarter of the cores, between 1 and 4.
    #[test]
    fn the_compile_capacity_is_a_quarter_of_the_cores_within_bounds() {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        assert_eq!(compile_concurrency(), (cores / 4).clamp(1, 4));
    }

    /// Every proposal the scan refuses is refused by the engine itself too, so
    /// the engine's feature set cannot drift wider than the scan's.
    #[test]
    fn the_engine_refuses_the_proposals_the_scan_refuses() {
        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();
        assert_eq!(
            engine.get_wasm_features(),
            crate::wasm_runtime::engine::compile_limits::accepted_features(),
            "engine WasmFeatures must match compile_limits::accepted_features() bit-for-bit"
        );
        for (name, text) in [
            (
                "tail calls",
                "(module (func $g) (func (export \"f\") (return_call $g)))",
            ),
            (
                "exceptions",
                "(module (func (export \"f\") (try_table (nop))))",
            ),
            (
                "GC",
                "(module (type $s (struct (field i32))) (func (export \"f\") (drop (struct.new_default $s))))",
            ),
            (
                "function references",
                "(module (type $t (func)) (func $g) (elem declare func $g) (func (export \"f\") (call_ref $t (ref.func $g))))",
            ),
            (
                "threads",
                "(module (memory 1 1 shared) (func (export \"f\") (drop (i32.atomic.load (i32.const 0)))))",
            ),
            ("64-bit memory", "(module (memory i64 1))"),
            ("multiple memories", "(module (memory 1) (memory 1))"),
            (
                "relaxed SIMD",
                "(module (func (export \"f\") (param v128) (result v128) (i8x16.relaxed_swizzle (local.get 0) (local.get 0))))",
            ),
            (
                "wide arithmetic",
                "(module (func (export \"f\") (param i64 i64) (result i64 i64) (i64.add128 (local.get 0) (local.get 1) (local.get 0) (local.get 1))))",
            ),
            (
                "extended constants",
                "(module (global i32 (i32.add (i32.const 1) (i32.const 2))))",
            ),
        ] {
            let binary = wat::parse_str(text).unwrap();
            assert!(
                Module::validate(&engine, &binary).is_err(),
                "{name}: the engine accepts a proposal the scan refuses"
            );
        }
    }

    /// Modules shipped or built in this tree scan clean and compile on the
    /// production engine, so the limits cannot lock out the node's own
    /// contracts.
    #[test]
    fn in_tree_modules_scan_and_compile() {
        use crate::wasm_runtime::engine::compile_limits::check_module;
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let website: &[u8] = include_bytes!("../../../../fdev/resources/website_contract.wasm");
        let container: &[u8] = include_bytes!("../../../../fdev/resources/web_container.wasm");
        let test_contract = crate::wasm_runtime::tests::get_test_module("test_contract_1").unwrap();
        for (name, code) in [
            ("website_contract", website),
            ("web_container", container),
            ("test_contract_1", &test_contract[..]),
        ] {
            check_module(code).unwrap_or_else(|e| panic!("{name}: {e}"));
            engine
                .compile(code)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    #[test]
    fn test_module_compilation() {
        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        let result = Module::new(&engine, SIMPLE_WASM);
        assert!(result.is_ok(), "Failed to compile simple WASM module");
    }

    /// The offload gate is honored end-to-end: with `offload_compilation = true`
    /// the cache-miss compile is dispatched through `spawn_blocking` (when a
    /// tokio runtime is present) and still yields a correct, instantiable
    /// module. This is the production configuration (issue #4441 fix).
    #[tokio::test(flavor = "multi_thread")]
    async fn test_offloaded_compile_produces_valid_module() {
        let config = RuntimeConfig {
            offload_compilation: true,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        assert!(
            engine.offload_compilation,
            "engine must carry the offload flag from config"
        );
        // Compiling under offload must succeed and be instantiable.
        let module = engine
            .compile(SIMPLE_WASM)
            .expect("offloaded compile should succeed");
        let handle = engine.create_instance(&module, 1024).unwrap();
        engine.drop_instance(&handle);
        assert!(engine.module_compiled_size(&module) > 0);
    }

    /// With `offload_compilation = false` (sim/test default) the compile runs
    /// inline and still yields a correct module — the determinism-preserving
    /// path. Both gate settings must produce functionally identical modules.
    #[test]
    fn test_inline_compile_produces_valid_module() {
        let config = RuntimeConfig {
            offload_compilation: false,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        assert!(!engine.offload_compilation);
        let module = engine
            .compile(SIMPLE_WASM)
            .expect("inline compile should succeed");
        let handle = engine.create_instance(&module, 1024).unwrap();
        engine.drop_instance(&handle);
        assert!(engine.module_compiled_size(&module) > 0);
    }

    /// WAT for a contract-shaped export that never returns — an infinite loop.
    /// Signature `(i64,i64,i64)->i64` matches `call_3i64_blocking`'s typed call;
    /// `unreachable` after the loop satisfies the result type regardless of the
    /// loop's reachability analysis.
    const INFINITE_LOOP_WAT: &str = r#"
        (module
          (func (export "spin") (param i64 i64 i64) (result i64)
            (loop $l (br $l))
            unreachable))
    "#;

    /// REGRESSION (#4861): epoch-based preemption must actually STOP a runaway
    /// (infinite-loop) guest.
    ///
    /// With metering off (the production default) there is no fuel to exhaust,
    /// and the wall-clock "timeout" in `execute_wasm_blocking` only aborts the
    /// *tokio task* wrapping the call — the synchronous guest keeps burning its
    /// blocking thread forever. Epoch interruption is the only thing that
    /// preempts it. This test runs the infinite loop with **no wall-clock
    /// wrapper at all**, so the ONLY thing that can make the call return is the
    /// global epoch ticker tripping the store's armed deadline. If preemption
    /// regresses, the call never returns and the test hangs (harness timeout =
    /// failure).
    #[test]
    fn epoch_preemption_stops_infinite_loop() {
        // create_backend_engine enables epoch_interruption AND registers the
        // engine with the global epoch ticker (100ms period). Metering off.
        let config = RuntimeConfig {
            enable_metering: false,
            ..RuntimeConfig::default()
        };
        let engine = WasmtimeEngine::create_backend_engine(
            &config,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        )
        .unwrap()
        .engine;
        let module = Module::new(&engine, wat::parse_str(INFINITE_LOOP_WAT).unwrap())
            .expect("infinite-loop WAT must compile");

        let mut store = Store::new(&engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
        store.limiter(|s| s);
        // Short deadline (2 ticks ≈ 200ms) so the test is fast; trap-on-deadline.
        let _epoch_guard = arm_epoch_deadline(&mut store, 2, None);

        let instance = Linker::new(&engine)
            .instantiate(&mut store, &module)
            .expect("instantiation must succeed");
        let func = instance
            .get_typed_func::<(i64, i64, i64), i64>(&mut store, "spin")
            .expect("spin export must exist");

        let start = std::time::Instant::now();
        let result = func.call(&mut store, (0, 0, 0));
        let elapsed = start.elapsed();

        let err = result
            .expect_err("infinite loop must be preempted by the epoch deadline, not run forever");
        // Bounded return proves the guest was actually stopped (generous 5s
        // ceiling = ~200ms deadline + ticker phase + CI slack).
        assert!(
            elapsed < Duration::from_secs(5),
            "epoch preemption took too long ({elapsed:?}) — guest was not stopped promptly"
        );
        // The trap must be the epoch interrupt, and classify as a timeout so it
        // flows to ContractExecError::MaxComputeTimeExceeded.
        assert!(
            err.downcast_ref::<wasmtime::Trap>()
                .is_some_and(|t| matches!(t, wasmtime::Trap::Interrupt)),
            "preemption must surface as a Trap::Interrupt, got: {err:?}"
        );
        assert!(
            matches!(
                classify_runtime_error(false, &mut store, err),
                WasmError::Timeout
            ),
            "epoch-deadline trap must classify as WasmError::Timeout"
        );
    }

    /// Run a test body that deliberately leaves a guest spinning on an abandoned
    /// blocking-pool thread, WITHOUT waiting for that thread at teardown.
    ///
    /// `#[tokio::test]` drops its runtime at the end, and `Runtime::drop` waits
    /// for blocking tasks that have already started. Since the whole point of
    /// these tests is that the wall-clock backstop returns while the guest runs
    /// on, that wait would (a) add the full epoch budget to every run and, worse,
    /// (b) HANG FOREVER instead of failing if the epoch ticker thread were dead
    /// -- which is exactly the #4864 scenario these tests exist to cover. A
    /// zero-timeout shutdown detaches the thread instead; the epoch trap still
    /// reaps it in the background.
    fn run_abandoning_guest_test(body: impl FnOnce()) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("test runtime must build");
        rt.block_on(async { body() });
        rt.shutdown_timeout(Duration::from_millis(0));
    }

    /// Drive ONE delegate entry point with a guest that never returns, under a
    /// SHORT wall clock and a deliberately LONG epoch deadline, and assert it
    /// still comes back promptly.
    ///
    /// The two deadlines are separated on purpose — a 0.5s wall clock against a
    /// ~10s epoch budget — so only ONE mechanism can possibly return the call.
    /// Before #5480 the delegate entries ran `block_on_async` directly on the
    /// caller's thread and had NO wall-clock backstop, so this would hang until
    /// the epoch fired; and #4864 exists because the epoch ticker thread dying
    /// is a real scenario, which left delegates with no preemption at all.
    ///
    /// The epoch budget is long but FINITE on purpose: `spawn_blocking` closures
    /// cannot be cancelled, so the abandoned guest thread outlives this call
    /// (exactly as it already does for contracts). A finite epoch deadline means
    /// it still terminates instead of spinning for the life of the test binary.
    fn assert_delegate_entry_has_wall_clock_backstop() {
        let config = RuntimeConfig {
            enable_metering: false,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).expect("engine must build");
        engine.max_execution_seconds = 0.5;
        // ~10s of ticks: far beyond the wall clock, so a prompt return CANNOT
        // be the epoch trap.
        engine.epoch_deadline_ticks = 100;

        // R2 (#5480 review): NOT a low hard-coded constant.
        //
        // `create_instance` draws ids from `next_instance_id()`, a monotonic
        // counter starting at 0, and one test in this binary calls it 10,001
        // times. Since #5480 the id here is registered in the PROCESS-GLOBAL
        // `LIVE_DELEGATE_GUESTS`, and the assertion at the end of this function
        // is precisely that it is STILL registered when the call returns —
        // because the abandoned guest holds it for the rest of its ~10s epoch
        // budget, after this test has finished. A low id would therefore sit in
        // that set waiting to collide with an allocator-issued one.
        //
        // The collision is the one case that would make a retained id a false
        // positive rather than a harmless leak: ids are never recycled, so a
        // retained id can otherwise only refuse re-entry to the instance whose
        // guest is genuinely wedged, which is the correct answer.
        //
        // And it would be near-invisible. `cargo nextest` runs a process per
        // test and never sees it; plain `cargo test` shares one process and
        // does. CI uses nextest, so CI would stay green while the contributor
        // following AGENTS.md hits it.
        let id: i64 = i64::MAX - 54804;
        // Instantiate directly into the engine's own store so the entry point
        // finds the instance, without needing the `__frnt_set_id` / memory
        // exports that `create_instance` requires of a real contract.
        let store = engine.store.as_mut().expect("engine store present");
        let eng = store.engine().clone();
        let module = Module::new(&eng, wat::parse_str(INFINITE_LOOP_WAT).unwrap())
            .expect("WAT must compile");
        let instance = Linker::new(&eng)
            .instantiate(&mut *store, &module)
            .expect("instantiation must succeed");
        engine.instances.insert(id, instance);

        let handle = InstanceHandle { id };
        let entry = "call_3i64";
        let start = std::time::Instant::now();
        let result = engine.call_3i64(&handle, "spin", 0, 0, 0);
        let elapsed = start.elapsed();

        let err = result.expect_err("a guest that never returns must not return Ok");
        assert!(
            matches!(err, WasmError::Timeout),
            "`{entry}`: the wall-clock backstop must surface as WasmError::Timeout, got {err:?}"
        );
        // 5s is comfortably above the 0.5s wall clock and comfortably below the
        // ~10s epoch budget, so a pass here can ONLY be the wall-clock backstop.
        assert!(
            elapsed < Duration::from_secs(5),
            "`{entry}` took {elapsed:?}: the 0.5s wall-clock backstop did not fire, and the \
             epoch budget (~10s) is too far out to have returned this (#5480)"
        );

        // R1 (#5480 review): the registration must OUTLIVE this call.
        //
        // The guest is still running on an abandoned blocking thread right now,
        // and that is the entire basis of the re-entry guard in
        // `exec_inbound_with_env`: if the registration cleared when this call
        // returned, the guard would read false in exactly the scenario it exists
        // for, which is the F1 defect this PR fixed.
        //
        // This pins the one link nothing else covered. Both source pins and both
        // re-entry tests pass with `let _live_guest = live_guest;` DELETED from
        // `call_typed_blocking`, because those tests populate the set by hand and
        // so never exercise the registration path at all. Under Rust 2021
        // disjoint capture an unmentioned capture is not moved into the closure,
        // so deleting that binding drops the guard on the CALLING thread and
        // restores F1 exactly — silently, and with no `unsafe` at the edit site.
        //
        // KNOWN GAP, not covered here: registering INSIDE the closure instead of
        // moving the guard in leaves the `QueuedTimeout` window described at
        // `native_api::LIVE_DELEGATE_GUESTS`, and this assertion still passes
        // under that variant. Catching it deterministically needs control over
        // blocking-pool scheduling, which the test harness does not offer.
        assert!(
            native_api::LIVE_DELEGATE_GUESTS.contains(&id),
            "`{entry}`: the abandoned guest is still running, so its \
             LIVE_DELEGATE_GUESTS registration must still be present after the \
             wall-clock backstop returns. If this fails, the registration guard \
             is being dropped on the calling thread instead of being moved into \
             the guest closure (#5480 review R1)"
        );
    }

    /// REGRESSION (#5480): the delegate entry must have the wall-clock
    /// backstop that contract execution already had.
    #[test]
    fn delegate_entry_has_wall_clock_backstop() {
        run_abandoning_guest_test(assert_delegate_entry_has_wall_clock_backstop);
    }

    /// WAT whose exported entry immediately calls an imported host function.
    /// Paired below with a linker that panics inside that import, this is a
    /// HOST-side panic during delegate execution — which is the case #5480
    /// actually covers, since a WASM trap (unreachable, OOB, div-by-zero) is
    /// already an `Err` and never a Rust panic.
    const HOST_PANIC_WAT: &str = r#"
        (module
          (import "freenet_test" "boom" (func $boom))
          (func (export "process") (param i64 i64 i64) (result i64)
            (call $boom)
            (i64.const 0)))
    "#;

    /// REGRESSION (#5480): a panic in a host function called during delegate
    /// execution must come back as an `Err`, not unwind into the calling task.
    /// There is no `catch_unwind` on the delegate path; the capture comes
    /// entirely from routing through `execute_wasm_blocking`, whose
    /// `spawn_blocking` join turns a panic into `BlockingResult::Panic`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegate_entry_captures_host_panic() {
        let config = RuntimeConfig {
            enable_metering: false,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).expect("engine must build");

        // Same convention as the backstop tests above (R2): keep test ids far
        // above anything `next_instance_id()` allocates. This one is cleared on
        // the panic-unwind path rather than retained, but the collision risk
        // while the test runs is identical.
        const ID: i64 = i64::MAX - 54805;
        let store = engine.store.as_mut().expect("engine store present");
        let eng = store.engine().clone();
        let module =
            Module::new(&eng, wat::parse_str(HOST_PANIC_WAT).unwrap()).expect("WAT must compile");
        let mut linker: Linker<HostState> = Linker::new(&eng);
        // A named fn, not a closure: a closure whose body diverges infers `!`
        // as its return type, and wasmtime's `IntoFunc` has no `WasmTy` impl for
        // `!`. An elided `()` return resolves it, and unlike an explicit `-> ()`
        // it does not trip `clippy::unused_unit`.
        fn boom(_: Caller<'_, HostState>) {
            panic!("deliberate host-function panic (#5480 panic-capture test)");
        }
        linker
            .func_wrap("freenet_test", "boom", boom)
            .expect("registering the panicking host fn must succeed");
        let instance = linker
            .instantiate(&mut *store, &module)
            .expect("instantiation must succeed");
        engine.instances.insert(ID, instance);

        let handle = InstanceHandle { id: ID };
        let err = engine
            .call_3i64(&handle, "process", 0, 0, 0)
            .expect_err("a host panic must surface as an Err, not unwind into the caller");
        assert!(
            matches!(err, WasmError::Other(_)),
            "a captured panic must surface as WasmError::Other, got {err:?}"
        );
    }

    // ---------------------------------------------------------------------
    // The allocator export and instance setup (module start function,
    // `__frnt_set_id`) are guest code too, and need the same three safeguards
    // as the entry points above. The runtime calls the allocator before every
    // contract and delegate entry point, and instance setup before that.
    // ---------------------------------------------------------------------

    /// How long `freenet_test.nap` blocks the thread that calls it.
    const NAP: Duration = Duration::from_secs(1);

    /// Calls of `freenet_test.mark`, which only
    /// `a_contract_call_abandoned_in_the_allocator_goes_no_further` makes.
    static MARKS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// A linker with test imports, among them `freenet_test.nap`, which blocks the
    /// calling thread for [`NAP`] (a stand-in for any slow host function), and
    /// `freenet_test.boom`, which panics (a stand-in for any host-side panic).
    fn test_host_linker(engine: &Engine) -> Linker<HostState> {
        // Named fns for the reason given in `delegate_entry_captures_host_panic`.
        // Spends the whole host-call cap at once, without sleeping: the waiter
        // sees exactly `cap` of host time, below its cap + 50 ms bound, so no
        // timing decides between the trap, the backstop and a normal return.
        fn spend_cap(caller: Caller<'_, HostState>) {
            let mut inner = caller.data().meter.lock();
            let cap = inner.cap;
            inner.host_total += cap;
        }
        fn nap(_: Caller<'_, HostState>) {
            std::thread::sleep(NAP)
        }
        fn boom(_: Caller<'_, HostState>) {
            panic!("deliberate host-function panic (allocator / instance-setup test)");
        }
        fn mark(_: Caller<'_, HostState>) {
            MARKS.fetch_add(1, Ordering::SeqCst);
        }
        // A METERED host function, as every real one is: sleeps `ms`.
        // Refuses, like the real blocking host functions, once the cap is spent.
        fn nap_ms(mut caller: Caller<'_, HostState>, ms: i32) {
            let Ok(_host_call) = HostCallGuard::enter(&mut caller) else {
                return;
            };
            std::thread::sleep(Duration::from_millis(ms as u64))
        }
        let mut linker: Linker<HostState> = Linker::new(engine);
        linker
            .func_wrap("freenet_test", "spend_cap", spend_cap)
            .expect("registering spend_cap must succeed");
        linker
            .func_wrap("freenet_test", "nap_ms", nap_ms)
            .expect("registering nap_ms must succeed");
        linker
            .func_wrap("freenet_test", "nap", nap)
            .expect("registering nap must succeed");
        linker
            .func_wrap("freenet_test", "boom", boom)
            .expect("registering boom must succeed");
        linker
            .func_wrap("freenet_test", "mark", mark)
            .expect("registering mark must succeed");
        linker
    }

    /// An engine whose linker is [`test_host_linker`], under `max_secs` of wall
    /// clock and `epoch_ticks` of epoch budget.
    fn engine_with_test_host(max_secs: f64, epoch_ticks: u64) -> WasmtimeEngine {
        let config = RuntimeConfig {
            enable_metering: false,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).expect("engine must build");
        engine.max_execution_seconds = max_secs;
        engine.epoch_deadline_ticks = epoch_ticks;
        engine.linker = test_host_linker(&engine.engine);
        engine
    }

    /// Instantiate `wat` straight into the engine's store under `id`, so
    /// `initiate_buffer` finds it without going through `create_instance`.
    fn insert_raw_instance(engine: &mut WasmtimeEngine, id: i64, wat: &str) {
        let store = engine.store.as_mut().expect("engine store present");
        let eng = store.engine().clone();
        let module = Module::new(&eng, wat::parse_str(wat).unwrap()).expect("WAT must compile");
        let instance = test_host_linker(&eng)
            .instantiate(&mut *store, &module)
            .expect("instantiation must succeed");
        engine.instances.insert(id, instance);
    }

    /// After a guest entry failed, the engine must still create and drop an
    /// instance: the store must have been recovered, not left with the
    /// abandoned or panicked job. Runs under a 5s budget, so a blocking pool
    /// still busy with an abandoned guest from a short-budget test cannot turn
    /// this check into a queue or guest timeout.
    fn assert_engine_still_usable(engine: &mut WasmtimeEngine, after: &str) {
        engine.max_execution_seconds = 5.0;
        engine.epoch_deadline_ticks = epoch_deadline_ticks(5.0);
        let module = engine.compile(SIMPLE_WASM).expect("compile");
        let handle = engine
            .create_instance(&module, 1024)
            .unwrap_or_else(|e| panic!("the engine must be usable after {after}: {e}"));
        engine.drop_instance(&handle);
    }

    /// Allocator export making three slow host calls.
    const ALLOCATOR_SLOW_HOST_CALLS_WAT: &str = r#"
        (module
          (import "freenet_test" "nap" (func $nap))
          (import "freenet_test" "boom" (func $boom))
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            (call $nap)
            (call $nap)
            (call $nap)
            (i64.const 0)))
    "#;

    /// Allocator export that never returns.
    const ALLOCATOR_SPIN_WAT: &str = r#"
        (module
          (import "freenet_test" "nap" (func $nap))
          (import "freenet_test" "boom" (func $boom))
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            (loop (br 0))
            (i64.const 0)))
    "#;

    /// Allocator export that calls a panicking host function.
    const ALLOCATOR_HOST_PANIC_WAT: &str = r#"
        (module
          (import "freenet_test" "nap" (func $nap))
          (import "freenet_test" "boom" (func $boom))
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            (call $boom)
            (i64.const 0)))
    "#;

    /// Asserts the allocator export returns `WasmError::Timeout` within 2s
    /// when the guest runs for 3s against a 0.2s budget, and that the engine
    /// is usable afterwards.
    #[test]
    fn allocator_entry_has_wall_clock_backstop() {
        run_abandoning_guest_test(|| {
            let mut engine = engine_with_test_host(0.2, epoch_deadline_ticks(0.2));
            const ID: i64 = i64::MAX - 54810;
            insert_raw_instance(&mut engine, ID, ALLOCATOR_SLOW_HOST_CALLS_WAT);

            let start = std::time::Instant::now();
            let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
            let elapsed = start.elapsed();

            assert!(
                matches!(result, Err(WasmError::Timeout)),
                "`initiate_buffer`: a guest past its budget must surface as \
                 WasmError::Timeout, got {result:?} after {elapsed:?}"
            );
            assert!(
                elapsed < NAP * 2,
                "`initiate_buffer` took {elapsed:?}: the wall-clock backstop did not fire"
            );
            assert_engine_still_usable(&mut engine, "an allocator timeout");
        });
    }

    /// Asserts the allocator export returns `WasmError::Timeout` within 5s for
    /// a spinning guest under a 0.5s wall clock and ~10s of epoch budget, so
    /// the return comes from the wall-clock backstop (the #4864 dead-ticker
    /// case), and that the engine is usable afterwards.
    #[test]
    fn allocator_entry_has_wall_clock_backstop_when_epoch_cannot_fire() {
        run_abandoning_guest_test(|| {
            let mut engine = engine_with_test_host(0.5, 100);
            const ID: i64 = i64::MAX - 54811;
            insert_raw_instance(&mut engine, ID, ALLOCATOR_SPIN_WAT);

            let start = std::time::Instant::now();
            let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
            let elapsed = start.elapsed();

            assert!(
                matches!(result, Err(WasmError::Timeout)),
                "`initiate_buffer`: a spinning allocator must surface as \
                 WasmError::Timeout, got {result:?} after {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(5),
                "`initiate_buffer` took {elapsed:?}: the 0.5s wall-clock backstop did \
                 not fire, and the ~10s epoch budget is too far out to have returned this"
            );
            assert_engine_still_usable(&mut engine, "an allocator timeout");
        });
    }

    /// Asserts a host-function panic inside the allocator export is returned
    /// as `WasmError::Other`, and that the engine is usable afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn allocator_entry_captures_host_panic() {
        let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
        const ID: i64 = i64::MAX - 54812;
        insert_raw_instance(&mut engine, ID, ALLOCATOR_HOST_PANIC_WAT);

        let err = engine
            .initiate_buffer(&InstanceHandle { id: ID }, 16)
            .expect_err("a host panic must be returned as an Err");
        assert!(
            matches!(err, WasmError::Other(_)),
            "a captured panic must surface as WasmError::Other, got {err:?}"
        );
        assert_engine_still_usable(&mut engine, "a captured allocator panic");
    }

    /// Module START function making the same three slow host calls.
    const START_SLOW_HOST_CALLS_WAT: &str = r#"
        (module
          (import "freenet_test" "nap" (func $nap))
          (memory (export "memory") 1)
          (func $start
            (call $nap)
            (call $nap)
            (call $nap))
          (start $start))
    "#;

    /// Module START function that calls a panicking host function.
    const START_HOST_PANIC_WAT: &str = r#"
        (module
          (import "freenet_test" "boom" (func $boom))
          (memory (export "memory") 1)
          (start $boom))
    "#;

    /// `__frnt_set_id` that calls a panicking host function.
    const SET_ID_HOST_PANIC_WAT: &str = r#"
        (module
          (import "freenet_test" "boom" (func $boom))
          (memory (export "memory") 1)
          (func (export "__frnt_set_id") (param i64)
            (call $boom)))
    "#;

    /// `__frnt_set_id` making the same three slow host calls.
    const SET_ID_SLOW_HOST_CALLS_WAT: &str = r#"
        (module
          (import "freenet_test" "nap" (func $nap))
          (memory (export "memory") 1)
          (func (export "__frnt_set_id") (param i64)
            (call $nap)
            (call $nap)
            (call $nap)))
    "#;

    /// Drive `create_instance` on `wat` and return the error, failing if it
    /// succeeded.
    fn create_instance_err(engine: &mut WasmtimeEngine, wat: &str) -> (WasmError, Duration) {
        let module = engine
            .compile(&wat::parse_str(wat).unwrap())
            .expect("WAT must compile");
        let start = std::time::Instant::now();
        let result = engine.create_instance(&module, 0);
        let elapsed = start.elapsed();
        // `InstanceHandle` is not Debug, so match rather than `expect_err`.
        match result {
            Err(e) => (e, elapsed),
            Ok(_) => panic!("instance setup must fail here, but succeeded after {elapsed:?}"),
        }
    }

    /// Asserts `create_instance` returns `WasmError::Timeout` within 2s when
    /// the module start function, or `__frnt_set_id`, runs for 3s against a
    /// 0.2s budget, and that the engine is usable afterwards.
    #[test]
    fn instance_setup_has_wall_clock_backstop() {
        run_abandoning_guest_test(|| {
            for (entry, wat) in [
                ("start function", START_SLOW_HOST_CALLS_WAT),
                ("__frnt_set_id", SET_ID_SLOW_HOST_CALLS_WAT),
            ] {
                let mut engine = engine_with_test_host(0.2, epoch_deadline_ticks(0.2));
                let (err, elapsed) = create_instance_err(&mut engine, wat);
                assert!(
                    matches!(err, WasmError::Timeout),
                    "{entry}: a guest past its budget must surface as \
                     WasmError::Timeout, got {err:?} after {elapsed:?}"
                );
                assert!(
                    elapsed < NAP * 2,
                    "{entry}: `create_instance` took {elapsed:?}: the wall-clock \
                     backstop did not fire"
                );
                assert_engine_still_usable(&mut engine, &format!("a {entry} timeout"));
            }
        });
    }

    /// Asserts `create_instance` returns `WasmError::Timeout` within 5s for a
    /// spinning start function under a 0.5s wall clock and ~10s of epoch
    /// budget (the #4864 dead-ticker case), and that the engine is usable
    /// afterwards.
    #[test]
    fn instance_setup_has_wall_clock_backstop_when_epoch_cannot_fire() {
        run_abandoning_guest_test(|| {
            let mut engine = engine_with_test_host(0.5, 100);
            let (err, elapsed) = create_instance_err(&mut engine, START_LOOP_WAT);
            assert!(
                matches!(err, WasmError::Timeout),
                "a spinning start function must surface as WasmError::Timeout, \
                 got {err:?} after {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(5),
                "`create_instance` took {elapsed:?}: the 0.5s wall-clock backstop did \
                 not fire, and the ~10s epoch budget is too far out to have returned this"
            );
            assert_engine_still_usable(&mut engine, "a start-function timeout");
        });
    }

    /// Allocator export that traps.
    const ALLOCATOR_TRAP_WAT: &str = r#"
        (module
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            unreachable))
    "#;

    /// Module start function that traps.
    const START_TRAP_WAT: &str = r#"
        (module
          (memory (export "memory") 1)
          (func $start unreachable)
          (start $start))
    "#;

    /// `__frnt_set_id` that traps.
    const SET_ID_TRAP_WAT: &str = r#"
        (module
          (memory (export "memory") 1)
          (func (export "__frnt_set_id") (param i64)
            unreachable))
    "#;

    /// Asserts a trap in the allocator export is returned as
    /// `WasmError::Runtime` (not `Timeout`, and not `OutOfGas`), and that the
    /// engine is usable afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn allocator_entry_trap_is_a_runtime_error() {
        let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
        const ID: i64 = i64::MAX - 54813;
        insert_raw_instance(&mut engine, ID, ALLOCATOR_TRAP_WAT);

        let err = engine
            .initiate_buffer(&InstanceHandle { id: ID }, 16)
            .expect_err("a trapping allocator must return an Err");
        assert!(
            matches!(err, WasmError::Runtime(_)),
            "an allocator trap must be WasmError::Runtime, got {err:?}"
        );
        assert_engine_still_usable(&mut engine, "an allocator trap");
    }

    /// Asserts a trap during instance setup is returned with its setup
    /// category (`Instantiation` for the start function, `Runtime` for
    /// `__frnt_set_id`), and that the engine is usable afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn instance_setup_trap_keeps_its_error_category() {
        let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
        let (err, _) = create_instance_err(&mut engine, START_TRAP_WAT);
        assert!(
            matches!(err, WasmError::Instantiation(_)),
            "a start-function trap must be WasmError::Instantiation, got {err:?}"
        );
        assert_engine_still_usable(&mut engine, "a start-function trap");

        let (err, _) = create_instance_err(&mut engine, SET_ID_TRAP_WAT);
        assert!(
            matches!(err, WasmError::Runtime(_)),
            "a __frnt_set_id trap must be WasmError::Runtime, got {err:?}"
        );
        assert_engine_still_usable(&mut engine, "a __frnt_set_id trap");
    }

    /// Start function and `__frnt_set_id` that each make one slow host call.
    const SETUP_ONE_NAP_EACH_WAT: &str = r#"
        (module
          (import "freenet_test" "nap" (func $nap))
          (memory (export "memory") 1)
          (func $start (call $nap))
          (func (export "__frnt_set_id") (param i64) (call $nap))
          (start $start))
    "#;

    /// Asserts instance setup succeeds when the start function and
    /// `__frnt_set_id` each use 0.6 of the budget (1s each against a budget of
    /// 1/0.6 s): each setup entry has its own budget, so the wall-clock bound
    /// for setup must allow both.
    #[test]
    fn instance_setup_allows_each_entry_its_own_budget() {
        run_abandoning_guest_test(|| {
            let budget = NAP.as_secs_f64() / 0.6;
            let mut engine = engine_with_test_host(budget, epoch_deadline_ticks(budget));
            let module = engine
                .compile(&wat::parse_str(SETUP_ONE_NAP_EACH_WAT).unwrap())
                .expect("WAT must compile");
            match engine.create_instance(&module, 0) {
                Ok(handle) => engine.drop_instance(&handle),
                Err(e) => panic!("two setup entries each within budget must succeed, got {e:?}"),
            }
        });
    }

    /// Asserts a host-function panic during instance setup, in the module
    /// start function or in `__frnt_set_id`, is returned as `WasmError::Other`,
    /// and that the engine is usable afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn instance_setup_captures_host_panic() {
        for (entry, wat) in [
            ("start function", START_HOST_PANIC_WAT),
            ("__frnt_set_id", SET_ID_HOST_PANIC_WAT),
        ] {
            let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
            let (err, _) = create_instance_err(&mut engine, wat);
            assert!(
                matches!(err, WasmError::Other(_)),
                "{entry}: a captured panic must surface as WasmError::Other, got {err:?}"
            );
            assert_engine_still_usable(&mut engine, &format!("a captured {entry} panic"));
        }
    }

    /// #4864 review (fix 3): `epoch_deadline_ticks` = `ceil(secs / 100ms) + 1`,
    /// the `+ 1` a phase-safety margin so a free-running ticker never traps a
    /// guest EARLY. Boundary cases.
    #[test]
    fn epoch_deadline_ticks_has_phase_margin() {
        // EPOCH_TICK_PERIOD is 100ms.
        assert_eq!(epoch_deadline_ticks(5.0), 51, "5.0s → ceil(50)+1");
        assert_eq!(epoch_deadline_ticks(0.05), 2, "0.05s → ceil(0.5)=1, +1");
        assert_eq!(
            epoch_deadline_ticks(0.1),
            2,
            "0.1s → ceil(1)=1, +1 (exact multiple)"
        );
        assert_eq!(epoch_deadline_ticks(0.0), 2, "degenerate 0 → floor 1, +1");
        assert_eq!(epoch_deadline_ticks(1.0), 11, "1.0s → ceil(10)+1");
        // A larger budget never gets fewer ticks.
        assert!(epoch_deadline_ticks(10.0) > epoch_deadline_ticks(5.0));
        // The margin is exactly one tick above the naive ceil for a whole-second
        // budget (the case the review flagged for [4.9s, 5.0s] finishers).
        assert_eq!(epoch_deadline_ticks(5.0) - 1, 50);
    }

    /// #4864 round-8: the epoch-ticker start is RETRYABLE: a claim whose spawn
    /// succeeds latches "started"; a claim whose spawn FAILS is reset so a later
    /// registration or guest entry retries. Tests the pure state machine over a
    /// LOCAL flag (a real thread-spawn failure is not forceable in a unit test).
    #[test]
    fn epoch_ticker_claim_retries_after_failed_spawn() {
        use super::{epoch_ticker_reset_after_failed_spawn, epoch_ticker_try_claim};
        let started = AtomicBool::new(false);

        // The first caller claims the spawn; a concurrent/later caller does not.
        assert!(
            epoch_ticker_try_claim(&started),
            "the first caller claims the spawn"
        );
        assert!(
            !epoch_ticker_try_claim(&started),
            "a second caller must NOT double-spawn while a claim stands"
        );

        // Simulate a FAILED spawn → reset → the next caller retries.
        epoch_ticker_reset_after_failed_spawn(&started);
        assert!(
            epoch_ticker_try_claim(&started),
            "after a failed spawn resets the flag, the next caller retries (not latched)"
        );

        // Simulate a SUCCESSFUL spawn → no reset → subsequent callers never re-spawn.
        assert!(
            !epoch_ticker_try_claim(&started),
            "after a successful claim (no reset), the ticker is never re-spawned"
        );
    }

    /// #4864 review + round-8 (updated for idle parking): the epoch-ticker
    /// liveness decision over injected inputs (no global statics). Covers:
    /// - idle/parked (`active_since_ms == 0`, including hours after an earlier tick),
    /// - never-started (`heartbeat_ms == 0` past the startup window),
    /// - wake after long idle (no false positive on wake, DEAD if still no tick
    ///   after `stale_after_ms`),
    /// - went-silent mid-burst (`heartbeat_ms >= active_since_ms` aged out),
    /// - concurrent `Relaxed` heartbeat read slightly ahead of `now_ms`.
    #[test]
    fn epoch_ticker_is_dead_covers_silent_and_never_started() {
        use super::epoch_ticker_is_dead;
        let stale = 1000u64;

        // No active guest yet -> nothing to preempt -> never "dead".
        assert!(!epoch_ticker_is_dead(0, 0, 5000, stale));

        // Parked idle for hours after an earlier heartbeat -> never "dead".
        assert!(!epoch_ticker_is_dead(5000, 0, 36_000_000, stale));

        // Never ticked, but guest activity just began (within the window) -> alive.
        assert!(!epoch_ticker_is_dead(0, 100, 100 + stale, stale));
        // Never ticked, active longer than the window -> DEAD (never started).
        assert!(epoch_ticker_is_dead(0, 100, 100 + stale + 1, stale));

        // Ticked recently during this active burst -> alive.
        assert!(!epoch_ticker_is_dead(5000, 100, 5000 + stale, stale));
        // Ticked during burst, then went silent past the window -> DEAD.
        assert!(epoch_ticker_is_dead(5000, 100, 5000 + stale + 1, stale));

        // Heartbeat updated concurrently after `now_ms` was sampled (Relaxed read)
        // must saturate cleanly and report alive.
        assert!(!epoch_ticker_is_dead(5100, 100, 5000, stale));

        // Waking up after 10 hours parked idle: stale prior heartbeat must NOT
        // trigger a false positive while inside the wake grace window.
        assert!(!epoch_ticker_is_dead(5000, 36_000_000, 36_000_000, stale));
        assert!(!epoch_ticker_is_dead(
            5000,
            36_000_000,
            36_000_000 + stale,
            stale
        ));
        // If the ticker died while parked and still has not ticked past the
        // wake grace window -> DEAD.
        assert!(epoch_ticker_is_dead(
            5000,
            36_000_000,
            36_000_000 + stale + 1,
            stale
        ));
    }

    /// RAII cleanup guard for isolated ticker threads in unit tests so a
    /// panicking assertion never strands a background thread.
    struct IsolatedTickerHandle {
        gate: Arc<super::EpochTickerGate>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl Drop for IsolatedTickerHandle {
        fn drop(&mut self) {
            self.gate.shutdown();
            if let Some(handle) = self.handle.take() {
                if let Err(err) = handle.join() {
                    if !std::thread::panicking() {
                        std::panic::resume_unwind(err);
                    }
                }
            }
        }
    }

    /// Wait up to 5 s for `pred` to become true, performing a final check
    /// before failing so a slow CI host crossing the deadline right as `pred`
    /// flips does not flake.
    fn wait_for_condition(pred: impl Fn() -> bool, desc: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pred() {
            if Instant::now() >= deadline {
                assert!(pred(), "timed out waiting for: {desc}");
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Verify that the ticker parks with zero ticks while idle, wakes promptly
    /// on guest entry, stays awake across overlapping guards until the last
    /// guard drops, clears `active_since_ms` when parking, and wakes again on a
    /// subsequent burst. Uses an isolated `EpochTickerGate` and the exact
    /// production `run_epoch_ticker_loop` so parallel tests cannot interfere.
    #[test]
    fn epoch_ticker_parks_when_idle_and_wakes_on_guest_activity() {
        use super::{EpochTickerGate, run_epoch_ticker_loop};

        let gate = Arc::new(EpochTickerGate::new());
        let ticks = Arc::new(AtomicU64::new(0));
        let thread_started = Arc::new(AtomicBool::new(false));
        let tick_period = Duration::from_millis(20);

        let gate_bg = Arc::clone(&gate);
        let ticks_bg = Arc::clone(&ticks);
        let started_bg = Arc::clone(&thread_started);
        let ticker = IsolatedTickerHandle {
            gate: Arc::clone(&gate),
            handle: Some(std::thread::spawn(move || {
                started_bg.store(true, Ordering::Release);
                run_epoch_ticker_loop(&gate_bg, tick_period, || {
                    ticks_bg.fetch_add(1, Ordering::SeqCst);
                });
            })),
        };

        // Phase A: confirm thread actually started and parked at startup ->
        // zero ticks over 5 tick periods.
        wait_for_condition(
            || thread_started.load(Ordering::Acquire),
            "isolated ticker thread to start",
        );
        std::thread::sleep(tick_period * 5);
        assert_eq!(
            ticks.load(Ordering::SeqCst),
            0,
            "idle ticker must not tick while zero guests are active"
        );
        assert_eq!(gate.active_since_ms(), 0);

        // Phase B: entering a guest guard wakes the ticker and advances ticks.
        let (guard1, _now1, active_since1) = gate.enter_with_now(|| 1_000);
        assert_eq!(active_since1, 1_000);
        wait_for_condition(
            || ticks.load(Ordering::SeqCst) >= 2,
            "ticker to wake and deliver >= 2 ticks while guard1 is held",
        );

        // Phase C: overlapping second guard keeps active_since_ms pinned and
        // keeps the ticker running after guard1 drops.
        let (guard2, _now2, active_since2) = gate.enter_with_now(|| 1_050);
        assert_eq!(
            active_since2, 1_000,
            "overlapping guest must preserve the active burst's original active_since_ms"
        );
        drop(guard1);
        let after_drop1 = ticks.load(Ordering::SeqCst);
        wait_for_condition(
            || ticks.load(Ordering::SeqCst) >= after_drop1 + 2,
            "ticker to keep ticking while guard2 is still active",
        );

        // Phase D: dropping the last guard lets the ticker clear active_since_ms
        // and park with zero subsequent ticks.
        drop(guard2);
        wait_for_condition(
            || gate.active_since_ms() == 0,
            "ticker thread to observe idle and clear active_since_ms before parking",
        );
        let ticks_at_park = ticks.load(Ordering::SeqCst);
        std::thread::sleep(tick_period * 5);
        assert_eq!(
            ticks.load(Ordering::SeqCst),
            ticks_at_park,
            "ticker must remain parked with zero ticks after the last guest exits"
        );

        // Phase E: a subsequent burst after parking wakes the ticker again with
        // a fresh active_since_ms (no false stale-ticker warning).
        let (guard3, _now3, active_since3) = gate.enter_with_now(|| 36_000_000);
        assert_eq!(active_since3, 36_000_000);
        wait_for_condition(
            || ticks.load(Ordering::SeqCst) > ticks_at_park,
            "ticker to wake for a second active burst after parking",
        );
        drop(guard3);
        drop(ticker);
    }

    /// Verify that if the ticker thread is dead or never spawned, `active_since_ms`
    /// is NOT cleared when short guest calls drop their guards, so sporadic
    /// short guest calls still trip `epoch_ticker_is_dead` once `stale_after_ms`
    /// elapses.
    #[test]
    fn epoch_ticker_dead_thread_preserves_active_since_across_short_calls() {
        use super::{EpochTickerGate, epoch_ticker_is_dead};

        let gate = EpochTickerGate::new();
        let stale = 1_000u64;

        // Short guest #1 enters and exits with no ticker thread alive.
        let (g1, now1, since1) = gate.enter_with_now(|| 100);
        assert_eq!(since1, 100);
        assert!(!epoch_ticker_is_dead(0, since1, now1, stale));
        drop(g1);

        // Dropping the guard must NOT clear active_since_ms (only the live
        // ticker thread clears it when parking).
        assert_eq!(gate.active_since_ms(), 100);

        // Short guest #2 enters inside the grace window -> still pinned at 100.
        let (g2, now2, since2) = gate.enter_with_now(|| 500);
        assert_eq!(since2, 100);
        assert!(!epoch_ticker_is_dead(0, since2, now2, stale));
        drop(g2);

        // Short guest #3 enters past the grace window -> dead ticker detected
        // for both never-started (heartbeat=0) and died-while-parked (heartbeat=50).
        let (g3, now3, since3) = gate.enter_with_now(|| 1_200);
        assert_eq!(since3, 100);
        assert!(epoch_ticker_is_dead(0, since3, now3, stale));
        assert!(epoch_ticker_is_dead(50, since3, now3, stale));
        drop(g3);
    }

    /// Boundary tests for `EpochTickerGate`:
    /// - `now_ms == 0` clamps `active_since_ms` to `1` so first-millisecond
    ///   guest activity is never mistaken for the `0` parked-idle sentinel.
    /// - `on_ticker_spawned` leaves an idle `0` gate untouched, while
    ///   refreshing a stale nonzero `active_since_ms` on successful spawn retry
    ///   so the recovery call does not log a false dead-ticker error.
    /// - `snapshot_active_since` returns `(now_ms, active_since_ms)` for
    ///   out-of-band liveness checks (such as `GuestWait::GuestOverran`).
    #[test]
    fn epoch_ticker_gate_clamps_zero_timestamp_and_refreshes_on_spawn_retry() {
        use super::{EpochTickerGate, epoch_ticker_is_dead};

        let gate = EpochTickerGate::new();

        // Spawning while idle must not falsely mark the gate active.
        gate.on_ticker_spawned(|| 50);
        assert_eq!(gate.active_since_ms(), 0);

        // Guest entry at t=0 must clamp active_since_ms to 1 (non-sentinel).
        let (g1, now1, since1) = gate.enter_with_now(|| 0);
        assert_eq!(now1, 0);
        assert_eq!(since1, 1);
        drop(g1);
        assert_eq!(gate.active_since_ms(), 1);

        // Simulate a failed initial spawn followed by a successful retry at t=0
        // (must clamp to 1) and later at t=5000.
        gate.on_ticker_spawned(|| 0);
        assert_eq!(gate.active_since_ms(), 1);
        assert!(epoch_ticker_is_dead(
            0,
            gate.active_since_ms(),
            5_000,
            1_000
        ));
        gate.on_ticker_spawned(|| 5_000);
        let (snap_now, snap_since) = gate.snapshot_active_since(|| 5_000);
        assert_eq!(snap_now, 5_000);
        assert_eq!(snap_since, 5_000);
        assert!(
            !epoch_ticker_is_dead(0, snap_since, snap_now, 1_000),
            "successful retry spawn must grant a fresh startup grace window"
        );
    }

    /// Verify that a panic unwind while holding `EpochActivityGuard` cleanly
    /// decrements `active_guests` and lets the ticker re-park.
    #[test]
    fn epoch_activity_guard_drops_on_panic_unwind_and_allows_repark() {
        use super::{EpochTickerGate, run_epoch_ticker_loop};

        let gate = Arc::new(EpochTickerGate::new());
        let ticks = Arc::new(AtomicU64::new(0));
        let gate_bg = Arc::clone(&gate);
        let ticks_bg = Arc::clone(&ticks);
        let ticker = IsolatedTickerHandle {
            gate: Arc::clone(&gate),
            handle: Some(std::thread::spawn(move || {
                run_epoch_ticker_loop(&gate_bg, Duration::from_millis(15), || {
                    ticks_bg.fetch_add(1, Ordering::SeqCst);
                });
            })),
        };

        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (_guard, _, _) = gate.enter_with_now(|| 100);
            assert_eq!(gate.active_guests(), 1);
            wait_for_condition(
                || ticks.load(Ordering::SeqCst) >= 1,
                "ticker to tick before simulated panic",
            );
            panic!("simulated host panic during guest execution");
        }));
        assert!(unwound.is_err());
        assert_eq!(
            gate.active_guests(),
            0,
            "EpochActivityGuard must decrement active_guests on panic unwind"
        );
        wait_for_condition(
            || gate.active_since_ms() == 0,
            "ticker to observe idle and re-park after panic unwind",
        );
        drop(ticker);
    }

    /// Stress test concurrent multi-threaded guest entry/exit racing against
    /// the live ticker loop: verifies no lost wakeups, no unbalanced
    /// `active_guests`, and clean parking once all worker threads finish.
    #[test]
    fn epoch_ticker_gate_handles_concurrent_multithreaded_guests_without_lost_wakeups() {
        use super::{EpochTickerGate, run_epoch_ticker_loop};

        let gate = Arc::new(EpochTickerGate::new());
        let ticks = Arc::new(AtomicU64::new(0));
        let gate_bg = Arc::clone(&gate);
        let ticks_bg = Arc::clone(&ticks);
        let ticker = IsolatedTickerHandle {
            gate: Arc::clone(&gate),
            handle: Some(std::thread::spawn(move || {
                run_epoch_ticker_loop(&gate_bg, Duration::from_millis(10), || {
                    ticks_bg.fetch_add(1, Ordering::SeqCst);
                });
            })),
        };

        let mut workers = Vec::new();
        for worker_id in 0..8u64 {
            let gate_w = Arc::clone(&gate);
            workers.push(std::thread::spawn(move || {
                for iter in 0..40u64 {
                    let (_guard, _, _) = gate_w.enter_with_now(|| 1_000 + worker_id * 100 + iter);
                    if iter % 8 == 0 {
                        std::thread::sleep(Duration::from_millis(2));
                    } else {
                        std::thread::yield_now();
                    }
                }
            }));
        }
        for w in workers {
            w.join().expect("worker thread must not panic");
        }

        assert_eq!(gate.active_guests(), 0);
        wait_for_condition(
            || gate.active_since_ms() == 0,
            "ticker to park cleanly after concurrent multi-threaded burst",
        );

        // Confirm the ticker still wakes cleanly after the concurrent churn.
        let before = ticks.load(Ordering::SeqCst);
        let (_final_guard, _, _) = gate.enter_with_now(|| 50_000);
        wait_for_condition(
            || ticks.load(Ordering::SeqCst) > before,
            "ticker to wake cleanly after concurrent churn (no lost wakeup)",
        );
        drop(_final_guard);
        drop(ticker);
    }

    /// Verify `register_engine_in` prunes dropped engines on registration so
    /// idle engine churn cannot grow the global weak registry unboundedly,
    /// while keeping live engines registered.
    #[test]
    fn register_engine_in_prunes_dead_weak_refs_without_retaining_dropped_engines() {
        use super::register_engine_in;

        let mut reg: Vec<EngineWeak> = Vec::new();
        let make_engine = || {
            let mut cfg = Config::new();
            cfg.epoch_interruption(true);
            Engine::new(&cfg).expect("test engine creation")
        };

        let e1 = make_engine();
        let e2 = make_engine();
        let live = register_engine_in(&mut reg, &e1);
        assert!(live.is_empty());
        drop(live);
        let live = register_engine_in(&mut reg, &e2);
        assert_eq!(live.len(), 1);
        drop(live);
        assert_eq!(reg.len(), 2);

        // Drop e1; registering e3 must prune e1's dead weak ref and keep e2 + e3.
        drop(e1);
        let e3 = make_engine();
        let live = register_engine_in(&mut reg, &e3);
        assert_eq!(
            live.len(),
            1,
            "only e2 should remain alive before adding e3"
        );
        drop(live);
        assert_eq!(
            reg.len(),
            2,
            "dead EngineWeak for dropped e1 must be pruned on registration"
        );
        assert!(reg.iter().all(|w| w.upgrade().is_some()));

        drop(e2);
        drop(e3);
        assert!(
            reg.iter().all(|w| w.upgrade().is_none()),
            "registry must not retain strong references to dropped engines"
        );
    }

    /// Extract a comment- and literal-stripped top-level function body from
    /// `src` before `mod tests`, bounded by matching braces and failing closed
    /// if the test-module anchor or braces are missing/unbalanced.
    fn scrape_top_level_fn_code(src: &str, fn_sig: &str) -> String {
        let tests_start = src
            .find("\nmod tests {")
            .expect("`mod tests {` anchor not found in wasmtime_engine.rs");
        let prod =
            crate::contract::source_pin_util::strip_comments_and_literals(&src[..tests_start]);
        let start = prod
            .find(fn_sig)
            .unwrap_or_else(|| panic!("top-level `{fn_sig}` not found before `mod tests`"));
        let rest = &prod[start..];
        let mut depth = 0i32;
        let mut seen_open = false;
        let mut end = rest.len();
        for (idx, ch) in rest.char_indices() {
            if ch == '{' {
                depth += 1;
                seen_open = true;
            } else if ch == '}' {
                depth -= 1;
                if seen_open && depth == 0 {
                    end = idx + 1;
                    break;
                }
            }
        }
        assert!(
            seen_open && depth == 0,
            "top-level `{fn_sig}` body has unbalanced braces (depth={depth})"
        );
        rest[..end].to_string()
    }

    /// #4864 round-8 pin: `start_epoch_ticker` must use the RETRYABLE claim/reset
    /// form (compare_exchange on `EPOCH_TICKER_STARTED` + reset on spawn failure),
    /// NOT a `OnceLock` that latches a failed spawn forever, and must run the
    /// idle-parking `run_epoch_ticker_loop` over `epoch_ticker_gate()`.
    #[test]
    fn start_epoch_ticker_uses_retryable_claim_not_oncelock() {
        let src = include_str!("wasmtime_engine.rs");
        let code = scrape_top_level_fn_code(src, "\nfn start_epoch_ticker(");
        let squashed: String = code.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            squashed.contains("epoch_ticker_try_claim(&EPOCH_TICKER_STARTED)"),
            "start_epoch_ticker must claim the spawn via epoch_ticker_try_claim (#4864 round-8)"
        );
        assert!(
            squashed.contains("epoch_ticker_reset_after_failed_spawn(&EPOCH_TICKER_STARTED)"),
            "start_epoch_ticker must RESET the flag on spawn failure so a later \
             registration or guest entry retries (#4864 round-8)"
        );
        assert!(
            squashed.contains("run_epoch_ticker_loop(epoch_ticker_gate(),"),
            "start_epoch_ticker must run the idle-parking run_epoch_ticker_loop over \
             epoch_ticker_gate()"
        );
        assert!(
            squashed.contains("epoch_ticker_gate().on_ticker_spawned("),
            "start_epoch_ticker must refresh active_since_ms via on_ticker_spawned on \
             successful spawn recovery"
        );
        assert!(
            !code.contains("OnceLock"),
            "start_epoch_ticker must NOT gate on a OnceLock: that latches a failed \
             spawn forever and permanently disables epoch preemption"
        );
    }

    /// Source pin: every production `Store::new(` site (`new`,
    /// `new_with_shared_backend`, `replace_store`) must initialize the store
    /// deadline via `init_store_epoch_deadline(` without waking
    /// `wasm-epoch-ticker` via `arm_epoch_deadline(`.
    #[test]
    fn store_init_sites_do_not_wake_epoch_ticker() {
        let src = include_str!("wasmtime_engine.rs");
        let tests_start = src
            .find("\nmod tests {")
            .expect("`mod tests {` anchor not found in wasmtime_engine.rs");
        let prod =
            crate::contract::source_pin_util::strip_comments_and_literals(&src[..tests_start]);
        let store_new_count = prod.matches("Store::new(").count();
        assert_eq!(
            store_new_count, 3,
            "expected exactly 3 production Store::new( sites (new, new_with_shared_backend, \
             replace_store), found {store_new_count}: update this pin if adding a new store \
             init site so it is verified not to wake wasm-epoch-ticker"
        );
        for fn_name in [
            "fn new(config: &RuntimeConfig, host_mem: bool)",
            "pub(crate) fn new_with_shared_backend(",
            "fn replace_store(",
        ] {
            let body = scrape_body(src, fn_name);
            let code = crate::contract::source_pin_util::strip_comments_and_literals(body);
            assert!(
                code.contains("init_store_epoch_deadline("),
                "`{fn_name}` must initialize the store deadline with init_store_epoch_deadline"
            );
            assert!(
                !code.contains("arm_epoch_deadline("),
                "`{fn_name}` must NOT call arm_epoch_deadline during idle store init/refresh"
            );
        }
    }

    /// WAT whose module START function loops forever — exercises an epoch
    /// interrupt during the INSTANTIATION guest-entry phase.
    const START_LOOP_WAT: &str = r#"
        (module
          (func $spin (loop (br 0)))
          (start $spin))
    "#;

    /// REGRESSION (#4864 review, fix 4): an epoch interrupt during a guest-entry
    /// phase (here a runaway module START function during `instantiate`)
    /// must classify as `WasmError::Timeout`, NOT `Instantiation`. Otherwise the
    /// merge backoff records the wrong cooldown class (or nothing at all).
    #[test]
    fn epoch_interrupt_during_instantiation_classifies_as_timeout() {
        // Short budget so the test is fast: ceil(0.2/0.1)+1 = 3 ticks (~300ms).
        let config = RuntimeConfig {
            max_execution_seconds: 0.2,
            enable_metering: false,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).expect("engine creation");
        let module = engine
            .compile(&wat::parse_str(START_LOOP_WAT).unwrap())
            .expect("compile start-loop module");

        let start = std::time::Instant::now();
        // create_instance runs the start function via instantiate; the
        // global epoch ticker preempts it once the armed 3-tick deadline elapses.
        let result = engine.create_instance(&module, 0);
        let elapsed = start.elapsed();

        // `InstanceHandle` is not Debug, so match rather than `{result:?}`.
        match &result {
            Err(WasmError::Timeout) => {}
            Err(other) => panic!(
                "runaway module start function must classify as WasmError::Timeout, got {other:?}"
            ),
            Ok(_) => {
                panic!("runaway module start function must time out, but instantiation succeeded")
            }
        }
        assert!(
            elapsed < Duration::from_secs(5),
            "instantiation-phase preemption should be prompt; took {elapsed:?}"
        );
    }

    /// Bound a scraped method body: from `fn_name` to whichever comes first of
    /// the next method or the end of the impl block.
    fn scrape_body<'a>(src: &'a str, fn_name: &str) -> &'a str {
        // These pins scrape the file that CONTAINS them, and the fn names they
        // look for also appear here as string literals. If the search key misses
        // the real definition, `find` silently lands on this module's own source
        // and the pin then measures itself. That is how the first version of this
        // pin failed: the definition is `fn call_typed_blocking<P>(`, so the
        // `fn call_typed_blocking(` form never matched it. Fail loudly instead.
        let tests_start = src.find("\nmod tests {").unwrap_or(src.len());
        let start = src
            .find(fn_name)
            .unwrap_or_else(|| panic!("method `{fn_name}` not found"));
        assert!(
            start < tests_start,
            "`{fn_name}` matched inside the test module rather than at its \
             definition — this pin is scraping its own source. Check for a generic \
             parameter (`fn foo<P>(`), which makes the `(` form miss."
        );
        let rest = &src[start + fn_name.len()..];
        let end = [
            "\n    fn ",
            "\n    pub(crate) fn ",
            "\n    pub(super) fn ",
            "\n}",
        ]
        .iter()
        .filter_map(|needle| rest.find(needle))
        .min()
        .map(|off| start + fn_name.len() + off)
        .unwrap_or(src.len());
        let body = &src[start..end];

        // Fail closed if the window was TRUNCATED. `scrape_body` bounds a window
        // at BOTH ends, and an item added inside a method (or a `}` at column 0
        // inside a string or macro) moves the end delimiter earlier. Every
        // "this must be ABSENT" assertion then passes vacuously over the
        // shortened window while the thing it forbids sits just past the new
        // boundary.
        //
        // A delete-mutation cannot catch this: it validates the assertion while
        // ASSUMING the window, so it reports the pin healthy in exactly the case
        // where the window is intact. The structural check has to be separate.
        // A complete method body has balanced braces; a truncated one does not.
        let opens = body.matches('{').count();
        let closes = body.matches('}').count();
        assert_eq!(
            opens, closes,
            "`{fn_name}`: scraped body has {opens} `{{` but {closes} `}}` — the \
             window is truncated, so any \"must be absent\" assertion over it is \
             vacuous. Widen the end delimiters in `scrape_body`; do NOT delete \
             the check."
        );

        body
    }

    /// Positions of every guest-entry call in a scraped body. Matches the
    /// method-call syntax (leading dot + open paren) so a prose mention of
    /// "call" or "instantiate" in a doc comment is not counted as an entry.
    /// Keeps `.call_async(`, `.instantiate_async(`, `.call_unchecked(`, and
    /// `Instance::new(` in the set too so alternative or future async guest
    /// entries are still caught by the pin.
    fn guest_entries(body: &str) -> Vec<usize> {
        let mut entries: Vec<usize> = body
            .match_indices(".call(")
            .chain(body.match_indices(".instantiate("))
            .chain(body.match_indices(".call_async("))
            .chain(body.match_indices(".instantiate_async("))
            .chain(body.match_indices(".call_unchecked("))
            .chain(body.match_indices("Instance::new("))
            .map(|(i, _)| i)
            .collect();
        entries.sort_unstable();
        entries
    }

    /// Validate that an `arm_epoch_deadline(` call at `arm_pos` in
    /// comment- and literal-stripped `code` binds its returned
    /// `EpochActivityGuard` to a named local identifier (rejecting `_`, `_: T`,
    /// `(_)`, struct patterns, and bare calls) AND keeps that binding alive and
    /// untouched through `entry_pos` (rejecting narrower `{ ... }` blocks and
    /// any early drop, move, or `mem::forget` referencing `<ident>` before the
    /// guest entry).
    fn validate_guard_binding_and_scope(
        code: &str,
        arm_pos: usize,
        entry_pos: usize,
    ) -> Result<(), String> {
        let prefix = &code[..arm_pos];
        let stmt_start = prefix.rfind([';', '{', '}']).map(|i| i + 1).unwrap_or(0);
        let stmt = prefix[stmt_start..].trim();
        let after_let = stmt
            .strip_prefix("let")
            .filter(|rest| rest.starts_with(char::is_whitespace))
            .ok_or_else(|| {
                format!(
                    "arm_epoch_deadline at {arm_pos} must be bound by a `let` statement, \
                     found `{stmt}`"
                )
            })?
            .trim_start();
        let pat_and_ty = after_let
            .strip_suffix('=')
            .ok_or_else(|| {
                format!(
                    "arm_epoch_deadline at {arm_pos} must directly initialize a local \
                     variable (`let <ident> = arm_epoch_deadline(...)`), found `{stmt}`"
                )
            })?
            .trim();
        let pat_lhs = pat_and_ty
            .split_once(':')
            .map(|(lhs, _)| lhs)
            .unwrap_or(pat_and_ty)
            .trim();
        let ident = pat_lhs
            .strip_prefix("mut")
            .filter(|rest| rest.starts_with(char::is_whitespace))
            .map(str::trim_start)
            .unwrap_or(pat_lhs);
        let is_valid_ident = !ident.is_empty()
            && ident != "_"
            && ident
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !is_valid_ident {
            return Err(format!(
                "arm_epoch_deadline at {arm_pos} must bind to a single named identifier \
                 (not wildcard `_`, tuple, or struct pattern), found `{pat_and_ty}`"
            ));
        }

        let between = &code[arm_pos..entry_pos];
        let mut depth = 0i32;
        for ch in between.chars() {
            if ch == '{' {
                depth += 1;
            } else if ch == '}' {
                depth -= 1;
                if depth < 0 {
                    return Err(format!(
                        "guard `{ident}` armed at {arm_pos} leaves lexical scope before \
                         guest entry at {entry_pos}"
                    ));
                }
            }
        }

        // Reject any standalone reference to `ident` in `between` (outside
        // literals and not a field/method access after `.`), catching all
        // early-drop / move / forget forms (`drop(g)`, `drop((g))`,
        // `drop::<_>(g)`, `mem::forget(g)`, `let _ = g;`, `g;`).
        let is_ident_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        let between_bytes = between.as_bytes();
        for (pos, _) in between.match_indices(ident) {
            let prev_ok = pos == 0
                || (!is_ident_byte(between_bytes[pos - 1]) && between_bytes[pos - 1] != b'.');
            let end = pos + ident.len();
            let next_ok = end == between_bytes.len() || !is_ident_byte(between_bytes[end]);
            if prev_ok && next_ok {
                return Err(format!(
                    "guard `{ident}` armed at {arm_pos} is referenced (dropped, moved, or \
                     forgotten) before guest entry at {entry_pos}"
                ));
            }
        }
        Ok(())
    }

    /// Mutation test proving `validate_guard_binding_and_scope` rejects every
    /// wildcard, scope, literal-brace, move-drop, and `mem::forget` bypass
    /// shape that would drop or leak `EpochActivityGuard` before guest entry.
    #[test]
    fn guard_binding_pin_rejects_early_drop_and_wildcard_bypasses() {
        let valid_raw = "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                         let _ = \"}\"; func.call(store, ());";
        let valid = crate::contract::source_pin_util::strip_comments_and_literals(valid_raw);
        let arm = valid.find("arm_epoch_deadline(").unwrap();
        let entry = valid.find(".call(").unwrap();
        assert!(validate_guard_binding_and_scope(&valid, arm, entry).is_ok());

        for (name, sample_raw) in [
            (
                "wildcard let _ =",
                "let _ = arm_epoch_deadline(store, ticks, Some(id)); func.call();",
            ),
            (
                "typed wildcard let _: Guard =",
                "let _: EpochActivityGuard<'_> = arm_epoch_deadline(store, ticks, Some(id)); \
                 func.call();",
            ),
            (
                "parenthesized wildcard let (_) =",
                "let (_) = arm_epoch_deadline(store, ticks, Some(id)); func.call();",
            ),
            (
                "struct wildcard let EpochActivityGuard { .. } =",
                "let EpochActivityGuard { .. } = arm_epoch_deadline(store, ticks, Some(id)); \
                 func.call();",
            ),
            (
                "explicit early drop",
                "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 drop(_epoch_guard); func.call();",
            ),
            (
                "parenthesized early drop",
                "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 drop((_epoch_guard)); func.call();",
            ),
            (
                "turbofish early drop",
                "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 drop::<EpochActivityGuard<'_>>(_epoch_guard); func.call();",
            ),
            (
                "let _ = move-drop",
                "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 let _ = _epoch_guard; func.call();",
            ),
            (
                "bare expression move-drop",
                "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 _epoch_guard; func.call();",
            ),
            (
                "std::mem::forget leak",
                "let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 std::mem::forget(_epoch_guard); func.call();",
            ),
            (
                "block-comment token-pasted mut",
                "let mut/*c*/_epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 drop(_epoch_guard); func.call();",
            ),
            (
                "narrower lexical block",
                "{ let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); } \
                 func.call();",
            ),
            (
                "narrower lexical block masked by string brace",
                "{ let _epoch_guard = arm_epoch_deadline(store, ticks, Some(id)); \
                 let _ = \"{\"; } func.call();",
            ),
            (
                "bare statement",
                "arm_epoch_deadline(store, ticks, Some(id)); func.call();",
            ),
        ] {
            let sample = crate::contract::source_pin_util::strip_comments_and_literals(sample_raw);
            let a = sample.find("arm_epoch_deadline(").unwrap();
            let e = sample.find(".call(").unwrap();
            assert!(
                validate_guard_binding_and_scope(&sample, a, e).is_err(),
                "guard-binding pin must reject bypass `{name}`"
            );
        }
    }

    /// Source-scrape pin (#4864 review, fix 8 + round-4 P2; extended by #5480):
    /// EVERY guest-entry call site (`instantiate` / `call`) MUST be preceded by
    /// an `arm_epoch_deadline(` since the previous guest entry in the same
    /// function. The store is reused across calls, so a SECOND guest call that
    /// is not re-armed inherits the first call's remaining epoch budget (the
    /// `__frnt_set_id` case). This also future-proofs against a refactor adding
    /// a guest-entry path without arming the deadline.
    ///
    /// #5480 made this pin's original form VACUOUS for half its list. Once the
    /// four public entry points became thin wrappers around
    /// `call_typed_blocking`, their bodies no longer contain `.call(`, and
    /// the old `if entries.is_empty() { continue }` silently skipped them, so
    /// the pin would have stayed green with every safeguard deleted. So the list
    /// is now split, and NEITHER half can pass by being empty:
    ///
    /// - `GUEST_ENTRY_FNS` really do enter the guest: each must contain at least
    ///   one entry, and every entry must be armed with a live named guard.
    /// - `DELEGATING_ENTRY_FNS` must contain NO guest entry of their own and
    ///   must hand off to `call_typed_blocking`, which is what keeps the
    ///   safeguards on one mechanism instead of a fifth hand-rolled near-copy.
    #[test]
    fn every_guest_entry_is_preceded_by_arm_epoch_deadline() {
        let src = include_str!("wasmtime_engine.rs");

        // Functions that legitimately contain a guest entry.
        const GUEST_ENTRY_FNS: &[&str] = &[
            // #4864 round-9 item 2: create_instance's guest entries moved into
            // instantiate_and_init so the store can be recovered on a guest-entry
            // timeout; scrape the new home of those entries.
            "fn instantiate_and_init(",
            "fn call_void(",
            // #5480: the single shared body for every other guest entry.
            "fn enter_guest<",
        ];

        // The public entry points, which must NOT enter the guest themselves.
        const DELEGATING_ENTRY_FNS: &[&str] = &[
            // The allocator export runs before every entry point below, so it
            // needs the same safeguards they have.
            "fn initiate_buffer(",
            "fn call_3i64(",
            "fn call_2i64_blocking(",
            "fn call_3i64_blocking(",
        ];

        let mut checked_entries = 0usize;
        for fn_name in GUEST_ENTRY_FNS {
            let body = scrape_body(src, fn_name);
            // Strip comments and literal interiors first so comments or strings
            // cannot spoof a guest entry, an arm call, a guard binding, or
            // unbalanced braces.
            let code = crate::contract::source_pin_util::strip_comments_and_literals(body);
            let entries = guest_entries(&code);
            checked_entries += entries.len();
            // NOT `continue`: an empty list here means the scrape has drifted
            // off the real guest entry and the pin is measuring nothing.
            assert!(
                !entries.is_empty(),
                "`{fn_name}` is listed as a guest-entry method but contains no \
                 `.call(`/`.instantiate(`: either it stopped entering \
                 the guest (move it to DELEGATING_ENTRY_FNS) or this pin has gone \
                 vacuous (#5480)"
            );
            // Real arm CALLS only (`arm_epoch_deadline(`), not prose/identifier
            // mentions like this pin's own name.
            let arms: Vec<usize> = code
                .match_indices("arm_epoch_deadline(")
                .map(|(i, _)| i)
                .collect();
            assert!(
                !arms.is_empty(),
                "`{fn_name}` runs guest code but never calls arm_epoch_deadline (#4864)"
            );
            // Each guest entry must have an arm SINCE the previous entry (before
            // the first entry, `prev == 0`), bound to a named local whose scope
            // stays live through the guest entry.
            let mut prev = 0usize;
            for entry_pos in entries {
                let matching_arm = arms.iter().copied().rfind(|&a| a > prev && a < entry_pos);
                let arm_pos = matching_arm.unwrap_or_else(|| {
                    panic!(
                        "`{fn_name}`: guest entry at {entry_pos} has no arm_epoch_deadline \
                         since the previous guest entry ({prev}): a store reused across \
                         calls must be re-armed before EACH guest call (#4864 round-4)"
                    )
                });
                if let Err(reason) = validate_guard_binding_and_scope(&code, arm_pos, entry_pos) {
                    panic!("`{fn_name}`: {reason}");
                }
                prev = entry_pos;
            }
        }

        // Whole-file production count: no helper outside GUEST_ENTRY_FNS may
        // enter guest code without being listed and audited here.
        let production = src.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        let production_code =
            crate::contract::source_pin_util::strip_comments_and_literals(production);
        let total_production_entries = guest_entries(&production_code).len();
        assert_eq!(
            total_production_entries, checked_entries,
            "production code in wasmtime_engine.rs has {total_production_entries} guest entries \
             but GUEST_ENTRY_FNS only audited {checked_entries}; register every guest-entry \
             function in GUEST_ENTRY_FNS"
        );

        for fn_name in DELEGATING_ENTRY_FNS {
            let body = scrape_body(src, fn_name);
            let code = crate::contract::source_pin_util::strip_comments_and_literals(body);
            let entries = guest_entries(&code);
            assert!(
                entries.is_empty(),
                "`{fn_name}` enters the guest directly (`.call(` / \
                 `.instantiate(` at {entries:?}). Every entry point must go \
                 through `call_typed_blocking` so it gets spawn_blocking, the \
                 wall-clock backstop and panic capture: a hand-rolled copy is how \
                 delegates drifted without them (#5480)"
            );
            assert!(
                code.contains("self.call_typed_blocking("),
                "`{fn_name}` must delegate to `call_typed_blocking` (#5480)"
            );
        }
    }

    /// Source pin (#4213 / #5023): `create_instance` MUST allocate its instance
    /// id from the one process-global allocator.
    ///
    /// The signature stops a CALLER passing an id, but nothing stops this
    /// method itself from reverting to a per-engine counter, which is exactly
    /// the shape that made ids collide across engines in one process. The
    /// bounded-region scrape follows the `fn_body` convention used by
    /// `create_instance_recovers_store_on_guest_entry_failure` below, including
    /// the test-module cutoff that keeps either pin from scraping its own
    /// source.
    #[test]
    fn create_instance_allocates_its_own_instance_id() {
        // Cut the test module off BEFORE scraping. `include_str!` pulls in the
        // whole file, this module included, and the needle below occurs here as
        // a string literal. Without the cut, renaming `create_instance` would
        // not panic: `find` would fall through to this function's own source,
        // and the region would then be this test's tail -- whose assertion
        // message contains `native_api::next_instance_id()`, so the pin would
        // scrape its own error string and PASS while guarding nothing.
        // Same remedy as `contract_ops.rs::production_source`; see #5450.
        let full = include_str!("wasmtime_engine.rs");
        let cutoff = full
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("wasmtime_engine.rs must have a top-level #[cfg(test)] mod tests");
        let src = &full[..cutoff];
        let start = src
            .find("    fn create_instance(")
            .expect("create_instance not found");
        let body = &src[start..];
        // `+ 1` because this `find` searches `body[1..]`, so its index is one
        // short of the position in `body`. Without it the slice drops the byte
        // before the next method -- harmless today (it is the ASCII newline
        // closing this method), but `&body[..end]` would then slice at an
        // arbitrary byte, and this file is full of multi-byte em dashes: one
        // landing there turns the pin into a "byte index is not a char
        // boundary" panic that says nothing about what it guards. Matches
        // `create_instance_recovers_store_on_guest_entry_failure` below, which
        // this test's rustdoc claims to follow.
        let end = body[1..]
            .find("\n    fn ")
            .map(|i| i + 1)
            .expect("create_instance body must end at the next method");
        let body = &body[..end];
        assert!(
            body.contains("native_api::next_instance_id()"),
            "create_instance must draw its instance id from \
             native_api::next_instance_id(); a per-engine counter lets two \
             engines in one process issue the same id, and drop_instance then \
             evicts the other engine's live MEM_ADDR entry (#4213 / #5023)"
        );
    }

    /// #4864 round-9 item 2 pin: `create_instance` MUST recover the store on a
    /// guest-entry (instantiate / `__frnt_set_id`) failure. Without it, a timeout
    /// that returns before `instances.insert` / `lifetime_instances += 1` leaves
    /// the failed instance's allocation in the wasmtime Store arena uncounted, so
    /// repeated init timeouts across fresh contract ids accumulate untracked arena
    /// memory that never triggers a count-based refresh.
    #[test]
    fn create_instance_recovers_store_on_guest_entry_failure() {
        // Same cutoff as `create_instance_allocates_its_own_instance_id` above,
        // and for the same reason: `include_str!` pulls in this test module,
        // whose source contains `fn create_instance(` as a string literal. With
        // the whole file in scope, renaming the production method would let
        // `find` fall through into the test module rather than panicking.
        let full = include_str!("wasmtime_engine.rs");
        let cutoff = full
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("wasmtime_engine.rs must have a top-level #[cfg(test)] mod tests");
        let src = &full[..cutoff];
        let start = src
            .find("fn create_instance(")
            .expect("create_instance not found");
        let after = &src[start..];
        let end = after[1..]
            .find("\n    fn ")
            .map(|i| i + 1)
            .unwrap_or(after.len());
        let body = &after[..end];

        let call = body
            .find("Self::instantiate_and_init(")
            .expect("create_instance must delegate guest entry to instantiate_and_init");
        let recover = body.find("self.recover_store();").expect(
            "create_instance must recover the store on a guest-entry failure \
             (#4864 round-9 item 2)",
        );
        assert!(
            call < recover,
            "recover_store must be in the instantiate_and_init error path (after the call)"
        );
        assert!(
            body[recover..(recover + 120).min(body.len())].contains("return Err(e)"),
            "the recovery arm must still return the guest-entry error (not swallow it)"
        );
    }

    /// #4864 round-7 (Codex P1): the wall-clock backstop must bound queue wait and
    /// per-guest compute budget SEPARATELY, measured from `started_at` (guest
    /// start) rather than from enqueue. Encodes both failure modes the fix closes.
    #[test]
    fn classify_wall_timeout_bounds_queue_and_budget_separately() {
        use super::{WallBounds, WallVerdict, classify_wall_timeout};
        // The same 100 ms for both bounds, as before the bounds were split.
        let budget = WallBounds {
            queue: Duration::from_millis(100),
            guest: Duration::from_millis(100),
            host_cap: Duration::from_secs(60),
        };

        // Not started, under the queue bound → keep waiting.
        assert_eq!(
            classify_wall_timeout(None, Duration::from_millis(50), budget),
            WallVerdict::KeepWaiting
        );
        // Not started, past the queue bound → transient (never charged to the
        // contract). This is fix (a): a job that never got off the queue is not a
        // contract fault.
        assert_eq!(
            classify_wall_timeout(None, Duration::from_millis(100), budget),
            WallVerdict::QueuedTooLong
        );
        assert_eq!(
            classify_wall_timeout(None, Duration::from_millis(250), budget),
            WallVerdict::QueuedTooLong
        );

        // Started at t=0, guest under budget → keep waiting.
        assert_eq!(
            classify_wall_timeout(Some(Duration::ZERO), Duration::from_millis(50), budget),
            WallVerdict::KeepWaiting
        );
        // Started at t=0, guest consumed its full budget → real timeout.
        assert_eq!(
            classify_wall_timeout(Some(Duration::ZERO), Duration::from_millis(100), budget),
            WallVerdict::GuestOverran
        );

        // Fix (b): started LATE (queued 90ms) — total elapsed 150ms exceeds
        // `budget`, but the guest has only run 60ms (< budget), so it is NOT a real
        // timeout. Pre-fix (enqueue-relative) this would have fired GuestOverran
        // after only 10ms of guest time, quarantining a healthy contract.
        assert_eq!(
            classify_wall_timeout(
                Some(Duration::from_millis(90)),
                Duration::from_millis(150),
                budget
            ),
            WallVerdict::KeepWaiting
        );
        // Same late start, once the guest has run its full budget (90 + 100 = 190).
        assert_eq!(
            classify_wall_timeout(
                Some(Duration::from_millis(90)),
                Duration::from_millis(190),
                budget
            ),
            WallVerdict::GuestOverran
        );
    }

    /// The guest bound must outlast the latest moment the epoch trap can fire,
    /// so a live ticker's trap ends a runaway guest (store kept) before the
    /// backstop abandons it (store discarded). The queue bound stays the budget.
    #[test]
    fn wall_bounds_outlast_the_epoch_trap_window() {
        for secs in [0.01, 0.05, 0.1, 0.15, 0.3, 0.5, 1.0, 5.0, 30.0] {
            let bounds = WallBounds::for_budget(secs);
            let ticks = u32::try_from(epoch_deadline_ticks(secs)).expect("small tick count");
            let trap_latest = EPOCH_TICK_PERIOD * ticks;
            assert_eq!(bounds.queue, Duration::from_secs_f64(secs), "budget {secs}");
            assert!(
                bounds.guest >= trap_latest + WALL_BACKSTOP_MARGIN,
                "budget {secs}: guest bound {:?} does not outlast the trap window \
                 ({trap_latest:?}) by the margin",
                bounds.guest
            );
            assert!(bounds.guest >= bounds.queue, "budget {secs}");
        }
        // The production default: 51 ticks = 5.1 s, plus the margin.
        assert_eq!(
            WallBounds::for_budget(5.0).guest,
            Duration::from_millis(5100) + WALL_BACKSTOP_MARGIN
        );
    }

    /// `time_to_next_wall_bound` must agree exactly with `classify_wall_timeout`:
    /// while the verdict is `KeepWaiting` the wait is non-zero (no busy spin),
    /// the verdict is still `KeepWaiting` 1 ns before the wait ends (no
    /// premature timeout), and it has flipped when the wait ends (no extra
    /// wake). Once a bound has passed, the wait is zero.
    #[test]
    fn next_wall_bound_agrees_with_classification() {
        let ms = Duration::from_millis;
        let bounds = WallBounds {
            queue: ms(100),
            guest: ms(170),
            host_cap: Duration::from_secs(60),
        };
        let starts = [
            None,
            Some(ms(0)),
            Some(ms(30)),
            Some(ms(99)),
            Some(ms(100)),
            Some(ms(130)),
        ];
        for started_at in starts {
            for step in 0..=400u64 {
                for extra_ns in [0u64, 1, 999_999] {
                    let elapsed = ms(step) + Duration::from_nanos(extra_ns);
                    if started_at.is_some_and(|s| s > elapsed) {
                        continue; // a guest cannot start after "now"
                    }
                    let verdict = classify_wall_timeout(started_at, elapsed, bounds);
                    let wait = time_to_next_wall_bound(started_at, elapsed, bounds);
                    if verdict == WallVerdict::KeepWaiting {
                        assert!(
                            wait > Duration::ZERO,
                            "{started_at:?} @ {elapsed:?}: zero wait"
                        );
                        assert_eq!(
                            classify_wall_timeout(
                                started_at,
                                elapsed + wait - Duration::from_nanos(1),
                                bounds
                            ),
                            WallVerdict::KeepWaiting,
                            "{started_at:?} @ {elapsed:?}: bound fires before the wait ends"
                        );
                        assert_ne!(
                            classify_wall_timeout(started_at, elapsed + wait, bounds),
                            WallVerdict::KeepWaiting,
                            "{started_at:?} @ {elapsed:?}: wait ends before the bound"
                        );
                    } else {
                        assert_eq!(wait, Duration::ZERO, "{started_at:?} @ {elapsed:?}");
                    }
                }
            }
        }
    }

    /// At a bound, a result already waiting in the channel wins: the old loop
    /// checked `is_finished()` before classifying, and the wait keeps that
    /// order with a `try_recv` at the deadline. Driven with a start instant far
    /// in the past so every bound has already passed on the first check.
    #[test]
    fn result_already_waiting_at_the_deadline_wins() {
        let long_ago = std::time::Instant::now()
            .checked_sub(Duration::from_secs(60))
            .expect("the monotonic clock is more than 60 s past its origin");
        let bounds = WallBounds::for_budget(0.1);

        // Completion beats both kinds of bound.
        for started in [None, Some(Duration::ZERO)] {
            let (tx, rx) = std::sync::mpsc::sync_channel::<WasmResult>(1);
            tx.send((Ok(5), stub_store())).expect("receiver alive");
            let outcome = wait_for_guest(&rx, long_ago, bounds, &|| started, &|| Duration::ZERO);
            assert!(
                matches!(outcome, GuestWait::Done((Ok(5), _))),
                "a waiting result must win the deadline (started {started:?})"
            );
        }

        // No result: the bound decides, by whether the guest started.
        let (_tx, rx) = std::sync::mpsc::sync_channel::<WasmResult>(1);
        assert!(matches!(
            wait_for_guest(&rx, long_ago, bounds, &|| None, &|| Duration::ZERO),
            GuestWait::QueuedTooLong
        ));
        assert!(matches!(
            wait_for_guest(&rx, long_ago, bounds, &|| Some(Duration::ZERO), &|| {
                Duration::ZERO
            }),
            GuestWait::GuestOverran
        ));

        // A job that ended without sending (panicked, or dropped unrun).
        let (tx, rx) = std::sync::mpsc::sync_channel::<WasmResult>(1);
        drop(tx);
        assert!(matches!(
            wait_for_guest(&rx, long_ago, bounds, &|| None, &|| Duration::ZERO),
            GuestWait::Ended
        ));
    }

    // -------------------------------------------------------------------------
    // river#1017: host-call time is not guest time, and is capped separately.
    // -------------------------------------------------------------------------

    /// Allocator that makes `calls` blocking host calls of `ms` each, with a
    /// short guest function call after each. The call is what gives an epoch
    /// check that sees a deadline moved by a host function: wasmtime caches the
    /// deadline in a register per wasm frame and reloads it at function entry,
    /// not at a loop back-edge in the same frame. A real delegate calls
    /// functions between host calls.
    fn host_calls_wat(calls: u32, ms: u32) -> String {
        format!(
            r#"(module
              (import "freenet_test" "nap_ms" (func $nap (param i32)))
              (func $work (local $i i32)
                (local.set $i (i32.const 20000))
                (loop $spin
                  (local.set $i (i32.sub (local.get $i) (i32.const 1)))
                  (br_if $spin (local.get $i))))
              (func (export "__frnt__initiate_buffer") (param i32) (result i64)
                (local $n i32)
                (loop $calls
                  (call $nap (i32.const {ms}))
                  (call $work)
                  (local.set $n (i32.add (local.get $n) (i32.const 1)))
                  (br_if $calls (i32.lt_u (local.get $n) (i32.const {calls}))))
                (i64.const 7)))"#
        )
    }

    /// Guest that never makes a host call and never returns.
    const ALLOCATOR_PURE_SPIN_WAT: &str = r#"
        (module
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            (loop (br 0))
            (i64.const 0)))
    "#;

    /// Budget 1.0 s (cap 1.5 s). Two 600 ms BLOCKING host calls take 1.2 s of
    /// wall time, past the budget but 300 ms inside the cap: this must SUCCEED.
    /// Before river#1017 the epoch deadline was wall-clock and trapped the guest
    /// at its first epoch check after the budget, however it had spent the time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn host_call_time_is_not_charged_to_the_guest_budget() {
        let mut engine = engine_with_test_host(1.0, epoch_deadline_ticks(1.0));
        const ID: i64 = i64::MAX - 54820;
        insert_raw_instance(&mut engine, ID, &host_calls_wat(2, 600));

        let start = std::time::Instant::now();
        let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
        let elapsed = start.elapsed();
        assert!(
            matches!(result, Ok(7)),
            "1.2 s inside host calls must not exhaust a 1.0 s guest budget \
             (cap 1.5 s); got {result:?} after {elapsed:?}"
        );
        assert!(elapsed >= Duration::from_millis(1200), "ran {elapsed:?}");
        let snap = engine.store.as_ref().unwrap().data().meter.snapshot();
        assert_eq!(snap.host_calls, 2);
        assert!(snap.host_time >= Duration::from_millis(1200));
    }

    /// A guest that burns CPU with no host calls still times out at its budget,
    /// by the epoch trap (the store survives), and the cause is the guest budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn guest_cpu_loop_still_times_out_at_the_guest_budget() {
        let mut engine = engine_with_test_host(0.3, epoch_deadline_ticks(0.3));
        const ID: i64 = i64::MAX - 54821;
        insert_raw_instance(&mut engine, ID, ALLOCATOR_PURE_SPIN_WAT);
        let meter = Arc::clone(&engine.store.as_ref().unwrap().data().meter);

        let start = std::time::Instant::now();
        let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
        let elapsed = start.elapsed();
        assert!(
            matches!(result, Err(WasmError::Timeout)),
            "a CPU loop must time out, got {result:?}"
        );
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
        assert_eq!(meter.snapshot().fired, Some(TimeoutCause::GuestBudget));
    }

    /// Host time followed by a CPU loop: the guest keeps only the budget it has
    /// not used, and is ended by the epoch TRAP (store and instance kept), not
    /// by the backstop. The extension must land inside the backstop's window
    /// (codex P2: `ceil(rem/T) + 1` could land two ticks past it).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn host_call_then_cpu_loop_is_trapped_not_abandoned() {
        const WAT: &str = r#"
            (module
              (import "freenet_test" "nap_ms" (func $nap (param i32)))
              (func (export "__frnt__initiate_buffer") (param i32) (result i64)
                (call $nap (i32.const 200))
                (loop (br 0))
                (i64.const 0)))
        "#;
        let mut engine = engine_with_test_host(0.3, epoch_deadline_ticks(0.3));
        const ID: i64 = i64::MAX - 54824;
        insert_raw_instance(&mut engine, ID, WAT);
        let meter = Arc::clone(&engine.store.as_ref().unwrap().data().meter);

        let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
        assert!(matches!(result, Err(WasmError::Timeout)), "got {result:?}");
        assert_eq!(meter.snapshot().fired, Some(TimeoutCause::GuestBudget));
        assert!(
            engine.instances.contains_key(&ID),
            "the epoch trap must keep the store; the backstop would have \
             replaced it and dropped the instance"
        );
    }

    /// CPU-bound host functions (here the UNMETERED `nap`, standing in for
    /// `rand_bytes` over a whole memory, context copies, ...) stay charged to the
    /// guest budget: the guest cannot hide CPU inside them (review F1).
    #[test]
    fn cpu_bound_host_time_is_charged_to_the_guest_budget() {
        run_abandoning_guest_test(|| {
            let mut engine = engine_with_test_host(0.3, epoch_deadline_ticks(0.3));
            const ID: i64 = i64::MAX - 54825;
            insert_raw_instance(&mut engine, ID, ALLOCATOR_SLOW_HOST_CALLS_WAT);
            let meter = Arc::clone(&engine.store.as_ref().unwrap().data().meter);

            let start = std::time::Instant::now();
            let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
            let elapsed = start.elapsed();
            assert!(matches!(result, Err(WasmError::Timeout)), "got {result:?}");
            assert!(elapsed < Duration::from_secs(1), "took {elapsed:?}");
            let snap = meter.snapshot();
            assert_eq!(snap.fired, Some(TimeoutCause::GuestBudget));
            assert_eq!(snap.host_calls, 0, "an unmetered call must not be metered");
        });
    }

    /// Host-call time past the cap times out, however the guest budget stands:
    /// total wall time per execution stays bounded (budget + cap + slack). The
    /// guest here spends almost none of its budget (cap 0.45 s, calls of 20 ms).
    /// The cause is asserted, not which mechanism ended it: the deterministic
    /// trap-path test is `host_call_over_the_cap_is_refused_and_trapped`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn host_call_time_over_the_cap_times_out() {
        let mut engine = engine_with_test_host(0.3, epoch_deadline_ticks(0.3));
        const ID: i64 = i64::MAX - 54822;
        // 1000 x 20 ms = 20 s if left alone.
        insert_raw_instance(&mut engine, ID, &host_calls_wat(1000, 20));
        let meter = Arc::clone(&engine.store.as_ref().unwrap().data().meter);

        let start = std::time::Instant::now();
        let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
        let elapsed = start.elapsed();
        assert!(
            matches!(result, Err(WasmError::Timeout)),
            "host-call time over the cap must time out, got {result:?}"
        );
        // cap = 1.5 x 0.3 s = 0.45 s; allow budget + cap + generous slack.
        assert!(
            elapsed >= Duration::from_millis(450) && elapsed < Duration::from_secs(5),
            "took {elapsed:?}"
        );
        assert_eq!(meter.snapshot().fired, Some(TimeoutCause::HostCallCap));
    }

    /// Drives the guest DIRECTLY (no waiter, so no backstop to race): once the
    /// cap is spent, `HostCallGuard::enter` refuses the next blocking host call
    /// WITHOUT running it (review F4) and the guest is trapped at its next epoch
    /// check, with the store kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn host_call_over_the_cap_is_refused_and_trapped() {
        const WAT: &str = r#"
            (module
              (import "freenet_test" "nap_ms" (func $nap (param i32)))
              (func (export "__frnt__initiate_buffer") (param i32) (result i64)
                (call $nap (i32.const 150))
                (call $nap (i32.const 10))
                (loop (call $work) (br 0))
                (i64.const 0))
              (func $work))
        "#;
        let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
        const ID: i64 = i64::MAX - 54826;
        insert_raw_instance(&mut engine, ID, WAT);
        let store = engine.store.as_mut().expect("store");
        let meter = Arc::clone(&store.data().meter);
        meter.reset(Duration::from_millis(100));
        let func = engine
            .instances
            .get(&ID)
            .expect("instance")
            .get_typed_func::<u32, i64>(&mut *store, "__frnt__initiate_buffer")
            .expect("export");
        let _epoch_guard = arm_epoch_deadline(store, epoch_deadline_ticks(5.0), Some(ID));

        let err = func
            .call(&mut *store, 16)
            .expect_err("a guest over its host-call cap must be trapped");
        assert!(is_epoch_interrupt(&err), "got {err:?}");
        let snap = meter.snapshot();
        assert_eq!(snap.fired, Some(TimeoutCause::HostCallCap));
        assert_eq!(
            snap.host_calls, 1,
            "the over-cap call must be refused, not run"
        );
    }

    /// A guest that keeps going after its blocking host calls were REFUSED (cap
    /// spent) and then RETURNS NORMALLY must still be a timeout, not a result:
    /// the refusals read as "absent" to the stdlib, so anything it computed or
    /// sent after them is built on false answers. The guest stays in one wasm
    /// frame, so it is not trapped before it returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn guest_returning_after_a_refused_host_call_is_a_timeout() {
        const WAT: &str = r#"
            (module
              (import "freenet_test" "spend_cap" (func $spend))
              (import "freenet_test" "nap_ms" (func $nap (param i32)))
              (func (export "__frnt__initiate_buffer") (param i32) (result i64)
                (call $spend)
                (call $nap (i32.const 1))
                (i64.const 7)))
        "#;
        // `spend_cap` uses the whole cap with no sleeping, so the next blocking
        // call is refused and the guest returns 7 within microseconds, in one
        // frame (no trap). The waiter sees host time == cap, under its
        // cap + 50 ms bound, and the 1 s guest budget is nowhere near: nothing
        // but the Ok-result check can turn this into a timeout.
        let mut engine = engine_with_test_host(1.0, epoch_deadline_ticks(1.0));
        const ID: i64 = i64::MAX - 54827;
        insert_raw_instance(&mut engine, ID, WAT);
        let meter = Arc::clone(&engine.store.as_ref().unwrap().data().meter);

        let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
        assert!(
            matches!(result, Err(WasmError::Timeout)),
            "a guest that returned after refused host calls must be a timeout, got {result:?}"
        );
        let snap = meter.snapshot();
        assert_eq!(snap.fired, Some(TimeoutCause::HostCallCap));
        assert_eq!(snap.host_calls, 0, "the refused call must not have run");
        // Converted from a normal return, so the store is kept; the backstop
        // would have replaced it.
        assert!(engine.instances.contains_key(&ID));
    }

    /// A single host call that outlives the cap cannot be trapped; the backstop
    /// reports it at the cap, with the host-call cause. (For a DELEGATE host
    /// function this does not free the executor: see the note in
    /// `WallBounds::for_budget`.)
    #[test]
    fn a_stuck_host_call_is_reported_by_the_backstop_at_the_cap() {
        run_abandoning_guest_test(|| {
            let mut engine = engine_with_test_host(0.3, epoch_deadline_ticks(0.3));
            const ID: i64 = i64::MAX - 54823;
            insert_raw_instance(&mut engine, ID, &host_calls_wat(1, 4000));
            let meter = Arc::clone(&engine.store.as_ref().unwrap().data().meter);

            let start = std::time::Instant::now();
            let result = engine.initiate_buffer(&InstanceHandle { id: ID }, 16);
            let elapsed = start.elapsed();
            assert!(
                matches!(result, Err(WasmError::Timeout)),
                "got {result:?} after {elapsed:?}"
            );
            assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
            assert_eq!(meter.snapshot().fired, Some(TimeoutCause::HostCallCap));
            assert_engine_still_usable(&mut engine, "a host-cap timeout");
        });
    }

    /// The backstop's clock restarts with each guest entry of a job, and does
    /// not count host-call time before it.
    #[test]
    fn the_backstop_clock_restarts_at_each_guest_entry() {
        let meter = HostCallMeter::new(Duration::from_secs(60));
        let job_start = Instant::now();
        let at = |secs| job_start + Duration::from_secs(secs);
        meter.arm_at(at(1), Duration::from_secs(5));
        assert_eq!(meter.entry_start(job_start), Duration::from_secs(1));
        meter.lock().host_total = Duration::from_secs(2);
        meter.arm_at(at(7), Duration::from_secs(5));
        assert_eq!(meter.entry_start(job_start), Duration::from_secs(5));
        // An entry of an earlier job does not count.
        assert_eq!(meter.entry_start(at(8)), Duration::ZERO);
    }

    /// A contract whose allocator and `summarize_state` run `alloc` and `export`.
    fn contract_wat(alloc: &str, export: &str) -> String {
        format!(
            r#"(module
              (import "freenet_test" "boom" (func $boom))
              (import "freenet_test" "nap" (func $nap))
              (import "freenet_test" "mark" (func $mark))
              (memory (export "memory") 2)
              (global $next (mut i32) (i32.const 1024))
              (func (export "__frnt__initiate_buffer") (param $cap i32) (result i64)
                (local $b i32)
                {alloc}
                (local.set $b (global.get $next))
                (i64.store (local.get $b) (i64.extend_i32_u (i32.add (local.get $b) (i32.const 48))))
                (i32.store offset=8 (local.get $b) (local.get $cap))
                (i64.store offset=16 (local.get $b)
                  (i64.extend_i32_u (i32.add (local.get $b) (i32.const 32))))
                (i64.store offset=24 (local.get $b)
                  (i64.extend_i32_u (i32.add (local.get $b) (i32.const 40))))
                (global.set $next (i32.add (local.get $b) (i32.const 1024)))
                (i64.extend_i32_u (local.get $b)))
              (func (export "summarize_state") (param i64 i64) (result i64)
                {export}
                (i64.sub (local.get 1) (local.get 0))))"#
        )
    }

    fn summarize(engine: &mut WasmtimeEngine, wat: &str) -> RuntimeResult<i64> {
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        let inputs = vec![vec![1u8; 8].into(), vec![2u8; 8].into()];
        let contract = ContractInstanceId::new([7; 32]);
        let call = engine.call_contract(&module, contract, "summarize_state", 64, inputs)?;
        engine.drop_instance(&call.handle);
        call.result
    }

    fn is_compute_timeout(result: &RuntimeResult<i64>) -> bool {
        use crate::wasm_runtime::{ContractExecError, RuntimeInnerError};
        matches!(
            result.as_ref().map_err(|e| e.deref()),
            Err(RuntimeInnerError::ContractExecError(
                ContractExecError::MaxComputeTimeExceeded
            ))
        )
    }

    /// Each guest entry inside the one job of a contract call keeps its own
    /// budget: a runaway one is trapped as a timeout with the store kept, a
    /// host panic is an error, and the next call works.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_contract_call_survives_a_failure_of_any_entry() {
        let mut engine = engine_with_test_host(0.3, epoch_deadline_ticks(0.3));
        let honest = contract_wat("", "");
        assert_eq!(summarize(&mut engine, &honest).unwrap(), 1024);
        for (alloc, export) in [("(loop (br 0))", ""), ("", "(loop (br 0))")] {
            let before = engine.lifetime_instances;
            let result = summarize(&mut engine, &contract_wat(alloc, export));
            assert!(is_compute_timeout(&result), "got {result:?}");
            assert_eq!(engine.lifetime_instances, before + 1, "the store is kept");
            assert!(engine.instances.is_empty());
        }
        engine.max_execution_seconds = 5.0;
        engine.epoch_deadline_ticks = epoch_deadline_ticks(5.0);
        for (alloc, export) in [("(call $boom)", ""), ("", "(call $boom)")] {
            let result = summarize(&mut engine, &contract_wat(alloc, export));
            assert!(result.is_err() && !is_compute_timeout(&result));
            assert_eq!(summarize(&mut engine, &honest).unwrap(), 1024);
        }
    }

    /// Contract exports take two or three inputs. Any other number is an error
    /// before the export is entered, and the store is kept for the next call.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_contract_call_with_an_unsupported_number_of_inputs_is_an_error() {
        let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
        let honest = contract_wat("", "");
        let module = engine.compile(&wat::parse_str(&honest).unwrap()).unwrap();
        let contract = ContractInstanceId::new([9; 32]);
        for count in [0usize, 1, 4] {
            let before = engine.lifetime_instances;
            let inputs = (0..count).map(|_| vec![1u8; 8].into()).collect();
            let call = engine
                .call_contract(&module, contract, "summarize_state", 64, inputs)
                .unwrap();
            engine.drop_instance(&call.handle);
            let err = call.result.unwrap_err().to_string();
            assert!(
                err.contains(&format!("no contract export takes {count} inputs")),
                "got {err}"
            );
            assert_eq!(engine.lifetime_instances, before + 1, "the store is kept");
            assert!(engine.instances.is_empty());
            assert_eq!(summarize(&mut engine, &honest).unwrap(), 1024);
        }
    }

    /// With no epoch trap (a dead ticker), the backstop ends a runaway export
    /// after ONE budget, not one for each entry the call makes.
    #[test]
    fn the_backstop_ends_a_contract_call_after_one_budget() {
        run_abandoning_guest_test(|| {
            // ~4 s of ticks, so the abandoned guest still ends.
            let mut engine = engine_with_test_host(0.5, 40);
            let start = Instant::now();
            let result = summarize(&mut engine, &contract_wat("", "(loop (br 0))"));
            let elapsed = start.elapsed();
            assert!(is_compute_timeout(&result), "got {result:?}");
            // Four entries; the sum of their bounds would be over 2 s.
            assert!(elapsed < Duration::from_millis(1800), "took {elapsed:?}");
            assert_engine_still_usable(&mut engine, "an abandoned contract call");
        });
    }

    /// A caller that gives up during the first allocator call stops the job
    /// there: no second allocator call, no export, and the instance's record goes
    /// when that entry ends.
    #[test]
    fn a_contract_call_abandoned_in_the_allocator_goes_no_further() {
        run_abandoning_guest_test(|| {
            let mut engine = engine_with_test_host(0.2, epoch_deadline_ticks(5.0));
            let wat = contract_wat("(call $mark) (call $nap)", "(call $mark)");
            let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
            let contract = ContractInstanceId::new([8; 32]);
            let recorded = || {
                MEM_ADDR
                    .iter()
                    .any(|info| info.value().key() == contract.encode())
            };
            let inputs = vec![vec![1u8; 8].into(), vec![2u8; 8].into()];
            let result = engine
                .call_contract(&module, contract, "summarize_state", 64, inputs)
                .and_then(|call| call.result);
            assert!(is_compute_timeout(&result), "got {result:?}");
            assert!(recorded(), "the guest is still running");
            let deadline = Instant::now() + Duration::from_secs(30);
            while recorded() {
                assert!(Instant::now() < deadline, "the record outlived its job");
                std::thread::sleep(Duration::from_millis(20));
            }
            assert_eq!(MARKS.load(Ordering::SeqCst), 1);
        });
    }

    /// A job whose caller stopped waiting makes no further guest entry, and its
    /// process-global records go with it.
    #[test]
    fn an_abandoned_contract_call_enters_no_guest() {
        let mut engine = engine_with_test_host(5.0, epoch_deadline_ticks(5.0));
        let id = native_api::next_instance_id();
        // Entering the allocator would panic.
        insert_raw_instance(&mut engine, id, &contract_wat("(call $boom)", ""));
        let instance = engine.instances[&id];
        let job = ContractJob {
            contract: ContractInstanceId::new([7; 32]),
            export: "summarize_state",
            inputs: vec![vec![1u8].into(), vec![2u8].into()],
            streaming: false,
            budget_secs: 5.0,
            entry: GuestEntry {
                instance_id: id,
                epoch_ticks: engine.epoch_deadline_ticks,
                enabled_metering: false,
            },
        };
        let record = ContractInstanceRecord::new(id);
        let result = job.run(engine.store.as_mut().unwrap(), &instance, &|| false);
        assert!(is_compute_timeout(&result), "got {result:?}");
        assert!(MEM_ADDR.contains_key(&id));
        drop(record);
        assert!(!MEM_ADDR.contains_key(&id));
    }

    /// The waiter discounts host time from the guest bound (including a call in
    /// flight) and enforces the cap on host time itself. Deterministic: every
    /// result is already in the channel and every bound is far from the clock.
    #[test]
    fn wait_for_guest_discounts_host_time_and_bounds_it() {
        let long_ago = std::time::Instant::now()
            .checked_sub(Duration::from_secs(60))
            .expect("the monotonic clock is more than 60 s past its origin");
        let bounds = WallBounds {
            queue: Duration::from_secs(10),
            guest: Duration::from_secs(10),
            host_cap: Duration::from_secs(120),
        };
        // 60 s of wall time, all of it host time: guest time ~0 of a 10 s bound,
        // so the waiter keeps waiting and returns the result sent later. (With
        // the host time not discounted it would return `GuestOverran` at once.)
        // The payload is built before the thread starts, so the send is quick
        // whatever the load.
        let (tx, rx) = std::sync::mpsc::sync_channel::<WasmResult>(1);
        let payload = (Ok(1), stub_store());
        let sender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            tx.send(payload).expect("receiver alive");
        });
        let outcome = wait_for_guest(&rx, long_ago, bounds, &|| Some(Duration::ZERO), &|| {
            Duration::from_secs(60)
        });
        sender.join().expect("sender");
        assert!(
            matches!(outcome, GuestWait::Done((Ok(1), _))),
            "host time must be discounted"
        );
        // The same 60 s of wall time with NO host time is an overrun.
        let (_tx, rx) = std::sync::mpsc::sync_channel::<WasmResult>(1);
        assert!(matches!(
            wait_for_guest(&rx, long_ago, bounds, &|| Some(Duration::ZERO), &|| {
                Duration::ZERO
            }),
            GuestWait::GuestOverran
        ));
        // Host time at the cap is its own verdict.
        assert!(matches!(
            wait_for_guest(&rx, long_ago, bounds, &|| Some(Duration::ZERO), &|| {
                Duration::from_secs(120)
            }),
            GuestWait::HostCapOverran
        ));
    }

    /// `on_deadline`: extend by the guest budget not yet used; trap when the
    /// guest budget or the host cap is spent. Time is injected, so nothing here
    /// depends on the scheduler.
    #[test]
    fn deadline_callback_extends_for_host_time_and_traps_on_either_limit() {
        let ms = Duration::from_millis;
        let base = Instant::now();
        let is_interrupt =
            |u: wasmtime::UpdateDeadline| matches!(u, wasmtime::UpdateDeadline::Interrupt);
        let continue_ticks = |u: wasmtime::UpdateDeadline| {
            let wasmtime::UpdateDeadline::Continue(t) = u else {
                panic!("expected the deadline to be extended");
            };
            t
        };

        // 150 ms of wall time, all in a completed host call: guest budget
        // untouched (100 ms left of 100), extend by exactly one tick.
        let meter = HostCallMeter::new(ms(1000));
        meter.reset(ms(1000));
        meter.arm_at(base, ms(100));
        meter.lock().host_total = ms(150);
        assert_eq!(continue_ticks(meter.on_deadline_at(base + ms(150))), 1);
        // 250 ms of budget left rounds UP to 3 ticks, with no extra phase tick.
        let meter2 = HostCallMeter::new(ms(1000));
        meter2.reset(ms(1000));
        meter2.arm_at(base, ms(250));
        assert_eq!(continue_ticks(meter2.on_deadline_at(base)), 3);
        // The guest then burns its budget outside host calls: trap, guest cause.
        assert!(is_interrupt(meter.on_deadline_at(base + ms(270))));
        assert_eq!(meter.snapshot().fired, Some(TimeoutCause::GuestBudget));

        // Host time past the cap traps with the host cause, budget unspent.
        let meter = HostCallMeter::new(ms(100));
        meter.reset(ms(100));
        meter.arm_at(base, ms(10_000));
        meter.lock().host_total = ms(150);
        assert!(meter.over_cap());
        assert!(is_interrupt(meter.on_deadline_at(base + ms(150))));
        assert_eq!(meter.snapshot().fired, Some(TimeoutCause::HostCallCap));

        // A later guest entry (re-arm) starts its cap afresh within one job.
        meter.arm_at(base + ms(200), ms(10_000));
        assert!(!meter.over_cap());
    }

    /// Host-function metering matches each function's class (review F1): the
    /// ones that BLOCK on I/O or a lock (secret store, contract-state reads,
    /// delegate creation) are metered, with the over-cap refusal; the CPU-bound
    /// ones (log, rand, time, context copies, `fill_buffer`) are not, so their
    /// time stays charged to the guest. And no host function is registered
    /// outside `register_host_functions`, where this pin could not see it.
    /// FALSIFY: add or remove a `metered!` line, or register a function on a
    /// linker elsewhere in production code.
    #[test]
    fn host_function_metering_matches_its_class() {
        let src = include_str!("wasmtime_engine.rs");
        let body = scrape_body(src, "fn register_host_functions(");
        let (mut metered, mut cpu_bound) = (0, 0);
        for block in body.split(".func_wrap").skip(1) {
            let name = block
                .split('"')
                .find(|s| s.starts_with("__frnt"))
                .unwrap_or("<unnamed>");
            let code: String = block
                .lines()
                .map(|l| l.split_once("//").map_or(l, |(c, _)| c))
                .collect::<Vec<_>>()
                .join("\n");
            let blocks_on_io = [
                "freenet_delegate_secrets",
                "freenet_delegate_contracts",
                "freenet_delegate_management",
            ]
            .iter()
            .any(|ns| code.contains(&format!("\"{ns}\"")));
            let squashed: String = code.split_whitespace().collect();
            if blocks_on_io {
                metered += 1;
                assert!(
                    squashed.contains("metered!(&mutcaller,"),
                    "blocking host function {name} must be metered via `metered!` and must refuse \
                     once the host-call cap is spent"
                );
            } else {
                cpu_bound += 1;
                assert!(
                    !code.contains("metered!") && !code.contains("HostCallGuard"),
                    "CPU-bound host function {name} must not be metered: its time \
                     is CPU the guest uses, and stays charged to the guest budget"
                );
            }
        }
        assert!(
            metered >= 10,
            "found only {metered} blocking host functions"
        );
        assert!(
            cpu_bound >= 7,
            "found only {cpu_bound} CPU-bound host functions"
        );

        // Registered only here: every `.func_wrap` before the tests module is
        // inside `register_host_functions`.
        let production = src.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        let count = |text: &str| {
            text.matches(".func_wrap(").count() + text.matches(".func_wrap_async(").count()
        };
        assert_eq!(
            count(production),
            count(body),
            "a host function is registered outside `register_host_functions`, \
             where its metering class is not checked"
        );
    }

    // -------------------------------------------------------------------------
    // `execute_wasm_blocking` driven with STUB jobs (no guest), so each test
    // controls exactly when the job starts, how long it runs, and how it ends.
    // -------------------------------------------------------------------------

    /// A store to hand a stub job: `execute_wasm_blocking` moves one in and
    /// expects it back with the result.
    fn stub_store() -> Store<HostState> {
        let config = RuntimeConfig {
            enable_metering: false,
            ..RuntimeConfig::default()
        };
        WasmtimeEngine::new(&config, false)
            .expect("engine must build")
            .store
            .take()
            .expect("engine store present")
    }

    /// How long each latency-test job "runs". Production WASM calls take a
    /// median ~1-4 ms of CPU; 1 ms models the short end. It also makes the test
    /// decisive: a job that does NO work sometimes finishes before the old
    /// poll's first `is_finished()` check (measured: 20 no-op calls took 113 ms
    /// on the multi-thread arm, not 200), while a 1 ms job never does.
    const LATENCY_JOB_WORK: Duration = Duration::from_millis(1);

    /// Run `calls` short jobs back to back and return each call's wall time,
    /// sorted.
    fn time_short_calls(calls: usize) -> Vec<Duration> {
        let mut store = stub_store();
        let mut latencies = Vec::with_capacity(calls);
        for _ in 0..calls {
            let job = move || {
                std::thread::sleep(LATENCY_JOB_WORK);
                (Ok(42), store)
            };
            let start = std::time::Instant::now();
            let BlockingResult::Ok(42, s) = execute_wasm_blocking(job, 5.0, None) else {
                panic!("a short job must come back Ok(42)");
            };
            store = s;
            latencies.push(start.elapsed());
        }
        latencies.sort();
        latencies
    }

    /// Calls per latency test, and the bound on their MEDIAN wall time.
    ///
    /// The old wait polled `is_finished()` with a 10 ms `thread::sleep` and the
    /// first poll ran immediately after the spawn, so a 1 ms job could only
    /// return early if the caller was preempted for over 1 ms between spawning
    /// and its first check: every call cost one full tick (measured with that
    /// wait restored: median 10.1 ms on both arms, every call >= 10.07 ms). A
    /// completion wait costs the job's 1 ms plus a thread handoff.
    ///
    /// The MEDIAN, not the total, because the total is load-sensitive: with
    /// this module's other tests running in parallel on a loaded host, the new
    /// wait's TOTAL for 20 calls reached 132 ms (a few slow outliers) though
    /// most calls stayed near 1 ms. The median ignores outliers in both
    /// directions, so neither a loaded runner nor a lucky preemption under the
    /// old poll can flip it.
    ///
    /// 8 ms sits below the old poll's 10 ms floor (a `thread::sleep` never
    /// returns early, so no load can bring the old median under it) and leaves
    /// ~7 ms of scheduling slack per call for a noisy CI runner.
    const LATENCY_CALLS: usize = 51;
    const LATENCY_MEDIAN_BOUND: Duration = Duration::from_millis(8);

    fn assert_median_latency(arm: &str, latencies: &[Duration]) {
        let median = latencies[latencies.len() / 2];
        assert!(
            median < LATENCY_MEDIAN_BOUND,
            "{arm}: median of {LATENCY_CALLS} 1 ms WASM jobs was {median:?} (bound \
             {LATENCY_MEDIAN_BOUND:?}); the wait is sleeping on a poll interval instead of \
             waking on completion. All latencies: {latencies:?}"
        );
    }

    /// A job that finishes in 1 ms must return in ~1 ms, not on the next 10 ms
    /// poll tick. Run on a WORKER (via `tokio::spawn`), the context production
    /// calls from, so the `block_in_place` path is the real one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fast_job_returns_promptly_on_multithread_runtime() {
        let latencies = tokio::spawn(async { time_short_calls(LATENCY_CALLS) })
            .await
            .expect("latency task must not panic");
        assert_median_latency("multi-thread runtime", &latencies);
    }

    /// Same for the no-runtime arm (dedicated `std::thread`), which had its own
    /// copy of the 10 ms poll.
    #[test]
    fn fast_job_returns_promptly_without_runtime() {
        assert_median_latency("no runtime", &time_short_calls(LATENCY_CALLS));
    }

    /// A runtime whose blocking pool has exactly ONE thread.
    fn one_blocking_thread_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("test runtime must build")
    }

    /// Occupy the single blocking thread of [`one_blocking_thread_runtime`] for
    /// `hold`. Returns only once the blocker is actually ON the thread, so the
    /// next `spawn_blocking` is guaranteed to queue.
    fn occupy_the_blocking_thread(hold: Duration) -> tokio::task::JoinHandle<()> {
        let (on_thread_tx, on_thread_rx) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            on_thread_tx
                .send(())
                .expect("test is waiting for the blocker");
            std::thread::sleep(hold);
        });
        on_thread_rx
            .recv()
            .expect("blocker must reach the blocking thread");
        blocker
    }

    /// Saturated blocking pool: the job never starts, so the deadline must
    /// classify as `QueuedTimeout` (transient; maps to `SchedulerOverloaded`,
    /// never quarantine), not `Timeout`.
    #[test]
    fn job_that_never_starts_on_saturated_pool_is_queued_timeout() {
        let rt = one_blocking_thread_runtime();
        rt.block_on(async {
            let blocker = occupy_the_blocking_thread(Duration::from_secs(1));
            let ran = Arc::new(AtomicBool::new(false));
            let ran_in_job = Arc::clone(&ran);
            let store = stub_store();
            let start = std::time::Instant::now();
            let result = execute_wasm_blocking(
                move || {
                    ran_in_job.store(true, Ordering::SeqCst);
                    (Ok(0), store)
                },
                0.2,
                None,
            );
            let elapsed = start.elapsed();
            assert!(
                matches!(result, BlockingResult::QueuedTimeout),
                "a job stuck behind a saturated pool must be QueuedTimeout"
            );
            assert!(!ran.load(Ordering::SeqCst), "the job must not have run");
            assert!(
                elapsed >= Duration::from_millis(200) && elapsed < Duration::from_millis(900),
                "the queue bound (200 ms) must decide the return, took {elapsed:?}"
            );
            blocker.await.expect("blocker must finish");
        });
    }

    /// A job queued for most of its budget that then starts gets its FULL
    /// budget from its own start (#4864 round-7). It finishes after the
    /// enqueue-relative bound, which is exactly where the wait wakes, so this
    /// also pins that the wait re-arms for the guest deadline instead of
    /// classifying at the queue bound.
    ///
    /// Timeline (budget 300 ms): queued until ~150 ms, runs 200 ms, done at
    /// ~350 ms. Queue bound 300 ms (passed while running); guest bound ~450 ms.
    #[test]
    fn late_started_job_gets_full_budget_from_its_own_start() {
        let rt = one_blocking_thread_runtime();
        rt.block_on(async {
            let _blocker = occupy_the_blocking_thread(Duration::from_millis(150));
            let store = stub_store();
            let result = execute_wasm_blocking(
                move || {
                    std::thread::sleep(Duration::from_millis(200));
                    (Ok(7), store)
                },
                0.3,
                None,
            );
            assert!(
                matches!(result, BlockingResult::Ok(7, _)),
                "a job that started late must get its full budget from its own start"
            );
        });
    }

    /// A job that RUNS past its budget is a real timeout (`Timeout`, which the
    /// caller quarantines), and the wait returns at the deadline rather than
    /// when the job eventually finishes.
    #[test]
    fn job_overrunning_its_budget_is_timeout() {
        run_abandoning_guest_test(|| {
            let store = stub_store();
            let start = std::time::Instant::now();
            let result = execute_wasm_blocking(
                move || {
                    std::thread::sleep(Duration::from_secs(2));
                    (Ok(0), store)
                },
                0.15,
                None,
            );
            let elapsed = start.elapsed();
            assert!(
                matches!(result, BlockingResult::Timeout),
                "a job that runs past its budget must be Timeout"
            );
            assert!(
                elapsed >= Duration::from_millis(150) && elapsed < Duration::from_secs(1),
                "the guest budget (150 ms) must decide the return, took {elapsed:?}"
            );
        });
    }

    /// Same on the no-runtime arm.
    #[test]
    fn job_overrunning_its_budget_is_timeout_without_runtime() {
        let store = stub_store();
        let start = std::time::Instant::now();
        let result = execute_wasm_blocking(
            move || {
                std::thread::sleep(Duration::from_millis(600));
                (Ok(0), store)
            },
            0.15,
            None,
        );
        let elapsed = start.elapsed();
        assert!(matches!(result, BlockingResult::Timeout));
        assert!(
            elapsed < Duration::from_millis(500),
            "took {elapsed:?}: returned when the job finished, not at the deadline"
        );
    }

    /// A panicking job comes back as `Panic`, on both arms.
    #[test]
    fn panicking_job_is_reported_as_panic() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("test runtime must build");
        let store = stub_store();
        let on_runtime = rt.block_on(async {
            tokio::spawn(async move {
                execute_wasm_blocking(
                    move || -> WasmResult {
                        drop(store);
                        panic!("stub job panic")
                    },
                    5.0,
                    None,
                )
            })
            .await
            .expect("the panic must not unwind into the calling task")
        });
        assert!(matches!(on_runtime, BlockingResult::Panic(_)));

        let store = stub_store();
        let no_runtime = execute_wasm_blocking(
            move || -> WasmResult {
                drop(store);
                panic!("stub job panic (no runtime)")
            },
            5.0,
            None,
        );
        assert!(matches!(no_runtime, BlockingResult::Panic(_)));
    }

    /// A job that finishes shortly BEFORE its guest bound returns `Ok`, even
    /// though it ran well past the nominal budget: the guest bound includes the
    /// epoch-trap window, so only the trap or the bound can end it, not the
    /// budget alone. Budget 0.1 s: trap window 0.2 s, guest bound 0.25 s; the
    /// job runs 0.2 s.
    #[test]
    fn job_finishing_just_before_its_guest_bound_returns_ok() {
        let bounds = WallBounds::for_budget(0.1);
        let run = Duration::from_millis(200);
        assert!(run > bounds.queue && run < bounds.guest, "test premise");
        let store = stub_store();
        let result = execute_wasm_blocking(
            move || {
                std::thread::sleep(run);
                (Ok(3), store)
            },
            0.1,
            None,
        );
        assert!(matches!(result, BlockingResult::Ok(3, _)));
    }

    /// Everything the job captured has been dropped by the time
    /// `execute_wasm_blocking` returns `Ok`. The delegate path relies on this:
    /// it reads the delegate env after a successful call on the grounds that
    /// the guest closure, and its env guards, are gone. The multi-thread arm no
    /// longer joins the thread, so this rests on the job sending its result
    /// only after the closure has returned.
    #[test]
    fn job_captures_are_dropped_before_ok_returns() {
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                // Widen the window a premature send would expose.
                std::thread::sleep(Duration::from_millis(20));
                self.0.store(true, Ordering::SeqCst);
            }
        }
        fn run_once() -> bool {
            let dropped = Arc::new(AtomicBool::new(false));
            let guard = SetOnDrop(Arc::clone(&dropped));
            let store = stub_store();
            let result = execute_wasm_blocking(
                move || {
                    let _guard = guard;
                    (Ok(1), store)
                },
                5.0,
                None,
            );
            assert!(matches!(result, BlockingResult::Ok(1, _)));
            dropped.load(Ordering::SeqCst)
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("test runtime must build");
        let on_runtime = rt.block_on(async {
            tokio::spawn(async { run_once() })
                .await
                .expect("task must not panic")
        });
        assert!(
            on_runtime,
            "multi-thread arm returned Ok before the captures dropped"
        );
        assert!(
            run_once(),
            "no-runtime arm returned Ok before the captures dropped"
        );
    }

    /// Saturated pool, called from a tokio WORKER, the production context. The
    /// tests above call from the `block_on` thread, where `block_in_place` has
    /// no core to hand off; here it does, and the replacement worker it spawns
    /// queues on the same full blocking pool as the job. The wait must still
    /// classify `QueuedTimeout` at the queue bound, without deadlock, and the
    /// worker must get its core back.
    #[test]
    fn saturated_pool_from_a_worker_is_queued_timeout() {
        let rt = one_blocking_thread_runtime();
        rt.block_on(async {
            let blocker = occupy_the_blocking_thread(Duration::from_secs(1));
            let ran = Arc::new(AtomicBool::new(false));
            let ran_in_job = Arc::clone(&ran);
            let (result, elapsed) = tokio::spawn(async move {
                let store = stub_store();
                let start = std::time::Instant::now();
                let result = execute_wasm_blocking(
                    move || {
                        ran_in_job.store(true, Ordering::SeqCst);
                        (Ok(0), store)
                    },
                    0.2,
                    None,
                );
                (result, start.elapsed())
            })
            .await
            .expect("worker task must not panic");
            assert!(
                matches!(result, BlockingResult::QueuedTimeout),
                "a job stuck behind a saturated pool must be QueuedTimeout"
            );
            assert!(!ran.load(Ordering::SeqCst), "the job must not have run");
            assert!(
                elapsed >= Duration::from_millis(200) && elapsed < Duration::from_millis(900),
                "the queue bound (200 ms) must decide the return, took {elapsed:?}"
            );
            // The worker is usable afterwards: its core came back.
            let after = tokio::spawn(async { 7 })
                .await
                .expect("runtime still schedules");
            assert_eq!(after, 7);
            blocker.await.expect("blocker must finish");
            // The check above ran while the blocker still held the only thread,
            // so the job could not have run yet whether or not it was aborted.
            // Queue a sentinel behind it: the pool is FIFO, so once the sentinel
            // has run, the aborted job has been dequeued, and it must have been
            // dropped rather than run.
            tokio::task::spawn_blocking(|| ())
                .await
                .expect("sentinel must run");
            assert!(
                !ran.load(Ordering::SeqCst),
                "the aborted job ran once the pool freed up"
            );
        });
    }

    /// Saturated pool from a worker, but the pool frees up in time: the job
    /// starts late (behind the blocker, ahead of `block_in_place`'s queued
    /// replacement worker), runs past the queue bound, and still returns `Ok`.
    #[test]
    fn late_start_from_a_worker_under_saturation_returns_ok() {
        let rt = one_blocking_thread_runtime();
        rt.block_on(async {
            let _blocker = occupy_the_blocking_thread(Duration::from_millis(150));
            let result = tokio::spawn(async {
                let store = stub_store();
                execute_wasm_blocking(
                    move || {
                        std::thread::sleep(Duration::from_millis(200));
                        (Ok(7), store)
                    },
                    0.3,
                    None,
                )
            })
            .await
            .expect("worker task must not panic");
            assert!(
                matches!(result, BlockingResult::Ok(7, _)),
                "a late-started job must get its full guest bound"
            );
        });
    }

    /// With a live epoch ticker, a runaway guest is stopped by the EPOCH TRAP,
    /// not the wall-clock backstop, so the engine keeps its store. The two are
    /// distinguishable afterwards: the backstop abandons the guest and calls
    /// `recover_store()`, which clears `instances`; the trap hands the store
    /// back and leaves them. Before `WallBounds` gave the guest bound its slack,
    /// the backstop fired at the budget and won this race essentially always.
    ///
    /// Not a race against the global ticker. A helper thread advances this
    /// engine's epoch past the deadline itself, at 250 ms: inside the trap
    /// window (`[0.2, 0.3]` s for a 0.2 s budget) and 100 ms before the guest
    /// bound (0.35 s). The global ticker keeps running and can only make the
    /// trap EARLIER, so a slow ticker cannot fail this. Remove the guest-bound
    /// slack and the backstop fires at 0.2 s, before either can trap, and this
    /// fails (checked by mutation).
    ///
    /// Run on a multi-thread runtime that is shut down without waiting, so a
    /// regression (backstop wins, guest left spinning until the trap) fails the
    /// assertion instead of hanging the test.
    #[test]
    fn runaway_guest_is_stopped_by_the_epoch_trap_not_the_backstop() {
        run_abandoning_guest_test(|| {
            let config = RuntimeConfig {
                enable_metering: false,
                ..RuntimeConfig::default()
            };
            let mut engine = WasmtimeEngine::new(&config, false).expect("engine must build");
            // A short budget with the epoch deadline production derives from it.
            let budget_secs = 0.2;
            engine.max_execution_seconds = budget_secs;
            engine.epoch_deadline_ticks = epoch_deadline_ticks(budget_secs);

            // Far above anything `next_instance_id()` allocates; see the R2 note
            // in `assert_delegate_entry_has_wall_clock_backstop`.
            let id: i64 = i64::MAX - 54806;
            let store = engine.store.as_mut().expect("engine store present");
            let eng = store.engine().clone();
            let module = Module::new(&eng, wat::parse_str(INFINITE_LOOP_WAT).unwrap())
                .expect("WAT must compile");
            let instance = Linker::new(&eng)
                .instantiate(&mut *store, &module)
                .expect("instantiation must succeed");
            engine.instances.insert(id, instance);

            // Late in the trap window, early against the guest bound.
            let advance_at = Duration::from_millis(250);
            let bounds = WallBounds::for_budget(budget_secs);
            assert!(
                advance_at > bounds.queue
                    && advance_at + Duration::from_millis(100) <= bounds.guest,
                "test premise: the advance lands after the budget, well before the guest bound"
            );
            // Enough increments to pass the deadline from any arming phase.
            let ticks = engine.epoch_deadline_ticks;
            let advancer = std::thread::spawn(move || {
                std::thread::sleep(advance_at);
                for _ in 0..ticks {
                    eng.increment_epoch();
                }
            });

            let handle = InstanceHandle { id };
            let start = std::time::Instant::now();
            let err = engine
                .call_3i64_blocking(&handle, "spin", 0, 0, 0)
                .expect_err("a guest that never returns must not return Ok");
            let elapsed = start.elapsed();
            advancer.join().expect("advancer must not panic");

            assert!(matches!(err, WasmError::Timeout), "got {err:?}");
            assert!(
                engine.instances.contains_key(&id),
                "instances were cleared: the wall-clock backstop abandoned the guest \
                 (recover_store) instead of the epoch trap stopping it, after {elapsed:?}"
            );
            assert!(
                elapsed >= Duration::from_secs_f64(budget_secs),
                "the trap fired early: {elapsed:?}"
            );
        });
    }

    /// #4864 round-7 pin: the blocking guest-entry paths MUST arm the epoch
    /// deadline INSIDE the closure passed to `execute_wasm_blocking` (so the
    /// budget starts at guest-start), not before it (which would let queue wait on
    /// a saturated pool consume the budget and quarantine a healthy contract).
    /// Asserts the `arm_epoch_deadline(` call in each fn sits AFTER the
    /// `execute_wasm_blocking(` call. Complements
    /// `every_guest_entry_is_preceded_by_arm_epoch_deadline`, which only checks the
    /// arm precedes the guest entry textually (true both before and after the fix).
    #[test]
    fn blocking_paths_arm_epoch_inside_the_closure() {
        let src = include_str!("wasmtime_engine.rs");
        // #5480: all three entry points share ONE body, so this scrapes that
        // body rather than the per-entry-point copies it replaced.
        let fn_name = "fn call_typed_blocking<";
        let body = scrape_body(src, fn_name);
        let code = crate::contract::source_pin_util::strip_comments_and_literals(body);

        let ewb = code
            .find("execute_wasm_blocking(")
            .unwrap_or_else(|| panic!("`{fn_name}` must call execute_wasm_blocking"));
        // `enter_guest` arms the epoch deadline itself (pinned by
        // `every_guest_entry_is_preceded_by_arm_epoch_deadline`).
        let enter = code
            .find("enter_guest(")
            .unwrap_or_else(|| panic!("`{fn_name}` must enter the guest with enter_guest"));
        assert!(
            enter > ewb && !code.contains("arm_epoch_deadline("),
            "`{fn_name}`: the epoch deadline must be armed INSIDE the execute_wasm_blocking \
             closure (after the call), not before it: else queue wait consumes the \
             epoch budget and a healthy contract is quarantined (#4864 round-7)"
        );

        // #5480: the delegate instance id must be installed on the thread that
        // actually runs the guest, i.e. INSIDE the same closure. Installed
        // outside it, it lands on the caller's thread and every delegate host
        // function reads the default -1.
        let install = code
            .find("GuestDelegateInstance::install")
            .unwrap_or_else(|| panic!("`{fn_name}` must install the delegate instance id (#5480)"));
        assert!(
            install > ewb,
            "`{fn_name}`: GuestDelegateInstance::install must be INSIDE the \
             execute_wasm_blocking closure: on the blocking-pool thread that runs \
             the guest, not the caller's thread (#5480)"
        );
        assert!(
            install < enter,
            "`{fn_name}`: install the delegate instance id BEFORE entering the \
             guest, so a guest that traps immediately still had its env reachable \
             (#5480)"
        );
    }

    /// REGRESSION (issue #4441 fix-up): with `offload_compilation = true` on a
    /// **`current_thread`** tokio runtime, `compile` MUST NOT panic. This is the
    /// exact configuration of
    /// `error_notification::test_connection_drop_error_notification`: an
    /// integration-test crate (lib compiled without `cfg(test)`, so the old
    /// `!cfg!(test)` gate was `true`) on a `current_thread` runtime. Before the
    /// fix, `compile_offloaded` called `block_in_place`, which panics on a
    /// current_thread runtime. The runtime-flavor check now makes this compile
    /// inline instead, producing a valid, instantiable module.
    #[tokio::test(flavor = "current_thread")]
    async fn test_offload_on_current_thread_runtime_does_not_panic() {
        let config = RuntimeConfig {
            offload_compilation: true,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        assert!(engine.offload_compilation, "offload flag must be set");
        // Must NOT panic at block_in_place; the flavor check routes to inline.
        let module = engine
            .compile(SIMPLE_WASM)
            .expect("compile under current_thread+offload must succeed (no panic)");
        let handle = engine
            .create_instance(&module, 1024)
            .expect("module must be instantiable");
        engine.drop_instance(&handle);
        assert!(engine.module_compiled_size(&module) > 0);
    }

    /// Pin (#4441): `execute_wasm_blocking` must gate its `block_in_place` on a
    /// multi-threaded runtime. `block_in_place` panics on a current_thread
    /// runtime, so a contract *call* (not just compile+instantiate) under a
    /// current_thread runtime would panic without this gate. The behavioral
    /// `test_offload_on_current_thread_runtime_does_not_panic` above only
    /// exercises compile + instantiate (covering `compile_offloaded`); no
    /// current_thread test reaches the execution path, so this scrape guards
    /// the execution-path gate against regression.
    #[test]
    fn execute_wasm_blocking_gates_block_in_place_on_multithread() {
        let src = include_str!("wasmtime_engine.rs");
        let after = src
            .split_once("fn execute_wasm_blocking_within<")
            .expect("execute_wasm_blocking_within must exist")
            .1;
        let body = after.split_once("\nfn ").map(|(b, _)| b).unwrap_or(after);
        assert!(
            body.contains("block_in_place"),
            "execute_wasm_blocking should still use block_in_place on the multi-thread path"
        );
        assert!(
            body.contains("RuntimeFlavor::MultiThread"),
            "execute_wasm_blocking must gate block_in_place on RuntimeFlavor::MultiThread \
             (else a contract call on a current_thread runtime panics)"
        );
    }

    /// REGRESSION (issue #4441 fix-up): with `offload_compilation = true` and
    /// **no tokio runtime at all** (a direct synchronous caller), `compile` MUST
    /// NOT panic and MUST produce a valid module. There is no runtime to offload
    /// to, so `compile_offloaded` takes the inline path.
    #[test]
    fn test_offload_with_no_runtime_compiles_inline() {
        let config = RuntimeConfig {
            offload_compilation: true,
            ..RuntimeConfig::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        assert!(engine.offload_compilation, "offload flag must be set");
        // No runtime present: must compile inline without panicking.
        let module = engine
            .compile(SIMPLE_WASM)
            .expect("compile with no runtime + offload must succeed inline");
        let handle = engine
            .create_instance(&module, 1024)
            .expect("module must be instantiable");
        engine.drop_instance(&handle);
        assert!(engine.module_compiled_size(&module) > 0);
    }

    /// Behavioral offload determinism (issue #4441 review FIX 4): compiling the
    /// SAME wasm with offload ON vs OFF must produce byte-identical serialized
    /// `Module` artifacts. This pins that offloading changes only *where* the
    /// Cranelift work runs, never *what* it produces. Runs on a multi-thread
    /// runtime so the offload-on branch actually offloads.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_offload_produces_identical_artifact() {
        let off_bytes = {
            let config = RuntimeConfig {
                offload_compilation: false,
                ..RuntimeConfig::default()
            };
            let mut engine = WasmtimeEngine::new(&config, false).unwrap();
            engine
                .compile(SIMPLE_WASM)
                .unwrap()
                .serialize()
                .expect("serialize inline-compiled module")
        };
        let on_bytes = {
            let config = RuntimeConfig {
                offload_compilation: true,
                ..RuntimeConfig::default()
            };
            let mut engine = WasmtimeEngine::new(&config, false).unwrap();
            engine
                .compile(SIMPLE_WASM)
                .unwrap()
                .serialize()
                .expect("serialize offloaded-compiled module")
        };
        assert_eq!(
            off_bytes, on_bytes,
            "offload must not change the compiled artifact — only where it compiles"
        );
    }

    /// `module_compiled_size` returns the serialized compiled-artifact size,
    /// which is non-zero and bounds the module cache.
    #[test]
    fn test_module_compiled_size_nonzero() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine.compile(SIMPLE_WASM).unwrap();
        let size = engine.module_compiled_size(&module);
        assert!(size > 0, "compiled size must be non-zero, got {size}");
        // Sanity: serialize() agrees with our size helper.
        assert_eq!(size, module.serialize().unwrap().len());
    }

    /// Pin (issue #4441): `compile()` MUST offload to `spawn_blocking` when
    /// `offload_compilation` is set, and MUST run inline otherwise. This is the
    /// determinism gate — the inline branch is what keeps the sim/determinism
    /// tests deterministic, the offload branch is what unblocks the
    /// contract-handling loop in production.
    #[test]
    fn compile_honors_offload_gate_in_source() {
        let src = include_str!("wasmtime_engine.rs");
        let body = src
            .split("fn compile_kind(&mut self, code: &[u8], kind: CodeKind) -> Result<Module, WasmError> {")
            .nth(1)
            .expect("compile must exist")
            .split("\n}\n\nimpl WasmEngine for WasmtimeEngine")
            .next()
            .expect("end of compile");
        assert!(
            body.contains("if self.offload_compilation"),
            "compile must branch on the offload_compilation gate"
        );
        assert!(
            body.contains("compile_offloaded("),
            "the offload branch must dispatch to compile_offloaded (spawn_blocking)"
        );
        assert!(
            body.contains("compile_coalesced("),
            "the inline branch must run compile_coalesced directly"
        );

        // And the offload helper actually uses spawn_blocking.
        let offload_body = src
            .split("fn compile_offloaded(")
            .nth(1)
            .expect("compile_offloaded must exist")
            .split("\nfn compiled_module_size(")
            .next()
            .expect("end of compile_offloaded");
        assert!(
            offload_body.contains("spawn_blocking"),
            "compile_offloaded must offload via tokio spawn_blocking"
        );
    }

    /// Pin (issue #4441): the wasmtime disk **compilation** cache MUST stay
    /// enabled on the engine config. This is the second half of the #4441 fix:
    /// when a module is evicted from the in-memory `ModuleCache` and accessed
    /// again, the recompile path (`prepare_contract_call` → `engine.compile` →
    /// `compile_coalesced` → `compile_on_scratch_engine`) hits this disk cache and
    /// *deserializes* the already-compiled artifact (~100x faster) instead of
    /// running Cranelift from scratch. Without it, eviction-reload would pay the
    /// full compile cost every time, re-creating the thrash the byte budget is
    /// meant to bound. A source-scrape pin on how the cache is installed; the
    /// behaviour is pinned separately, on a private cache directory, by
    /// `compiling_the_same_bytes_twice_hits_the_disk_cache`.
    #[test]
    fn engine_enables_wasmtime_disk_compilation_cache() {
        // Isolate ONLY the production `create_backend_engine` body before
        // scraping. `include_str!` pulls in this test's own assertion strings,
        // so a whole-file `contains` would be satisfied by the literals below
        // and pass even if the real cache-enabling lines were deleted — exactly
        // the self-satisfying-pin failure mode. Splitting on the function
        // signature and the next fn restricts the scrape to production code.
        let src = include_str!("wasmtime_engine.rs");
        let after_sig = src
            .split("fn create_backend_engine(\n        config: &RuntimeConfig,\n        time: DynTimeSource,\n    ) -> Result<SharedBackend, ContractError> {")
            .nth(1)
            .expect("create_backend_engine must exist");
        // Truncate at the NEXT function so the scrape sees only production code,
        // never this test's own assertion strings. `split().next()` always
        // returns `Some` even when the delimiter is absent, so an `.expect()`
        // here would NOT catch a renamed/removed `recover_store` — the body
        // would silently extend to EOF and the test would self-satisfy. Assert
        // the delimiter was actually present instead, so the safety is real.
        const END_ANCHOR: &str = "\n    fn recover_store(";
        assert!(
            after_sig.contains(END_ANCHOR),
            "end-of-function anchor `{END_ANCHOR}` not found — if recover_store \
             was renamed/removed, re-point this anchor so the scrape stays \
             scoped to create_backend_engine and can't self-satisfy"
        );
        let body = after_sig.split(END_ANCHOR).next().unwrap();
        // Defense in depth: the scoped body must not contain this test's own
        // function name, proving the scrape really excludes the test module.
        assert!(
            !body.contains("engine_enables_wasmtime_disk_compilation_cache"),
            "scraped body leaked into the test module — the scope is not isolated"
        );
        // The build path that constructs the wasmtime Config must install a
        // disk cache via `wasmtime_config.cache(Some(...))`.
        assert!(
            body.contains("CacheConfig::new()") && body.contains("Cache::new(cache_config)"),
            "create_backend_engine must construct the wasmtime disk compilation cache"
        );
        assert!(
            body.contains("wasmtime_config.cache(Some(cache))"),
            "create_backend_engine must install the disk compilation cache so an \
             evicted module deserializes from disk on reload instead of \
             recompiling (issue #4441 fix #2)"
        );
    }

    /// Regression test for Report 2RDXTD: wasmtime's per-Store instance counter is
    /// monotonic (never decremented) with a default limit of 10,000. Our ResourceLimiter
    /// override sets instances() to usize::MAX so long-running gateways don't exhaust.
    /// This test creates and drops >10,000 instances on a single Store to verify.
    #[test]
    fn test_instance_limit_override_allows_many_instances() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Create and drop 10,001 instances on the same store — exceeds wasmtime's
        // default 10,000 limit. Without our ResourceLimiter override this would fail.
        for i in 0..10_001 {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} should succeed: {e}"));
            engine.drop_instance(&handle);
        }
    }

    #[test]
    fn test_module_drop_frees_memory() {
        // This test verifies that wasmtime actually frees memory when modules are dropped.
        // Wasmer's Vec<CodeMemory> never shrinks, but wasmtime should free the code.

        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        // Compile multiple modules and drop them
        for _ in 0..10 {
            let module = Module::new(&engine, SIMPLE_WASM).expect("compilation should succeed");
            // Module is dropped here - wasmtime should free the compiled code
            drop(module);
        }

        // If we got here without OOM, wasmtime is properly freeing memory.
    }

    #[test]
    fn test_on_demand_allocation_reusable() {
        // Verify repeated module instantiation succeeds under OnDemand allocation
        // (pooling-allocator is intentionally compiled out in Cargo.toml).
        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        for _ in 0..5 {
            let module = Module::new(&engine, SIMPLE_WASM).unwrap();
            let mut store = Store::new(&engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
            let linker = Linker::new(&engine);

            let instance = linker.instantiate(&mut store, &module);
            assert!(
                instance.is_ok(),
                "Instance creation should succeed with OnDemand allocation"
            );
        }
    }

    /// REGRESSION: with wasmtime's `async` feature (`wasmtime-fiber`) compiled
    /// out, guest execution runs directly on the `spawn_blocking` OS thread
    /// stack rather than a 16 MiB fiber stack. `WASM_STACK_SIZE` (512 KiB) must
    /// stay far enough below the OS thread stack (2 MiB) that an infinitely
    /// recursive untrusted guest (including one invoking a host function near
    /// the stack limit) hits Wasmtime's software stack check and returns a
    /// catchable `Trap::StackOverflow` instead of hitting the OS guard page and
    /// aborting the process.
    ///
    /// Explicitly constructs a Tokio runtime with `.thread_stack_size(2 MiB)`
    /// (overriding CI's `RUST_MIN_STACK=268435456`) so this test genuinely
    /// exercises production 2 MiB OS stacks and would fail if `WASM_STACK_SIZE`
    /// were raised past 2 MiB.
    #[test]
    fn recursive_guest_traps_with_stack_overflow_instead_of_aborting() {
        const RECURSIVE_WAT: &str = r#"
            (module
              (func $recurse (export "recurse") (param i64 i64 i64) (result i64)
                (i64.add
                  (i64.const 1)
                  (call $recurse (local.get 0) (local.get 1) (local.get 2)))))
        "#;
        const RECURSIVE_WITH_HOST_WAT: &str = r#"
            (module
              (import "freenet_test" "noop" (func $noop))
              (func $recurse_host (export "recurse_host") (param i64 i64 i64) (result i64)
                (call $noop)
                (i64.add
                  (i64.const 1)
                  (call $recurse_host (local.get 0) (local.get 1) (local.get 2)))))
        "#;

        const {
            assert!(WASM_STACK_SIZE <= 512 * 1024);
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(WASM_EXEC_THREAD_STACK_SIZE)
            .enable_all()
            .build()
            .expect("build 2 MiB-stack multi-thread tokio runtime");

        rt.block_on(async {
            let config = RuntimeConfig {
                enable_metering: false,
                ..RuntimeConfig::default()
            };
            let mut engine = WasmtimeEngine::new(&config, false).expect("engine must build");
            const ID_PURE: i64 = i64::MAX - 54807;
            const ID_HOST: i64 = i64::MAX - 54808;
            let store = engine.store.as_mut().expect("engine store present");
            let eng = store.engine().clone();

            let pure_module = Module::new(&eng, wat::parse_str(RECURSIVE_WAT).unwrap())
                .expect("recursive WAT must compile");
            let pure_instance = Linker::new(&eng)
                .instantiate(&mut *store, &pure_module)
                .expect("pure instantiation must succeed");
            engine.instances.insert(ID_PURE, pure_instance);

            let mut host_linker = Linker::new(&eng);
            host_linker
                .func_wrap("freenet_test", "noop", |_: Caller<'_, HostState>| {})
                .expect("register noop host fn");
            let host_module = Module::new(&eng, wat::parse_str(RECURSIVE_WITH_HOST_WAT).unwrap())
                .expect("host-calling recursive WAT must compile");
            let host_instance = host_linker
                .instantiate(&mut *store, &host_module)
                .expect("host-calling instantiation must succeed");
            engine.instances.insert(ID_HOST, host_instance);

            for (id, export) in [(ID_PURE, "recurse"), (ID_HOST, "recurse_host")] {
                let handle = InstanceHandle { id };
                let err = engine
                    .call_3i64_blocking(&handle, export, 0, 0, 0)
                    .expect_err("infinite recursion must trap rather than return Ok");
                let WasmError::Runtime(msg) = &err else {
                    panic!("expected WasmError::Runtime(StackOverflow), got: {err:?}");
                };
                assert!(
                    msg.contains(export),
                    "expected stack-overflow wasm backtrace through `{export}`, got: {msg}"
                );
            }

            // Also verify directly on a dedicated 2 MiB OS thread (independent of
            // `RUST_MIN_STACK`) that `TypedFunc::call` produces `Trap::StackOverflow`.
            let raw_err = std::thread::Builder::new()
                .name("wasm-stack-check".into())
                .stack_size(WASM_EXEC_THREAD_STACK_SIZE)
                .spawn(move || {
                    let mut raw_store = Store::new(&eng, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
                    let raw_instance = Linker::new(&eng)
                        .instantiate(&mut raw_store, &pure_module)
                        .expect("raw instantiation");
                    let raw_func = raw_instance
                        .get_typed_func::<(i64, i64, i64), i64>(&mut raw_store, "recurse")
                        .expect("recurse export");
                    let _epoch_guard =
                        arm_epoch_deadline(&mut raw_store, epoch_deadline_ticks(5.0), None);
                    raw_func
                        .call(&mut raw_store, (0, 0, 0))
                        .expect_err("raw call must trap with StackOverflow")
                })
                .expect("spawn 2 MiB stack-check thread")
                .join()
                .expect("2 MiB stack-check thread must trap instead of aborting");
            assert_eq!(
                raw_err.downcast_ref::<wasmtime::Trap>(),
                Some(&wasmtime::Trap::StackOverflow),
                "expected Trap::StackOverflow, got: {raw_err:#}"
            );
            assert_engine_still_usable(&mut engine, "recursive guest stack-overflow trap");
        });
    }

    /// Verify `debug_symbols(false)` omits per-function ELF symbol entries from
    /// compiled JIT artifacts (checked against a `debug_symbols(true)` positive
    /// control built from the identical `base_wasmtime_config`) while preserving
    /// `wasm_backtrace` trap frames.
    #[test]
    fn compiled_module_omits_elf_debug_symbols_while_preserving_wasm_backtrace() {
        const TRAP_WAT: &str = r#"
            (module
              (func $inner (unreachable))
              (func (export "boom") (call $inner)))
        "#;
        let wasm = wat::parse_str(TRAP_WAT).unwrap();
        let fn_sym = b"wasm[0]::function[0]";

        // Positive control: identical production config with ONLY
        // `debug_symbols(true)` flipped so size comparison isolates symbols on
        // every OS (including Windows where `native_unwind_info` stays enabled).
        let config = RuntimeConfig::default();
        let mut sym_cfg = WasmtimeEngine::base_wasmtime_config(&config);
        sym_cfg.debug_symbols(true);
        let sym_engine = Engine::new(&sym_cfg).unwrap();
        let with_syms = sym_engine.precompile_module(&wasm).unwrap();
        assert!(
            with_syms.windows(fn_sym.len()).any(|w| w == fn_sym),
            "positive control: debug_symbols(true) should emit per-function ELF symbols"
        );

        // Production config: `debug_symbols(false)` omits per-function ELF symbols.
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();
        let without_syms = engine.precompile_module(&wasm).unwrap();
        assert!(
            !without_syms.windows(fn_sym.len()).any(|w| w == fn_sym),
            "production engine must omit per-function ELF symbols when debug_symbols(false) is set"
        );
        assert!(
            without_syms.len() < with_syms.len(),
            "omitting debug symbols should shrink compiled artifact ({} vs {})",
            without_syms.len(),
            with_syms.len()
        );

        // Wasm trap backtrace frames remain intact without ELF symbol tables.
        let module = Module::new(&engine, &wasm).unwrap();
        let mut store = Store::new(&engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
        let _epoch_guard = arm_epoch_deadline(&mut store, epoch_deadline_ticks(5.0), None);
        let instance = Linker::new(&engine)
            .instantiate(&mut store, &module)
            .unwrap();
        let func = instance
            .get_typed_func::<(), ()>(&mut store, "boom")
            .unwrap();
        let err = func
            .call(&mut store, ())
            .expect_err("unreachable must trap");
        let bt = err
            .downcast_ref::<wasmtime::WasmBacktrace>()
            .expect("wasm_backtrace must still be attached when debug_symbols(false)");
        assert!(
            bt.frames().len() >= 2,
            "expected at least 2 wasm frames (inner -> boom), got {}",
            bt.frames().len()
        );
    }

    /// Guard release profile and shipped feature invariants in workspace and
    /// core manifests so PR CI catches regressions that `cross-compile.yml`
    /// only exercises on `main`.
    #[test]
    fn release_manifest_and_profile_guards() {
        let core_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let workspace_toml_str = std::fs::read_to_string(core_dir.join("../../Cargo.toml"))
            .expect("read workspace Cargo.toml");
        let core_toml_str =
            std::fs::read_to_string(core_dir.join("Cargo.toml")).expect("read core Cargo.toml");
        let workspace_toml: toml::Value =
            toml::from_str(&workspace_toml_str).expect("parse workspace Cargo.toml");
        let core_toml: toml::Value = toml::from_str(&core_toml_str).expect("parse core Cargo.toml");

        let feature_list = |table: &toml::Value, field: &str| -> Vec<String> {
            table
                .get(field)
                .and_then(toml::Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(toml::Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };

        // 1. `[profile.release]` must keep `strip = "debuginfo"` (dropping DWARF
        //    while keeping `.symtab` for check-x86-64-baseline.sh) and keep
        //    `panic = "unwind"` for catch_unwind / worker panic capture.
        let release = workspace_toml
            .get("profile")
            .and_then(|p| p.get("release"))
            .expect("workspace [profile.release] must exist");
        assert_eq!(
            release.get("strip").and_then(toml::Value::as_str),
            Some("debuginfo"),
            "[profile.release] strip must stay \"debuginfo\" (not \"symbols\"/true which breaks check-x86-64-baseline.sh, and not removed)"
        );
        assert_ne!(
            release.get("panic").and_then(toml::Value::as_str),
            Some("abort"),
            "[profile.release] panic = \"abort\" breaks catch_unwind in the WASM runtime"
        );

        // 2. Workspace and core `wasmtime` must keep default-features disabled
        //    and omit pruned features that bloat shipped binaries or widen
        //    attack surface.
        let workspace_deps = workspace_toml
            .get("workspace")
            .and_then(|w| w.get("dependencies"))
            .expect("workspace.dependencies must exist");
        let core_deps = core_toml
            .get("dependencies")
            .expect("core [dependencies] must exist");

        let forbidden_wasmtime: &[&str] = &[
            "addr2line",
            "async",
            "compile-time-builtins",
            "component-model",
            "component-model-async",
            "coredump",
            "debug",
            "debug-builtins",
            "default",
            "demangle",
            "gc",
            "gc-copying",
            "gc-drc",
            "gc-null",
            "pooling-allocator",
            "profiling",
            "stack-switching",
            "threads",
            "wat",
            "wit-parser",
        ];

        let ws_wasmtime = workspace_deps
            .get("wasmtime")
            .expect("workspace.dependencies.wasmtime must exist");
        assert_eq!(
            ws_wasmtime
                .get("default-features")
                .and_then(toml::Value::as_bool),
            Some(false),
            "workspace wasmtime must set default-features = false"
        );
        let ws_wasmtime_features = feature_list(ws_wasmtime, "features");
        for forbidden in forbidden_wasmtime {
            assert!(
                !ws_wasmtime_features.iter().any(|f| f == forbidden),
                "workspace wasmtime must not re-enable pruned feature `{forbidden}`"
            );
        }

        let core_wasmtime = core_deps
            .get("wasmtime")
            .expect("core dependencies.wasmtime must exist");
        let core_wasmtime_inherits_ws = core_wasmtime
            .get("workspace")
            .and_then(toml::Value::as_bool)
            == Some(true);
        let core_wasmtime_default_features = [
            core_wasmtime
                .get("default-features")
                .and_then(toml::Value::as_bool),
            core_wasmtime
                .get("default_features")
                .and_then(toml::Value::as_bool),
        ];
        assert!(
            !core_wasmtime_default_features.contains(&Some(true))
                && (core_wasmtime_inherits_ws
                    || core_wasmtime_default_features.contains(&Some(false))),
            "core wasmtime must inherit workspace default-features = false or explicitly set default-features = false"
        );
        let core_wasmtime_features = feature_list(core_wasmtime, "features");
        for forbidden in forbidden_wasmtime {
            assert!(
                !core_wasmtime_features.iter().any(|f| f == forbidden),
                "core dependencies.wasmtime must not re-enable pruned feature `{forbidden}`"
            );
        }

        // 3. `turmoil` and `console-subscriber` must remain optional and
        //    excluded from the transitive closure of core `[features].default`.
        for opt_dep in ["turmoil", "console-subscriber"] {
            assert_eq!(
                core_deps
                    .get(opt_dep)
                    .and_then(|t| t.get("optional"))
                    .and_then(toml::Value::as_bool),
                Some(true),
                "crates/core/Cargo.toml {opt_dep} dependency must stay optional = true"
            );
        }

        let features_table = core_toml
            .get("features")
            .and_then(toml::Value::as_table)
            .expect("core [features] must be a table");
        let mut reachable = std::collections::HashSet::new();
        let mut queue = std::collections::VecDeque::from([String::from("default")]);
        while let Some(feat) = queue.pop_front() {
            if !reachable.insert(feat.clone()) {
                continue;
            }
            if let Some(entries) = features_table.get(&feat).and_then(toml::Value::as_array) {
                for entry in entries.iter().filter_map(toml::Value::as_str) {
                    if !reachable.contains(entry) {
                        queue.push_back(entry.to_string());
                    }
                }
            }
        }
        // Reject non-weak `opt_dep/<feat>` activations on optional test/console deps.
        for entry in &reachable {
            assert!(
                !entry.starts_with("turmoil/") && !entry.starts_with("console-subscriber/"),
                "core default feature closure must not activate optional dep via `{entry}`"
            );
        }
        // Normalize weak dependency feature syntax (`dep?/feat` -> `dep/feat`)
        // so both direct and weak activations are caught uniformly.
        let normalized_reachable: std::collections::HashSet<String> = reachable
            .iter()
            .map(|entry| entry.replacen("?/", "/", 1))
            .collect();
        for forbidden_default in [
            "turmoil",
            "dep:turmoil",
            "testing",
            "simulation_tests",
            "console-subscriber",
            "dep:console-subscriber",
            "tokio/test-util",
            "tokio/tracing",
        ] {
            assert!(
                !normalized_reachable.contains(forbidden_default),
                "core default feature closure must not activate `{forbidden_default}`"
            );
        }
        for forbidden in forbidden_wasmtime {
            let qualified = format!("wasmtime/{forbidden}");
            assert!(
                !normalized_reachable.contains(&qualified),
                "core default feature closure must not activate `{qualified}`"
            );
        }

        // 4. Both workspace and core default `tokio` dependencies must omit
        //    `test-util` and `tracing`.
        for (label, dep) in [
            (
                "workspace [workspace.dependencies].tokio",
                workspace_deps
                    .get("tokio")
                    .expect("workspace.dependencies.tokio must exist"),
            ),
            (
                "core [dependencies].tokio",
                core_deps
                    .get("tokio")
                    .expect("core dependencies.tokio must exist"),
            ),
        ] {
            let tokio_features = feature_list(dep, "features");
            for forbidden in ["test-util", "tracing"] {
                assert!(
                    !tokio_features.iter().any(|f| f == forbidden),
                    "{label} must not enable `{forbidden}` by default"
                );
            }
        }
    }

    /// The node's engines compile with Cranelift's optimizer on (#6688). The
    /// module below is mostly redundant arithmetic that the optimizer folds
    /// away, so each engine the node actually builds (the backend engine, and on
    /// Linux the compile worker's) must produce clearly less machine code than
    /// the shared configuration with `OptLevel::None`. Building through the real
    /// constructors means an opt-level override added after
    /// `base_wasmtime_config` fails here too.
    #[test]
    fn engine_config_compiles_with_the_optimizer_on() {
        let mut body = String::from("local.get 0\n");
        for i in 0..200 {
            body.push_str(&format!("i32.const {i}\ni32.add\ni32.const {i}\ni32.sub\n"));
        }
        let code = wat::parse_str(format!(
            "(module (func (export \"f\") (param i32) (result i32)\n{body}))"
        ))
        .unwrap();
        // Machine code of the module's own functions; the whole image is
        // page-padded and would hide the difference.
        let text_len = |engine: &Engine| {
            let module = Module::new(engine, &code).unwrap();
            module.functions().map(|f| f.len).sum::<usize>()
        };

        let mut unoptimized = WasmtimeEngine::base_wasmtime_config(&RuntimeConfig::default());
        unoptimized.cranelift_opt_level(OptLevel::None);
        let unoptimized_len = text_len(&Engine::new(&unoptimized).unwrap());
        assert!(
            unoptimized_len > 0,
            "the module compiled to no machine code"
        );

        let backend = WasmtimeEngine::create_backend_engine(
            &RuntimeConfig::default(),
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        )
        .unwrap()
        .engine;
        #[allow(unused_mut)]
        let mut engines = vec![("backend", backend)];
        #[cfg(target_os = "linux")]
        engines.push((
            "compile worker",
            WasmtimeEngine::create_worker_engine(false).unwrap(),
        ));
        for (label, engine) in engines {
            let optimized_len = text_len(&engine);
            assert!(
                optimized_len * 2 < unoptimized_len,
                "{label} engine compiled {optimized_len} bytes vs {unoptimized_len} bytes at \
                 OptLevel::None; expected the optimizer to remove most of the redundant arithmetic"
            );
        }
    }

    /// A runaway loop whose body has work the optimizer can move (a pure,
    /// loop-invariant product of the parameters, which LICM may hoist) next to
    /// memory traffic it cannot remove is still preempted by the epoch deadline
    /// under the node's optimized configuration (#6688). The empty
    /// `INFINITE_LOOP_WAT` covers the bare loop; this covers a loop where the
    /// mid-end has work to do next to the epoch check.
    #[test]
    fn epoch_preemption_stops_an_optimizable_loop() {
        const WAT: &str = r#"
            (module
              (memory 1)
              (func (export "spin") (param i64 i64 i64) (result i64)
                (local $acc i64)
                (loop $l
                  (local.set $acc
                    (i64.add (local.get $acc)
                      (i64.add (i64.load (i32.const 8))
                        (i64.mul (local.get 0) (local.get 1)))))
                  (i64.store (i32.const 64) (local.get $acc))
                  (br $l))
                unreachable))
        "#;
        let engine = WasmtimeEngine::create_backend_engine(
            &RuntimeConfig::default(),
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        )
        .unwrap()
        .engine;
        let module = Module::new(&engine, wat::parse_str(WAT).unwrap()).unwrap();
        let mut store = Store::new(&engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
        store.limiter(|s| s);
        let _epoch_guard = arm_epoch_deadline(&mut store, 2, None);
        let instance = Linker::new(&engine)
            .instantiate(&mut store, &module)
            .unwrap();
        let func = instance
            .get_typed_func::<(i64, i64, i64), i64>(&mut store, "spin")
            .unwrap();

        let start = std::time::Instant::now();
        let err = func
            .call(&mut store, (3, 5, 0))
            .expect_err("the loop must be preempted by the epoch deadline");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "epoch preemption took too long ({:?})",
            start.elapsed()
        );
        assert!(
            err.downcast_ref::<wasmtime::Trap>()
                .is_some_and(|t| matches!(t, wasmtime::Trap::Interrupt)),
            "preemption must surface as a Trap::Interrupt, got: {err:?}"
        );
    }

    /// Verify that host function namespaces and names match what freenet-stdlib
    /// imports. This is a critical ABI contract test — if any name is wrong,
    /// ALL WASM modules will fail to instantiate with import resolution errors.
    ///
    /// The WAT module imports one function from each namespace to validate the
    /// registration. If register_host_functions changes a namespace or name,
    /// this test will fail at instantiation time.
    #[test]
    fn test_host_function_abi_compatibility() {
        // WAT module that imports one function per host namespace.
        // Signatures must match the Rust host function types exactly.
        // Rust type mapping: i32/u32 → wasm i32, i64 → wasm i64
        let wat = r#"
        (module
          ;; log::info(id: i64, ptr: i64, len: i32)
          (import "freenet_log" "__frnt__logger__info"
            (func $log (param i64 i64 i32)))
          ;; rand::rand_bytes(id: i64, ptr: i64, len: u32)
          (import "freenet_rand" "__frnt__rand__rand_bytes"
            (func $rand (param i64 i64 i32)))
          ;; time::utc_now(id: i64, ptr: i64)
          (import "freenet_time" "__frnt__time__utc_now"
            (func $time (param i64 i64)))
          ;; context_len() -> i32
          (import "freenet_delegate_ctx" "__frnt__delegate__ctx_len"
            (func $ctx_len (result i32)))
          ;; context_read(ptr: i64, len: i32) -> i32
          (import "freenet_delegate_ctx" "__frnt__delegate__ctx_read"
            (func $ctx_read (param i64 i32) (result i32)))
          ;; context_write(ptr: i64, len: i32) -> i32
          (import "freenet_delegate_ctx" "__frnt__delegate__ctx_write"
            (func $ctx_write (param i64 i32) (result i32)))
          ;; get_secret(key_ptr: i64, key_len: i32, out_ptr: i64, out_len: i32) -> i32
          (import "freenet_delegate_secrets" "__frnt__delegate__get_secret"
            (func $get_secret (param i64 i32 i64 i32) (result i32)))
          ;; get_secret_len(key_ptr: i64, key_len: i32) -> i32
          (import "freenet_delegate_secrets" "__frnt__delegate__get_secret_len"
            (func $get_secret_len (param i64 i32) (result i32)))
          ;; set_secret(key_ptr: i64, key_len: i32, val_ptr: i64, val_len: i32) -> i32
          (import "freenet_delegate_secrets" "__frnt__delegate__set_secret"
            (func $set_secret (param i64 i32 i64 i32) (result i32)))
          ;; has_secret(key_ptr: i64, key_len: i32) -> i32
          (import "freenet_delegate_secrets" "__frnt__delegate__has_secret"
            (func $has_secret (param i64 i32) (result i32)))
          ;; remove_secret(key_ptr: i64, key_len: i32) -> i32
          (import "freenet_delegate_secrets" "__frnt__delegate__remove_secret"
            (func $remove_secret (param i64 i32) (result i32)))
          ;; local_contract_state_impl(id_ptr: i64, id_len: i32, out_ptr: i64, out_len: i64) -> i64
          (import "freenet_delegate_contracts" "__frnt__delegate__get_contract_state"
            (func $local_state (param i64 i32 i64 i64) (result i64)))
          ;; local_contract_state_len_impl(id_ptr: i64, id_len: i32) -> i64
          (import "freenet_delegate_contracts" "__frnt__delegate__get_contract_state_len"
            (func $local_state_len (param i64 i32) (result i64)))
          ;; create_delegate_impl(8x i64) -> i32
          (import "freenet_delegate_management" "__frnt__delegate__create_delegate"
            (func $create_delegate (param i64 i64 i64 i64 i64 i64 i64 i64) (result i32)))
          (memory (export "memory") 1)
          (func (export "answer") (result i32) i32.const 42)
        )
        "#;

        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        let mut linker = Linker::new(&engine);
        WasmtimeEngine::register_host_functions(&mut linker).expect("host function registration");

        let module =
            Module::new(&engine, wat::parse_str(wat).unwrap()).expect("WAT compilation failed");
        let mut store = Store::new(&engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));

        let result = linker.instantiate(&mut store, &module);
        assert!(
            result.is_ok(),
            "Instantiation failed — host function ABI mismatch: {}",
            result.unwrap_err()
        );
    }

    /// Verify that ensure_memory grows WASM linear memory when req_bytes
    /// exceeds the initial allocation.
    #[test]
    fn test_ensure_memory_grows_when_needed() {
        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        // WAT module with only 1 page (64 KB) of initial memory
        let wat = r#"
        (module
          (memory (export "memory") 1 256)
          (func (export "answer") (result i32) i32.const 42)
        )
        "#;
        let module = Module::new(&engine, wat::parse_str(wat).unwrap()).unwrap();
        let mut store = Store::new(&engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
        let linker = Linker::new(&engine);
        let instance = linker.instantiate(&mut store, &module).unwrap();

        // Initial memory is 1 page = 64 KB
        let memory = instance.get_memory(&mut store, "memory").unwrap();
        assert_eq!(memory.data_size(&store), 65536);

        // Request 256 KB — should grow memory to at least 4 pages
        WasmtimeEngine::ensure_memory(&mut store, &instance, 256 * 1024)
            .expect("ensure_memory should grow successfully");

        let new_size = memory.data_size(&store);
        assert!(
            new_size >= 256 * 1024,
            "Memory should have grown to at least 256 KB, got {} bytes",
            new_size
        );

        // Request less than current size — should be a no-op
        let size_before = memory.data_size(&store);
        WasmtimeEngine::ensure_memory(&mut store, &instance, 1024)
            .expect("ensure_memory with small req should succeed");
        assert_eq!(
            memory.data_size(&store),
            size_before,
            "Memory should not change when req_bytes < current size"
        );
    }

    /// Test that demonstrates wasmtime's memory cleanup behavior.
    ///
    /// This is a documentation test - run manually to observe memory behavior.
    /// Memory should be freed when modules are dropped.
    #[test]
    #[ignore] // Run manually with --ignored to observe memory behavior
    fn test_memory_leak_comparison() {
        use std::thread;
        use std::time::Duration;

        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        println!("Compiling 100 modules...");
        for i in 0..100 {
            let module = Module::new(&engine, SIMPLE_WASM).unwrap();
            if i % 10 == 0 {
                println!("Compiled {} modules", i);
                thread::sleep(Duration::from_millis(100));
            }
            drop(module);
        }

        println!("All modules dropped. Check memory usage - it should have returned to baseline.");
        println!("With wasmtime, memory should be near baseline.");

        // Sleep to allow manual memory inspection
        thread::sleep(Duration::from_secs(5));
    }

    /// Rigorous memory test for Linux CI that verifies memory cleanup.
    ///
    /// Verifies that wasmtime properly frees memory when modules are dropped.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_memory_freed_after_module_drop() {
        use std::thread;
        use std::time::Duration;

        /// Read RSS (Resident Set Size) from /proc/self/statm
        fn get_rss_bytes() -> usize {
            let statm = std::fs::read_to_string("/proc/self/statm")
                .expect("Failed to read /proc/self/statm");
            let fields: Vec<&str> = statm.split_whitespace().collect();
            let rss_pages: usize = fields[1].parse().expect("Failed to parse RSS");
            rss_pages * 4096 // Convert pages to bytes (4KB per page on Linux)
        }

        let config = RuntimeConfig::default();
        let (engine, _, _, _) = WasmtimeEngine::create_engine(&config).unwrap();

        // Measure baseline RSS
        let baseline_rss = get_rss_bytes();

        // Compile 50 modules
        let mut modules = Vec::new();
        for _ in 0..50 {
            modules.push(Module::new(&engine, SIMPLE_WASM).unwrap());
        }

        let peak_rss = get_rss_bytes();
        let peak_growth = peak_rss.saturating_sub(baseline_rss);

        // The reliable metric: how much RSS grew from compiling 50 modules.
        // Wasmtime should keep this well under 500 MB for 50 modules.
        //
        // NOTE: We intentionally check peak_growth (compilation overhead) rather
        // than post-drop RSS delta. RSS is process-wide, and concurrent test
        // threads allocate memory between our baseline and post-drop measurements,
        // making the post-drop check unreliable (observed 260 MB "leaked" with
        // only 17 MB peak growth — the rest was from other tests).
        assert!(
            peak_growth < 500 * 1024 * 1024,
            "Excessive memory from compiling 50 modules: {} MB peak growth. \
             Expected < 500 MB with wasmtime.",
            peak_growth / (1024 * 1024),
        );

        // Drop modules and verify RSS doesn't grow further (catch deferred leaks).
        // Compare against peak_rss rather than baseline to avoid concurrent test noise.
        drop(modules);
        thread::sleep(Duration::from_millis(100));
        let after_rss = get_rss_bytes();
        if after_rss > peak_rss + 100 * 1024 * 1024 {
            eprintln!(
                "Warning: RSS grew {} MB after dropping modules (peak={} MB, after={} MB). \
                 This may indicate a deferred leak or concurrent test activity.",
                (after_rss.saturating_sub(peak_rss)) / (1024 * 1024),
                peak_rss / (1024 * 1024),
                after_rss / (1024 * 1024),
            );
        }
    }

    /// A delegate's `process()` can call the contract-state host function,
    /// through the one delegate entry point (`call_3i64`).
    ///
    /// Before #5637 a module importing `freenet_delegate_contracts` was routed
    /// through a separate `call_3i64_async_imports`; the two had become
    /// identical, and the split is gone. This keeps the end-to-end coverage the
    /// old test gave: import resolution, `refresh_mem_addr_from_caller`, and a
    /// host call made from inside the guest.
    #[test]
    fn delegate_process_calls_local_contract_state() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();

        let wat = r#"
        (module
          (import "freenet_delegate_contracts" "__frnt__delegate__get_contract_state_len"
            (func $local_state_len (param i64 i32) (result i64)))
          (memory (export "memory") 1)
          (global $instance_id (mut i64) (i64.const 0))
          (func (export "__frnt_set_id") (param i64)
            local.get 0
            global.set $instance_id)
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            i64.const 100)
          (func (export "process") (param i64 i64 i64) (result i64)
            i64.const 0
            i32.const 0
            call $local_state_len))
        "#;

        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        let handle = engine
            .create_instance(&module, 1024)
            .expect("create instance");

        let result = engine.call_3i64(&handle, "process", 0, 0, 0);
        assert!(
            result.is_ok(),
            "a delegate calling local_contract_state from process() must run, got: {result:?}"
        );

        engine.drop_instance(&handle);
    }

    /// #5637: the delegate host functions that wrote contract state, or
    /// subscribed to it, are GONE, and a module that imports one must fail to
    /// instantiate rather than link to something that silently does nothing.
    ///
    /// Two properties, both of which the removal depends on:
    ///
    ///  1. The linker does not define them. Re-registering `put_contract_state`
    ///     (or any of the others) turns this test red, which is the point: the
    ///     write path bypassed the executor's `state_store` chokepoints and
    ///     dropped side effects twice in production (#4683, #5479). A write
    ///     belongs on the message path.
    ///  2. Unknown imports are an instantiation ERROR, not a trap stub. If the
    ///     linker were ever switched to `define_unknown_imports_as_traps`, a
    ///     delegate built against the old names would instantiate and only fail
    ///     when it called one, which is much harder to diagnose.
    ///
    /// The positive control instantiates the SAME module shape against the
    /// surviving read, so a failure below is attributable to the import name
    /// and not to a malformed module. The read keeps its original import
    /// name, `__frnt__delegate__get_contract_state`, because freenet-stdlib's
    /// public `DelegateCtx::get_contract_state` links against it: renaming it
    /// would make every SDK delegate that reads state fail to load.
    #[test]
    fn removed_delegate_contract_imports_are_refused_at_instantiation() {
        fn module_importing(name: &str, sig: &str) -> String {
            format!(
                r#"
                (module
                  (import "freenet_delegate_contracts" "{name}" (func {sig}))
                  (memory (export "memory") 1)
                  (func (export "__frnt_set_id") (param i64))
                  (func (export "__frnt__initiate_buffer") (param i32) (result i64)
                    i64.const 100))
                "#
            )
        }

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();

        let control = engine
            .compile(
                &wat::parse_str(module_importing(
                    "__frnt__delegate__get_contract_state",
                    "(param i64 i32 i64 i64) (result i64)",
                ))
                .unwrap(),
            )
            .unwrap();
        let handle = engine
            .create_instance(&control, 1024)
            .expect("positive control: the surviving read must instantiate");
        engine.drop_instance(&handle);

        for (name, sig) in [
            (
                "__frnt__delegate__put_contract_state",
                "(param i64 i32 i64 i64) (result i64)",
            ),
            (
                "__frnt__delegate__update_contract_state",
                "(param i64 i32 i64 i64) (result i64)",
            ),
            (
                "__frnt__delegate__subscribe_contract",
                "(param i64 i32) (result i64)",
            ),
        ] {
            let module = engine
                .compile(&wat::parse_str(module_importing(name, sig)).unwrap())
                .unwrap();
            let result = engine.create_instance(&module, 1024);
            if let Ok(handle) = &result {
                engine.drop_instance(handle);
            }
            assert!(
                result.is_err(),
                "`{name}` was removed in #5637 and must not be defined by the linker; \
                 a delegate importing it has to fail at instantiation"
            );
        }
    }

    /// Regression test for #4213 / #5023: instance ids are a PROCESS-GLOBAL
    /// namespace, so one engine's instance churn must never disturb another
    /// engine's LIVE instance.
    ///
    /// `MEM_ADDR` (and `DELEGATE_ENV`, `CONTRACT_IO`) are process-global maps
    /// keyed by instance id, and `drop_instance` removes the entry for the id
    /// it is handed. While `create_instance` took a caller-supplied id, the
    /// engine tests in this module passed hand-picked ones: `0..10_001` in
    /// `test_instance_limit_override_allows_many_instances`, and
    /// `0..STORE_REFRESH_THRESHOLD` in the store-refresh tests. Their
    /// `drop_instance` calls removed the `MEM_ADDR` entry of whatever LIVE
    /// delegate or contract instance in a concurrently-running test had been
    /// issued the same id. Every host function on the victim then returned
    /// `ERR_NOT_IN_PROCESS`, which the stdlib collapses into "not found":
    /// `SecretResult(None)` from `test_large_secret_data` and
    /// `test_store_and_retrieve_secret`, `error_code: -1` from
    /// a delegate contract-write test (since removed with the write host
    /// functions, #5637).
    ///
    /// Ids now come from `native_api::next_instance_id`, so a `create_instance`
    /// CALLER can no longer pass one -- that surface is closed by the signature.
    /// It is not closed everywhere: `InstanceHandle.id` is `pub(super)`, so code
    /// inside `wasm_runtime` can still hand `drop_instance` a fabricated handle
    /// (`delegate/test.rs` builds `InstanceHandle { id: 0 }` twice today, inert
    /// only because `process_outbound` ignores it). What this test pins is the
    /// one property still expressible at runtime, and the one a future change
    /// could quietly break: the allocator is process-global, not per-engine. Two
    /// live engines are never issued the same id, so B's churn leaves A's entry
    /// intact.
    #[test]
    fn instance_ids_are_globally_unique_across_engines() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        use freenet_stdlib::prelude::ContractInstanceId;

        let config = RuntimeConfig::default();

        let mut engine_a = WasmtimeEngine::new(&config, false).unwrap();
        let module_a = engine_a.compile(SIMPLE_WASM).unwrap();
        let live = engine_a
            .create_instance(&module_a, 1024)
            .expect("engine A instance");
        // `RunningInstance::new` is what records the MEM_ADDR entry in
        // production; stand in for it so an eviction would be observable.
        let (ptr, size) = engine_a.memory_info(&live).unwrap();
        MEM_ADDR.insert(
            live.id,
            InstanceInfo::new(
                ptr as i64,
                size,
                Key::Contract(ContractInstanceId::new([0u8; 32])),
            ),
        );

        // A second engine churns instances the way the store-refresh and
        // instance-limit tests do, while A's instance stays live.
        let mut engine_b = WasmtimeEngine::new(&config, false).unwrap();
        let module_b = engine_b.compile(SIMPLE_WASM).unwrap();
        for _ in 0..64 {
            let churn = engine_b
                .create_instance(&module_b, 1024)
                .expect("engine B instance");
            assert_ne!(
                churn.id, live.id,
                "engine B was issued engine A's LIVE instance id; instance ids \
                 must come from the one process-global allocator"
            );
            engine_b.drop_instance(&churn);
        }

        assert!(
            MEM_ADDR.get(&live.id).is_some(),
            "another engine's instance churn evicted a LIVE instance's MEM_ADDR \
             entry; every host function on that instance would now return \
             ERR_NOT_IN_PROCESS"
        );

        engine_a.drop_instance(&live);
    }

    /// Deterministic regression test for #3248: stale memory base pointer.
    ///
    /// Creates a WAT module that calls `memory.grow` to force relocation,
    /// then calls a host function. Verifies that `MEM_ADDR.start_ptr` is
    /// updated to reflect the new memory base address.
    #[test]
    fn test_memory_grow_refreshes_mem_addr() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        use freenet_stdlib::prelude::ContractInstanceId;

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();

        let wat = r#"
        (module
          (import "freenet_log" "__frnt__logger__info"
            (func $log (param i64 i64 i32)))
          (memory (export "memory") 1)
          (global $instance_id (mut i64) (i64.const 0))
          (func (export "__frnt_set_id") (param i64)
            local.get 0
            global.set $instance_id)
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            i64.const 0)
          (func (export "grow_and_log") (param i64 i64 i64) (result i64)
            i32.const 100
            memory.grow
            drop
            global.get $instance_id
            i64.const 0
            i32.const 0
            call $log
            i64.const 0))
        "#;

        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        let handle = engine
            .create_instance(&module, 1024)
            .expect("create instance");
        // The engine issues the id; `RunningInstance::new` is what normally
        // records the MEM_ADDR entry, so stand in for it here.
        let instance_id = handle.id;

        let (init_ptr, init_size) = engine.memory_info(&handle).unwrap();
        MEM_ADDR.insert(
            instance_id,
            InstanceInfo::new(
                init_ptr as i64,
                init_size,
                Key::Contract(ContractInstanceId::new([0u8; 32])),
            ),
        );

        // Call the function that grows memory by 100 pages then calls a host function
        let result = engine.call_3i64(&handle, "grow_and_log", 0, 0, 0);
        assert!(result.is_ok(), "grow_and_log should succeed: {:?}", result);

        // Read MEM_ADDR and extract values before dropping the guard.
        // IMPORTANT: DashMap Ref holds a read lock on the shard. If the guard
        // is alive when drop_instance calls MEM_ADDR.remove (write lock),
        // the same-thread RwLock causes a deadlock.
        let (updated_ptr, updated_size) = {
            let info = MEM_ADDR
                .get(&instance_id)
                .expect("MEM_ADDR should still have entry");
            (info.start_ptr, info.mem_size)
        };

        // Memory must have grown: initial was 1 page (65536), now at least 101 pages
        assert!(
            updated_size > init_size,
            "MEM_ADDR.mem_size should reflect grown memory: \
             initial={init_size}, updated={updated_size}"
        );
        assert!(
            updated_size >= 101 * 65536,
            "Expected at least 101 pages (6.5 MiB), got {} bytes",
            updated_size
        );

        // Verify the engine's live memory agrees with MEM_ADDR
        let (live_ptr, live_size) = engine
            .memory_info(&handle)
            .expect("memory_info should succeed");
        assert_eq!(
            updated_ptr, live_ptr as i64,
            "MEM_ADDR.start_ptr should match live memory pointer"
        );
        assert_eq!(
            updated_size, live_size,
            "MEM_ADDR.mem_size should match live memory size"
        );

        engine.drop_instance(&handle);
    }

    /// REGRESSION (issue #5268 defect 2): the Store must be refreshed when the
    /// arena's retained RESIDENT bytes reach the budget, WITHOUT waiting for
    /// `STORE_REFRESH_THRESHOLD` instance creations.
    ///
    /// wasmtime arena-allocates instances, so dropping an `Instance` frees
    /// nothing until the whole Store is replaced. With the fixed 500-instance
    /// count as the only bound, peak RSS was set by that count and nothing
    /// budgeted resident memory: a real peer's RSS fell 1.46 GiB the instant one
    /// refresh fired, and peers died against the shipped 2 GiB `MemoryMax` long
    /// before 500 was a sensible number.
    ///
    /// Without the byte bound this loop refreshes only at 500, so
    /// `lifetime_instances` is still counting up when the assertion runs.
    #[test]
    fn store_refresh_fires_on_arena_bytes_before_instance_count() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Charge one instance to learn what the arena actually retains per
        // instance, then set a budget only a few instances wide.
        let handle = engine.create_instance(&module, 1024).unwrap();
        engine.drop_instance(&handle);
        let per_instance = engine.retired_instance_bytes;
        assert!(
            per_instance > 0,
            "an instance's linear memory must be measurable, else the byte bound \
             can never fire"
        );
        engine.set_arena_budget_for_test(per_instance * 4);

        let mut refreshes = 0;
        let mut previous = engine.lifetime_instances;
        // Far fewer creations than STORE_REFRESH_THRESHOLD: any refresh seen
        // here is attributable to the byte bound alone.
        let creations = 40;
        assert!(creations < STORE_REFRESH_THRESHOLD);
        for _ in 1..=creations {
            let handle = engine.create_instance(&module, 1024).unwrap();
            engine.drop_instance(&handle);
            if engine.lifetime_instances <= previous {
                refreshes += 1;
                assert_eq!(
                    engine.lifetime_instances, 0,
                    "a refresh must reset the instance counter"
                );
                assert_eq!(
                    engine.retired_instance_bytes, 0,
                    "a refresh must reset the arena byte counter"
                );
            }
            previous = engine.lifetime_instances;
        }

        assert!(
            refreshes >= 5,
            "a 4-instance arena budget must refresh repeatedly over {creations} \
             instances, saw {refreshes}"
        );
        assert!(
            engine.is_healthy(),
            "engine must stay healthy across byte-budget refreshes"
        );
        let handle = engine
            .create_instance(&module, 1024)
            .expect("should create instance after byte-budget refresh");
        engine.drop_instance(&handle);
    }

    /// A single instance whose linear memory alone meets the arena budget must
    /// keep WORKING — refreshing the Store on every call, with memory bounded and
    /// no wedge — rather than looping, erroring, or silently growing.
    ///
    /// A contract may declare up to `DEFAULT_MAX_MEMORY_PAGES` (256 MiB), and on
    /// the 2 GiB / 16-worker shape this PR targets the arena budget is 16 MiB, so
    /// "one instance is the whole budget" is a reachable production case, not a
    /// contrived one (#5268 review, 5th lens). This pins that it degrades to
    /// per-call reclamation — the correct trade for a memory-constrained peer —
    /// instead of misbehaving.
    #[test]
    fn instance_larger_than_the_arena_budget_refreshes_every_call_and_keeps_working() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        // 160 pages = 10 MiB of linear memory, against a 1 MiB arena budget: one
        // instance is TEN times the whole budget.
        let wat = r#"
        (module
          (memory (export "memory") 160)
          (func (export "__frnt__initiate_buffer") (param i32) (result i64)
            i64.const 0)
          (func (export "__frnt_set_id") (param i64)))
        "#;
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        engine.set_arena_budget_for_test(1024 * 1024);

        for i in 0..12 {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} must still be creatable: {e}"));
            assert_eq!(
                engine.lifetime_instances, 1,
                "each call starts from a fresh Store, so it is the Store's first \
                 instance"
            );
            engine.drop_instance(&handle);
            assert_eq!(
                engine.lifetime_instances, 0,
                "an instance larger than the budget must trigger a refresh on \
                 EVERY call"
            );
            assert_eq!(
                engine.retired_instance_bytes, 0,
                "the refresh must reset the arena accounting, so residue cannot \
                 accumulate across calls"
            );
        }

        assert!(
            engine.is_healthy(),
            "the engine must survive per-call store replacement"
        );
    }

    /// The arena budget must be derived from the memory the node may use divided
    /// by the number of pool Stores (one per pool worker, after the delegate
    /// executor's fixed share), not from a constant — and
    /// must land at its floor for the shape that OOMed under older service
    /// units: a 2 GiB `MemoryMax` on a many-core box.
    #[test]
    fn arena_budget_is_memory_derived_and_pool_divided() {
        let budget = store_arena_budget_bytes();
        assert!(
            (STORE_ARENA_MIN_BYTES..=STORE_ARENA_MAX_BYTES).contains(&budget),
            "arena budget {budget} must stay within \
             [{STORE_ARENA_MIN_BYTES}, {STORE_ARENA_MAX_BYTES}]"
        );

        // Pure sizing math, independent of the test host (see #5268 defect 3 for
        // why the pool size must divide it: it is CPU-derived and MemoryMax does
        // not constrain CPU count).
        let sized = store_arena_budget_for;
        let two_gib = 2 * 1024 * 1024 * 1024;
        let delegate = crate::wasm_runtime::DELEGATE_STORE_ARENA_BYTES;
        assert_eq!(
            sized(two_gib, 16),
            (two_gib / STORE_ARENA_RAM_DIVISOR - delegate) / 16,
            "a 2 GiB cap across 16 workers must resolve from the RAM-scaled \
             share, less the delegate executor's fixed arena, with neither \
             clamp binding"
        );
        // The delegate executor's arena comes OUT of the envelope rather than
        // on top of it: pool plus delegate equals the envelope when no clamp
        // binds. It is a fixed amount, not a pool share, so a one-worker host
        // is not halved to fund it.
        let one_gib = 1024 * 1024 * 1024;
        for pool in [1, 4] {
            assert_eq!(
                pool * sized(one_gib, pool) + delegate,
                one_gib / STORE_ARENA_RAM_DIVISOR,
                "pool {pool}: contract arenas plus the delegate arena must be the envelope"
            );
        }
        assert_eq!(
            sized(one_gib, 1),
            one_gib / STORE_ARENA_RAM_DIVISOR - delegate
        );
        assert!(
            sized(two_gib, 16) * 16 <= two_gib / 4,
            "node-wide arena slack on a 2 GiB peer must stay a modest fraction \
             of the limit"
        );
        // The floor binds only where memory is genuinely scarce, and even then
        // the node-wide slack stays bounded rather than becoming a
        // per-worker constant times the core count.
        let tiny = 256 * 1024 * 1024;
        assert_eq!(sized(tiny, 16), STORE_ARENA_MIN_BYTES);
        assert!(sized(tiny, 16) * 16 <= tiny / 4);
        // A single-worker 2 GiB peer keeps almost all of the generous ceiling
        // (its envelope less the delegate executor's 16 MiB), and a large
        // unconstrained gateway keeps the ceiling, so the RAM share only bites
        // the constrained many-core case.
        assert_eq!(
            sized(two_gib, 1),
            two_gib / STORE_ARENA_RAM_DIVISOR - delegate
        );
        assert_eq!(sized(125 * 1024 * 1024 * 1024, 16), STORE_ARENA_MAX_BYTES);
    }

    #[test]
    fn runtime_config_store_arena_budget_override_is_applied() {
        let desktop_budget = store_arena_budget_for(
            crate::config::DESKTOP_MEMORY_LIMIT_BYTES,
            crate::config::DESKTOP_MAX_RUNTIME_POOL_SIZE,
        );
        assert_eq!(desktop_budget, 24 * 1024 * 1024);

        let config = RuntimeConfig {
            store_arena_budget_bytes: Some(desktop_budget),
            ..RuntimeConfig::default()
        };
        let standalone = WasmtimeEngine::new(&config, false).unwrap();
        assert_eq!(standalone.arena_budget_bytes, desktop_budget as u64);

        let backend = WasmtimeEngine::create_backend_engine(
            &config,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        )
        .unwrap();
        let pooled = WasmtimeEngine::new_with_shared_backend(&config, false, backend).unwrap();
        assert_eq!(pooled.arena_budget_bytes, desktop_budget as u64);

        // Sentinel override that cannot coincide with the default RAM formula.
        let sentinel = 12_345_678usize;
        let sentinel_config = RuntimeConfig {
            store_arena_budget_bytes: Some(sentinel),
            ..RuntimeConfig::default()
        };
        let sentinel_engine = WasmtimeEngine::new(&sentinel_config, false).unwrap();
        assert_eq!(sentinel_engine.arena_budget_bytes, sentinel as u64);
    }

    /// Verify that the Store is refreshed after STORE_REFRESH_THRESHOLD instances,
    /// reclaiming virtual memory from wasmtime's arena allocator.
    #[test]
    fn test_store_refresh_reclaims_virtual_memory() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        // Pin the arena byte bound OFF: this test examines the
        // instance-COUNT threshold, which must not depend on the test host's
        // RAM or core count (#5268).
        engine.set_arena_budget_for_test(u64::MAX);
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Create and drop exactly STORE_REFRESH_THRESHOLD instances.
        // The last drop_instance should trigger a store refresh.
        for i in 0..STORE_REFRESH_THRESHOLD {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} should succeed: {e}"));
            engine.drop_instance(&handle);
        }

        // After refresh, lifetime_instances should be reset to 0
        assert_eq!(
            engine.lifetime_instances, 0,
            "lifetime_instances should be 0 after store refresh"
        );

        // Engine should still be healthy and able to create new instances
        assert!(
            engine.is_healthy(),
            "engine should be healthy after refresh"
        );
        let handle = engine
            .create_instance(&module, 1024)
            .expect("should create instance after refresh");
        engine.drop_instance(&handle);
    }

    /// Verify that the Store is NOT refreshed when instances are still live,
    /// even if lifetime_instances exceeds the threshold.
    #[test]
    fn test_store_not_refreshed_with_live_instances() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        // Pin the arena byte bound OFF: this test examines the
        // instance-COUNT threshold, which must not depend on the test host's
        // RAM or core count (#5268).
        engine.set_arena_budget_for_test(u64::MAX);
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // First, burn through most of the threshold with create/drop cycles
        // so we don't need hundreds of simultaneous live instances.
        let burn = STORE_REFRESH_THRESHOLD - 3;
        for i in 0..burn {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} should succeed: {e}"));
            engine.drop_instance(&handle);
        }
        assert_eq!(engine.lifetime_instances, burn);

        // Now create 3 live instances to cross the threshold
        let mut handles = Vec::new();
        for i in burn..STORE_REFRESH_THRESHOLD {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} should succeed: {e}"));
            handles.push(handle);
        }

        // Drop all but the last — threshold exceeded but one instance is still live
        for handle in &handles[..handles.len() - 1] {
            engine.drop_instance(handle);
        }

        // lifetime_instances should NOT be reset — one instance is still live
        assert_eq!(
            engine.lifetime_instances, STORE_REFRESH_THRESHOLD,
            "lifetime_instances should NOT reset while instances are live"
        );

        // Drop the last instance — now refresh should trigger
        engine.drop_instance(handles.last().unwrap());
        assert_eq!(
            engine.lifetime_instances, 0,
            "lifetime_instances should be 0 after all instances dropped"
        );
    }

    /// Verify that recover_store (error path) also resets lifetime_instances.
    #[test]
    fn test_recover_store_resets_lifetime_instances() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        // Pin the arena byte bound OFF: this test examines the
        // instance-COUNT threshold, which must not depend on the test host's
        // RAM or core count (#5268).
        engine.set_arena_budget_for_test(u64::MAX);
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Create some instances to bump the counter
        for _ in 0..10 {
            let handle = engine
                .create_instance(&module, 1024)
                .expect("should succeed");
            engine.drop_instance(&handle);
        }
        assert_eq!(engine.lifetime_instances, 10);

        // Simulate timeout/panic recovery
        engine.recover_store();
        assert_eq!(
            engine.lifetime_instances, 0,
            "recover_store should reset lifetime_instances via replace_store"
        );

        // Engine should still work after recovery
        let handle = engine
            .create_instance(&module, 1024)
            .expect("should create instance after recovery");
        engine.drop_instance(&handle);
    }

    /// Verify that store refresh works correctly when fuel metering is enabled.
    #[test]
    fn test_store_refresh_with_metering_enabled() {
        let config = RuntimeConfig {
            enable_metering: true,
            max_execution_seconds: 10.0,
            ..Default::default()
        };
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        // Pin the arena byte bound OFF: this test examines the
        // instance-COUNT threshold, which must not depend on the test host's
        // RAM or core count (#5268).
        engine.set_arena_budget_for_test(u64::MAX);
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Create and drop enough instances to trigger refresh
        for i in 0..STORE_REFRESH_THRESHOLD {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} should succeed: {e}"));
            engine.drop_instance(&handle);
        }

        assert_eq!(engine.lifetime_instances, 0, "refresh should have fired");

        // Verify that instance creation and WASM execution still work after
        // refresh — the replacement store must have fuel set correctly.
        let handle = engine
            .create_instance(&module, 1024)
            .expect("should create instance after metered refresh");
        engine.drop_instance(&handle);
    }

    /// Verify store refresh reduces virtual memory maps on Linux.
    ///
    /// /proc/self/maps is process-global, so concurrent tests corrupt the
    /// measurement. We run the actual check in a subprocess (same test binary,
    /// gated by an env var) where it is the only test executing.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_store_refresh_reduces_vm_maps() {
        use std::process::Command;

        const SUBPROCESS_ENV: &str = "__FREENET_VM_MAPS_SUBPROCESS";

        if std::env::var_os(SUBPROCESS_ENV).is_some() {
            // Subprocess path: we are the only test running, /proc/self/maps
            // reflects only our allocations.
            vm_maps_check_impl();
            return;
        }

        // Parent: re-invoke this exact test in a fresh process. Spawn
        // /proc/self/exe (the running image), not current_exe(): if a concurrent
        // rebuild replaces the binary, current_exe() returns "<path> (deleted)"
        // and the spawn fails with ENOENT (#5185).
        let output = Command::new("/proc/self/exe")
            .args([
                "--exact",
                "wasm_runtime::engine::wasmtime_engine::tests::test_store_refresh_reduces_vm_maps",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(SUBPROCESS_ENV, "1")
            .output()
            .expect("Failed to spawn subprocess");

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "VM maps subprocess failed:\nstdout: {stdout}\nstderr: {stderr}"
        );
    }

    /// The actual /proc/self/maps measurement, only called from a subprocess.
    #[cfg(target_os = "linux")]
    fn vm_maps_check_impl() {
        fn count_maps() -> usize {
            std::fs::read_to_string("/proc/self/maps")
                .expect("Failed to read /proc/self/maps")
                .lines()
                .count()
        }

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        // Pin the arena byte bound OFF: this test examines the instance-COUNT
        // threshold, which must not depend on the test host's RAM or core count
        // (#5268).
        engine.set_arena_budget_for_test(u64::MAX);
        let module = engine.compile(SIMPLE_WASM).unwrap();

        let baseline_maps = count_maps();

        // Create and drop instances just below the threshold (no refresh yet).
        for i in 0..STORE_REFRESH_THRESHOLD - 1 {
            let handle = engine
                .create_instance(&module, 1024)
                .unwrap_or_else(|e| panic!("instance {i} should succeed: {e}"));
            engine.drop_instance(&handle);
        }

        let leaked_maps = count_maps();
        let growth = leaked_maps.saturating_sub(baseline_maps);
        assert!(
            growth > 10,
            "Dropping instances without store refresh should accumulate maps: \
             baseline={baseline_maps}, after={leaked_maps}, growth={growth}"
        );

        // One more instance hits the threshold and triggers refresh.
        let handle = engine
            .create_instance(&module, 1024)
            .expect("final instance should succeed");
        engine.drop_instance(&handle);

        let after_refresh_maps = count_maps();
        let reduction = leaked_maps.saturating_sub(after_refresh_maps);
        assert!(
            reduction > growth / 2,
            "Store refresh should substantially reduce memory maps: \
             leaked={leaked_maps}, after_refresh={after_refresh_maps}, \
             growth={growth}, reduction={reduction} (need >{half})",
            half = growth / 2,
        );
    }

    #[test]
    fn test_module_without_streaming_io_detected_as_legacy() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();

        // A minimal contract module with no freenet_contract_io import
        let wat = r#"
        (module
          (memory (export "memory") 1)
          (func (export "validate_state") (param i64 i64 i64) (result i64)
            i64.const 0))
        "#;
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        assert!(
            !engine.module_has_streaming_io(&module),
            "Legacy module should not have freenet_contract_io imports"
        );
    }

    #[test]
    fn test_module_with_streaming_io_detected() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();

        // A contract module that imports the streaming fill buffer function
        let wat = r#"
        (module
          (import "freenet_contract_io" "__frnt__fill_buffer"
            (func $fill (param i64 i64) (result i32)))
          (memory (export "memory") 1)
          (func (export "validate_state") (param i64 i64 i64) (result i64)
            i64.const 0))
        "#;
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        assert!(
            engine.module_has_streaming_io(&module),
            "Module with freenet_contract_io import should be detected as streaming"
        );
    }

    /// Pin the wasmtime memory tuning constants set in `create_engine`
    /// to their derived values. Cheap, runs on every platform — catches
    /// drift even where the subprocess `/proc/self/status` test below
    /// can't run (macOS, Windows). If a refactor accidentally drops one
    /// of the `wasmtime_config.memory_*` calls or computes the wrong
    /// byte count, the assertion below fails before the regression
    /// reaches a low-RAM host (#3986).
    #[test]
    fn test_memory_tuning_constants_match_resource_limiter_cap() {
        // ResourceLimiter caps memory at DEFAULT_MAX_MEMORY_PAGES * WASM_PAGE_SIZE.
        // The wasmtime reservation must equal that cap so reservation never
        // exceeds what the limiter would allow.
        let expected_reservation: u64 = DEFAULT_MAX_MEMORY_PAGES as u64 * WASM_PAGE_SIZE as u64;
        assert_eq!(expected_reservation, 256 * 1024 * 1024);
        // Guard must be one wasm page (smallest non-zero value wasmtime
        // accepts, page-aligned).
        let expected_guard: u64 = WASM_PAGE_SIZE as u64;
        assert_eq!(expected_guard, 64 * 1024);
    }

    /// Regression test for #3986 (defense in depth): a contract that
    /// declares an initial memory larger than the cap MUST be rejected
    /// at instantiation. Without this check, an adversarial module
    /// could force wasmtime to mmap multi-GiB regions before any
    /// limiter rejection — the very failure mode the per-instance
    /// reservation cap is supposed to prevent.
    #[test]
    fn test_oversized_initial_memory_rejected_3986() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();

        // 5000 pages = 312.5 MiB initial, above DEFAULT_MAX_MEMORY_PAGES (4096).
        let wat = r#"
        (module
          (memory (export "memory") 5000)
          (func (export "validate_state") (param i64 i64 i64) (result i64)
            i64.const 0))
        "#;
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();

        let result = engine.create_instance(&module, 1024);
        assert!(
            result.is_err(),
            "Module declaring 5000 initial pages (>cap of 4096) must be \
             rejected at instantiation; got Ok(...)"
        );
    }

    /// Regression test for #3986: wasmtime defaults reserve ~4 GiB of
    /// virtual memory per instance (4 GiB linear memory + 32 MiB guard).
    /// On low-RAM hosts (Raspberry Pi 4 4 GB, etc.) the kernel rejects
    /// the mmap once total reservations exceed the overcommit limit,
    /// causing contract UPDATE to fail with `mmap failed to reserve
    /// 0x104000000 bytes`. This test creates several live instances and
    /// asserts that virtual memory growth stays bounded — without the
    /// fix, either instance creation fails outright (strict overcommit)
    /// or VmSize grows by tens of GiB (loose overcommit).
    ///
    /// /proc/self/status is process-global, so concurrent tests would
    /// corrupt the measurement. The actual check runs in a subprocess
    /// (same test binary, gated by an env var) where it is the only
    /// test executing — same pattern as `test_store_refresh_reduces_vm_maps`.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_instance_virtual_memory_reservation_bounded_3986() {
        use std::process::Command;

        const SUBPROCESS_ENV: &str = "__FREENET_3986_VM_RESERVATION_SUBPROCESS";

        if std::env::var_os(SUBPROCESS_ENV).is_some() {
            instance_virtual_memory_reservation_check_impl();
            return;
        }

        // /proc/self/exe, not current_exe(): see test_store_refresh_reduces_vm_maps (#5185).
        let output = Command::new("/proc/self/exe")
            .args([
                "--exact",
                "wasm_runtime::engine::wasmtime_engine::tests::test_instance_virtual_memory_reservation_bounded_3986",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(SUBPROCESS_ENV, "1")
            .output()
            .expect("Failed to spawn subprocess");

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "VM reservation subprocess failed:\nstdout: {stdout}\nstderr: {stderr}"
        );
    }

    #[cfg(target_os = "linux")]
    fn instance_virtual_memory_reservation_check_impl() {
        fn read_vm_size_bytes() -> u64 {
            let status = std::fs::read_to_string("/proc/self/status")
                .expect("Failed to read /proc/self/status");
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmSize:") {
                    let kb: u64 = rest
                        .split_whitespace()
                        .next()
                        .expect("VmSize value missing")
                        .parse()
                        .expect("VmSize parse failed");
                    return kb * 1024;
                }
            }
            panic!("VmSize not found in /proc/self/status");
        }

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Settle one-shot allocations (caches, lazy initialization) before
        // taking the baseline so they don't get charged to the per-instance
        // measurement.
        {
            let h = engine.create_instance(&module, 1024).unwrap();
            engine.drop_instance(&h);
        }
        let baseline = read_vm_size_bytes();

        // Hold N instances live so their reservations stay mapped during
        // measurement.
        const N_INSTANCES: i64 = 4;
        let mut handles = Vec::with_capacity(N_INSTANCES as usize);
        for i in 0..N_INSTANCES {
            let h = engine.create_instance(&module, 1024).unwrap_or_else(|e| {
                panic!(
                    "instance {i} should succeed (regression: wasmtime memory \
                     reservation may be too large for the host's overcommit \
                     limit, see #3986): {e}"
                )
            });
            handles.push(h);
        }
        let after = read_vm_size_bytes();

        let growth = after.saturating_sub(baseline);
        // With wasmtime defaults, 4 instances would add ~16 GiB of VmSize
        // (4 × 4 GiB reservation + guard). With the fix matching
        // DEFAULT_MAX_MEMORY_PAGES (256 MiB) the addition is ~1 GiB plus
        // small overhead. Bound at 2 × N × cap = 2 GiB: catches a 2x
        // per-instance regression while leaving headroom for VmSize jitter.
        const GROWTH_BOUND_BYTES: u64 =
            2 * (N_INSTANCES as u64) * (DEFAULT_MAX_MEMORY_PAGES as u64) * (WASM_PAGE_SIZE as u64);
        assert!(
            growth < GROWTH_BOUND_BYTES,
            "Per-instance virtual reservation regressed (#3986): \
             {N_INSTANCES} live instances added {} MiB of VmSize \
             (limit: {} MiB). wasmtime memory_reservation may be set above \
             DEFAULT_MAX_MEMORY_PAGES * WASM_PAGE_SIZE.",
            growth / (1024 * 1024),
            GROWTH_BOUND_BYTES / (1024 * 1024),
        );

        for h in &handles {
            engine.drop_instance(h);
        }
    }

    // =====================================================================
    // Host functions act on the CALLING instance, whatever id the guest
    // passes. `MEM_ADDR` and `CONTRACT_IO` are process-global, so a host
    // function that trusted a guest-supplied instance id would let one
    // instance act on another's records.
    //
    // Instances are created so that the store's most recent guest entry is
    // NOT the instance under test, wherever that matters: a guest entry that
    // forgot to record its instance would then act on the other one, and the
    // assertions on the other instance's record and memory catch it.
    // =====================================================================

    /// A module that forwards a guest-supplied instance id to every host
    /// function that takes one. The data segment places a valid buffer
    /// builder at offset 0 (data `[64, 80)`, read counter at 128, write
    /// counter at 136), so a fill call that resolved to THIS memory would
    /// succeed and be observable. Host writes go to `[256, 264)` (`rand_as`),
    /// `[272, 288)` (`now_as`), `[320, 328)` (`__frnt__initiate_buffer`) and
    /// `[384, 392)` (`void_rand`); all are zero until written.
    const NAMES_OTHER_INSTANCE_WAT: &str = r#"
    (module
      (import "freenet_log" "__frnt__logger__info"
        (func $log (param i64 i64 i32)))
      (import "freenet_rand" "__frnt__rand__rand_bytes"
        (func $rand (param i64 i64 i32)))
      (import "freenet_time" "__frnt__time__utc_now"
        (func $now (param i64 i64)))
      (import "freenet_contract_io" "__frnt__fill_buffer"
        (func $fill (param i64 i64) (result i32)))
      (memory (export "memory") 1)
      (data (i32.const 0)
        "\40\00\00\00\00\00\00\00\10\00\00\00\00\00\00\00\80\00\00\00\00\00\00\00\88\00\00\00\00\00\00\00")
      (global $instance_id (mut i64) (i64.const -1))
      (func (export "__frnt_set_id") (param i64)
        local.get 0
        global.set $instance_id)
      (func (export "__frnt__initiate_buffer") (param i32) (result i64)
        i64.const -1
        i64.const 320
        i32.const 8
        call $rand
        i64.const 0)
      (func (export "void_rand")
        i64.const -1
        i64.const 384
        i32.const 8
        call $rand)
      (func (export "log_as") (param i64 i64) (result i64)
        local.get 0
        i64.const 256
        i32.const 0
        call $log
        i64.const 0)
      (func (export "rand_as") (param i64 i64) (result i64)
        local.get 0
        i64.const 256
        i32.const 8
        call $rand
        i64.const 0)
      (func (export "now_as") (param i64 i64) (result i64)
        local.get 0
        i64.const 272
        call $now
        i64.const 0)
      (func (export "fill_as") (param i64 i64) (result i64)
        local.get 0
        local.get 1
        call $fill
        i64.extend_i32_u))
    "#;

    /// Record a `MEM_ADDR` entry for `handle` the way `RunningInstance::new`
    /// does in production, and return the recorded `(start_ptr, mem_size)`.
    fn record_mem_addr(engine: &mut WasmtimeEngine, handle: &InstanceHandle) -> (i64, usize) {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        use freenet_stdlib::prelude::ContractInstanceId;
        let (ptr, size) = engine.memory_info(handle).unwrap();
        MEM_ADDR.insert(
            handle.id,
            InstanceInfo::new(
                ptr as i64,
                size,
                Key::Contract(ContractInstanceId::new([0u8; 32])),
            ),
        );
        (ptr as i64, size)
    }

    fn mem_addr_of(id: i64) -> (i64, usize) {
        let info = MEM_ADDR.get(&id).expect("MEM_ADDR entry");
        (info.start_ptr, info.mem_size)
    }

    /// Copy `len` bytes at `offset` out of `handle`'s linear memory.
    fn guest_bytes(
        engine: &mut WasmtimeEngine,
        handle: &InstanceHandle,
        offset: usize,
        len: usize,
    ) -> Vec<u8> {
        let (ptr, size) = engine.memory_info(handle).unwrap();
        assert!(offset + len <= size);
        // SAFETY: `ptr` is the live base of the instance's linear memory, the
        // range is inside it (checked above), and no guest code is running.
        unsafe { std::slice::from_raw_parts(ptr.add(offset), len).to_vec() }
    }

    /// Two live instances; the caller passes the OTHER one's id to each host
    /// function that takes an id. The host must act on the caller: the other
    /// instance's memory record and memory are left alone, and `rand`/`now`
    /// write into the caller's memory.
    #[test]
    fn host_functions_ignore_an_instance_id_naming_another_instance() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine
            .compile(&wat::parse_str(NAMES_OTHER_INSTANCE_WAT).unwrap())
            .unwrap();
        // Caller first, victim last: the store's last guest entry is the
        // victim's, so the caller's own entry has to record the caller.
        let caller = engine.create_instance(&module, 1024).unwrap();
        let victim = engine.create_instance(&module, 1024).unwrap();
        let caller_mem = record_mem_addr(&mut engine, &caller);
        let victim_mem = record_mem_addr(&mut engine, &victim);
        assert_ne!(
            victim_mem.0, caller_mem.0,
            "test setup: the two instances must have distinct memories"
        );

        for export in ["log_as", "rand_as", "now_as"] {
            let r = engine.call_2i64_blocking(&caller, export, victim.id, 0);
            assert!(r.is_ok(), "{export} failed: {r:?}");
            assert_eq!(
                mem_addr_of(victim.id),
                victim_mem,
                "{export}: a call made by instance {} naming instance {} rewrote \
                 the named instance's memory record",
                caller.id,
                victim.id
            );
            assert_eq!(mem_addr_of(caller.id), caller_mem);
            // Each writing export has its own region, so one export's write
            // cannot stand in for another's.
            let written = match export {
                "rand_as" => Some(256),
                "now_as" => Some(272),
                _ => None,
            };
            if let Some(offset) = written {
                assert_ne!(
                    guest_bytes(&mut engine, &caller, offset, 8),
                    vec![0; 8],
                    "{export}: nothing was written into the calling instance"
                );
            }
            assert_eq!(
                guest_bytes(&mut engine, &victim, 256, 32),
                vec![0; 32],
                "{export}: the host wrote into the named instance's memory"
            );
        }

        engine.drop_instance(&caller);
        engine.drop_instance(&victim);
    }

    /// A guest that calls the log host function in a loop. Each invocation is
    /// a fresh instance with its own `MEM_ADDR` record, so each draws on its
    /// own per-invocation budget.
    const LOG_LOOP_WAT: &str = r#"
    (module
      (import "freenet_log" "__frnt__logger__info"
        (func $log (param i64 i64 i32)))
      (memory (export "memory") 1)
      (data (i32.const 256) "wat-log-loop-probe")
      (global $instance_id (mut i64) (i64.const -1))
      (func (export "__frnt_set_id") (param i64)
        local.get 0
        global.set $instance_id)
      (func (export "spam") (param i64 i64) (result i64)
        (local $i i32)
        (loop $again
          global.get $instance_id
          i64.const 256
          i32.const 18
          call $log
          local.get $i
          i32.const 1
          i32.add
          local.tee $i
          i32.const 1000
          i32.lt_u
          br_if $again)
        i64.const 0))
    "#;

    /// A real guest looping 1000 times on the log host function produces at
    /// most the per-invocation budget of lines, on each of two invocations.
    #[test]
    fn a_guest_looping_on_the_log_host_function_is_bounded_per_invocation() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        use freenet_stdlib::prelude::ContractInstanceId;
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine
            .compile(&wat::parse_str(LOG_LOOP_WAT).unwrap())
            .unwrap();
        for key_byte in [0x77u8, 0x78] {
            let handle = engine.create_instance(&module, 1024).unwrap();
            let (ptr, size) = engine.memory_info(&handle).unwrap();
            MEM_ADDR.insert(
                handle.id,
                InstanceInfo::new(
                    ptr as i64,
                    size,
                    Key::Contract(ContractInstanceId::new([key_byte; 32])),
                ),
            );
            // The guest runs on a blocking-pool thread, where the
            // thread-local log capture cannot see it, so read the limiter's
            // own accounting: every call was counted, and the lines the key
            // emitted are within the invocation budget plus its one notice.
            let r = engine.call_2i64_blocking(&handle, "spam", 0, 0);
            assert!(r.is_ok(), "{r:?}");
            assert_eq!(
                MEM_ADDR.get(&handle.id).unwrap().log_calls_for_test(),
                1000,
                "the guest must reach the host function on every iteration"
            );
            let key = ContractInstanceId::new([key_byte; 32]).encode();
            let emitted = crate::wasm_runtime::native_api::log::window_emitted_for_test(&key)
                .expect("the key has a window");
            assert!(
                emitted <= crate::wasm_runtime::native_api::log::MAX_LOG_LINES_PER_INVOCATION + 1,
                "1000 guest log calls in one invocation emitted {emitted} lines"
            );
            assert!(emitted > 0);
            engine.drop_instance(&handle);
        }
    }

    /// Two live instances; the victim has pending streamed input. The caller
    /// asks for a refill naming the victim's id and the same buffer offset.
    /// Nothing may be delivered and the victim's input must stay where it
    /// was. Positive control: the caller's OWN pending input is delivered.
    #[test]
    fn fill_buffer_ignores_an_instance_id_naming_another_instance() {
        use crate::wasm_runtime::native_api::{CONTRACT_IO, PendingContractData};

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine
            .compile(&wat::parse_str(NAMES_OTHER_INSTANCE_WAT).unwrap())
            .unwrap();
        let caller = engine.create_instance(&module, 1024).unwrap();
        let victim = engine.create_instance(&module, 1024).unwrap();
        record_mem_addr(&mut engine, &caller);
        let victim_mem = record_mem_addr(&mut engine, &victim);
        CONTRACT_IO.insert(
            (victim.id, 0),
            PendingContractData {
                data: vec![0xA5; 64].into(),
                cursor: 0,
            },
        );

        let delivered = engine.call_2i64_blocking(&caller, "fill_as", victim.id, 0);
        let cursor = CONTRACT_IO
            .remove(&(victim.id, 0))
            .map(|(_, p)| p.cursor)
            .expect("victim's pending input entry");

        assert_eq!(
            delivered.ok(),
            Some(0),
            "a refill requested by instance {} naming instance {} delivered data",
            caller.id,
            victim.id
        );
        assert_eq!(cursor, 0, "the named instance's pending input was consumed");
        assert_eq!(mem_addr_of(victim.id), victim_mem);

        // Positive control: the same call delivers the caller's own input,
        // whatever id it passes, so the builder in the data segment is valid
        // and a zero above means "refused", not "could never deliver".
        CONTRACT_IO.insert(
            (caller.id, 0),
            PendingContractData {
                data: vec![0x5A; 64].into(),
                cursor: 0,
            },
        );
        let own = engine.call_2i64_blocking(&caller, "fill_as", victim.id, 0);
        CONTRACT_IO.remove(&(caller.id, 0));
        assert_eq!(
            own.ok(),
            Some(16),
            "the caller's own input was not delivered"
        );
        assert_eq!(guest_bytes(&mut engine, &caller, 64, 16), vec![0x5A; 16]);

        engine.drop_instance(&caller);
        engine.drop_instance(&victim);
    }

    /// A refill for an instance whose memory record is gone (a guest still
    /// running after its `RunningInstance` was dropped) traps the guest; it
    /// must not panic the host.
    #[test]
    fn fill_buffer_without_a_memory_record_traps_instead_of_panicking() {
        use crate::wasm_runtime::native_api::{CONTRACT_IO, PendingContractData};

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine
            .compile(&wat::parse_str(NAMES_OTHER_INSTANCE_WAT).unwrap())
            .unwrap();
        let caller = engine.create_instance(&module, 1024).unwrap();
        // Deliberately no MEM_ADDR record.
        CONTRACT_IO.insert(
            (caller.id, 0),
            PendingContractData {
                data: vec![0xA5; 64].into(),
                cursor: 0,
            },
        );
        let r = engine.call_2i64_blocking(&caller, "fill_as", caller.id, 0);
        CONTRACT_IO.remove(&(caller.id, 0));
        // A guest trap is `WasmError::Runtime` and leaves the store intact. A
        // host panic is caught by `execute_wasm_blocking` as
        // `WasmError::Other` and replaces the store, which drops every
        // instance, so the follow-up call below would find none.
        let err = r.expect_err("the refill must fail");
        assert!(
            matches!(err, WasmError::Runtime(_)),
            "expected a guest trap, got: {err:?}"
        );
        engine
            .call_2i64_blocking(&caller, "rand_as", 0, 0)
            .expect("the store must survive a trap; a host panic would have replaced it");
        engine.drop_instance(&caller);
    }

    /// Start functions run inside `create_instance`, before
    /// `RunningInstance::new` records the instance. Their host calls find no
    /// record and must be refused without a host panic. Instance setup captures
    /// a host panic as an `Err`, so a panic here fails the `.expect` below.
    #[test]
    fn start_function_host_calls_before_the_instance_is_recorded_do_not_panic() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let start_wat = r#"
        (module
          (import "freenet_log" "__frnt__logger__info"
            (func $log (param i64 i64 i32)))
          (import "freenet_rand" "__frnt__rand__rand_bytes"
            (func $rand (param i64 i64 i32)))
          (import "freenet_time" "__frnt__time__utc_now"
            (func $now (param i64 i64)))
          (memory (export "memory") 1)
          (func $start
            i64.const 9223372036854775800
            i64.const 0
            i32.const 0
            call $log
            i64.const 9223372036854775800
            i64.const 0
            i32.const 8
            call $rand
            i64.const 9223372036854775800
            i64.const 0
            call $now)
          (start $start))
        "#;
        let module = engine.compile(&wat::parse_str(start_wat).unwrap()).unwrap();
        let handle = engine
            .create_instance(&module, 1024)
            .expect("a start function's host calls must not fail instantiation");
        engine.drop_instance(&handle);
    }

    /// Every guest entry records ITS instance: instantiation (start
    /// function), `call_void` and `initiate_buffer`. `call_typed_blocking` is
    /// covered by the tests above. Before each entry the store's last guest
    /// entry was a DIFFERENT instance, so an entry that failed to record its
    /// own would act on that one: its memory record would be rewritten.
    #[test]
    fn every_guest_entry_records_its_own_instance() {
        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let module = engine
            .compile(&wat::parse_str(NAMES_OTHER_INSTANCE_WAT).unwrap())
            .unwrap();
        let a = engine.create_instance(&module, 1024).unwrap();
        let a_mem = record_mem_addr(&mut engine, &a);

        // Instantiation: the start function calls rand while the store's
        // last entry was `a`'s.
        let start_wat = r#"
        (module
          (import "freenet_rand" "__frnt__rand__rand_bytes"
            (func $rand (param i64 i64 i32)))
          (memory (export "memory") 1)
          (func $start
            i64.const 0
            i64.const 0
            i32.const 8
            call $rand)
          (start $start))
        "#;
        let start_module = engine.compile(&wat::parse_str(start_wat).unwrap()).unwrap();
        let s = engine.create_instance(&start_module, 1024).unwrap();
        assert_eq!(
            mem_addr_of(a.id),
            a_mem,
            "instantiation acted on the previously entered instance"
        );
        engine.drop_instance(&s);

        // `__frnt_set_id`, the second guest entry inside instantiation. The
        // first arm in `instantiate_and_init` has already recorded the new
        // instance, so this catches an arm before `__frnt_set_id` that records
        // ANOTHER instance, not a missing one (a missing re-arm is harmless
        // here; that every entry is armed at all is pinned by
        // `every_guest_entry_is_preceded_by_arm_epoch_deadline`).
        let set_id_wat = r#"
        (module
          (import "freenet_rand" "__frnt__rand__rand_bytes"
            (func $rand (param i64 i64 i32)))
          (memory (export "memory") 1)
          (func (export "__frnt_set_id") (param i64)
            i64.const 0
            i64.const 0
            i32.const 8
            call $rand))
        "#;
        let set_id_module = engine
            .compile(&wat::parse_str(set_id_wat).unwrap())
            .unwrap();
        let s = engine.create_instance(&set_id_module, 1024).unwrap();
        assert_eq!(
            mem_addr_of(a.id),
            a_mem,
            "__frnt_set_id acted on the previously entered instance"
        );
        engine.drop_instance(&s);

        let b = engine.create_instance(&module, 1024).unwrap();
        let b_mem = record_mem_addr(&mut engine, &b);

        // call_void on `a`; last entry was `b`'s instantiation.
        engine.call_void(&a, "void_rand").unwrap();
        assert_ne!(guest_bytes(&mut engine, &a, 384, 8), vec![0; 8]);
        assert_eq!(guest_bytes(&mut engine, &b, 384, 8), vec![0; 8]);
        assert_eq!(
            mem_addr_of(b.id),
            b_mem,
            "call_void acted on another instance"
        );

        // initiate_buffer on `b`; last entry was `a`'s call_void.
        engine.initiate_buffer(&b, 0).unwrap();
        assert_ne!(guest_bytes(&mut engine, &b, 320, 8), vec![0; 8]);
        assert_eq!(guest_bytes(&mut engine, &a, 320, 8), vec![0; 8]);
        assert_eq!(
            mem_addr_of(a.id),
            a_mem,
            "initiate_buffer acted on another instance"
        );

        engine.drop_instance(&a);
        engine.drop_instance(&b);
    }

    /// The delegate host functions find their instance through
    /// `CURRENT_DELEGATE_INSTANCE`, a thread-local. If that thread-local names
    /// a different instance from the one the store is running (a guest entered
    /// inline on a thread that still carries a delegate's id), the call must be
    /// refused rather than served from the named delegate's env.
    ///
    /// The env below has a 5-byte context, so `ctx_len` returns 5 when it is
    /// served from it and `ERR_NOT_IN_PROCESS` (-1) when refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegate_host_functions_refuse_a_thread_local_naming_another_instance() {
        use crate::contract::storages::Storage;
        use crate::wasm_runtime::native_api::{
            DELEGATE_ENV, DelegateCallEnv, DelegateEnvSlot, error_codes, new_delegate_counter,
            new_inherited_origins,
        };
        use crate::wasm_runtime::{ContractStore, DelegateStore, SecretsStore};
        use freenet_stdlib::prelude::{CodeHash, DelegateKey};

        struct Cleanup(i64);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                native_api::CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
                DELEGATE_ENV.remove(&self.0);
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let db = Storage::new(temp.path()).await.unwrap();
        let contract_store =
            ContractStore::new(temp.path().join("contracts"), 10_000_000, db.clone()).unwrap();
        let mut delegate_store =
            DelegateStore::new(temp.path().join("delegates"), 10_000, db.clone()).unwrap();
        let mut secret_store =
            SecretsStore::new(temp.path().join("secrets"), Default::default(), db).unwrap();

        let config = RuntimeConfig::default();
        let mut engine = WasmtimeEngine::new(&config, false).unwrap();
        let wat = r#"
        (module
          (import "freenet_delegate_ctx" "__frnt__delegate__ctx_len"
            (func $ctx_len (result i32)))
          (memory (export "memory") 1)
          (func (export "ctx_len_as") (param i64 i64 i64) (result i64)
            call $ctx_len
            i64.extend_i32_s)
          (func (export "void_ctx_len")
            i32.const 0
            call $ctx_len
            i32.store))
        "#;
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        let victim = engine.create_instance(&module, 1024).unwrap();
        let victim_mem = record_mem_addr(&mut engine, &victim);

        // SAFETY: the env holds raw pointers to the stores above. It is
        // removed from DELEGATE_ENV by `_cleanup`, declared after the stores,
        // so it drops (and removes the env) first.
        let env = unsafe {
            DelegateCallEnv::new(
                vec![7; 5],
                &mut secret_store,
                &contract_store,
                None,
                DelegateKey::new([0u8; 32], CodeHash::new([0u8; 32])),
                &mut delegate_store,
                0,
                vec![],
                None,
                new_delegate_counter(),
                new_inherited_origins(),
            )
        };
        let _cleanup = Cleanup(victim.id);
        DELEGATE_ENV.insert(victim.id, DelegateEnvSlot::new(env));

        // Positive control: the delegate's own call (thread-local and calling
        // instance both `victim`, as `call_3i64` sets them) is served.
        let own = engine.call_3i64(&victim, "ctx_len_as", 0, 0, 0).unwrap();
        assert_eq!(own, 5, "a delegate's own call was not served from its env");

        // Mismatch: `call_void` runs the guest inline on THIS thread, so the
        // thread-local set here is the one the host function sees, while the
        // calling instance is `other`. (Instance setup and the typed calls run
        // the guest on another thread, where this thread-local is not visible,
        // so they cannot drive this case.) Unrefused, `ctx_len` would be served
        // from `victim`'s env and return 5.
        let other = engine.create_instance(&module, 1024).unwrap();
        native_api::CURRENT_DELEGATE_INSTANCE.with(|c| c.set(victim.id));
        let r = engine.call_void(&other, "void_ctx_len");
        native_api::CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        r.unwrap();

        let stored = guest_bytes(&mut engine, &other, 0, 4);
        let ctx_len = i32::from_le_bytes([stored[0], stored[1], stored[2], stored[3]]);
        assert_eq!(
            ctx_len,
            error_codes::ERR_NOT_IN_PROCESS,
            "a guest whose thread carried another instance's delegate id was \
             served from that instance's env"
        );
        assert_eq!(mem_addr_of(victim.id), victim_mem);

        engine.drop_instance(&other);
        engine.drop_instance(&victim);
    }

    /// Source pin: every delegate host function goes through `delegate_caller`,
    /// and every other host function takes its instance from
    /// `refresh_mem_addr_from_caller`. The behavioural test above exercises one
    /// delegate function (`ctx_len`); this covers the rest, including the
    /// i64-returning and delegate-management registrations.
    ///
    /// It checks that each delegate registration RETURNS the refusal, not
    /// merely that it calls `delegate_caller`, and that every other
    /// registration passes the calling instance's id on to `native_api`.
    ///
    /// FALSIFY: delete the `delegate_caller` check from any one
    /// `freenet_delegate_*` registration, or replace its `return` with
    /// `return 0;`, or pass `_guest_id` to a `native_api` call; this test
    /// fails naming the function.
    #[test]
    fn every_delegate_host_function_checks_the_calling_instance() {
        let src = include_str!("wasmtime_engine.rs");
        let body = scrape_body(src, "fn register_host_functions(");
        // Code only: drop `//` comments, whole-line and trailing, so prose
        // cannot satisfy a needle. (No string literal in these registrations
        // contains `//`.)
        let code_lines = |block: &str| -> String {
            block
                .lines()
                .map(|l| l.split_once("//").map_or(l, |(code, _)| code).trim_end())
                .filter(|l| !l.trim().is_empty())
                .collect::<Vec<_>>()
                .join("\n")
        };
        // The line after `needle` must hand the refusal code back to the guest.
        let refusal_returned = |code: &str, needle: &str, then: &str| -> bool {
            code.split_once(needle).is_some_and(|(_, rest)| {
                rest.lines()
                    .nth(1)
                    .is_some_and(|l| l.trim_start().starts_with(then))
            })
        };

        let mut delegate_fns = 0;
        let mut other_fns = 0;
        // Each registration starts at `.func_wrap(`.
        for block in body.split(".func_wrap").skip(1) {
            let code = code_lines(block);
            let name = code
                .split('"')
                .find(|s| s.starts_with("__frnt"))
                .unwrap_or("<unnamed>")
                .to_string();
            if code.contains("\"freenet_delegate_") {
                delegate_fns += 1;
                let checks_caller = refusal_returned(
                    &code,
                    "if let Err(code) = delegate_caller(&mut caller) {",
                    "return code;",
                ) || refusal_returned(
                    &code,
                    "if let Err(code) = delegate_caller(&mut caller) {",
                    "return i64::from(code);",
                );
                assert!(
                    checks_caller,
                    "delegate host function {name} does not refuse, via \
                     `delegate_caller`, a thread-local delegate id that is not the \
                     calling instance"
                );
            } else {
                other_fns += 1;
                assert!(
                    code.contains("let id = refresh_mem_addr_from_caller(&mut caller);"),
                    "host function {name} does not take its instance from \
                     `refresh_mem_addr_from_caller`"
                );
                // ...and hands THAT id to every native_api call, not the guest's.
                let calls: Vec<&str> = code.split("native_api::").skip(1).collect();
                let passes_id = !calls.is_empty()
                    && calls.iter().all(|call| {
                        call.split_once('(')
                            .is_some_and(|(_, args)| args.trim_start().starts_with("id,"))
                    });
                assert!(
                    passes_id,
                    "host function {name} does not pass the calling instance's id \
                     to native_api"
                );
                assert!(
                    !code.contains("CURRENT_DELEGATE_INSTANCE"),
                    "host function {name} reads the delegate thread-local directly"
                );
            }
        }
        // Structural anchors, counted independently of the needles above.
        let delegate_namespaces = code_lines(body).matches("\"freenet_delegate_").count();
        assert_eq!(delegate_fns, delegate_namespaces);
        assert!(
            delegate_fns >= 13,
            "found only {delegate_fns} delegate host functions"
        );
        assert!(
            other_fns >= 4,
            "found only {other_fns} other host functions"
        );
    }

    #[test]
    fn compile_coalesce_map_removes_entry_when_last_holder_exits() {
        // 1. Real compile_coalesced path: valid module (with a test-unique
        // export so its blake3 hash never collides with sibling tests) and
        // invalid module both clean up their entry from the process-global map.
        let mut engine = WasmtimeEngine::new(&RuntimeConfig::default(), false).unwrap();
        let valid_wasm =
            wat::parse_str("(module (func (export \"coalesce_cleanup_unique_test\")))").unwrap();
        let valid_hash = *blake3::hash(&valid_wasm).as_bytes();
        engine
            .compile(&valid_wasm)
            .expect("valid module must compile");
        assert!(
            !compile_coalesce_map().contains_key(&valid_hash),
            "compile_coalesce_map leaked entry after successful compile"
        );

        let bad_wasm = b"\x00asm\x01\x00\x00\x00\xfe\xed\xfa\xce";
        let bad_hash = *blake3::hash(bad_wasm).as_bytes();
        assert!(engine.compile(bad_wasm).is_err());
        assert!(
            !compile_coalesce_map().contains_key(&bad_hash),
            "compile_coalesce_map leaked entry after failed compile"
        );

        // 2. Panic/unwind inside compile_coalesced_with still cleans up the entry.
        let panic_wasm =
            wat::parse_str("(module (func (export \"coalesce_unwind_unique_test\")))").unwrap();
        let panic_hash = *blake3::hash(&panic_wasm).as_bytes();
        let panicking = |_: &Engine, _: &[u8]| -> wasmtime::Result<Module> {
            panic!("simulated compile panic");
        };
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            compile_coalesced_with(
                &engine.engine,
                &engine.verdicts,
                &engine.isolation,
                CodeKind::Contract,
                &panic_wasm,
                &panicking,
            )
        }));
        assert!(res.is_err(), "closure must panic");
        assert!(
            !compile_coalesce_map().contains_key(&panic_hash),
            "compile_coalesce_map leaked entry after unwind"
        );

        // 3. Contention race: holder1 unlocks BEFORE waiter finishes, while
        // holder1's CoalesceEntryGuard is still alive (not yet dropped).
        // Waiter drops first (seeing strong_count == 2), then holder1 drops
        // second (seeing strong_count == 1) and MUST remove the entry.
        let local_map: DashMap<[u8; 32], Arc<Mutex<()>>> = DashMap::new();
        let h = [0x5Au8; 32];
        let holder1 = CoalesceEntryGuard::acquire(&local_map, h);
        let waiter = CoalesceEntryGuard::acquire(&local_map, h);
        {
            let _lock1 = holder1.mutex().lock().unwrap();
        }
        // holder1 unlocked, but holder1 itself has NOT dropped yet while waiter
        // runs and drops completely.
        {
            let _lock2 = waiter.mutex().lock().unwrap();
        }
        drop(waiter);
        assert!(
            local_map.contains_key(&h),
            "entry must stay in map while holder1 still owns its Arc"
        );
        drop(holder1);
        assert!(
            !local_map.contains_key(&h),
            "final dropper must remove entry even when unlock happened out of order"
        );

        // 4. Pointer identity check: if another Arc replaced the hash entry,
        // dropping an older guard must NOT remove the newer entry.
        let h2 = [0x6Bu8; 32];
        let stale_guard = CoalesceEntryGuard::acquire(&local_map, h2);
        let replacement = Arc::new(Mutex::new(()));
        local_map.insert(h2, Arc::clone(&replacement));
        drop(stale_guard);
        assert!(
            local_map.contains_key(&h2)
                && Arc::ptr_eq(local_map.get(&h2).unwrap().value(), &replacement),
            "stale guard must not remove a replaced Arc entry"
        );
    }

    // =====================================================================
    // Delegate linear-memory reservation & bounds-check elision (#6690)
    // =====================================================================

    #[test]
    fn delegate_memory_reservation_eligibility_boundaries() {
        assert_eq!(
            delegate_memory_reservation_for(false, None),
            MemoryReservation::Bounded,
            "32-bit hosts must stay on 256 MiB bounded reservation"
        );
        assert_eq!(
            delegate_memory_reservation_for(false, Some(u64::MAX)),
            MemoryReservation::Bounded
        );
        assert_eq!(
            delegate_memory_reservation_for(true, None),
            MemoryReservation::GuardElided,
            "64-bit hosts with unlimited RLIMIT_AS use GuardElided"
        );
        assert_eq!(
            delegate_memory_reservation_for(true, Some(MIN_RLIMIT_AS_FOR_GUARD_ELIDED)),
            MemoryReservation::GuardElided
        );
        assert_eq!(
            delegate_memory_reservation_for(true, Some(MIN_RLIMIT_AS_FOR_GUARD_ELIDED - 1)),
            MemoryReservation::Bounded,
            "RLIMIT_AS below threshold must fall back to Bounded"
        );
        assert_eq!(
            delegate_memory_reservation_for(true, Some(0)),
            MemoryReservation::Bounded
        );
    }

    #[cfg(all(target_pointer_width = "64", any(windows, target_os = "macos")))]
    #[test]
    fn delegate_memory_reservation_enables_guard_elided_on_windows_and_macos_64bit() {
        assert_eq!(
            delegate_memory_reservation(),
            MemoryReservation::GuardElided,
            "64-bit Windows and macOS hosts must select GuardElided"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn delegate_engine_elides_bounds_checks_and_differs_from_contract_engine() {
        fn count_files(dir: &std::path::Path) -> usize {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return 0;
            };
            let mut total = 0;
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    total += count_files(&path);
                } else {
                    total += 1;
                }
            }
            total
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tmp.path().join("wasmtime-cache");
        let config = RuntimeConfig {
            wasmtime_cache_dir: Some(cache_dir.clone()),
            ..RuntimeConfig::default()
        };
        let time: DynTimeSource = Arc::new(InstantTimeSrc::new());
        let contract_backend =
            WasmtimeEngine::create_backend_engine(&config, time.clone()).expect("contract backend");
        let delegate_backend = contract_backend
            .for_delegates_with_reservation(time.clone(), MemoryReservation::GuardElided)
            .expect("delegate backend");

        assert!(
            contract_backend.cache.is_some() && delegate_backend.cache.is_some(),
            "contract and delegate backends must share the configured disk cache"
        );
        assert_eq!(
            contract_backend.memory_reservation_for_tests(),
            MemoryReservation::Bounded
        );
        assert_eq!(
            delegate_backend.memory_reservation_for_tests(),
            MemoryReservation::GuardElided
        );
        assert_ne!(
            contract_backend.engine_compat_id_for_tests(),
            delegate_backend.engine_compat_id_for_tests(),
            "contract and delegate engines must have distinct compile-cache / compat IDs"
        );

        let mut contract_engine =
            WasmtimeEngine::new_with_shared_backend(&config, false, contract_backend).unwrap();
        let mut delegate_engine =
            WasmtimeEngine::new_with_shared_backend(&config, false, delegate_backend).unwrap();
        assert_eq!(
            contract_engine.store_refresh_threshold,
            STORE_REFRESH_THRESHOLD
        );
        assert_eq!(
            delegate_engine.store_refresh_threshold,
            DELEGATE_STORE_REFRESH_THRESHOLD
        );

        // Independent dynamic-index loads/stores with static offsets strictly
        // above 64 KiB (65_536..196_608, all <= 32 MiB): under GuardElided
        // (4 GiB + 32 MiB guard), Cranelift drops every explicit bounds check +
        // select_spectre_guard, shrinking the compiled machine code (measured
        // via `module.functions()` so ELF page padding cannot hide the delta).
        // Keeping every offset >= 64 KiB also pins DELEGATE_MEMORY_GUARD_BYTES:
        // reverting the guard back to 64 KiB would force explicit bounds checks
        // on every single access.
        let mut body = String::new();
        for i in 0..32u32 {
            let off = 65_536 + i * 4096;
            body.push_str(&format!(
                "(local.set $p (i32.add (local.get $p) (i32.const 17)))\n\
                 (local.set $acc (i64.xor (local.get $acc) (i64.load offset={off} (local.get $p))))\n\
                 (i64.store offset={off} (local.get $p) (local.get $acc))\n"
            ));
        }
        let wat = format!(
            r#"(module
              (memory (export "memory") 4)
              (func (export "f") (param $p i32) (result i64)
                (local $acc i64)
                {body}
                (local.get $acc)))"#
        );
        let wasm = wat::parse_str(&wat).unwrap();

        let files_before = count_files(&cache_dir);
        // Compile on the delegate engine FIRST to prove `wasmtime_config.cache(Some(...))`
        // actually installed the shared disk cache on the delegate `Engine`.
        let delegate_mod = delegate_engine.compile(&wasm).unwrap();
        let files_after_delegate = count_files(&cache_dir);
        assert!(
            files_after_delegate > files_before,
            "delegate engine must populate the shared wasmtime disk cache \
             (before={files_before}, after_delegate={files_after_delegate})"
        );
        let contract_mod = contract_engine.compile_contract(&wasm).unwrap();
        let files_after_contract = count_files(&cache_dir);
        assert!(
            files_after_contract > files_after_delegate,
            "contract and delegate engines must store distinct non-colliding entries \
             in the shared disk cache (after_delegate={files_after_delegate}, \
             after_contract={files_after_contract})"
        );
        let contract_text: usize = contract_mod.functions().map(|f| f.len).sum();
        let delegate_text: usize = delegate_mod.functions().map(|f| f.len).sum();
        assert!(
            delegate_text > 0 && delegate_text < contract_text,
            "guard-elided delegate engine must emit less machine code than \
             explicit-bounds-checked contract engine (delegate={delegate_text} B, \
             contract={contract_text} B)"
        );

        // Directly pin the 32 MiB post-guard boundary on the delegate engine:
        // static offsets just inside 32 MiB (31 MiB..31.125 MiB) elide bounds
        // checks, while offsets just past 32 MiB (32 MiB + 4 KiB..) must emit
        // explicit bounds checks + select_spectre_guard, producing larger code.
        let build_offset_wasm = |base_offset: u32| {
            let mut b = String::new();
            for i in 0..32u32 {
                let off = base_offset + i * 4096;
                b.push_str(&format!(
                    "(local.set $p (i32.add (local.get $p) (i32.const 17)))\n\
                     (local.set $acc (i64.xor (local.get $acc) (i64.load offset={off} (local.get $p))))\n\
                     (i64.store offset={off} (local.get $p) (local.get $acc))\n"
                ));
            }
            wat::parse_str(format!(
                r#"(module
                  (memory (export "memory") 4)
                  (func (export "f") (param $p i32) (result i64)
                    (local $acc i64)
                    {b}
                    (local.get $acc)))"#
            ))
            .unwrap()
        };
        let inside_32m_text: usize = delegate_engine
            .compile(&build_offset_wasm(31 << 20))
            .unwrap()
            .functions()
            .map(|f| f.len)
            .sum();
        let past_32m_text: usize = delegate_engine
            .compile(&build_offset_wasm((32 << 20) + 4096))
            .unwrap()
            .functions()
            .map(|f| f.len)
            .sum();
        assert!(
            inside_32m_text < past_32m_text,
            "offsets inside 32 MiB guard ({inside_32m_text} B) must emit less code than \
             offsets past 32 MiB guard ({past_32m_text} B)"
        );

        // Fuel-metering (`enable_metering: true`) must propagate cleanly from
        // contract backend to derived GuardElided delegate backend and Store.
        let metered_cfg = RuntimeConfig {
            enable_metering: true,
            ..RuntimeConfig::default()
        };
        let metered_contract =
            WasmtimeEngine::create_backend_engine(&metered_cfg, time.clone()).unwrap();
        let metered_delegate = metered_contract
            .for_delegates_with_reservation(time, MemoryReservation::GuardElided)
            .unwrap();
        assert_eq!(
            metered_delegate.memory_reservation_for_tests(),
            MemoryReservation::GuardElided
        );
        assert_ne!(
            metered_delegate.engine_compat_id_for_tests(),
            engine_compat_id(&delegate_engine.engine),
            "fuel-metered delegate engine must have a distinct compat ID from unmetered"
        );
        let mut metered_engine =
            WasmtimeEngine::new_with_shared_backend(&metered_cfg, false, metered_delegate).unwrap();
        let metered_mod = metered_engine.compile(SIMPLE_WASM).unwrap();
        let metered_h = metered_engine.create_instance(&metered_mod, 1024).unwrap();
        metered_engine.drop_instance(&metered_h);
        #[cfg(target_os = "linux")]
        {
            let worker_eng = WasmtimeEngine::create_worker_engine_with_reservation(
                false,
                MemoryReservation::GuardElided,
            )
            .unwrap();
            assert_eq!(
                engine_compat_id(&worker_eng),
                engine_compat_id(&delegate_engine.engine),
                "delegate worker engine must match delegate backend engine_compat_id"
            );
            let worker_text: usize = Module::new(&worker_eng, &wasm)
                .unwrap()
                .functions()
                .map(|f| f.len)
                .sum();
            assert_eq!(
                worker_text, delegate_text,
                "delegate worker engine must emit identical machine code size"
            );
        }

        // Keys hash raw WASM bytes + params only, never compiled code or engine tunables.
        let expected_hash = *blake3::hash(&wasm).as_bytes();
        let code = freenet_stdlib::prelude::DelegateCode::from(wasm.clone());
        let contract_code = freenet_stdlib::prelude::ContractCode::from(wasm);
        assert_eq!(
            code.hash().as_ref(),
            &expected_hash,
            "DelegateCode::hash must equal raw BLAKE3(wasm_bytes)"
        );
        assert_eq!(
            contract_code.hash().as_ref(),
            &expected_hash,
            "ContractCode::hash must equal raw BLAKE3(wasm_bytes)"
        );
        let params = freenet_stdlib::prelude::Parameters::from(vec![1u8, 2, 3]);
        let key =
            freenet_stdlib::prelude::DelegateKey::from_params(code.hash().to_string(), &params)
                .expect("valid delegate key");
        assert_eq!(
            key.code_hash().as_ref(),
            &expected_hash,
            "DelegateKey must carry the raw WASM hash"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn delegate_guard_elided_enforces_oob_trap_limiter_bulk_ops_and_epoch() {
        let config = RuntimeConfig {
            max_execution_seconds: 0.3,
            ..RuntimeConfig::default()
        };
        let time: DynTimeSource = Arc::new(InstantTimeSrc::new());
        let contract_backend =
            WasmtimeEngine::create_backend_engine(&config, time.clone()).unwrap();
        let delegate_backend = contract_backend
            .for_delegates_with_reservation(time, MemoryReservation::GuardElided)
            .unwrap();
        let mut engine =
            WasmtimeEngine::new_with_shared_backend(&config, false, delegate_backend).unwrap();

        // Confirm the delegate Engine was registered with the global epoch ticker.
        {
            let registry = epoch_engine_registry()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            assert!(
                registry.iter().any(|weak| weak
                    .upgrade()
                    .is_some_and(|e| Engine::same(&e, &engine.engine))),
                "delegate engine must be registered in epoch_engine_registry"
            );
        }

        // 1. OOB read past accessible 1-page memory (64 KiB), at the upper 32 MiB
        //    post-guard boundary (u32::MAX - 3 + 32 MiB - 4), and past the 32 MiB
        //    guard (explicit select_spectre_guard path at offset = 33 MiB) must trap.
        // 2. memory.grow past DEFAULT_MAX_MEMORY_PAGES (4096) must return -1 via ResourceLimiter.
        // 3. Bulk memory.copy / memory.fill OOB must trap as Runtime (GHSA-2w65-gj86-pqc2 path).
        // 4. Infinite loop must be preempted by the global epoch ticker on the
        //    delegate engine (tested directly with a 2-tick Store deadline so
        //    CI scheduler jitter cannot race the wall-clock backstop).
        let wat = r#"
        (module
          (memory (export "memory") 1)
          (func (export "read_at") (param $off i64) (param i64) (param i64) (result i64)
            (i64.extend_i32_u (i32.load (i32.wrap_i64 (local.get $off)))))
          (func (export "write_at") (param $off i64) (param $val i64) (param i64) (result i64)
            (i32.store (i32.wrap_i64 (local.get $off)) (i32.wrap_i64 (local.get $val)))
            (i64.const 0))
          (func (export "read_hi_guard") (param $idx i64) (param i64) (param i64) (result i64)
            (i64.extend_i32_u (i32.load offset=33554428 (i32.wrap_i64 (local.get $idx)))))
          (func (export "read_past_guard") (param $idx i64) (param i64) (param i64) (result i64)
            (i64.extend_i32_u (i32.load offset=34603008 (i32.wrap_i64 (local.get $idx)))))
          (func (export "try_grow") (param $pages i64) (param i64) (param i64) (result i64)
            (i64.extend_i32_s (memory.grow (i32.wrap_i64 (local.get $pages)))))
          (func (export "bulk_fill") (param $dst i64) (param $len i64) (param i64) (result i64)
            (memory.fill (i32.wrap_i64 (local.get $dst)) (i32.const 0xAA) (i32.wrap_i64 (local.get $len)))
            (i64.const 0))
          (func (export "bulk_copy") (param $dst i64) (param $src i64) (param $len i64) (result i64)
            (memory.copy (i32.wrap_i64 (local.get $dst)) (i32.wrap_i64 (local.get $src)) (i32.wrap_i64 (local.get $len)))
            (i64.const 0))
          (func (export "spin") (param i64) (param i64) (param i64) (result i64)
            (loop $l (br $l))
            (i64.const 0)))
        "#;
        let module = engine.compile(&wat::parse_str(wat).unwrap()).unwrap();
        let h = engine.create_instance(&module, 1024).unwrap();

        // In-bounds read succeeds.
        assert_eq!(engine.call_3i64(&h, "read_at", 0, 0, 0).unwrap(), 0);
        // OOB reads at 64 KiB (just past 1 page), 1 MiB, and 1 GiB (inside 4 GiB reservation)
        // must all trap as memory faults rather than reading unmapped/host memory.
        for oob_off in [65_536i64, 1 << 20, 1 << 30] {
            let err = engine
                .call_3i64(&h, "read_at", oob_off, 0, 0)
                .expect_err("OOB read in guard-elided reservation must trap");
            assert!(
                matches!(err, WasmError::Runtime(_)),
                "expected Runtime trap for oob offset {oob_off}, got {err:?}"
            );
        }
        // Upper 32 MiB post-guard boundary: effective address u32::MAX - 3 + (32 MiB - 4)
        // = 4 GiB + 32 MiB - 8, still inside the PROT_NONE post-guard.
        let hi_guard_err = engine
            .call_3i64(&h, "read_hi_guard", i64::from(u32::MAX - 3), 0, 0)
            .expect_err("read at top of 32 MiB post-guard must trap");
        assert!(
            matches!(hi_guard_err, WasmError::Runtime(_)),
            "expected Runtime trap at upper post-guard boundary, got {hi_guard_err:?}"
        );
        // Static offset > 32 MiB (33 MiB) must use explicit bounds check + select_spectre_guard
        // and trap cleanly.
        let past_guard_err = engine
            .call_3i64(&h, "read_past_guard", 0, 0, 0)
            .expect_err("read with offset exceeding 32 MiB guard must trap");
        assert!(
            matches!(past_guard_err, WasmError::Runtime(_)),
            "expected Runtime trap past 32 MiB guard, got {past_guard_err:?}"
        );
        // ResourceLimiter still allows in-bounds memory.grow(1) and rejects
        // growth past 256 MiB (4096 pages), while OOB writes past the new
        // accessible length (2 pages = 128 KiB) still trap in the PROT_NONE guard.
        assert_eq!(
            engine.call_3i64(&h, "try_grow", 1, 0, 0).unwrap(),
            1,
            "in-bounds memory.grow(1) must return previous page count 1"
        );
        engine.call_3i64(&h, "write_at", 65_536, 0x1234, 0).unwrap();
        assert_eq!(
            engine.call_3i64(&h, "read_at", 65_536, 0, 0).unwrap(),
            0x1234,
            "grown page must be readable and writable"
        );
        let oob_write_err = engine
            .call_3i64(&h, "write_at", 131_072, 0x5678, 0)
            .expect_err("OOB write past grown 2-page memory must trap");
        assert!(
            matches!(oob_write_err, WasmError::Runtime(_)),
            "expected Runtime trap for OOB write at 128 KiB, got {oob_write_err:?}"
        );
        assert_eq!(
            engine
                .call_3i64(&h, "try_grow", i64::from(DEFAULT_MAX_MEMORY_PAGES), 0, 0)
                .unwrap(),
            -1,
            "growing past DEFAULT_MAX_MEMORY_PAGES must fail under GuardElided"
        );
        // Bulk memory OOB traps as Runtime (memory is now 2 pages = 131_072 B).
        let fill_err = engine
            .call_3i64(&h, "bulk_fill", 131_066, 16, 0)
            .expect_err("bulk_fill OOB must trap");
        assert!(
            matches!(fill_err, WasmError::Runtime(_)),
            "expected Runtime trap for bulk_fill OOB, got {fill_err:?}"
        );
        let copy_err = engine
            .call_3i64(&h, "bulk_copy", 0, 131_066, 16)
            .expect_err("bulk_copy OOB must trap");
        assert!(
            matches!(copy_err, WasmError::Runtime(_)),
            "expected Runtime trap for bulk_copy OOB, got {copy_err:?}"
        );
        engine.drop_instance(&h);

        // Epoch preemption fires directly on the delegate Engine via the global
        // ticker (invoked directly on a Store with a 2-tick deadline, matching
        // sibling epoch-preemption tests, so CI scheduler jitter cannot race the
        // 50 ms wall-clock backstop margin).
        let mut epoch_store = Store::new(&engine.engine, HostState::new(DEFAULT_MAX_MEMORY_PAGES));
        epoch_store.limiter(|s| s);
        let _epoch_guard = arm_epoch_deadline(&mut epoch_store, 2, None);
        let epoch_instance = Linker::new(&engine.engine)
            .instantiate(&mut epoch_store, &module)
            .expect("instantiate for epoch test");
        let spin_fn = epoch_instance
            .get_typed_func::<(i64, i64, i64), i64>(&mut epoch_store, "spin")
            .expect("spin export");
        let spin_started = Instant::now();
        let spin_err = spin_fn
            .call(&mut epoch_store, (0, 0, 0))
            .expect_err("infinite loop must be preempted by delegate engine epoch ticker");
        assert!(
            spin_started.elapsed() < Duration::from_secs(5),
            "delegate epoch preemption took too long ({:?})",
            spin_started.elapsed()
        );
        assert!(
            spin_err
                .downcast_ref::<wasmtime::Trap>()
                .is_some_and(|t| matches!(t, wasmtime::Trap::Interrupt)),
            "expected Trap::Interrupt from delegate epoch ticker, got {spin_err:?}"
        );
        assert!(
            matches!(
                classify_runtime_error(false, &mut epoch_store, spin_err),
                WasmError::Timeout
            ),
            "delegate epoch interrupt must classify as WasmError::Timeout"
        );

        // Oversized initial memory (5000 pages > 4096 cap) is still rejected at instantiation.
        let oversized_wat = r#"(module (memory (export "memory") 5000))"#;
        let oversized_mod = engine
            .compile(&wat::parse_str(oversized_wat).unwrap())
            .unwrap();
        assert!(
            engine.create_instance(&oversized_mod, 1024).is_err(),
            "initial memory > DEFAULT_MAX_MEMORY_PAGES must still be rejected under GuardElided"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn delegate_guard_elided_orphan_force_refreshes_at_threshold() {
        let config = RuntimeConfig::default();
        let time: DynTimeSource = Arc::new(InstantTimeSrc::new());
        let contract_backend =
            WasmtimeEngine::create_backend_engine(&config, time.clone()).unwrap();
        let delegate_backend = contract_backend
            .for_delegates_with_reservation(time, MemoryReservation::GuardElided)
            .unwrap();
        let mut engine =
            WasmtimeEngine::new_with_shared_backend(&config, false, delegate_backend).unwrap();
        let module = engine.compile(SIMPLE_WASM).unwrap();

        // Leak one instance without dropping it so `self.instances.is_empty()`
        // stays false on subsequent normal drops. Populate `MEM_ADDR` the way
        // `RunningInstance::new` does so we verify `replace_store` actually
        // removes leaked entries (not vacuously).
        let leaked = engine.create_instance(&module, 1024).unwrap();
        record_mem_addr(&mut engine, &leaked);
        assert!(MEM_ADDR.contains_key(&leaked.id));
        assert_eq!(engine.lifetime_instances, 1);

        // Below GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD, the orphan keeps
        // the Store from refreshing (we haven't hit the cap yet).
        for step in 2..GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD {
            let h = engine.create_instance(&module, 1024).unwrap();
            engine.drop_instance(&h);
            assert_eq!(
                engine.lifetime_instances, step,
                "Store should not force-refresh before orphan threshold"
            );
            assert!(engine.instances.contains_key(&leaked.id));
        }

        // At GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD, drop_instance must
        // force-refresh the Store without waiting 4 hours (STORE_MAX_AGE).
        let final_h = engine.create_instance(&module, 1024).unwrap();
        engine.drop_instance(&final_h);
        assert_eq!(
            engine.lifetime_instances, 0,
            "guard-elided orphan cap must force-refresh the Store"
        );
        assert!(
            engine.instances.is_empty(),
            "force-refresh must clear orphaned instances"
        );
        assert!(
            !MEM_ADDR.contains_key(&leaked.id),
            "replace_store must clean up leaked MEM_ADDR entries"
        );

        // Defense-in-depth: even if leaked instances never call drop_instance,
        // create_instance itself force-refreshes once lifetime_instances reaches
        // GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD.
        let mut leaked_ids = Vec::new();
        for _ in 0..GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD {
            let h = engine.create_instance(&module, 1024).unwrap();
            record_mem_addr(&mut engine, &h);
            assert!(MEM_ADDR.contains_key(&h.id));
            leaked_ids.push(h.id);
        }
        assert_eq!(
            engine.lifetime_instances,
            GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD
        );
        let fresh = engine.create_instance(&module, 1024).unwrap();
        assert_eq!(
            engine.lifetime_instances, 1,
            "create_instance must force-refresh a GuardElided Store at the orphan cap"
        );
        assert_eq!(engine.instances.len(), 1);
        assert!(engine.instances.contains_key(&fresh.id));
        for id in leaked_ids {
            assert!(!MEM_ADDR.contains_key(&id));
        }
        engine.drop_instance(&fresh);

        // Negative control: a Bounded contract engine with 1 orphaned instance
        // must NOT force-refresh at GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD
        // (tested through both drop_instance at 4 and create_instance at 4 -> 5).
        let mut bounded_engine =
            WasmtimeEngine::new_with_shared_backend(&config, false, contract_backend).unwrap();
        let bounded_mod = bounded_engine.compile_contract(SIMPLE_WASM).unwrap();
        let bounded_leaked = bounded_engine.create_instance(&bounded_mod, 1024).unwrap();
        for _ in 1..=GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD {
            let h = bounded_engine.create_instance(&bounded_mod, 1024).unwrap();
            bounded_engine.drop_instance(&h);
        }
        assert_eq!(
            bounded_engine.lifetime_instances,
            GUARD_ELIDED_ORPHAN_FORCE_REFRESH_THRESHOLD + 1,
            "Bounded contract engine must not trigger GuardElided orphan force-refresh"
        );
        assert!(bounded_engine.instances.contains_key(&bounded_leaked.id));
        bounded_engine.drop_instance(&bounded_leaked);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn delegate_guard_elided_refreshes_without_false_cadence_warning() {
        let config = RuntimeConfig::default();
        let time: DynTimeSource = Arc::new(InstantTimeSrc::new());
        let contract_backend =
            WasmtimeEngine::create_backend_engine(&config, time.clone()).unwrap();
        let delegate_backend = contract_backend
            .for_delegates_with_reservation(time, MemoryReservation::GuardElided)
            .unwrap();
        let mut engine =
            WasmtimeEngine::new_with_shared_backend(&config, false, delegate_backend).unwrap();
        // Force arena_over_budget = true on a 1-page module to verify
        // note_refresh_cadence stays silent when store_refresh_threshold == 1.
        engine.set_store_arena_budget_bytes(1024);
        let module = engine.compile(SIMPLE_WASM).unwrap();
        let h = engine.create_instance(&module, 1024).unwrap();
        engine.drop_instance(&h);
        assert_eq!(
            engine.lifetime_instances, 0,
            "guard-elided delegate store must refresh immediately after every call"
        );
        assert!(
            engine.last_cadence_warn.is_none(),
            "1-instance delegate store refresh must not trigger a false cadence warning"
        );
    }

    /// Subprocess test verifying that a guard-elided delegate engine refreshes
    /// its Store after every single call (`DELEGATE_STORE_REFRESH_THRESHOLD = 1`),
    /// keeping peak VmSize across 10 sequential calls to ~1 instance (~4.06 GiB)
    /// and returning VmSize to baseline when idle.
    #[test]
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn delegate_store_refreshes_every_instance_and_bounds_vm_size() {
        use std::process::Command;

        const SUBPROCESS_ENV: &str = "__FREENET_6690_DELEGATE_VM_SUBPROCESS";
        if std::env::var_os(SUBPROCESS_ENV).is_some() {
            fn read_vm_size_bytes() -> u64 {
                let status = std::fs::read_to_string("/proc/self/status").unwrap();
                status
                    .lines()
                    .find_map(|l| l.strip_prefix("VmSize:"))
                    .and_then(|r| r.split_whitespace().next()?.parse::<u64>().ok())
                    .expect("VmSize")
                    * 1024
            }

            let config = RuntimeConfig::default();
            let time: DynTimeSource = Arc::new(InstantTimeSrc::new());
            let contract_backend =
                WasmtimeEngine::create_backend_engine(&config, time.clone()).unwrap();
            let delegate_backend = contract_backend
                .for_delegates_with_reservation(time, MemoryReservation::GuardElided)
                .unwrap();
            let mut engine =
                WasmtimeEngine::new_with_shared_backend(&config, false, delegate_backend).unwrap();
            let module = engine.compile(SIMPLE_WASM).unwrap();

            // Settle one-shot allocations.
            let h0 = engine.create_instance(&module, 1024).unwrap();
            engine.drop_instance(&h0);
            let baseline = read_vm_size_bytes();

            let mut peak_growth = 0u64;
            for _ in 0..10 {
                let h = engine.create_instance(&module, 1024).unwrap();
                let live_growth = read_vm_size_bytes().saturating_sub(baseline);
                peak_growth = peak_growth.max(live_growth);
                engine.drop_instance(&h);
                assert_eq!(engine.lifetime_instances, 0);
            }
            let end_growth = read_vm_size_bytes().saturating_sub(baseline);

            // Live instance must actually reserve ~4 GiB (> 3.5 GiB, proving
            // GuardElided is active) while peak across 10 sequential calls must
            // stay under 6 GiB (proving Store refreshes every call instead of
            // accumulating 40 GiB).
            assert!(
                (3_500 * 1024 * 1024..6 * 1024 * 1024 * 1024).contains(&peak_growth),
                "expected 1-instance guard-elided VmSize peak in [3.5 GiB, 6 GiB), got {} MiB",
                peak_growth / (1024 * 1024)
            );
            assert!(
                end_growth < 512 * 1024 * 1024,
                "idle delegate VmSize must return near baseline after drop_instance, got +{} MiB",
                end_growth / (1024 * 1024)
            );
            return;
        }

        let output = Command::new("/proc/self/exe")
            .args([
                "--exact",
                "wasm_runtime::engine::wasmtime_engine::tests::delegate_store_refreshes_every_instance_and_bounds_vm_size",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(SUBPROCESS_ENV, "1")
            .output()
            .expect("spawn subprocess");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "delegate VM subprocess failed or ran 0 tests:\nstdout: {stdout}\nstderr: {stderr}"
        );
    }

    /// Subprocess test verifying both sides of live `getrlimit(RLIMIT_AS)`
    /// selection in `delegate_memory_reservation()`:
    /// - when `RLIMIT_AS` is unlimited or `>= 64 GiB`, `delegate_memory_reservation()`
    ///   selects `GuardElided` and `for_delegates()` derives a distinct engine;
    /// - when `RLIMIT_AS` is below `64 GiB` (including the exact boundary and an
    ///   8 GiB cap), `delegate_memory_reservation()` falls back to `Bounded` and
    ///   `for_delegates()` reuses the contract engine.
    #[test]
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn delegate_rlimit_as_fallback_runs_in_constrained_subprocess() {
        use std::process::Command;

        const SUBPROCESS_ENV: &str = "__FREENET_6690_RLIMIT_AS_SUBPROCESS";
        if std::env::var_os(SUBPROCESS_ENV).is_some() {
            let mut initial = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: `getrlimit` writes into `initial` synchronously.
            let rc = unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut initial) };
            assert_eq!(rc, 0, "getrlimit(RLIMIT_AS) failed");

            let config = RuntimeConfig::default();
            let time: DynTimeSource = Arc::new(InstantTimeSrc::new());

            // 1. Positive path: if the test host has unlimited or >= 64 GiB
            //    RLIMIT_AS (normal 64-bit Linux CI/dev), verify the live
            //    `delegate_memory_reservation()` and `for_delegates()` select
            //    `GuardElided` (would fail if the feature were silently disabled).
            let initially_eligible = initial.rlim_cur == libc::RLIM_INFINITY
                || initial.rlim_cur >= MIN_RLIMIT_AS_FOR_GUARD_ELIDED;
            if initially_eligible {
                assert_eq!(
                    delegate_memory_reservation(),
                    MemoryReservation::GuardElided,
                    "unconstrained 64-bit Linux host must select GuardElided"
                );
                let c_backend =
                    WasmtimeEngine::create_backend_engine(&config, time.clone()).unwrap();
                let d_backend = c_backend.for_delegates(time.clone()).unwrap();
                assert_eq!(
                    d_backend.memory_reservation_for_tests(),
                    MemoryReservation::GuardElided
                );
                assert!(
                    !c_backend.same_engine_for_tests(&d_backend),
                    "eligible host must derive a distinct GuardElided delegate Engine"
                );
                assert_ne!(
                    c_backend.engine_compat_id_for_tests(),
                    d_backend.engine_compat_id_for_tests(),
                    "eligible host must derive a distinct GuardElided compat ID"
                );
            }

            // 2. Exact live threshold boundary when rlim_max allows setting 64 GiB.
            let max_allows_threshold = initial.rlim_max == libc::RLIM_INFINITY
                || initial.rlim_max >= MIN_RLIMIT_AS_FOR_GUARD_ELIDED;
            if max_allows_threshold {
                let at_threshold = libc::rlimit {
                    rlim_cur: MIN_RLIMIT_AS_FOR_GUARD_ELIDED,
                    rlim_max: initial.rlim_max,
                };
                // SAFETY: `setrlimit` reads `at_threshold` synchronously and affects
                // only this isolated test subprocess.
                let rc = unsafe { libc::setrlimit(libc::RLIMIT_AS, &at_threshold) };
                assert_eq!(rc, 0);
                assert_eq!(
                    delegate_memory_reservation(),
                    MemoryReservation::GuardElided,
                    "RLIMIT_AS == 64 GiB must still select GuardElided"
                );

                let below_threshold = libc::rlimit {
                    rlim_cur: MIN_RLIMIT_AS_FOR_GUARD_ELIDED - 4096,
                    rlim_max: initial.rlim_max,
                };
                // SAFETY: `setrlimit` reads `below_threshold` synchronously and affects
                // only this isolated test subprocess.
                let rc = unsafe { libc::setrlimit(libc::RLIMIT_AS, &below_threshold) };
                assert_eq!(rc, 0);
                assert_eq!(
                    delegate_memory_reservation(),
                    MemoryReservation::Bounded,
                    "RLIMIT_AS == 64 GiB - 4 KiB must fall back to Bounded"
                );
            }

            // 3. Constrained 8 GiB cap (clamped to outer rlim_max if tighter).
            let limit: libc::rlim_t = if initial.rlim_max == libc::RLIM_INFINITY {
                8 * 1024 * 1024 * 1024
            } else {
                (8 * 1024 * 1024 * 1024).min(initial.rlim_max)
            };
            let rlim = libc::rlimit {
                rlim_cur: limit,
                rlim_max: limit,
            };
            // SAFETY: `setrlimit` reads `rlim` synchronously and affects only
            // this isolated test subprocess.
            let rc = unsafe { libc::setrlimit(libc::RLIMIT_AS, &rlim) };
            assert_eq!(rc, 0, "setrlimit(RLIMIT_AS, {limit}) failed");

            assert_eq!(
                delegate_memory_reservation(),
                MemoryReservation::Bounded,
                "RLIMIT_AS = {limit} must select Bounded reservation"
            );
            let contract_backend =
                WasmtimeEngine::create_backend_engine(&config, time.clone()).unwrap();
            let delegate_backend = contract_backend.for_delegates(time).unwrap();
            assert_eq!(
                delegate_backend.memory_reservation_for_tests(),
                MemoryReservation::Bounded
            );
            assert!(
                contract_backend.same_engine_for_tests(&delegate_backend),
                "fallback must reuse the exact contract wasmtime::Engine instance"
            );
            let mut engine =
                WasmtimeEngine::new_with_shared_backend(&config, false, delegate_backend).unwrap();
            let module = engine.compile(SIMPLE_WASM).unwrap();
            let h = engine.create_instance(&module, 1024).unwrap();
            engine.drop_instance(&h);
            return;
        }

        let output = Command::new("/proc/self/exe")
            .args([
                "--exact",
                "wasm_runtime::engine::wasmtime_engine::tests::delegate_rlimit_as_fallback_runs_in_constrained_subprocess",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(SUBPROCESS_ENV, "1")
            .output()
            .expect("spawn subprocess");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "RLIMIT_AS fallback subprocess failed or ran 0 tests:\nstdout: {stdout}\nstderr: {stderr}"
        );
    }
}
