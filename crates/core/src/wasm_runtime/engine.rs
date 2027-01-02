//! WASM engine abstraction layer.
//!
//! This module defines the [`WasmEngine`] trait that abstracts over WASM
//! runtimes. All WASM-runtime-specific code lives behind this trait, keeping
//! the rest of the codebase runtime-agnostic.
//!
//! # Architecture
//!
//! - [`WasmEngine`] trait: defines lifecycle, compilation, memory, and execution operations
//! - [`WasmtimeEngine`]: the wasmtime-based backend
//! - [`InstanceHandle`]: opaque handle to a live WASM instance
//! - [`WasmError`]: unified error type for all WASM operations
//!
//! # Execution Modes
//!
//! The engine provides two calling conventions, both synchronous at the trait level:
//!
//! - **Delegate execution** (`call_3i64`): Used for delegate `process()` calls.
//!   Offloads synchronous Wasmtime `TypedFunc::call` onto a blocking thread with
//!   the epoch deadline, wall-clock backstop, and panic capture.
//!
//! - **Contract execution** (`call_contract`): instance setup, the input buffers
//!   and the export, as ONE job on a blocking thread, with the same safeguards.

#[cfg(not(feature = "wasmtime-backend"))]
compile_error!("The wasmtime-backend feature must be enabled.");

pub(crate) mod compile_limits;
mod compile_verdicts;
pub(crate) mod compile_worker;
#[cfg(feature = "wasmtime-backend")]
mod wasmtime_engine;

#[cfg(all(test, feature = "wasmtime-backend"))]
pub(crate) use wasmtime_engine::{MemoryReservation, delegate_memory_reservation};
/// Retired-instance bytes ONE wasmtime Store may hold before it is refreshed, for
/// a host with `total_ram` bytes and `pool_size` executors. Re-exported so
/// executors can size each Store against the node's memory profile and
/// `contract::executor::declared_cache_ceiling` can sum the same function.
#[cfg(feature = "wasmtime-backend")]
pub(crate) use wasmtime_engine::{STORE_ARENA_FALLBACK_TOTAL_RAM_BYTES, store_arena_budget_for};

/// Retired-instance bytes the node's ONE delegate executor's Store may hold
/// before it is refreshed (`contract::executor::runtime::pool::
/// PooledDelegateRunner`). Fixed and small rather than a share of the
/// RAM-scaled contract envelope (`store_arena_budget_for`): delegate modules
/// are small (a River chat-delegate signing call is ~1.4 ms of WASM), and
/// taking a share would have shrunk every contract executor's arena, halving
/// it on a one-worker host. Summed separately in
/// `contract::executor::declared_cache_ceiling`.
pub(crate) const DELEGATE_STORE_ARENA_BYTES: usize = 16 * 1024 * 1024;

use freenet_stdlib::prelude::{ContractInstanceId, WrappedState};

use super::contract::ContractInstanceRecord;
use super::runtime::RuntimeConfig;
use super::{ContractError, RuntimeResult};

/// Default maximum memory limit in WASM pages (64 KiB each).
/// 4096 pages = 256 MiB.
///
/// This limit is enforced by the engine's ResourceLimiter.
pub(crate) const DEFAULT_MAX_MEMORY_PAGES: u32 = 4096;

/// WASM page size in bytes (64 KiB).
pub(crate) const WASM_PAGE_SIZE: usize = 65536;

/// Export a contract defines, with type `() -> i32`, to declare that its
/// `update_state` validates its own input and output.
pub(crate) const UPDATE_VALIDATES_EXPORT: &str = "__frnt__update_validates";

/// Opaque handle to a live WASM instance managed by the engine.
///
/// Instances are created via [`WasmEngine::create_instance`] and must be
/// explicitly dropped via [`WasmEngine::drop_instance`] to clean up resources.
pub(crate) struct InstanceHandle {
    pub(super) id: i64,
}

/// One argument of a contract export, owned so the blocking job that writes it
/// into guest memory can hold it. A state is shared, not copied.
pub(crate) enum ContractInput {
    Bytes(Vec<u8>),
    State(WrappedState),
}

impl AsRef<[u8]> for ContractInput {
    fn as_ref(&self) -> &[u8] {
        match self {
            ContractInput::Bytes(bytes) => bytes,
            ContractInput::State(state) => state.as_ref(),
        }
    }
}

impl From<Vec<u8>> for ContractInput {
    fn from(bytes: Vec<u8>) -> Self {
        ContractInput::Bytes(bytes)
    }
}

/// A contract export that has run. The instance stays live so the caller can
/// read the result out of its memory, and must then be released with
/// [`WasmEngine::drop_instance`].
pub(crate) struct ContractCall {
    pub(super) handle: InstanceHandle,
    /// What the export returned, or why it, an allocator call or an input
    /// buffer before it failed.
    pub(super) result: RuntimeResult<i64>,
    pub(super) _record: ContractInstanceRecord,
}

/// Unified error type for WASM engine operations.
///
/// Backend implementations map their native errors into these categories.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WasmError {
    /// Module compilation failed (syntax error, unsupported features).
    #[error("compile: {0}")]
    Compile(String),

    /// The module was refused before compilation because its shape is outside
    /// the limits in `compile_limits`. A property of the module bytes, so
    /// permanent for that module.
    #[error("compile refused: {0}")]
    CompileRefused(#[from] compile_limits::CompileRefusal),

    /// Requested export not found in the WASM module.
    #[error("export not found: {0}")]
    Export(String),

    /// Instance creation failed (import resolution, memory allocation).
    #[error("instantiation: {0}")]
    Instantiation(String),

    /// Memory operation failed (grow, access).
    #[error("memory: {0}")]
    Memory(String),

    /// WASM execution failed (trap, stack overflow).
    #[error("runtime: {0}")]
    Runtime(String),

    /// Metering exhausted — the contract ran out of gas.
    #[error("out of gas")]
    OutOfGas,

    /// WASM execution exceeded the configured time limit.
    #[error("execution timeout")]
    Timeout,

    /// The execution never ran because it sat queued on a saturated blocking
    /// pool past the wall-clock deadline (#4864 round-6). Distinct from
    /// [`WasmError::Timeout`]: the guest never started, so this is a transient
    /// load condition, NOT a contract-intrinsic timeout, and callers treat it
    /// like queue-full backpressure (no per-contract quarantine).
    #[error("scheduler overloaded")]
    SchedulerOverloaded,

    /// Catch-all for backend-specific errors.
    #[error(transparent)]
    Other(anyhow::Error),
}

/// Abstraction over a WASM runtime engine.
///
/// Implementors manage the full lifecycle of WASM modules and instances:
/// compilation, instantiation, memory management, and function execution.
pub(crate) trait WasmEngine: Send {
    /// Compiled module type, cached in LRU caches by the runtime.
    type Module: Clone + Send;

    // -- Lifecycle --

    /// Create a new engine instance with the given configuration.
    ///
    /// `host_mem` controls whether a shared host memory is allocated
    /// (used when running delegates that share memory with the host).
    fn new(config: &RuntimeConfig, host_mem: bool) -> Result<Self, ContractError>
    where
        Self: Sized;

    /// Returns true if the engine is in a healthy state and can execute WASM.
    fn is_healthy(&self) -> bool;

    /// Replace the Store arena byte budget this engine was built with (see
    /// `DELEGATE_STORE_ARENA_BYTES`).
    fn set_store_arena_budget_bytes(&mut self, bytes: u64);

    // -- Compilation --

    /// Compile WASM bytecode into an executable module.
    ///
    /// May run the compile on a blocking thread (see
    /// `RuntimeConfig::offload_compilation`) so it does not occupy a tokio
    /// worker. The call is synchronous from the caller's perspective
    /// regardless: the contract-handling loop still waits for the result, so
    /// the cost of one compile is bounded by the acceptance rule in
    /// `compile_limits` (checked before any compile), not by the offload.
    fn compile(&mut self, code: &[u8]) -> Result<Self::Module, WasmError>;

    /// [`WasmEngine::compile`] for contract code. With
    /// the compile worker on, this is the entry that always goes through it;
    /// delegate code goes through it only on hosted nodes.
    fn compile_contract(&mut self, code: &[u8]) -> Result<Self::Module, WasmError> {
        self.compile(code)
    }

    /// Approximate compiled byte size of a module, used to bound the module
    /// cache by total compiled bytes rather than entry count. Measured once at
    /// insert time by the runtime so the value is amortized across all later
    /// cache hits for that module.
    fn module_compiled_size(&self, module: &Self::Module) -> usize;

    /// Whether the module declares `__frnt__update_validates` with the exact
    /// type `() -> i32`. Presence of the export is the whole declaration; the
    /// host never calls it. Read from the module's export table (a hash
    /// lookup), so it costs nothing per call and lives and dies with the
    /// cached module. A missing export or one of another type is `false`.
    fn module_declares_update_validates(&self, module: &Self::Module) -> bool;

    // -- Instance lifecycle --

    /// Create a WASM instance from a compiled module.
    ///
    /// Sets up imports, calls `__frnt_set_id`, records memory address,
    /// and ensures sufficient memory for `req_bytes`.
    ///
    /// The instance id is NOT a parameter: it is issued by
    /// `native_api::next_instance_id` and returned in the [`InstanceHandle`].
    /// Instance ids key the process-global `MEM_ADDR` / `DELEGATE_ENV` /
    /// `CONTRACT_IO` maps, so a caller-chosen id could collide with a LIVE
    /// instance belonging to another engine in the same process and make
    /// [`Self::drop_instance`] evict that instance's entry (#4213 / #5023).
    ///
    /// Any future backend implementing this trait MUST allocate the same way;
    /// `create_instance_allocates_its_own_instance_id` in the wasmtime backend
    /// pins that for the one implementation that exists today.
    fn create_instance(
        &mut self,
        module: &Self::Module,
        req_bytes: usize,
    ) -> Result<InstanceHandle, WasmError>;

    /// Instantiate `module`, write `inputs` into buffers its allocator returns,
    /// and call `export` with them, all as ONE blocking job: every job is a
    /// thread handoff the caller waits for.
    ///
    /// Each guest entry (start function, `__frnt_set_id`, every allocator call,
    /// the export) has its own full time budget. `Err` means there is no
    /// instance to release: setup failed, or the job timed out or panicked and
    /// the engine replaced its store.
    fn call_contract(
        &mut self,
        module: &Self::Module,
        contract: ContractInstanceId,
        export: &'static str,
        req_bytes: usize,
        inputs: Vec<ContractInput>,
    ) -> RuntimeResult<ContractCall>;

    /// Clean up a WASM instance and remove its MEM_ADDR entry.
    fn drop_instance(&mut self, handle: &InstanceHandle);

    // -- Memory --

    /// Get `(data_ptr, data_size)` of the instance's linear memory.
    fn memory_info(&mut self, handle: &InstanceHandle) -> Result<(*const u8, usize), WasmError>;

    /// Call `__frnt__initiate_buffer(size)` to allocate a WASM-side buffer.
    fn initiate_buffer(&mut self, handle: &InstanceHandle, size: u32) -> Result<i64, WasmError>;

    // -- Synchronous WASM function calls --
    // Used for delegate process() calls where thread-local state is needed.

    /// Call a WASM function `name() -> ()` synchronously (no args, no return).
    /// Test-only: production guest entries must go through `execute_wasm_blocking`.
    #[cfg(test)]
    fn call_void(&mut self, handle: &InstanceHandle, name: &str) -> Result<(), WasmError>;

    /// Call a WASM function `name(a, b, c) -> i64` synchronously.
    fn call_3i64(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        a: i64,
        b: i64,
        c: i64,
    ) -> Result<i64, WasmError>;

    // -- Blocking WASM function calls with timeout --
    // Test-only: a contract operation is one `call_contract`. These enter one
    // export of an existing instance, through the same guest-entry code.

    /// Call a WASM function `name(a, b) -> i64` on a blocking thread with timeout.
    ///
    /// Uses `spawn_blocking` (tokio) or `std::thread::spawn` (no runtime).
    /// Returns `WasmError::Timeout` if execution exceeds `max_execution_seconds`.
    #[cfg(test)]
    fn call_2i64_blocking(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        a: i64,
        b: i64,
    ) -> Result<i64, WasmError>;

    /// Call a WASM function `name(a, b, c) -> i64` on a blocking thread with timeout.
    #[cfg(test)]
    fn call_3i64_blocking(
        &mut self,
        handle: &InstanceHandle,
        name: &'static str,
        a: i64,
        b: i64,
        c: i64,
    ) -> Result<i64, WasmError>;
}

// Backend selection via type alias — no generics leak outside wasm_runtime/
#[cfg(feature = "wasmtime-backend")]
pub(crate) type Engine = wasmtime_engine::WasmtimeEngine;

/// The underlying backend engine type shared across executors that share a
/// `ModuleCache`.
///
/// All contract executors in a `RuntimePool` share one `BackendEngine`
/// (`Bounded`), and the pool's dedicated `PooledDelegateRunner` owns a separate
/// `BackendEngine` (`GuardElided` on eligible 64-bit hosts) with an isolated
/// `ModuleCache` (#6690). Any executors sharing a `ModuleCache` MUST share the
/// same `BackendEngine` because compiled modules store references to the
/// compiling engine's internal data structures.
#[cfg(feature = "wasmtime-backend")]
pub(crate) type BackendEngine = wasmtime_engine::SharedBackend;
