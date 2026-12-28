# Contract Execution Architecture

## Overview

Freenet executes untrusted WASM contracts in a sandboxed environment. Contracts define shared state and update logic, while delegates provide private computation for users.

## WASM Runtime Backend

Freenet uses Wasmtime as its WASM runtime backend, enabled via the `wasmtime-backend` feature (on by default).

```bash
cargo build  # wasmtime-backend is enabled by default
```

**Compiler:** Cranelift (optimizing compiler). `--wasm-backend pulley` compiles
to bytecode that wasmtime interprets instead. Pulley is the default on iOS, which
gives apps no executable memory, and on 32-bit ARM and x86, which Cranelift does
not support. On iOS and Android wasmtime installs no signal handlers, because the
app owns them, so compiled code checks memory bounds itself.

**Characteristics:**
- **Memory-efficient:** Frees compiled code when modules are dropped
- Compact code generation from Cranelift
- On-demand instance allocation
- Expected: <200 MB for 20-30 contracts

## Security Considerations

### Untrusted Code Execution

The backend is designed for executing untrusted WASM code:

**WebAssembly Sandbox:**
- Inaccessible call stack (prevents stack-smashing)
- Memory isolation with bounds checking
- Type-checked control transfers
- Restricted I/O (explicit imports/exports only)

**Wasmtime Defense-in-Depth:**
- Explicit bounds checks with Spectre guards (`select_spectre_guard`) on every
  contract memory access (contracts keep a 256 MiB reservation so guard-page
  elimination is disabled)
- Hardware guard-page bounds checking on delegates (on 64-bit hosts with
  sufficient `RLIMIT_AS`, the single serialized delegate executor uses
  wasmtime's 4 GiB reservation + 32 MiB pre/post guards with a 1-instance Store
  refresh threshold; accesses past accessible length trap on `PROT_NONE` /
  `PAGE_NOACCESS` pages, while offsets > 32 MiB and bulk memory ops keep
  explicit bounds checks with `select_spectre_guard`, including
  GHSA-2w65-gj86-pqc2 in wasmtime 48.0.11)
- Stack overflow guard pages
- Memory zeroing between instantiations
- Written in Rust (memory safety guarantees)

### Cranelift Compiler Security

**Why Cranelift is Safe for Untrusted Code:**

Cranelift is explicitly hardened for compiling untrusted WASM modules:

1. **No undefined behavior in IR** (by design)
2. **Designed to avoid pathological compilation times**
   - Avoids input-length-bounded recursion
   - The node does not rely on this alone: a module is checked against an
     acceptance rule before any compile (see "Acceptance rule" below)
3. **Security-first optimizations**
   - Consciously avoids riskier optimization techniques
   - Abstractions prevent bugs and enforce invariants
4. **Production-vetted** for untrusted code:
   - Fastly Compute@Edge (serverless at scale)
   - Firefox SpiderMonkey WASM baseline compiler
   - Shopify Functions

**References:**
- [Security and Correctness in Wasmtime](https://bytecodealliance.org/articles/security-and-correctness-in-wasmtime)
- [Fastly's Cranelift Security Vetting](https://www.fastly.com/blog/how-we-vetted-cranelift-for-secure-sandboxing-in-compute-edge)
- [Wasmtime Security Documentation](https://docs.wasmtime.dev/security.html)

### Compiler Optimization Level

**Current choice: `OptLevel::Speed`** (wasmtime's default, since #6688)

```rust
wasmtime_config.cranelift_opt_level(OptLevel::Speed);
```

From February to December 2026 the node used `OptLevel::None` (#2966) to keep
the compiler small for untrusted code. Measured on wasmtime 48 (#6688, x86-64
only), `Speed` took the River chat delegate's 200-member update notification
from 542-595 ms to 446-453 ms of CPU, produces 9-18% less machine code (so the
module and compile caches hold more modules), and costs 3-16% more compile CPU
on deployed modules, with lower peak compile memory. Synthetic modules shaped
against the compile limits cost up to about 25% more compile CPU at `Speed`
(less where the optimizer folds code), and the costliest stayed at 11 s against
the compile worker's 30 s cap. The module
docs of `engine/wasmtime_engine.rs` have the full figures.

Security: of the Cranelift advisories reviewed in #6688 (to wasmtime 48.0.11),
all but one were in IR construction, instruction selection, register allocation
or code emission, which run at every opt level. The one tied to an optimization
pass (GHSA-pv4f-cfmc-gph7, LICM) affected fuel accounting only; it is fixed in
48.0.11, and fuel is off by default (preemption uses epoch interruption). This
is a judgement from the advisory record, not a proof.

The 256 MiB linear-memory reservation (#3990) is kept for contracts although it
forces an explicit bounds check on every memory access: removing the checks
needs a 4 GiB reservation per instance, and a contract Store keeps the
reservations of up to `STORE_REFRESH_THRESHOLD` (500) instances (fewer when
instances hold much memory, since a Store is also refreshed at a byte bound),
which would be up to about 2 TiB of address space per Store across up to 16
contract Stores.

32-bit targets (ARMv7 Android) have 2 to 4 GiB of address space in all, so a
Store there is refreshed after every instance and the default pool is two
executors. That keeps the contract and delegate reservations near 768 MiB.

Delegates run on a single serialized executor (`PooledDelegateRunner`) in
network and hosted modes, so on 64-bit hosts (all 64-bit Windows and macOS
hosts, and other 64-bit Unix hosts whose `RLIMIT_AS` is unlimited or at least
64 GiB), the delegate executor uses a separate `Engine` with wasmtime's
default 4 GiB reservation + 32 MiB pre/post guard (`4.0625 GiB` VA per instance,
zero physical/swap/overcommit charge) paired with a 1-instance Store refresh
threshold (`DELEGATE_STORE_REFRESH_THRESHOLD = 1`, #6690). Peak delegate VA is
4.06 GiB active and 0 GiB idle (8.12 GiB transiently during a single
overlapping wall-clock timeout handoff with a live epoch ticker, < 1.6% of a
39-bit ARM64 kernel's 512 GiB VA; repeated timeouts under hung blocking host
I/O or a dead epoch ticker can hold additional abandoned Stores until their
blocking threads unwind). Single-executor local mode (`freenet local`,
`Executor::from_config_local`) shares one `Bounded` (256 MiB / 64 KiB) engine
between contracts and delegates and does not enable the 4 GiB reservation.
Measured on x86-64 (wasmtime 48.0.11, `OptLevel::Speed`), this saves ~29% guest
CPU on River's 200-member chat delegate notification (446-453 ms -> 316-318 ms,
#6688), ~24% delegate compile CPU, and ~22% compiled delegate code size
(3.16 MiB -> 2.48 MiB). On 32-bit hosts, Unix variants without `RLIMIT_AS`
(such as OpenBSD), non-macOS Unix containers with `RLIMIT_AS < 64 GiB`, or when
the delegate compile-worker startup probe fails on Linux, delegates fail closed
to the 256 MiB / 64 KiB contract engine. Both engines share one cloned
`wasmtime::Cache` and one compile-worker `MemoryBudget`.

### Acceptance rule

Before any compile of contract code (and of delegate code on a hosted node;
other delegates are installed by the node's own client and are not checked),
`engine/compile_limits.rs` validates the module with a
`wasmparser` walk that counts its size, functions, locals, control frames,
branch edges and other quantities, and refuses it as soon as a counter passes
its limit. The same walk accepts only the WebAssembly 2.0 feature set, and the
engine is configured with that set. A refusal is permanent for those bytes and
is remembered (`engine/compile_verdicts.rs`). Each limit sits well above the
largest value measured over the contracts and delegates on the network, so the
limits are a network-wide acceptance rule: a change to one is a rolling-upgrade
event. The walk is a coarse pre-filter and not a cost bound: it keeps out
modules whose shape is far outside anything real, and is loose enough never to
refuse a real artifact. A single compile still runs on the contract-handling
path. With `compile-isolation` at its default, `enforce` (Linux), a
hard-capped worker process (CPU time, memory and wall time limits) judges each
module first, and that is what bounds the cost of a module the walk lets
through. It needs a service memory limit of at least about 2.35 to 2.78 GiB,
depending on active compile threads (~2.49 GiB on standard 2-core service
units), or none;
under a smaller limit the node compiles without the bound and reports itself
degraded: the `compile_isolation_degraded` gauge in either case; under the
default, one warning in the log; when the operator chose the mode, an error
once a minute and a status page banner. A `config.toml`
holds the key only when the operator chose a mode, so a later default applies
to everyone else; a saved `off` from a release before config format 2, when
`off` was the default, is read as unset. A mode set through
`FREENET_COMPILE_ISOLATION` or `--compile-isolation` is written to config.toml
and counts as a choice from then on, so that node does not follow a later
default change until the key is removed.

## Memory Management

### On-Demand Instance Allocation

Uses wasmtime's on-demand allocation: each instance gets its own mmap'd memory
region, allocated at instantiation. For contracts, the per-instance reservation
is bounded to `DEFAULT_MAX_MEMORY_PAGES * WASM_PAGE_SIZE` (256 MiB) instead of
wasmtime's 4 GiB default, with a single wasm page (64 KiB) guard region,
keeping virtual memory manageable on 39-bit ARM64 and low-RAM hosts across up
to 16 contract Stores (#3986). The single serialized delegate executor uses a
separate 4 GiB / 32 MiB guard-elided `Engine` with a 1-instance Store refresh
threshold on 64-bit hosts with sufficient `RLIMIT_AS` (#6690), falling back to
256 MiB / 64 KiB otherwise. In both configurations, the `ResourceLimiter` on
`HostState` is the source of truth for the accessible-memory cap: it rejects
any `memory.grow` past `DEFAULT_MAX_MEMORY_PAGES` (256 MiB), including the
implicit grow-from-zero at instantiation. See
`crates/core/src/wasm_runtime/engine/wasmtime_engine.rs` for the configuration.

### Compact Code Generation (Cranelift)

Generates efficient machine code with low per-contract footprint.

### Proper Memory Cleanup

Wasmtime frees compiled code when modules are dropped, so memory is
properly reclaimed.

The compiler's own working memory is a separate matter: wasmtime keeps an
engine's Cranelift contexts, and the register allocator's scratch at the
high-water mark of the largest function compiled, for as long as the engine
lives. The node's engines live as long as the node, so the node compiles each
module on a short-lived engine with the same configuration and loads the
result into its own engine (`compile_on_scratch_engine` in
`crates/core/src/wasm_runtime/engine/wasmtime_engine.rs`). Compiling on the
long-lived engine directly pinned 150 to 169 MiB after a staging peer's 132
contracts.

**Expected Footprint:**
- User peers (20-30 contracts): <200 MB
- Gateway (50-100 contracts): <500 MB
- Memory is reclaimed when contracts are removed

### Memory Tests

Tests verify proper memory behavior:

```rust
#[test]
fn test_module_drop_frees_memory() {
    // Compile multiple modules and drop them
    for _ in 0..10 {
        let module = Module::new(&engine, SIMPLE_WASM).unwrap();
        drop(module);
    }
    // Wasmtime properly frees memory on drop
}

#[test]
#[ignore] // Run manually to observe memory behavior
fn test_memory_leak_comparison() {
    // Compile 100 modules, drop them, observe memory
    // Memory should return to baseline
}
```

`compiling_a_module_leaves_no_compiler_scratch_on_the_engine` checks the
compiler side: after a large module is compiled and dropped, the process heap
is back where it was, on both the contract and the delegate engine.

## Resource Limits

### Memory Limits

Three layers of memory protection:

1. **Config-level** (pooling strategy)
   ```rust
   pooling.max_memory_size(256 * 1024 * 1024); // 256 MiB per instance
   ```

2. **ResourceLimiter trait** (runtime enforcement)
   ```rust
   impl ResourceLimiter for HostState {
       fn memory_growing(&mut self, current: usize, desired: usize, _maximum: Option<usize>)
           -> anyhow::Result<bool>
       {
           Ok(desired <= self.memory_limit_bytes)
       }
   }
   ```

3. **Stack limits**
   ```rust
   wasmtime_config.max_wasm_stack(8 * 1024 * 1024); // 8 MiB
   ```

### Execution Limits

**Fuel-based metering:**
```rust
wasmtime_config.consume_fuel(true);
store.set_fuel(max_fuel);  // Computed from max_execution_seconds
```

**Timeout protection:**
- Contract calls: `call_*_blocking()` with timeout
- Delegate calls: Synchronous (bounded by fuel)
- Prevents infinite loops and DoS

## Host Functions

Contracts/delegates call into the host via registered functions:

### Namespaces

| Namespace | Purpose |
|-----------|---------|
| `freenet_log` | Logging |
| `freenet_rand` | RNG |
| `freenet_time` | UTC timestamp (**delegates only; deprecated for contracts**, see below) |
| `freenet_contract_io` | Buffer fill for contract/delegate I/O |
| `freenet_delegate_ctx` | Delegate state |
| `freenet_delegate_secrets` | Secret storage |
| `freenet_delegate_contracts` | Read-only lookup of contract state this node holds (`__frnt__delegate__get_contract_state`, `_len`); no writes, see below |
| `freenet_delegate_management` | Delegate creation from a delegate |

These are the names the linker registers
(`crates/core/src/wasm_runtime/engine/wasmtime_engine.rs`); import resolution is
byte-exact, so a name that differs from this table by one character is a name no
module can import.

### Contracts must not read the host clock

**A contract must not call `freenet_time::__frnt__time__utc_now`.** Doing so is
deprecated as of this release. In a future release the call will **trap**: the
contract still loads, but any actual call to the clock fails that operation with
a diagnosable error (issue #5465). Delegates are unaffected and may keep using
it.

Trapping is per-*call*, which is why it was chosen over refusing to load the
module. A contract that imports the symbol but never reaches it on a live path
keeps working and does not need to be rebuilt or re-keyed — and since a
contract's address is a function of its code and parameters, a re-key would mean
link rot for a web container rather than a republish.

#### Why

A contract's `update_state` is required to be a function of its inputs. That is
not a style preference, it is the reason replicas converge: two peers given the
same updates in any order have to arrive at the same state, and the merge laws
(`freenet::conformance`) are the statement of that requirement. A merge that
reads the wall clock is not a function of its inputs, so those laws are not
merely violated by such a contract; they are not well-formed statements about
it. Two peers whose clocks differ by eleven minutes can produce different states
from the same delta, and neither of them is wrong.

This is not hypothetical. Among the deployed contracts measured for issue #5465,
11 do not merely *reject* future-dated entries but silently **prune** them
inside `update_state`, so the resulting state is a function of the evaluating
peer's clock. That is the exact defect class contract conformance exists to
detect, produced by the capability rather than prevented by it.

The clock is not fixable by feeding the contract the operation's timestamp
instead. Every measured use is "reject if a signed timestamp is later than now
plus K", and an originator-supplied `now` is attacker-controlled: set it high
and the check passes. Determinism and trustworthiness are in direct conflict for
this check, and these contracts need the trustworthy one, which means it does
not belong inside the merge at all.

#### What to do instead

**Carry a client-signed timestamp in the state, and have the contract enforce
only monotonicity.** The timestamp becomes part of the signed payload rather
than something the contract reads from its host, so every peer evaluating the
same update sees the same value and reaches the same state.

`freenet-weather` is the worked example: `BeaconState.timestamp_ms` is signed by
the client, and the contract's only check is `new > current`. There is no clock
call anywhere in it.

For the two shapes that show up in practice:

- **Anti-grief on a per-author log** (the common case): cap the log by count, or
  key it on a monotonic counter. A client-supplied timestamp is an untrusted
  hint for ordering and ranking; it should not be an eviction key.
- **Capability expiry** (rare, and the genuinely hard one): there is no clean
  in-contract substitute, because the party asserting the time is the party
  being checked. The available shapes are sequence numbers plus a revocation
  record, or enforcing expiry outside the contract.

#### How to check a contract

- `fdev verify-merge --wasm contract.wasm --state s1.bin --state s2.bin` reports
  a `host_clock_import` **code diagnostic** when the module imports the clock.
  It is a diagnostic, not a violation: it does not fail the command today, and
  it is never grounds for removing a contract from the network.
- A node logs a `WARN` naming the contract key the first time it loads a
  clock-reading contract on a given release and contract store (persisted via a
  per-store `.host_clock_warned` marker; subsequent restarts of the same release
  downgrade repeats to `DEBUG`, while new contracts and new releases still warn
  once).

Both answers come from the same detector
(`freenet::conformance::host_clock::imports_host_clock`), so the
developer-facing answer and the node-facing answer cannot disagree.

Both are **import**-level: a module that imports the function without calling it
is reported too. That superset is deliberate and it is what makes the phasing
safe. The warning fires on any import; the later trap fires on any actual call;
a call cannot happen without the import, so nothing traps that was not warned
about first. No call-graph analysis is involved at either stage, and in
particular the check is not scoped to a subset of the entry points — a clock
read reached from `validate_state` makes two peers disagree about whether an
update is *acceptable*, which is a convergence problem of a different shape
rather than a non-problem, and the census behind #5465 found `validate_state` to
be the most common route of all.

#### Delegates are unaffected

A delegate holds private per-node state, is never replicated, and has no merge
laws, so reading the clock in one raises no convergence question at all. A
deployed delegate does exactly this to do hourly rate limiting, and that is
fine.

The namespace stays registered for both, and an earlier version of this plan
that required splitting the contract and delegate linkers has been dropped. That
split was only needed to enforce the rule at *import resolution*, which happens
when the module is instantiated — a point at which the engine has no
contract-vs-delegate parameter to consult. Enforcing at the *call* moves the
decision to where the host already knows which instance is calling, so one
linker still serves both.

### Delegate contract access

Delegates reach contract state through outbound messages (`GetContractRequest`,
`PutContractRequest`, `UpdateContractRequest`, `SubscribeContractRequest`),
which the contract-handling loop serves through the executor's normal path.
The one exception is a read-only host function pair,
`__frnt__delegate__get_contract_state` / `..._len`, which returns the state
this node already holds and never reaches the network.

There is no separate "V2" delegate API. Host functions that wrote contract
state directly were removed in #5637: they bypassed the executor's state-store
chokepoints, so their side effects had to be copied by hand, and two copies
were missed in production (#4683, #5479).

## Synchronous Execution

### Wasmtime Synchronous Configuration

Wasmtime's `async` feature (`wasmtime-fiber`) is compiled out so Stores do not allocate 16 MiB fiber stacks or perform per-call fiber switches. All host functions use synchronous `Linker::func_wrap`, and guest entries use synchronous `Linker::instantiate` and `TypedFunc::call` directly inside `execute_wasm_blocking` / `execute_wasm_blocking_within`.

`WASM_STACK_SIZE` is set to `512 KiB` (Wasmtime's default), preserving at least `1.5 MiB` of native OS stack headroom on `2 MiB` `spawn_blocking` / `wasm-exec` threads so recursive untrusted WASM hits Wasmtime's software stack check (`Trap::StackOverflow`) instead of the OS guard page.

### Blocking Execution

Contract operations use `spawn_blocking` with timeout:

```rust
fn execute_wasm_blocking<F>(f: F, max_execution_seconds: f64) -> BlockingResult
where F: FnOnce() -> WasmResult + Send + 'static
{
    // 1. Spawn blocking task (tokio or std::thread); the job sends its
    //    result over a capacity-1 channel when it finishes
    // 2. Wait on that channel with recv_timeout (inside one block_in_place on
    //    a multi-thread runtime), waking on completion or at a wall bound
    // 3. At a bound: QueuedTimeout if the job never started (queue bound =
    //    budget), Timeout if it ran past its guest bound (the epoch-trap
    //    window plus a margin, so the epoch trap normally wins)
    // 4. Store is moved into/out of blocking context
}
```

**Rationale:**
- Contract execution can take seconds (state updates, validation)
- Must not block async runtime
- Timeout protects against DoS

## Backend Selection

### Compile-Time Feature Flag

The `wasmtime-backend` feature must be enabled:

```rust
#[cfg(not(feature = "wasmtime-backend"))]
compile_error!("The wasmtime-backend feature must be enabled.");
```

### Type Aliases

Backend-agnostic code uses type aliases:

```rust
#[cfg(feature = "wasmtime-backend")]
pub(crate) type Engine = wasmtime_engine::WasmtimeEngine;
```

All wasm_runtime code outside `engine/` uses these aliases via the `WasmEngine` trait.

### WasmEngine Trait

Backend-agnostic interface:

```rust
pub(crate) trait WasmEngine: Send {
    type Module: Clone + Send;

    // Lifecycle
    fn new(config: &RuntimeConfig, host_mem: bool) -> Result<Self, ContractError>;
    fn is_healthy(&self) -> bool;

    // Compilation
    fn compile(&mut self, code: &[u8]) -> Result<Self::Module, WasmError>;

    // Instance lifecycle
    fn create_instance(...) -> Result<InstanceHandle, WasmError>;
    fn drop_instance(&mut self, handle: &InstanceHandle);

    // Memory access
    fn memory_info(&mut self, handle: &InstanceHandle) -> Result<(*const u8, usize), WasmError>;
    fn initiate_buffer(&mut self, handle: &InstanceHandle, size: u32) -> Result<i64, WasmError>;

    // Execution
    fn call_void(&mut self, handle: &InstanceHandle, name: &str) -> Result<(), WasmError>;
    fn call_3i64(&mut self, ...) -> Result<i64, WasmError>;
    fn call_2i64_blocking(&mut self, ...) -> Result<i64, WasmError>;
    fn call_3i64_blocking(&mut self, ...) -> Result<i64, WasmError>;
}
```

## Future Improvements

### Security

1. **Move compiles off the contract-handling path**
   - A compile of an accepted module still blocks that path while it runs

### Memory

1. **Dynamic pooling configuration**
   - Adjust pool size based on contract count
   - Shrink pool when idle

2. **Memory pressure monitoring**
   - Track RSS, compiled code size
   - Evict cached modules under pressure
   - Metrics for memory efficiency

3. **Memory benchmarks**
   - Automated memory profiling tests
   - Regression detection

## References

**Wasmtime Documentation:**
- [Security](https://docs.wasmtime.dev/security.html)
- [API Docs](https://docs.rs/wasmtime/27.0.0/wasmtime/)

**Bytecode Alliance:**
- [Security and Correctness in Wasmtime](https://bytecodealliance.org/articles/security-and-correctness-in-wasmtime)
- [Wasmtime and Cranelift in 2023](https://bytecodealliance.org/articles/wasmtime-and-cranelift-in-2023)

**Production Use Cases:**
- [Fastly's Cranelift Vetting](https://www.fastly.com/blog/how-we-vetted-cranelift-for-secure-sandboxing-in-compute-edge)
