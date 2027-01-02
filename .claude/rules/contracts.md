---
paths:
  - "crates/core/src/contract.rs"
  - "crates/core/src/contract/**"
  - "crates/core/src/wasm_runtime/**"
---

# Contracts Module Rules

## WASM Engine Architecture

### Engine Abstraction (`wasm_runtime/engine/`)

```
WasmEngine trait     → engine.rs          (backend-agnostic interface)
WasmtimeEngine impl  → wasmtime_engine.rs (ONLY file that imports wasmtime::)
Engine type alias    → engine.rs          (selected by feature flag)
```

**Backend Selection:** The `wasmtime-backend` feature must be enabled (it is on by default).

**All `wasmtime::` imports MUST stay in `engine/wasmtime_engine.rs`.**
Other wasm_runtime files use the `Engine` type alias and `WasmEngine` trait.

### Compiling code (`engine/compile_limits.rs`, `engine/compile_verdicts.rs`)

An acceptance rule applies before any compile of contract code, and of delegate
code on hosted nodes only (`Isolation::coarse_check_applies`; other delegates are
installed by the node's own client and are not checked). `compile_coalesced` takes binary
input only (text format is refused as not binary before any conversion), then
`compile_limits::check_module` validates the module with a `wasmparser` walk that
also counts size, functions, locals, control frames and their nesting (an
operator that splits code-generation blocks, such as `table.get` or
`call_indirect`, counts as a frame), branch edges, `br_table` targets,
block-type arity, operand stack height, types, element entries, table entries,
data segments, and operators, and refuses the module as soon as one counter
passes its limit.

Operators are weighted by class: a short list of simple operators (constants,
locals, integer and float arithmetic, comparisons, conversions that cannot trap)
weighs 1; loads, stores, calls, globals, division, trapping float-to-integer
conversion and every SIMD operator weigh 96; every other operator, including any
a later `wasmparser` adds, weighs 2048. The default is the heavy weight, so do
not "fix" a refusal by adding an operator to a lighter list without measuring it
(see `operators_have_the_weight_of_their_class`, and `OPERATOR_MODEL_VERSION`,
which is part of the limits fingerprint). The weighted count is bounded per
function and per module, and so are its products with frames and with locals.

The scan's `wasmparser` is pinned to the version wasmtime compiles with
(`scan_and_engine_use_one_wasmparser`). Compiles run on a pool of at most 4
threads (`compile_threads`), and at most `compile_concurrency()` compiles (a
quarter of the cores, 1 to 4) run at once.

Each compile runs on a throwaway `Engine` built from the backend engine's own
`Config`, and the result is loaded into the backend engine with
`Module::deserialize` (`compile_on_scratch_engine`). Do not compile on the
backend engine directly: wasmtime keeps an engine's compiler contexts, and with
them the register allocator's scratch at the high-water mark of the largest
function compiled, for the engine's whole life, and the backend engines live
as long as the node (150 to 169 MiB pinned after a staging peer's 132
contracts; `compiling_a_module_leaves_no_compiler_scratch_on_the_engine`).

The limits are a network-wide acceptance rule, not a tuning knob: each sits at
least 2x above the largest value over deployed modules
(`engine/reference_shapes.json`, checked by
`reference_module_shapes_stay_inside_every_limit`), and most at 4x. The numeric
value of every limit is pinned by `every_limit_has_its_recorded_value`, so a
node on a build with other limits accepts other code, and a contract already
hosted can become refused after an upgrade. Raising or lowering one is a
rolling-upgrade event.

A refusal is remembered per shared backend engine by `CompileVerdictCache` (keyed
by the code hash, 24 h, time from the node's `TimeSource`, text cut to
`MAX_DIAGNOSTIC_BYTES`), so repeated requests for the same bytes are answered
without scanning. In `RuntimePool` (network and hosted modes), contracts and
delegates use separate `wasmtime::Engine` instances on 64-bit hosts with
sufficient address space (#6690): contracts stay on the 256 MiB / 64 KiB
`Bounded` engine, while the single serialized `PooledDelegateRunner` uses a
4 GiB / 32 MiB `GuardElided` engine with `DELEGATE_STORE_REFRESH_THRESHOLD = 1`.
The two engines share one cloned `wasmtime::Cache` and one `compile_worker`
`MemoryBudget`, have separate `CompileVerdictCache` instances and
`<engine_id>.bin` accepted-modules files, and MUST NEVER share a `ModuleCache`
(using a `Module` compiled by one `Engine` in another `Engine`'s `Store` is
invalid). Only refusals are remembered: a compile failure that is not a
property of the bytes is reported (`WasmError::Compile`), never cached, and never
classified as a bad module. Compile sites call `classify_compile_result`, which
maps a refusal to the permanent `ContractExecError::InvalidModule`. Nothing yet
acts on that class: a hosted contract that is refused after an upgrade keeps
failing its operations (answered from the cache) until demand-ordered eviction
drops it; a code-validity eviction trigger would be a new hosting mechanism and
needs its own design against `hosting-invariants.md`.

Compilation is a separate path from the guest calls below: it runs on the
contract-handling path (a cache miss in `prepare_contract_call` or
`prepare_delegate_call`; the offload to a blocking thread does not free that
path, which waits for the result) and is not covered by the guest wall-clock
backstop. The limits above apply to contract code on every node and to delegate
code on hosted nodes only (other delegates are not checked). They are a coarse
pre-filter and not a cost bound. With `compile-isolation` at its default,
`enforce` (Linux), a hard-capped worker process (CPU time, memory and wall time
limits) judges each module before the node compiles it, and that is what bounds
a module the pre-filter lets through (`compile_worker/caps.rs`).

Compiled contract modules live in one in-memory `ModuleCache` keyed by code hash,
in private anonymous memory that can only be swapped, not dropped. Evict a hosted
contract through `Runtime::remove_evicted_contract`, which drops the module with
the last `.wasm` file of that code. The rollback of a rejected new contract keeps
the module, so that disk admission does not charge its compile-cache entry again on
each retry (`code_compiled`). Modules unused for `MODULE_MAX_IDLE` are dropped
by the ring's periodic cleanup, subscribed or not; the next call reloads them from
the on-disk compile cache, which with compile isolation needs a memory
reservation and so can fail while memory is short. The delegate cache has no
idle eviction.

Adding a limit means adding its field to `ModuleShape`, a case to `limit_cases()`
and a new entry in `engine/reference_shapes.json` for each reference module.

### Delegate contract access (`wasm_runtime/native_api.rs`, `delegate_api.rs`)

```
A delegate reaches contract state through OUTBOUND MESSAGES:
    GetContractRequest / PutContractRequest / UpdateContractRequest /
    SubscribeContractRequest — served by the contract-handling loop through
    the executor's normal path (the state_store chokepoints).
The ONE host-function exception is read-only:
    __frnt__delegate__get_contract_state(_len) — the state THIS NODE already
    holds. ERR_CONTRACT_NOT_FOUND means "not held here", NOT "does not exist".
    It never reaches the network.

A PutContractRequest is stored on the loop, then published by the PUT driver in
a task of its own (operations::put::delegate_put, #6409). The delegate is
answered after the store: Ok means stored here and queued to be published, not
that another node has it. The publish reads the stored state itself. If it fails
it runs again, at once when the stored state has changed (an UPDATE overtook it)
and otherwise a few times with backoff. Every path that answers a delegate PUT
must go through contract::publish_delegate_put; an upsert alone leaves a new
contract on this node only.

There is no "V2" delegate API. freenet-stdlib's DelegateWasmAPIVersion has one
variant (V1). Core used to call delegates that imported contract host
functions "V2"; that split, and the host functions that WROTE contract state
(put/update_contract_state) or subscribed (subscribe_contract), were removed
in #5637.

DO NOT re-add a contract WRITE host function. The removed ones wrote the raw
Storage, bypassing state_store.{store,update}, so every chokepoint side effect
had to be copied by hand, and two omissions reached production (disk-budget
gate #4683, network propagation #5479). Route writes through the message path.
A module importing a removed name fails to instantiate; pinned by
removed_delegate_contract_imports_are_refused_at_instantiation.
```

### Delegate manifests, lifecycle events and capability grants

```
A delegate built against an older stdlib cannot decode an InboundDelegateMsg
variant added later: delivery fails with a decode error (pinned by
a_delegate_without_a_manifest_cannot_decode_lifecycle). So:

NEVER deliver a new inbound message kind to a delegate that did not ask for
it. Ask = its embedded `freenet-manifest` section lists that kind
(DelegateManifest::from_wasm, read at registration). Lifecycle (tag 10) is
delivered only when the manifest lists the kind AND a bound app holds the
user's Background grant; both are re-checked at delivery
(contract::delegate_capabilities::delivery_params).

A client may send a delegate ONLY InboundDelegateMsg::ApplicationMessage.
Every other variant (contract notifications and responses, UserResponse,
DelegateMessage, Lifecycle, WakeupFired) reports something only the node can
know and carries no origin, so a forged one is indistinguishable from a real
one. contract::node_only_inbound is an allowlist (a new variant is refused
until someone decides otherwise), applied at EVERY client entry point:
dispatch_delegate_request (before exclusion or queueing), and
Executor::client_delegate_request for local mode (run_local_node,
Executor::handle_request). Node deliveries build their requests internally and
never pass those entry points; a new client entry point must call it too. The
unchecked Executor::delegate_request / delegate_request_as are
pub(in crate::contract), so code outside `contract` cannot call them directly
(ContractExecutor::execute_delegate_request is also unchecked and must stay
reachable only from the loop's chokepoint). Consequence in local mode: there is
no contract loop, so a delegate's GetContractRequest / RequestUserInput goes
back to the client, which cannot answer it; such a delegate does not continue.

Grants are per app (the web app's ContractInstanceId, attested only for LOCAL
connections) and remembered; the prompt is node-authored (PromptAuthor::Node,
"Freenet asks:") and raised off the contract loop. Unprompted runs
(RunTrigger::Unprompted) of delegates that opted in are budgeted;
delegates without a manifest are untouched.

Inter-delegate messages (SendDelegateMessage) are delivered from EVERY run
kind, including node-started ones (notifications, lifecycle, wake-ups); Ian,
2026-11-20. The receiver sees MessageOrigin::Delegate(caller), which the
runtime attests. The core also sets the delivered DelegateMessage's `sender`
to the caller. Each receiver decides whom to trust; the core does not
protect delegates from each other. Background consent is therefore transitive: a
delegate allowed to run in the background can run any delegate by messaging
it. A client-driven hop carries the originating connection scope, so an
off-host client gets no attested origin through it. Hosted nodes start no
background runs. A hop runs the target's process() (after the target's
pending lane round-trip, if the lane handed one to the loop); the target's
own contract requests are not executed. One reply per hop (per message), no
further chaining: the target's first SendDelegateMessage addressed back to
the caller is queued and delivered to the caller as an inbound DelegateMessage
in a later iteration of its own (carried across a park), with `sender` set by
the core to the target (split_hop_output), so the caller sees
MessageOrigin::Delegate(target) while handling it (next_call), never the
run's WebApp or inherited origin. The target's key travels BESIDE the reply
(PendingReply), never read from the message. A prompt the caller raises
while handling a reply is shown under the run's own app identity. Every
other SendDelegateMessage from the target is dropped, counted and logged
once per iteration, and so is a reply over MAX_HOP_REPLY_BYTES (64 KiB),
past MAX_HOP_REPLY_BYTES_PER_RUN, beyond what the run's remaining iterations
can deliver (checked at enqueue, so the queue never outgrows them), still
waiting when the run ends early, or one the caller fails on (that call's
context is not persisted; secrets it wrote before failing stay written).
Every iteration makes ONE executor call (a batch or one reply) and processes
its output before the next, so a run still makes at most
MAX_CONTRACT_REQUEST_ITERATIONS calls into the caller and holds at most one
call's output at a time. The batch goes first, so replies wait while the
caller's own request chain keeps its batch non-empty; a caller that never
stops issuing requests never receives them, and they are counted as dropped
at the cap. The reply never runs the target again; hops the
caller makes while handling it count against its own cap. From a background run the target's other output is dropped
(counted, one info! per hop), never merged into the caller's output, which
would fan it out to the caller's apps under the caller's name. A background run
attempts at most MAX_UNPROMPTED_HOPS_PER_RUN (16) hops, manifest or not;
refusals are counted and logged once per iteration. Hop time (including a
target lane round-trip the hop runs first) is charged to the caller's duty
budget only for a budgeted (manifest) caller; a manifest-less caller is
bounded by the cap alone, and the target is never charged. Self-hops are
refused for every run kind, counted and logged once per iteration.
Do not reintroduce suppression for background runs (it was the
GHSA-824h-7x5x-wfmf "scope-laundering guard").

Wake-ups (#3972): WakeupFired (tag 9) goes only to a delegate whose manifest
declares `wakeups = [tag = secs]`, under the same two conditions, re-checked at
every fire (wakeup_check; a storage error skips that fire, never ends the schedule). Declared in the manifest ON PURPOSE: a host import
fails instantiation on nodes without it, and a new OutboundDelegateMsg variant
fails decoding of the whole outbound batch on older nodes; an unknown manifest
field is ignored. DO NOT add a run-time request (import or outbound variant)
without solving that. Bounds: effective_wakeups (60 s floor, 4 per delegate),
one pending fire per (delegate, tag), and the SAME duty budget as lifecycle
runs (one budget, not two). Not persisted: re-armed at node start after
refresh_capability_manifests re-reads manifests from stored code (older nodes
stored them without `wakeups`). A parked unprompted run is charged for its
resumed legs too (handle_delegate_resume, #5748).

Parameters of node-started runs (#5616): a run the NODE starts has no caller
to supply the delegate's parameters, and a delegate key is
`BLAKE3(code_hash ‖ params)`, so running with any others runs a different
instance. Lifecycle and wake-up runs take them from the capability record;
contract notifications and inter-delegate hops take them from
`registered_delegate_params` (the store's `.reg` record, key-verified). NEVER
pass `Parameters::from(vec![])` for a node-started run; if the parameters
cannot be established, do not run it (log the reason).

Consent: wake-ups ride the existing Background grant (decided with the work's
brief: "gate on the #5730 Background grant"); an app granted under the older
card text gets periodic runs without a new prompt. Revoking stops them at the
next fire.

Hosted nodes: every delegate run belongs to a user, and the node runs no
delegate on its own. A client request runs under its connection's user; an
inter-delegate hop runs its target under the originating user (secrets and
context, via execute_delegate_hop's user_context), so a delegate that calls
another makes the target run as the same user, as on a normal node. The node
runs no contract notification and no lifecycle or wake-up run (no
capabilities). A delegate's SubscribeContractRequest still succeeds: the
subscription keeps the contract current on the node for the user's reads, but
the delegate is not run for its changes. Two guards: the executor builds and
sends no DelegateNotification on a hosted node
(send_delegate_contract_notifications), and handle_delegate_notification
returns after the registry sweep if one arrives. Routing a run's output to
its own user (route_to_apps_for + Recipients::User, nobody when it has no
user, and only to registrations whose attested app the run serves, see
served_apps) is a backstop on a hosted node, not a live path: no hosted run delivers
to apps today. So a hosted client refused a registration (over
MAX_HOSTED_APPS_PER_DELEGATE, or MAX_APPS_PER_DELEGATE for one user) misses
nothing today; that changes if hosted nodes ever start delegate runs. The
executor refuses an ApplicationMessages run
with no user on a hosted node (is_hosted_run_without_user, logged at warn
once per process, then debug: no client can send one, so it means a node path
forgot the user). NEVER give
a run on a hosted node the node-local secrets, and NEVER start a node-owned
delegate run there; on a node that is not hosted nothing changes. The push
registry stores a user's id, never the user's secret.

Old delegate versions: a re-keyed delegate's OLD key keeps its record, and so
its wake-ups, while any app stays bound to it. Only an unregister by a bound
app from a local connection removes a binding (the record goes with the last
one); a CLI unregister does not. Only a local client may unregister a
delegate at all. An attested app's unregister removes only that app's own
push registrations and binding and answers Ok; only a tokenless local client
removes the delegate itself, clearing every app's registrations. Output of a
node-started run (notification, lifecycle, wake-up) reaches an attested
registration only when the run serves its app (served_apps: the app whose
run created the subscription, Background grant holders, the inherited
origin); tokenless local clients receive all of it. On a hosted node a
user's unregister removes only that user's push registrations (only the
sending app's, if an app sent it), a client without a user token is refused,
and no client can remove the delegate itself: an operator does that by running the
node without hosted mode. Secrets are never removed by an unregister. An app
that re-keys should unregister the old key from its own tab once its
migration is done; that drops its binding, and the record goes once no app
is bound.
```

### WASM Call Modes

All guest entry points, including the allocator export and instance setup
(module start function and `__frnt_set_id`), run under the wall-clock backstop
and panic capture: on a blocking-pool thread (a plain thread on a
`current_thread` runtime), with a host-side panic returned as an `Err`. Each
job is a thread handoff the caller waits for, so a contract call is ONE job:
instance setup, every input buffer and the export. Every guest entry in a job
has its own full budget, for the epoch trap and for the wall-clock backstop.
Export calls share ONE body, `enter_guest` in `engine/wasmtime_engine.rs`.
Nothing should reintroduce a per-entry-point copy, an inline guest call, or a
separate job per step of a contract call.

```
call_contract()           # contracts: setup + input buffers + export
create_instance()         # delegates: module start function + __frnt_set_id
        ↓ both: run_instance_job(), one job
call_3i64()               # delegate process()
initiate_buffer()         # delegate allocator export
        ↓ both: call_typed_blocking(), one job each
execute_wasm_blocking()   # wall-clock backstop + panic capture
```

`call_void` is the one inline entry left, and only a test calls it.

Two consequences for anything touching the delegate path:

- **A delegate guest can outlive its call.** On the wall-clock-timeout path
  `exec_inbound_with_env` returns while the guest is still running, because
  `JoinHandle::abort()` cannot stop a `spawn_blocking` closure that has started.
  Ask "is a guest still running", not "is its env still registered" — those are
  different facts (`native_api::LIVE_DELEGATE_GUESTS`).
- **During `process()`, delegate host functions run on a blocking-pool thread**,
  so they find their env through a thread-local installed on THAT thread by
  `GuestDelegateInstance`, not on the caller's. The allocator export gets no
  `GuestDelegateInstance` (it is called with `delegate_instance: None`), so a
  delegate's allocator cannot reach the delegate host functions. It has no use
  for them.

The pins `every_guest_entry_is_preceded_by_arm_epoch_deadline` and
`blocking_paths_arm_epoch_inside_the_closure` enforce the single-body structure.

## WASM Execution Rules

### WHEN executing contract code

```
ALWAYS:
  - Execute in sandboxed WASM runtime
  - Set memory limits (prevent DoS)
  - Set execution time limits
  - Validate WASM module before execution
  - Clean up RunningInstance via drop_running_instance() after use

NEVER:
  - Execute untrusted code outside sandbox
  - Allow contracts to access filesystem directly
  - Allow contracts to make network calls directly
  - Import wasmtime:: outside engine/wasmtime_engine.rs
```

### WHEN exposing host functions

```
Host functions (callable from WASM):
  - MUST validate all inputs
  - MUST handle panics gracefully
  - MUST NOT leak host memory to guest
  - SHOULD be idempotent where possible
  - Registration: backend-specific in wasmtime_engine.rs
  - Logic implementations: keep in native_api.rs as pub(super) helpers

CRITICAL — Memory pointer refresh (#3248):
  Every func_wrap registration in wasmtime_engine.rs
  MUST call refresh_mem_addr_from_caller(&mut caller) BEFORE
  delegating to native_api. WASM memory.grow can relocate linear memory,
  invalidating the cached base pointer in MEM_ADDR. Without the refresh,
  host functions use a stale pointer and read/write garbage data.

CRITICAL — The instance is the CALLER, never a guest argument:
  MEM_ADDR, CONTRACT_IO and DELEGATE_ENV are process-global maps keyed by
  instance id. A host function resolves its instance from
  HostState::calling_instance, which arm_epoch_deadline records at every
  guest entry; refresh_mem_addr_from_caller returns it. The id parameter
  that some host functions still take is part of the guest ABI and is
  IGNORED (`_guest_id`). Never key a lookup by a guest-supplied id.
  Delegate functions go through delegate_caller(&mut caller), which also
  refuses a CURRENT_DELEGATE_INSTANCE that is not the calling instance.

Pattern (registration in wasmtime_engine.rs):
  linker.func_wrap("namespace", "name",
      |mut caller: Caller<'_, HostState>, _guest_id: i64, ptr: i64, len: i32| {
          let id = refresh_mem_addr_from_caller(&mut caller);
          native_api::module::host_function(id, ptr, len)
      },
  )

Pattern (logic in native_api.rs):
  pub(super) fn host_function(id: i64, ptr: i64, len: i32) -> i64 {
      // Copy the bounds with mem_bounds(id); never hold a MEM_ADDR Ref
      // across I/O or other slow work (#6881)
      // Validate args
      // Execute in controlled manner
      // Return result (not host memory pointer)
  }
```

## State Management Rules

### WHEN storing contract state

```
USE: StateStore trait
Backends: redb (default), sqlite

Operations (StateStore methods):
  - get(key) → WrappedState
  - store(key, state, params) → Result
  - update(key, state) → Result
  - delete(key) → Result

MUST:
  - Handle missing state gracefully (new contract)
  - Validate state before storing
  - Log state changes for debugging
```

Contract parameters are bounded by `MAX_PARAMETERS_SIZE` (256 KiB,
`wasm_runtime/state_store.rs`) for contracts NEW to the node only; parameters
already stored are always accepted, so legacy contracts keep working. Raising
or lowering it is a network-wide acceptance change: older nodes do not enforce
it, so treat a change like the compile limits above (a rolling-upgrade event).
Parameters are charged to the hosting disk tracker with the state.

### WHEN updating contract state

```
1. Load current state
2. Execute contract with delta
3. Validate new state (contract's validate_state function)
4. Store new state
5. Emit BroadcastStateChange if changed (omitted for fresh `PutOrigin::GetCacheWrite`
   installs whose committed bytes match the fetched GET payload and for which
   `!ring.contract_in_use(&key)` at commit time; overwrites/merges of already-hosted
   state, subscribed contracts, and `PutOrigin::UpdateAutoFetch` still broadcast)

A NEW path that starts a write (sends PutQuery/UpdateQuery, or upserts directly)
must register its broadcast coverage first: `OpManager::register_local_write`,
and `keep()` the guard if the state changed. Without it the fan-out can take a
concurrent relayed update's covered list and skip peers that never got the write.
A path that changes state but emits nothing calls `broadcast_coverage.no_fan_out`.

If validation fails:
  → Reject update
  → Return error to caller
  → Do NOT store invalid state
```

### WHEN a contract declares `__frnt__update_validates`

```
Contract exports may include the optional function
`__frnt__update_validates` with type `() -> i32`. The node never calls it;
the export (name and type) is the declaration, read from the compiled
module's export table. A missing export, or one of another type, means the
contract does not opt in and the rules above apply unchanged.

The contract promises: update_state returns Err unless its output would pass
its own validate_state, and it treats every UpdateData variant, including a
full State, as untrusted input.

For an opting-in contract, and only for a key that already has a stored state:
  - the incoming full state is not validated before update_state
  - the result of update_state is not validated again
  - incoming bytes equal to the stored bytes are NoChange without validation
  - an update_state error on a full state is returned as is (no
    validate_state of the stored state, no replacement with the incoming state)

Before honouring the declaration for a key, the node validates that key's
stored state once per (key, stored-state hash) per process
(StoredStateVerified, shared by the pool). The check runs with no related
contracts. If it does not return Valid, the full validation path applies for
that call, including the corrupted-state replacement. The check assumes the
contract's validate_state depends only on the state and parameters. The state
that update_state merges into must hash to the verified hash; otherwise the
full path applies.

A fresh store (no stored state for the key) is always validated in full.
```

### WHEN merging states

```
Contracts may receive concurrent updates.
State merging rules:
  - Contract defines merge semantics
  - Merge MUST be commutative: merge(a, b) == merge(b, a)
  - Merge MUST be associative: merge(merge(a, b), c) == merge(a, merge(b, c))
  - For `UpdateData::State` inputs, re-applying the same incoming state MUST
    settle: update_state(update_state(S, State(X)), State(X)) should equal
    update_state(S, State(X)), and where it does not (a contract with bounded
    retention can change once), the results must reconcile to a fixpoint.
    Enforced at runtime via TWO in-peer detectors: the sampled re-apply probe
    (`Executor::maybe_probe_idempotency`, 1/32 of merges whose batch is a
    single full `State`; rule in `contract::executor::runtime::reapply_probe`:
    a content change on re-apply is a strict associativity failure on
    (S, X, X), so it flags only when the conformance verifier's heal step
    (`conformance::verifier::associativity_heals`) shows the groupings do not
    converge, a re-delivered input keeps moving the state, or reconciliation
    revisits a state; bounded to `REAPPLY_PROBE_MAX_CALLS` contract calls and
    `REAPPLY_PROBE_TIME_BUDGET`, and inconclusive past either) and the
    deterministic identical-input probe
    (`Executor::probe_identical_input_idempotency`): when an incoming
    full-State payload is byte-identical to the stored state,
    `update_state(S, State(S))` must reach a FIXPOINT, so a cooldown-bounded
    re-apply sequence (up to `IDENTITY_PROBE_MAX_APPLIES` = 3 merges) whose
    byte MULTISET keeps changing on EVERY step is deterministic proof (first
    identical re-push after each cooldown flags — no sampling). A contract
    that CANONICALIZES a raw state once (e.g. normalizing a fresh-PUT-
    installed state on its first merge) and then stabilizes is NOT flagged.
    Both detectors flag a violation only when the CONTENT changed (a
    counter/timestamp/signature churned, an entry was added/removed),
    including the fixed-size byte-churn shape of the #4251 incident.
    A re-apply that only REORDERS the same bytes ends either probe without a
    flag, because a correct contract with non-canonical serialization
    (HashMap/HashSet iteration order) re-serializes the same logical state in
    a different byte order (the #4295 false-positive case). Caveat for the
    sampled probe: only its first re-apply comparison tolerates reordering.
    Once the content has changed, the heal step compares states in exact
    bytes, as the verifier does, so a contract whose encoding depends on
    argument order and that also fails strict associativity can be flagged
    for byte order alone. Violators get flagged in
    `Ring::broken_invariants`. Since #6190 the flag is DIAGNOSTIC ONLY (INFO
    log, `freenet.contract.broken_invariant.detections` counter,
    `broken_invariant_flagged` telemetry event): it must not gate a commit,
    a broadcast or an egress path, and a source pin
    (`broken_flag_gates_no_commit_broadcast_or_egress`) fails if one comes
    back. The load a non-settling merge causes is bounded instead, for every
    contract alike, by the per-contract merge budget on the broadcast receive
    path (`ring::contract_merge_budget`). The flag is TTL-bounded
    (`BROKEN_INVARIANT_TTL`, swept by the Ring reaper), which now bounds how
    often a contract is re-probed and re-reported; a
    genuine violation is re-detected after expiry (deterministically by the
    identical-input probe when the echo re-pushes a payload this node has not
    already recorded as merged). A re-push of a payload the node already
    merged is skipped before the executor by the applied-payload record
    (`ring::applied_payloads`, for up to 15 minutes after it was recorded),
    so it no longer reaches either probe. In the common case the stored state
    came from a changing merge of the same full-state payload, which recorded
    it, so the next identical re-push is skipped before the probe. The
    identical-input probe still runs only when the stored state arrived by a
    path that does not record (initial install, corrupted-state recovery) or
    by a different payload with the same bytes; otherwise, for 15 minutes the
    skip replaces it. When the record's precondition holds and when it does
    not is in that module's "Precondition" section. For a
    contract that replays a fixed set of payloads, that skip is a defence
    alongside the merge budget: such contracts are flagged less often, and a lower
    broken-flag count does NOT mean fewer broken contracts. There is deliberately NO
    automatic escalation to the contract ban list: a durable ban needs an
    aging/recovery story first (see PR #4902 review). Residual
    false-negative: a content change that coincidentally preserves the
    exact byte multiset evades detection (far narrower than a size-only
    check). See `ring::broken_invariants`, issue #4251 / PR #4279, and the
    #4295 soundness/TTL fix.
    Note: this invariant is NOT enforced for `UpdateData::Delta` inputs
    (CmRDT-style "increment by X" deltas legitimately violate it) or
    `UpdateData::RelatedState` (a cross-contract hint, not a CRDT op).

    **Settled: deltas must be idempotent.** Ian ruled on 2026-11-06
    (recorded in https://github.com/freenet/freenet-core/issues/5906#issuecomment-6677346389).
    Freenet delivery is at-least-once, so an "increment by X" delta that
    double-applies when redelivered is a contract bug under this transport,
    whatever its standing as a CRDT in the abstract (the RFC #5320 position;
    issue #4320 §1 makes the same argument). The runtime probe above still
    exempts deltas: it is a storm detector for full-state merges, not the
    statement of the law. The offline verifier
    (`crate::conformance::ConformanceProperty::DeltaIdempotence`) checks
    deltas and reports them at `Severity::Diagnostic`. That severity is not
    a judgment that non-idempotent deltas are acceptable; it stays because
    nodes act on no conformance verdict (next paragraph).

    **Nodes do not remove contracts for breaking a merge law.** Removal was
    the RFC #5320 plan and is superseded:
    https://github.com/freenet/freenet-core/issues/5906#issuecomment-6677346389.
    Verifier, `fdev verify-merge` and shadow-mode results are diagnostics
    recorded locally. Instead, nodes decline work a contract with a lawful
    merge never needs: a payload already merged into the node's current
    state is not merged again (`ring::applied_payloads`). The removal
    code was deleted. `conformance::policy::FindingClass` still separates
    persistent findings from report-only ones for the shadow counts and
    `fdev`'s evidence files; it decides nothing on the network.
  - Invalid merges should return error, not panic
```

## Contract Handler Rules

### WHEN processing contract events

```
ContractHandlerEvent variants:
  - PutQuery: Store new contract
  - GetQuery: Retrieve contract state
  - UpdateQuery: Apply state delta
  - RegisterSubscriberListener: Set up update notifications

Each MUST:
  - Validate inputs
  - Execute in bounded time
  - Return appropriate response variant
```

### WHEN handling executor callbacks

```
Contracts can request network operations via host functions.
These return via callback channel.

Pattern:
  1. Contract calls host function (e.g., get_related_contract)
  2. Host queues network operation
  3. Callback channel receives result
  4. Resume contract execution with result
```

## RuntimePool Rules

### WHEN using the executor pool

```
RuntimePool manages worker threads for WASM execution.

MUST:
  - Limit concurrent executions (prevent resource exhaustion)
  - Queue excess requests
  - Handle worker panics gracefully
  - Clean up resources on shutdown
```

### WHEN contract execution times out

```
→ Terminate WASM execution
→ Return timeout error to caller
→ Do NOT retry automatically
→ Log for debugging (may indicate DoS attempt)
```

## Related Contracts Rules (Depth=1)

### Design decisions

```
- Depth = 1 ONLY: A contract may request related contracts via
  RequestRelated(ids). Those related contracts may NOT request
  their own related contracts (no recursive resolution).

- One round only: validate_state is called, if it returns
  RequestRelated(ids), we fetch those contracts and re-call
  validate_state exactly once. If it returns RequestRelated again,
  that's an error. Contracts must declare ALL dependencies in one call.

- Limits: MAX_RELATED_CONTRACTS_PER_REQUEST = 10,
  RELATED_FETCH_TIMEOUT = 10s. Self-reference is rejected.
  Empty RequestRelated is rejected.

- Network inbound upsert: Related contracts are fetched locally
  first; on a local miss the bridged path now escalates to a
  network GET via `start_sub_op_get` when `op_manager` is wired
  (production `Executor<Runtime>`). Mock executors and local-only
  test harnesses still surface MissingRelated synchronously
  because they have `op_manager == None`. The previous version
  was local-only with the rationale that "the sending node
  already validated at depth=1, so this is acceptable" — but in
  practice the receiving node was often a *first-time* observer of
  the related contract (e.g. a fresh cross-node UPDATE delivery
  where the recipient has never seen the sender's AFT record),
  and the local-only path forced wasted ResyncRequest round trips
  on every send. The escalation is bounded by RELATED_FETCH_TIMEOUT.
  See PR #4006 / freenet/mail#80.

- Off-loop deferral (#4391): there are now TWO entry points into the
  bridged upsert.
  * The NON-deferrable path (`upsert_contract_state`) keeps the INLINE
    `start_sub_op_get` escalation described above — it awaits the
    network GET in place, bounded by RELATED_FETCH_TIMEOUT.
    Used by direct callers, and as a FALLBACK only: the delegate path
    reaches it when there is no parking context (direct unit-test calls)
    or when a park was refused at a cap (node-wide, or one hosted user's
    share). Falling back means
    accepting the loop stall the deferral exists to remove, which is the
    deliberate trade at that cap — losing a user's prompt or a delegate's
    write would be worse. Exception: a hosted user's PROMPT is answered as
    unanswered instead, since the loop it would hold is every user's.
  * DELEGATE-DRIVEN PUTs AND UPDATEs USE THE DEFERRABLE PATH (#5544).
    They used to be listed above as non-deferrable, and were: the delegate
    arms called `upsert_contract_state` directly, so a related-contract
    miss awaited a network GET on the serial loop for up to
    RELATED_FETCH_TIMEOUT. That was one of the two stalls #5544 removes.
    Past `MAX_DEFERRED_UPSERTS_PER_PARK` the excess REFUSES with
    `MissingRelated` rather than falling back inline, because nothing caps
    how many upserts one `process()` may emit.
  * The DEFERRABLE path (`upsert_contract_state_deferrable`, used by the
    serial `contract_handling` loop) resolves related contracts
    LOCAL-ONLY first. On a local miss it does NOT await the network GET
    inline — it returns `UpsertOutcome::DeferRelated(missing)`, and the
    loop off-loads the fetch to a background task and re-enqueues a
    continuation (`contract.rs::maybe_defer_upsert` /
    `handle_deferred_resume`). This keeps the single-threaded loop from
    stalling on the 10s fetch while other contracts' events (including
    cached GETs) drain. WASM validate/store still runs serially on the
    loop; only the network WAIT moves off-loop. The off-loop waiter
    delivers EXACTLY ONE resume via an RAII `ResumeGuard` (Drop delivers a
    MissingRelated resume if the task is dropped before sending), so every
    deferral terminates with exactly one client answer.
    There is NO per-contract ordering/blocking: a GET/UPDATE for a contract
    whose PUT is mid-deferral runs immediately in normal fair-queue order and
    may observe the pre-deferral state — this reordering is intended (the
    per-contract-FIFO machinery was removed in #4391 round 5). The deferring
    op's own response is still delivered only on commit (its responder is
    parked by `deferral_id`), and the resume re-reads CURRENT state, so
    concurrent same-key deferrals reconcile via the contract's CRDT merge
    exactly as two concurrent same-key UPDATEs would — no lost update.

  * RELAYED PUT vs RELAYED UPDATE needing related state. Both fetch only
    what THIS node resolves (its store, or its own sub-op GET) and neither
    applies a peer-supplied related map to validation. They differ in
    shape: a relayed UPDATE defers on the node's own fetch and applies the
    result in place (`maybe_defer_upsert` with no `put_origin`), because it has
    no downstream forward to protect and a contract already hosted here. The
    fetch is a peer's demand unless a local client is subscribed to the
    contract (`FetchDemand::for_parent`), so a full node may decline it. A
    relayed PUT refuses the deferral (`PutOrigin::RelayedPutStore`): the
    hop skips its first store and forwards at once, keeping only the key;
    after the downstream reports success it starts one ordinary GET of the
    contract (`RelayPutTerminusStore::get_after_success`). At the chain's
    end, and wherever such a hop would answer as the storer (a lost
    forward, an overloaded or wrong-key next hop), it fetches and stores
    synchronously before answering, and answers a retryable cause if it
    cannot. Every
    related-contract fetch for other work, deferral or hop, draws on one
    node-wide cap (`contract/related_fetch.rs`): a per-source share
    (IPv4 address / IPv6 /64) for fetches caused by a peer's PUT, a
    reserve (`LOCAL_RESERVE`) only the node's own client's PUT/UPDATE may
    use, one GET per related id shared by concurrent callers, and a slot
    held until its GET ends. A deferral does not know which peer caused it,
    so it counts as unattributed unless the event ran on the client lane.
    A related contract this node has banned is refused before it takes a
    fetch slot (`refuse_if_banned`, also on the inline path): the node does not
    serve its own GET for a banned contract, so the fetch could not succeed.
    Do not move that check into `start_sub_op_get`: its repair callers are
    not gated on purpose.
```

### WHEN a contract's validate_state returns RequestRelated

```
The fetch_related_for_validation helper handles this:
  1. Reject empty request, self-reference, >10 contracts
  2. Dedup requested IDs
  3. Try the local store first (lookup_key + state_store.get); on
     miss, escalate via fetch_related_via_network → start_sub_op_get
     when op_manager is wired (production Executor<Runtime>).
     op_manager == None paths (mock executors, local-only test
     harnesses) surface MissingRelated synchronously as before.
     In network mode, caller-supplied related states are never used
     for validation, whether they came from a peer or from this node's
     own client: the first validate_state call sees an empty map, and
     the states for the second call come only from the local store or
     this node's own fetch (`resolve_related_verified`). A fetched
     state is a store re-read: the sub-op GET stores the contract
     before it answers, and an id absent from the store after a
     successful fetch is MissingRelated. (OperationMode::Local, the
     `fetch_related_for_validation_network` helper in contract_ops.rs,
     has no peers and still validates with the map its caller passes.)
  4. Re-call validate_state with populated RelatedContracts
  5. If second call returns RequestRelated → error (depth>1)

The network-mode helper is used in:
  - bridged_upsert_contract_state (new PUT validation)
  - bridged_upsert_contract_state (post-merge validation)
  - replay_queued_ops (queued UPDATEs replayed after initialization;
    deferring mode, so related state not held locally drops the
    operation with a warning)
and the Local-mode helper (`fetch_related_for_validation_network`) in:
  - perform_contract_put (existing contract merge validation)
  - get_updated_state (post-update validation)
  - verify_and_store_contract (depth=1 simplified)

The same local-then-network fetch is also performed when
`update_state` (not validate_state) returns
`UpdateModification::requires(missing)`. The bridged-upsert path
walks each id, fetches local-or-network via fetch_related_via_network,
appends RelatedState entries to the update slice, and re-attempts
the merge. Depth-1 limit applies to both branches (a second
RequestRelated/requires after the retry is rejected). See
PR #4006 / #4008 / freenet/mail#80.

Corrupted-state recovery (a failed merge of a full incoming state) replaces
the stored state only on a definite verdict from `classify_local_for_recovery`:
`Invalid` (including a guest-side `validate_state` error on the stored bytes).
Related state for that check is resolved from the local store only and never
fetched. An unresolved `RequestRelated`, a malformed request, a depth>1 request,
or a host timeout / scheduler overload is `Unknown`, and the merge error is
returned without replacing anything.
```

### Abuse prevention

```
- Circular deps: Impossible at depth=1 (A needs B, but B doesn't exist yet)
- Iterative expansion: Blocked by one-round rule
- Amplification: Bounded by 10 contracts × 50MB state limit
- Self-reference: Explicitly checked and rejected
- Repeated PUTs: After first PUT, related contracts cached locally
```

## Error Handling

### WHEN contract execution fails

```
ContractError types:
  - ValidationError: State doesn't pass contract's validation
  - ExecutionError: WASM execution failed
  - StorageError: Backend storage issue
  - TimeoutError: Execution exceeded time limit

Handling:
  - Log error with context
  - Return error to caller (don't panic)
  - Clean up any partial state
```

### WHEN WASM traps (panics)

```
→ Catch trap in host
→ Convert to ContractError::ExecutionError
→ Return to caller
→ Do NOT propagate panic to main thread
```

## Testing Checklist

```
□ Test contract validation (valid and invalid states)
□ Test state merging (commutativity, associativity, idempotency on State inputs)
□ Test execution timeout handling
□ Test related contract fetching
□ Test concurrent contract updates
□ Test WASM memory limits
□ Test host function input validation
```

## Common Patterns

### Execute Contract

```rust
let executor = RuntimePool::new(config, op_sender, op_manager, pool_size).await?;

let result = executor.execute(
    contract_key,
    ExecutionParams { state, delta, related },
).await?;

match result {
    ExecutionResult::Success { new_state } => ...,
    ExecutionResult::ValidationFailed { reason } => ...,
    ExecutionResult::Error { error } => ...,
}
```

### Contract Handler Channel

```rust
// Send query
ch_outbound.send_to_handler(ContractHandlerEvent::GetQuery {
    instance_id,
    return_contract_code: true,
}).await?;

// Receive response
let response = ch_inbound.recv_from_sender().await?;
match response {
    ContractHandlerEvent::GetResponse { key, response } => ...,
    _ => return Err(unexpected_response_error()),
}
```

## Pitfalls to Avoid

```
DON'T: Trust contract-provided data without validation
WHY: Contracts run untrusted code
VALIDATE: All inputs and outputs

DON'T: Execute contracts on main async runtime
WHY: WASM execution blocks; can deadlock event loop
USE: RuntimePool with dedicated threads

DON'T: Store partial/invalid state
WHY: Corrupts contract state, breaks invariants
VALIDATE: Before every store operation

DON'T: Allow unbounded related contract chains
WHY: DoS via deep dependency graphs
LIMIT: Maximum depth and total contracts fetched
```

## Contract-loop time accounting

All contract validate/update/summarize work, and delegate runs, execute on the
single `contract_handling` loop. Within a priority tier the fair queue
(`contract/fair_queue.rs`) shares the loop's wall time between keys, so every
path that runs contract or delegate WASM on the loop must charge the time it
took to the right key:

- a popped event: `charge_last_popped`, right after `handle_contract_event`;
- a resumed deferral: through `run_charged_resume` (`charge_resumed`);
- a delegate notification, park resume or delegate-lane unit: through
  `run_charged_delegate_notification` / `run_charged_delegate_resume` /
  `run_charged_lane_unit` (`charge_delegate`, in the tier the delegate's
  requests are admitted at unless the caller knows the request's tier).
  These paths run ahead of `pop`, capped by count per iteration, so the
  charge does not slow them; it delays the delegate's later queued requests.
  Notification debt grows with the delegate's notification rate and delays
  only that delegate's later client requests. This is accepted because the
  notification paths are capped by count per iteration.

Lifecycle runs are bounded by their own per-iteration limit and are not
charged; an export resume runs no contract or delegate code. A new on-loop path must be charged the same way; the pin
`the_loop_charges_each_events_handling_time_to_the_fair_queue` finds every
function that reaches an executor contract or delegate entry point (stopping
at the charging helpers, so a wrapper around one is fine) and fails if the
loop calls one without a charging helper. It does not see calls through a
macro, a `use ... as` alias or a function pointer.

## Documentation

- Handler: `crates/core/src/contract/handler.rs`
- Executor: `crates/core/src/contract/executor.rs`
- Runtime: `crates/core/src/wasm_runtime.rs`
- Storage: `crates/core/src/contract/storages.rs`
