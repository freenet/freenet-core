//! Handling of contracts and delegates, including storage, execution, caching, etc.
//!
//! Internally uses the wasm_runtime module to execute contract and/or delegate instructions.

use std::sync::Arc;

use either::Either;
use freenet_stdlib::prelude::*;

#[cfg(test)]
mod capability_loop_tests;
pub(crate) mod delegate_app_registry;
pub(crate) mod delegate_capabilities;
mod delegate_lane;
mod delegate_park;
mod delegate_restore;
pub(crate) mod executor;
mod fair_queue;
#[cfg(all(test, feature = "wasmtime-backend", feature = "redb"))]
mod wakeup_wasm_tests;
pub(crate) use delegate_lane::routing_counts as delegate_lane_routing_counts;
pub(crate) use fair_queue::Priority;
/// Fair-queue occupancy for the status snapshot (#4917). Re-exported rather
/// than widening `fair_queue` itself, which is otherwise private to this
/// module.
pub(crate) use fair_queue::{
    BACKLOG_WARN_DEPTH as FAIR_QUEUE_BACKLOG_WARN_DEPTH, FairQueueStats,
    global_stats as fair_queue_stats,
};
mod handler;
pub(crate) mod related_fetch;
mod state_size_metrics;
pub mod storages;
pub(crate) mod user_input;

#[cfg(test)]
pub(crate) use executor::declared_cache_ceiling;
pub(crate) use executor::{
    ContractExecutor, ExecutorTransactionStream, ExportBusy, MAX_CREATED_DELEGATES_PER_NODE,
    MAX_DELEGATE_CREATION_DEPTH, MAX_DELEGATE_CREATIONS_PER_CALL,
    SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE, UpsertOutcome, UpsertResult, mock_runtime::MockRuntime,
};

// Re-export CRDT emulation functions for testing
pub use executor::mock_runtime::{
    clear_crdt_contracts, disable_stale_state_echo, is_crdt_contract, register_crdt_contract,
};
pub(crate) use handler::{
    BundleKeyKind, ClientResponsesReceiver, ClientResponsesSender, ContractHandler,
    ContractHandlerChannel, ContractHandlerEvent, ImportBundle, ImportTargetScope,
    NetworkContractHandler, PutOrigin, RedactedToken, SenderHalve, SessionMessage,
    StashedResponder, StoreResponse, UpdateInput, WaitingResolution, WaitingTransaction,
    client_responses_channel, contract_handler_channel,
    in_memory::{
        MemoryContractHandler, MockWasmContractHandler, MockWasmHandlerBuilder,
        SimulationContractHandler, SimulationHandlerBuilder,
    },
};

pub use executor::{ContractQueueFull, Executor, ExecutorError, OperationMode};
pub use handler::reset_event_id_counter;
#[cfg(test)]
pub(crate) use handler::{CLIENT_RESPONSES_CAPACITY, CONTROL_CHANNEL_CAPACITY};
pub(crate) use handler::{Lane, RELAY_CHANNEL_CAPACITY, fill_queue_router_snapshot, lane_refusals};
pub(crate) use state_size_metrics::{
    StateSizeRejectionStage, record_state_size_rejection, state_size_rejection_snapshot,
};

use freenet_stdlib::client_api::DelegateRequest;
use tracing::Instrument;

use self::executor::DelegateNotificationReceiver;
use self::user_input::{CallerIdentity, UserInputPrompter};
use crate::config::GlobalExecutor;
use crate::wasm_runtime::UserSecretContext;

/// Maximum iterations when handling contract requests to prevent infinite loops.
///
/// # What this bounds, and what it does NOT
///
/// It bounds one delegate ROUND-TRIP, including across parks: `#5544 S1`
/// carries the count in `delegate_park::Continuation`, so a delegate that emits
/// `RequestUserInput` on every re-entry can no longer loop park -> resume ->
/// park without limit.
///
/// It is deliberately NOT carried across a contract NOTIFICATION. A
/// notification is genuinely a new invocation — driven by a contract changing
/// rather than by this delegate continuing — so resetting there is correct.
///
/// That leaves a real, separate gap, tracked as `#5558`: a delegate is notified
/// of its OWN writes (`send_delegate_contract_notifications` takes no
/// originating-delegate parameter), so a delegate that answers a notification by
/// writing the same contract loops unbounded and broadcasts every round, with
/// this cap reset each time. **Neither bound subsumes the other**, and nothing
/// here closes `#5558` — do not read this cap as covering the notification path.
const MAX_CONTRACT_REQUEST_ITERATIONS: usize = 100;

/// Most inter-delegate hops one UNPROMPTED run (a contract notification, a
/// queued notification, a lifecycle event or a wake-up) may ATTEMPT, across all
/// of its iterations and parks. Further `SendDelegateMessage`s in that run are
/// refused, counted and logged.
///
/// It counts attempts, not deliveries: a hop that is then dropped (target
/// parked or mid-round-trip, target params unavailable, delivery error) uses up
/// one, as does a hop that first runs the target's pending lane round-trip
/// (that counts as one hop). Messages refused at this cap and self-hops (refused
/// before the cap check) do not.
///
/// Why a separate bound: an iteration that only emits `SendDelegateMessage`
/// re-enters the caller with no input, and the unprompted budget
/// (`admit_unprompted_ops`) charges GET/PUT/UPDATE/SUBSCRIBE only and applies
/// only to delegates with a manifest. Without this, one notification (which
/// any peer can cause with an UPDATE) could drive up to
/// `MAX_CONTRACT_REQUEST_ITERATIONS` x `MAX_OUTBOUND_MSGS_PER_RUN` target
/// `process()` calls on the serial contract loop. This applies to every
/// delegate, with or without a manifest.
///
/// Why 16: the motivating background use (a chat delegate asking a key-vault
/// delegate to sign during a secret rotation) needs a handful of hops per run;
/// 16 leaves room for several while bounding a run's extra `process()` calls
/// well below the iteration cap. Client-driven runs are not capped here (a
/// client paces them).
const MAX_UNPROMPTED_HOPS_PER_RUN: usize = 16;

/// Largest payload, in bytes, of one reply a hop's target sends back to its
/// caller (`split_hop_output`). A larger reply is dropped and counted.
///
/// Why a separate bound: the runtime caps one `process()` call's output at
/// `MAX_OUTBOUND_BYTES_PER_RUN` (128 MiB). Before replies existed a target's
/// output was dropped or handed on right after each hop; a reply is instead
/// RETAINED until the caller's next iteration (and across a park), and is
/// then handed into the caller's WASM memory, where a reply near the runtime
/// cap could fail the caller's whole `process()` call and lose the other
/// responses in its batch.
///
/// Why 64 KiB: the motivating reply is a signature from a key-vault delegate,
/// tens to hundreds of bytes. 64 KiB leaves room for a certificate chain or a
/// small encrypted blob, and anything larger belongs in a contract the caller
/// can GET rather than in a reply.
const MAX_HOP_REPLY_BYTES: usize = 64 * 1024;

/// Most reply payload bytes one delegate run, across all its iterations and
/// parks, accepts from its hops' targets. Further replies are dropped and
/// counted.
///
/// Sized at `MAX_UNPROMPTED_HOPS_PER_RUN` maximal replies (1 MiB), so an
/// unprompted run is never limited by this before it reaches its hop cap. A
/// client run, which the hop cap does not bound, is bounded by this instead.
///
/// The NUMBER of replies is bounded separately, because a reply may be empty
/// and this byte bound then does not limit it. Each reply is delivered in an
/// iteration of its own (`next_call`), so at enqueue a reply is dropped and
/// counted once the queue already holds as many replies as the run has
/// iterations left: the queue never holds more than
/// `MAX_CONTRACT_REQUEST_ITERATIONS` replies, and none it cannot deliver.
///
/// An iteration makes exactly one executor call, whose output is processed
/// before the next call. So a run makes at most
/// `MAX_CONTRACT_REQUEST_ITERATIONS` calls into the delegate and holds at
/// most one call's output (the runtime's per-call budget) at a time, plus a
/// reply queue bounded as above: at most that many replies, and at most this
/// many payload bytes.
const MAX_HOP_REPLY_BYTES_PER_RUN: usize = MAX_UNPROMPTED_HOPS_PER_RUN * MAX_HOP_REPLY_BYTES;

/// Maximum delegate notifications to drain per iteration.
/// Matches the same bounded-drain pattern as MAX_DRAIN_BATCH for contract events,
/// preventing delegate notification channel growth under sustained contract load.
const MAX_DELEGATE_DRAIN_BATCH: usize = 16;

/// Timeout for the off-loop related-contract fetch that backs a deferred
/// PUT/UPDATE (#4391).
///
/// This matches the executor's `RELATED_FETCH_TIMEOUT` (10s) — the ONLY timeout
/// that was ever on the serial `contract_handling` loop's upsert path. The
/// inline related-fetch sites the loop hits (validate-side
/// `fetch_related_for_validation` and the `update_state requires()` branch) are
/// all bounded by that 10s budget, so off-loading them under the same budget
/// preserves the client-visible timeout exactly.
///
/// (The separate 120s `SUB_OP_FETCH_TIMEOUT` in `local_state_or_from_network`
/// is on the `OperationMode::Local`-only GET path, NOT on the serial loop's
/// `upsert_contract_state` path, so it is unrelated to this fix and unchanged.)
/// Upper bound on the OFF-LOOP related-contract fetch. The fetch runs in a
/// spawned waiter task (NOT on the serial `contract_handling` loop), so it does
/// not block other contract ops — there is therefore no reason to cut it shorter
/// than one GET attempt. Each attempt of `start_sub_op_get` is bounded by
/// `OPERATION_TTL` (60s), but the whole GET can run longer (retries, stream
/// assembly); this is one attempt plus a small margin, so a GET that answers
/// within its first attempt (including a late Found) wins over this backstop.
/// The related-fetch slot is held until the GET itself ends
/// (`related_fetch::run_get`), not until this deadline. An
/// earlier 10s value (inherited from the inline-fetch era, where a shorter cap
/// kept the loop from stalling) prematurely failed slow-but-successful related
/// GETs on lossy/cross-node paths — the exact #4391 / freenet-mail scenario.
pub(crate) const DEFERRED_RELATED_FETCH_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(crate::config::OPERATION_TTL.as_secs() + 2);

/// Maximum number of PUT/UPDATE operations that may have an in-flight
/// off-loop related-contract fetch at once.
///
/// Bounds the number of concurrently spawned waiter tasks so a flood of
/// related-needing PUTs cannot spawn unbounded background work. When the cap
/// is reached, a new related-needing op falls back to surfacing
/// `MissingRelated` to the client rather than deferring — backpressure, not
/// unbounded growth (see code-style.md "per-key/per-client caps").
const MAX_INFLIGHT_DEFERRALS: usize = 256;

/// Maximum number of deferred resumes applied per loop iteration before
/// yielding back to the fair queue.
///
/// Each resume is a full WASM upsert; draining all of them back-to-back would
/// re-introduce head-of-line latency for cached GETs (the exact thing #4391
/// fixes). Capping the per-iteration resume work and interleaving it with the
/// fair queue keeps both moving. Mirrors `fair_queue::MAX_DRAIN_BATCH`'s
/// bounded-batch rationale.
const MAX_RESUME_DRAIN_BATCH: usize = 16;

/// Delegate lane units (`delegate_lane::LaneUnit`) the TOP-OF-ITERATION drain
/// runs per loop iteration, i.e. per fair-queue event. Lower than
/// [`MAX_RESUME_DRAIN_BATCH`] on purpose: resumes are bounded by the park
/// count, while units are refilled continuously by client traffic, so a cap
/// of 16 let one client's stream of hand-offs take 16 loop round-trips for
/// every contract operation. This drain gives the fair queue one event per
/// four units. It is not the only place units run: every `claim_delegate`
/// (notification, lifecycle, resume, the client-arm fallback) and the
/// inter-delegate hop run the claimed delegate's pending unit first, at most
/// one per claim (see the per-iteration bound comment in `contract_handling`).
/// Leftover units are not stranded: the loop skips its blocking wait while one
/// is pending (`has_pending_unit`), and still pops the fair queue every
/// iteration.
const MAX_LANE_UNITS_PER_ITERATION: usize = 4;

/// A PUT/UPDATE that deferred its related-contract fetch off the serial loop,
/// carrying everything needed to re-run the upsert once the fetch resolves.
///
/// Built by the off-loop waiter task and sent back to the `contract_handling`
/// loop via the resume channel; the loop re-runs the upsert ON the loop (so
/// WASM stays serial) with `fetched` supplied, then answers the stashed client
/// responder. See issue #4391.
struct DeferredResume {
    /// Key into the loop's stashed-responder map (which doubles as the
    /// in-flight-deferral accounting for the `MAX_INFLIGHT_DEFERRALS` cap).
    deferral_id: u64,
    /// The contract being PUT/UPDATEd.
    key: ContractKey,
    /// The original update payload (full state for PUT, delta/state for UPDATE).
    update: Either<WrappedState, StateDelta<'static>>,
    /// Caller-supplied related contracts from the original event.
    related_contracts: RelatedContracts<'static>,
    /// Contract code (Some for PUT, None for UPDATE).
    code: Option<ContractContainer>,
    /// `true` for PUT (build `PutResponse`), `false` for UPDATE
    /// (build `UpdateResponse`).
    is_put: bool,
    /// Broadcast policy carried from the original event so a deferred
    /// `PutOrigin::GetCacheWrite` preserves broadcast suppression across resume.
    broadcast_policy: executor::UpsertBroadcastPolicy,
    /// The states fetched off-loop, or `Err` if the fetch failed/timed out
    /// (→ resume surfaces `MissingRelated`).
    fetched: Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError>,
}

/// RAII guard that guarantees the off-loop waiter delivers EXACTLY ONE terminal
/// [`DeferredResume`] for its deferral — whether the fetch completes, or the
/// waiter task is dropped/panics/cancelled before sending.
///
/// This is the load-bearing invariant of the #4391 deferral lifecycle: because
/// every deferral is answered by exactly one resume, the loop never needs a TTL
/// sweep to recover a wedged waiter, and `handle_deferred_resume` never needs a
/// stale-resume guard (a resume is always for the live deferral identified by
/// its unique `deferral_id`).
///
/// - On the success path the waiter calls [`send`](Self::send) with the real
///   fetch result; this takes the payload so `Drop` becomes a no-op.
/// - On any early exit (drop / panic / cancellation) before `send`, `Drop`
///   delivers a terminal resume carrying a `MissingRelated` fetch error, which
///   `handle_deferred_resume` surfaces to the client (answering the parked
///   responder exactly once).
///
/// Exactly once: never zero (Drop covers the early-exit path), never twice (the
/// success send `take`s the payload, so Drop sees `None` and does nothing).
///
/// The resume channel is unbounded, so both sends are non-blocking
/// `unbounded_send` (no `.await`, no back-pressure). A send failure means the
/// loop has shut down — nothing left to answer.
struct ResumeGuard {
    /// `None` once a resume has been sent (success or drop). Holds everything a
    /// [`DeferredResume`] needs except its `fetched` result.
    payload: Option<ResumePayload>,
}

struct ResumePayload {
    resume_tx: tokio::sync::mpsc::UnboundedSender<DeferredResume>,
    deferral_id: u64,
    key: ContractKey,
    update: Either<WrappedState, StateDelta<'static>>,
    related_contracts: RelatedContracts<'static>,
    code: Option<ContractContainer>,
    is_put: bool,
    broadcast_policy: executor::UpsertBroadcastPolicy,
}

impl ResumeGuard {
    fn new(payload: ResumePayload) -> Self {
        Self {
            payload: Some(payload),
        }
    }

    /// Deliver the terminal resume with the real fetch result. Consumes the
    /// payload so a subsequent `Drop` is a no-op (exactly-once).
    fn send(mut self, fetched: Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError>) {
        if let Some(p) = self.payload.take() {
            Self::deliver(p, fetched);
        }
    }

    fn deliver(
        p: ResumePayload,
        fetched: Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError>,
    ) {
        let ResumePayload {
            resume_tx,
            deferral_id,
            key,
            update,
            related_contracts,
            code,
            is_put,
            broadcast_policy,
        } = p;
        if resume_tx
            .send(DeferredResume {
                deferral_id,
                key,
                update,
                related_contracts,
                code,
                is_put,
                broadcast_policy,
                fetched,
            })
            .is_err()
        {
            tracing::debug!(
                contract = %key,
                "Deferred resume channel closed; contract-handling loop gone"
            );
        }
    }
}

impl Drop for ResumeGuard {
    fn drop(&mut self) {
        // Early exit before `send` (waiter dropped / panicked / cancelled):
        // deliver a terminal MissingRelated resume so the deferral is still
        // answered exactly once (the parked client responder gets a response
        // instead of hanging).
        if let Some(p) = self.payload.take() {
            let key_id = *p.key.id();
            tracing::warn!(
                contract = %p.key,
                deferral_id = p.deferral_id,
                "Off-loop waiter dropped before sending — delivering MissingRelated \
                 resume so the deferral terminates and the client is answered (#4391)"
            );
            Self::deliver(p, Err(ExecutorError::missing_related(key_id)));
        }
    }
}

/// A hosted-mode export that ran OFF the contract loop, carrying its result
/// (and the executor to return to the pool) back to the loop (#4531 / #4381 P5).
///
/// Built by the off-loop export task and sent back to the `contract_handling`
/// loop via the export-resume channel; the loop returns/replaces the executor
/// (`finish_export`) and answers the stashed client responder. Mirrors the
/// #4391 [`DeferredResume`] flow, but the work is the export itself (not a
/// network wait), so there is nothing to re-run on the loop — just deliver the
/// precomputed result and reclaim the executor.
struct ExportResume {
    /// The completed export: the executor to return (or `None` if the export
    /// task panicked) and the result for the client.
    done: crate::contract::executor::runtime::ExportDone,
    /// The parked client responder (the HTTP export handler's oneshot). `None`
    /// only if the client disconnected before the export finished.
    responder: Option<StashedResponder>,
}

/// RAII guard guaranteeing the off-loop export task delivers EXACTLY ONE
/// [`ExportResume`] — whether the export completes, or the task is
/// dropped/panics/cancelled before sending.
///
/// Same load-bearing invariant as the #4391 [`ResumeGuard`]: every admitted
/// export is answered exactly once, so the parked client responder never hangs
/// and the checked-out executor is always reclaimed. On the success path
/// [`send`](Self::send) takes the payload (Drop becomes a no-op); on any early
/// exit, `Drop` delivers an `ExportResume` carrying a panicked-style
/// [`ExportDone`] (`executor: None`) so the loop replaces the lost executor and
/// answers the client with an error.
struct ExportGuard {
    payload: Option<ExportGuardPayload>,
}

struct ExportGuardPayload {
    export_resume_tx: tokio::sync::mpsc::UnboundedSender<ExportResume>,
    responder: Option<StashedResponder>,
}

impl ExportGuard {
    fn new(
        export_resume_tx: tokio::sync::mpsc::UnboundedSender<ExportResume>,
        responder: Option<StashedResponder>,
    ) -> Self {
        Self {
            payload: Some(ExportGuardPayload {
                export_resume_tx,
                responder,
            }),
        }
    }

    /// Deliver the completed export. Consumes the payload so a subsequent `Drop`
    /// is a no-op (exactly-once).
    fn send(mut self, done: crate::contract::executor::runtime::ExportDone) {
        if let Some(p) = self.payload.take() {
            Self::deliver(p, done);
        }
    }

    fn deliver(p: ExportGuardPayload, done: crate::contract::executor::runtime::ExportDone) {
        let ExportGuardPayload {
            export_resume_tx,
            responder,
        } = p;
        // Unbounded channel, non-blocking send (channel-safety.md carve-out: the
        // producer count is bounded by MAX_CONCURRENT_EXPORTS, the receiver is
        // this loop which drains every iteration, and the waiter never reads what
        // the loop produces — no cycle). A send failure means the loop is gone.
        if export_resume_tx
            .send(ExportResume { done, responder })
            .is_err()
        {
            tracing::debug!("export resume channel closed; contract-handling loop gone");
        }
    }
}

impl Drop for ExportGuard {
    fn drop(&mut self) {
        if let Some(p) = self.payload.take() {
            // Early exit before `send` (task dropped / panicked / cancelled).
            // Deliver a panicked-style ExportDone so the loop replaces the lost
            // executor and answers the parked client exactly once.
            tracing::warn!(
                "Off-loop export task dropped before sending — delivering an error \
                 resume so the export terminates and the client is answered (#4531)"
            );
            Self::deliver(
                p,
                crate::contract::executor::runtime::ExportDone::lost_to_drop(),
            );
        }
    }
}

/// Loop-side state for off-loading deferred related-contract fetches (#4391).
///
/// Owned by `contract_handling`; passed by `&mut` into `handle_contract_event`
/// so the PUT/UPDATE arms can defer. When this context is absent (e.g. the
/// delegate-driven PUT path, or direct unit-test calls to
/// `handle_contract_event`), the arms keep the legacy inline-fetch behavior.
///
/// NOTE: there is deliberately NO per-contract ordering/blocking here. A GET or
/// UPDATE for a contract whose PUT is mid-deferral runs immediately in normal
/// fair-queue order and may observe the pre-PUT state; the PUT issuer's own
/// response is still delivered only on commit (via its stashed responder), so
/// its causality holds. Two same-key ops can also defer concurrently (bounded
/// globally by `MAX_INFLIGHT_DEFERRALS`); each resumes independently and
/// re-runs its upsert against CURRENT state, so the contract's CRDT merge
/// reconciles them exactly as it would two concurrent same-key UPDATEs — no
/// lost update. This reordering is the intended, accepted behavior (the
/// per-contract-FIFO machinery was removed in #4391 round 5).
struct DeferralCtx {
    /// Off-loop waiters send completed [`DeferredResume`]s back to the loop here.
    resume_tx: tokio::sync::mpsc::UnboundedSender<DeferredResume>,
    /// Client responders parked while their op's related fetch runs off-loop,
    /// keyed by `deferral_id`. Drained by the loop when the resume arrives.
    stashed: std::collections::HashMap<u64, StashedResponder>,
    /// Monotonic id generator for `deferral_id`.
    next_deferral_id: u64,
    /// Off-loop export tasks send their completed [`ExportResume`]s back to the
    /// loop here (#4531 / #4381 P5). Separate from `resume_tx` because the export
    /// resume carries an executor + precomputed bytes, not an upsert to re-run.
    export_resume_tx: tokio::sync::mpsc::UnboundedSender<ExportResume>,
    /// The event being handled came from this node's own client (the
    /// `ClientLocal` lane). Set by the loop before each event, and read to
    /// decide which related-fetch slots the event's deferral may take.
    event_is_client_local: bool,
    /// The fair-queue tier of the event that parked each stashed deferral, so
    /// its resume is charged in that tier (`FairEventQueue::charge_resumed`).
    /// Holds only ids that are in `stashed`, so it is bounded the same way.
    stashed_tiers: std::collections::HashMap<u64, fair_queue::Priority>,
}

impl DeferralCtx {
    fn new(
        resume_tx: tokio::sync::mpsc::UnboundedSender<DeferredResume>,
        export_resume_tx: tokio::sync::mpsc::UnboundedSender<ExportResume>,
    ) -> Self {
        Self {
            resume_tx,
            stashed: std::collections::HashMap::new(),
            next_deferral_id: 0,
            export_resume_tx,
            event_is_client_local: false,
            stashed_tiers: std::collections::HashMap::new(),
        }
    }

    /// Record `tier` for every deferral parked since `first_id`, i.e. by the
    /// event just handled.
    fn record_tiers_since(&mut self, first_id: u64, tier: Option<fair_queue::Priority>) {
        let Some(tier) = tier else {
            return;
        };
        let mut id = first_id;
        while id != self.next_deferral_id {
            if self.stashed.contains_key(&id) {
                self.stashed_tiers.insert(id, tier);
            }
            id = id.wrapping_add(1);
        }
        // Every stashed deferral is answered by exactly one resume, which takes
        // its entry; this only guards the bound if that ever stops holding.
        if self.stashed_tiers.len() > self.stashed.len() {
            let stashed = &self.stashed;
            self.stashed_tiers.retain(|id, _| stashed.contains_key(id));
        }
    }

    /// The tier recorded for a deferral, removed as its resume runs.
    fn take_tier(&mut self, deferral_id: u64) -> Option<fair_queue::Priority> {
        self.stashed_tiers.remove(&deferral_id)
    }

    /// Which related-fetch slots the event being handled may take: the
    /// reserve is for the node's own client only. A deferral does not know
    /// which peer caused it, so every other event is unattributed.
    fn fetch_class(&self) -> related_fetch::FetchClass {
        if self.event_is_client_local {
            related_fetch::FetchClass::Local
        } else {
            related_fetch::FetchClass::Unattributed
        }
    }

    /// `true` when the in-flight deferral cap is reached and a new op must NOT
    /// defer (it falls back to surfacing `MissingRelated`).
    fn at_capacity(&self) -> bool {
        self.stashed.len() >= MAX_INFLIGHT_DEFERRALS
    }
}

#[cfg(test)]
pub(crate) type OffLoopFetchStub = Arc<
    dyn Fn(
            Vec<ContractInstanceId>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError>,
                    > + Send,
            >,
        > + Send
        + Sync,
>;

#[cfg(test)]
static OFF_LOOP_FETCH_OVERRIDE: std::sync::Mutex<Option<OffLoopFetchStub>> =
    std::sync::Mutex::new(None);

/// Install (or clear) the test override for [`fetch_related_off_loop`].
///
/// Unlike the executor's `TEST_NETWORK_FETCH_OVERRIDE` (a thread-local, sync
/// stub), this override is `Arc`-based and async so a test running on a
/// multi-thread runtime can make the off-loop fetch *hang* until the test
/// releases it — the deterministic way to reproduce the head-of-line stall
/// the fix removes (#4391).
#[cfg(test)]
pub(crate) fn set_off_loop_fetch_override(stub: Option<OffLoopFetchStub>) {
    *OFF_LOOP_FETCH_OVERRIDE.lock().unwrap() = stub;
}

/// Take the per-deferral slot of `class`. `Ok(None)` when there is no
/// `OpManager` (nothing to count against); `Err(())` when the class's limit
/// is reached.
fn take_deferral_slot(
    op_manager: Option<&Arc<crate::node::OpManager>>,
    class: related_fetch::FetchClass,
) -> Result<Option<related_fetch::RelatedFetchSlot>, ()> {
    match op_manager {
        Some(om) => om.related_fetches.try_acquire(class).map(Some).ok_or(()),
        None => Ok(None),
    }
}

/// Drive the related-contract GET(s) for a deferred upsert OFF the serial
/// `contract_handling` loop.
///
/// Each missing id races its own background sub-op GET (`start_sub_op_get`
/// already spawns the GET on its own task); we await the oneshots under a
/// single [`DEFERRED_RELATED_FETCH_TIMEOUT`] budget. Any miss/timeout/infra
/// error fails the whole fetch with `MissingRelated`, mirroring the inline
/// validate path's all-or-nothing semantics. Runs in a `GlobalExecutor::spawn`
/// task; nothing here touches the executor or the serial loop.
async fn fetch_related_off_loop(
    op_manager: Option<Arc<crate::node::OpManager>>,
    missing: Vec<ContractInstanceId>,
    class: related_fetch::FetchClass,
) -> Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError> {
    #[cfg(test)]
    {
        let stub = OFF_LOOP_FETCH_OVERRIDE.lock().unwrap().clone();
        if let Some(stub) = stub {
            return stub(missing).await;
        }
    }

    let Some(op_manager) = op_manager else {
        // No network available (local-only executor): surface the first
        // missing id as MissingRelated, matching the legacy local-only path.
        let id = missing
            .first()
            .copied()
            .unwrap_or_else(|| ContractInstanceId::new([0u8; 32]));
        return Err(ExecutorError::missing_related(id));
    };

    // Each id that starts a GET takes a slot of its own in the node's single
    // flight (`related_fetch::fetch_shared`); an id that joins a running GET
    // takes none. The deferral itself also holds one slot
    // (`maybe_defer_upsert`), so a deferral naming ten ids holds up to eleven
    // slots, and an id is refused when its class has none.
    let deadline = tokio::time::Instant::now() + DEFERRED_RELATED_FETCH_TIMEOUT;
    let fetch_all = async {
        let results: Vec<(ContractInstanceId, Result<WrappedState, ExecutorError>)> =
            futures::future::join_all(missing.iter().map(|id| {
                let id = *id;
                let op_manager = op_manager.clone();
                async move {
                    let mapped =
                        match related_fetch::fetch_shared(&op_manager, id, class, deadline).await {
                            Ok(Some(state)) => Ok(state),
                            Ok(None) | Err(related_fetch::Refused) => {
                                Err(ExecutorError::missing_related(id))
                            }
                        };
                    (id, mapped)
                }
            }))
            .await;
        let mut fetched = Vec::with_capacity(results.len());
        for (id, res) in results {
            fetched.push((id, res?));
        }
        Ok::<_, ExecutorError>(fetched)
    };

    match tokio::time::timeout(DEFERRED_RELATED_FETCH_TIMEOUT, fetch_all).await {
        Ok(result) => result,
        Err(_) => {
            let id = missing
                .first()
                .copied()
                .unwrap_or_else(|| ContractInstanceId::new([0u8; 32]));
            Err(ExecutorError::missing_related(id))
        }
    }
}

/// Fetches refused for exceeding their park's reserve, since process start.
///
/// A COUNTER AS WELL AS THE `warn!`, per this repo's own rule that "a refusal
/// that is not counted renders as a clean zero" — the same reasoning behind
/// `delegate_park::RefusalCounts`. The degradation here is legitimate (the
/// fetch is refused and the upsert re-runs inline on the serial loop, slower
/// and subject to the inline fetch timeout, #5831), which is precisely why it
/// needs to be
/// visible: a
/// legitimate behaviour change that nothing counts is indistinguishable from
/// nothing happening, and the symptom an operator sees is latency somewhere
/// else entirely.
static REFUSED_OVERSIZED_FETCHES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
fn refused_oversized_fetches() -> usize {
    REFUSED_OVERSIZED_FETCHES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reject a completed off-loop related fetch that retained more than the park
/// reserved for it at admission.
///
/// The other half of `delegate_park::upsert_fetch_allowance`: the reserve is
/// taken in `task_bytes` before the fetch starts, and this is what makes the
/// reserve true rather than aspirational. Without it the fetched states went
/// into the resume sink and then an unbounded channel with no accounting at
/// all, so one park could retain ~2 GiB against a nominal 64 MiB cap.
///
/// AN OVER-ALLOWANCE FETCH IS NOT A FAILURE. It returns
/// [`delegate_park::FetchDisposition::RetryInline`], and the resume path re-runs
/// the upsert inline on the serial loop. An earlier version returned `Err`,
/// which failed the write — and did so only when the park was ADMITTED, since a
/// park REFUSED at admission falls back inline with no allowance applied at
/// all. Whether a delegate's write succeeded therefore depended on how many
/// other delegates happened to be parked, which is the opposite of what a
/// pressure signal should do. A genuine fetch failure still passes through
/// unchanged, through the branch the delegate already handles.
///
/// Applied at the CALL SITE rather than inside `fetch_related_off_loop` so the
/// test stub (`OFF_LOOP_FETCH_OVERRIDE`), which returns before that function's
/// body runs, is bounded by it too. A budget a test fixture can walk past is
/// not a budget.
fn within_fetch_allowance(
    fetched: Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError>,
    missing: &[ContractInstanceId],
    allowance: delegate_park::ByteCount,
) -> delegate_park::FetchDisposition {
    let states = match fetched {
        Ok(states) => states,
        // A real fetch failure passes straight through: it is the caller's
        // existing all-or-nothing outcome, not an allowance decision.
        Err(err) => return delegate_park::FetchDisposition::Resolved(Err(err)),
    };
    // Composed in `ByteCount` for the same reason everything else is: these are
    // contract-supplied lengths and `+` on them must not wrap.
    let bytes: delegate_park::ByteCount = states
        .iter()
        .map(|(_, state)| delegate_park::ByteCount::new(state.as_ref().len()))
        .sum();
    if bytes > allowance {
        let id = states
            .first()
            .map(|(id, _)| *id)
            .or_else(|| missing.first().copied())
            .unwrap_or_else(|| ContractInstanceId::new([0u8; 32]));
        let total = REFUSED_OVERSIZED_FETCHES
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .saturating_add(1);
        tracing::warn!(
            fetched_bytes = %bytes,
            allowance = %allowance,
            contract = %id,
            total_refused = total,
            // SAYS WHAT THE CODE DOES. This read "failing the upsert", which
            // stopped being true when the disposition became `RetryInline`:
            // the write is retried on the inline path. An operator-facing line
            // that reports a failure where none occurred is worse than no line,
            // because it is the signal for one of the three degradations this
            // change promises are observable.
            "Off-loop related fetch retained more than the park reserved for \
             it; re-running this upsert INLINE on the serial loop rather than \
             holding unbounded bytes behind a park. The cost is a stall and a \
             second fetch under the inline timeout (#5831)"
        );
        // RETRY INLINE, DO NOT FAIL. Returning `Err` here failed the write —
        // and failed it precisely when the park was ADMITTED, so an identical
        // request succeeded on a busier node that refused the park and went
        // inline. The states are dropped at this statement (`states` is owned
        // and goes out of scope), so nothing oversized is retained; the upsert
        // is re-run on the loop at resume, which costs a second fetch under the
        // inline 10 s timeout (it can fail where this fetch succeeded, #5831)
        // and a stall.
        return delegate_park::FetchDisposition::RetryInline;
    }
    delegate_park::FetchDisposition::Resolved(Ok(states))
}

/// Who started a delegate run: a client, or the node itself.
///
/// The callers of [`handle_delegate_with_contract_requests`] differ in one way
/// that matters here: some descend from a client request, others are runs the
/// node starts on its own (contract notifications, queued notifications,
/// lifecycle events, wake-ups). Node-started runs are budgeted
/// (`is_unprompted_run`); client-driven runs are not.
///
/// This does NOT decide whether the run may message other delegates. Every
/// run may (Ian, 2026-11-20): the runtime makes the caller's identity
/// unforgeable (`MessageOrigin::Delegate(caller_key)`) and each receiving
/// delegate decides whom to trust. See the delivery block in
/// `handle_delegate_with_contract_requests`. This enum used to be
/// `InterDelegateDispatch { Allowed, Suppressed }`, when node-started runs had
/// their hops dropped (GHSA-824h-7x5x-wfmf); the "unprompted" meaning it also
/// carried is all that is left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunTrigger {
    /// Client-driven run. Not budgeted. Its hops carry the ORIGINATING
    /// connection scope, so a non-local caller cannot obtain an attested
    /// `MessageOrigin::Delegate` through them.
    Client,
    /// A run the node started with no client asking: budgeted. Its hops carry
    /// the node-local scope, the scope the run itself has.
    Unprompted,
}

/// Build the delegate-facing response for a PUT/UPDATE upsert.
///
/// Shared by the inline path and the post-fetch resume path so a deferred
/// upsert reports exactly what an inline one would.
fn upsert_response_msg(
    is_put: bool,
    contract_id: ContractInstanceId,
    context: DelegateContext,
    result: Result<UpsertResult, ExecutorError>,
) -> InboundDelegateMsg<'static> {
    let outcome = match result {
        Ok(_) => Ok(()),
        Err(err) => {
            tracing::warn!(
                contract = %contract_id,
                error = %err,
                is_put,
                "A delegate's contract request failed"
            );
            Err(format!("{err}"))
        }
    };
    if is_put {
        InboundDelegateMsg::PutContractResponse(PutContractResponse {
            contract_id,
            result: outcome,
            context,
        })
    } else {
        InboundDelegateMsg::UpdateContractResponse(UpdateContractResponse {
            contract_id,
            result: outcome,
            context,
        })
    }
}

/// Publish a contract a delegate PUT, once the upsert that stored it succeeded
/// (#6409). Every path that answers a delegate's PUT goes through here.
///
/// The upsert stores the state and broadcasts it to nodes that already hold the
/// contract. For a new contract there are none, so without this it would stay on
/// this node. The publish runs off the loop; see
/// `operations::put::delegate_put`.
///
/// A failed upsert is returned as it is. A publish that could not be queued
/// turns the success into an error, so that the delegate knows to PUT again. An
/// executor with no `OpManager` has no network to publish to.
fn publish_delegate_put<CH>(
    contract_handler: &mut CH,
    delegate_key: &DelegateKey,
    key: ContractKey,
    upserted: Result<UpsertResult, ExecutorError>,
) -> Result<UpsertResult, ExecutorError>
where
    CH: ContractHandler + Send + 'static,
{
    let stored = upserted?;
    if let Some(op_manager) = contract_handler.executor().op_manager_handle() {
        crate::operations::put::delegate_put::start_delegate_put(&op_manager, delegate_key, key)
            .map_err(|err| {
                ExecutorError::other(anyhow::anyhow!(
                    "contract stored on this node but not published: {err}"
                ))
            })?;
    }
    Ok(stored)
}

/// Run a deferred upsert INLINE, related fetch and all.
///
/// The fallback when there is no parking context, or when the node-wide park
/// cap refused this one. It reinstates the pre-#5544 stall for that single
/// operation, which is the deliberate trade: degrading to the old behaviour
/// beats dropping a delegate's write.
async fn run_deferred_upsert_inline<CH>(
    contract_handler: &mut CH,
    delegate_key: &DelegateKey,
    pending: delegate_park::PendingUpsert,
) -> InboundDelegateMsg<'static>
where
    CH: ContractHandler + Send + 'static,
{
    let contract_id = *pending.key.id();
    let result = contract_handler
        .executor()
        .upsert_contract_state(
            pending.key,
            pending.update,
            pending.related_contracts,
            pending.code,
        )
        .await;
    let result = if pending.is_put {
        publish_delegate_put(contract_handler, delegate_key, pending.key, result)
    } else {
        result
    };
    upsert_response_msg(pending.is_put, contract_id, pending.context, result)
}

/// Re-run a deferred upsert ON the loop now that its related contracts have
/// been fetched off it.
///
/// The fetched states are injected so the resumed upsert resolves them locally
/// and does NOT make a second network round trip — the same trick
/// `handle_deferred_resume` uses for the client-driven path (#4391).
async fn apply_resolved_upsert<CH>(
    contract_handler: &mut CH,
    delegate_key: &DelegateKey,
    resolved: delegate_park::ResolvedUpsert,
) -> InboundDelegateMsg<'static>
where
    CH: ContractHandler + Send + 'static,
{
    let delegate_park::ResolvedUpsert { pending, fetched } = resolved;
    let delegate_park::FetchDisposition::Resolved(fetched) = fetched else {
        // Unreachable: the caller routes `RetryInline` to
        // `run_deferred_upsert_inline` before reaching here. Stated as an
        // invariant rather than silently treated as a failure, because
        // reporting an over-allowance as a failed write is exactly the defect
        // the disposition enum exists to prevent.
        unreachable!(
            "RetryInline must be routed to run_deferred_upsert_inline by the \
             caller, not resolved here"
        )
    };
    let contract_id = *pending.key.id();
    let mut related_contracts = pending.related_contracts;
    let result = match fetched {
        Ok(states) => {
            for (id, state) in states {
                inject_related_state(
                    &mut related_contracts,
                    id,
                    freenet_stdlib::prelude::State::from(state.as_ref().to_vec()),
                );
            }
            // DEFERRABLE, not the plain upsert (#5544 B4).
            //
            // This runs from `handle_delegate_resume`, ON the serial loop. If
            // the contract asks for a SECOND or DIFFERENT related contract now
            // that the first set is injected, the plain `upsert_contract_state`
            // would do that network GET inline and re-create the exact
            // node-wide stall this change removes.
            //
            // A repeated `DeferRelated` becomes `MissingRelated` rather than
            // deferring again: the same depth=1 / one-deferral cap
            // `handle_deferred_resume` applies on the client path, and the
            // pattern `contracts.md` requires for work on the serial loop.
            // Without the cap a contract could defer indefinitely and hold this
            // delegate's exclusion open.
            let outcome = contract_handler
                .executor()
                .upsert_contract_state_deferrable(
                    pending.key,
                    pending.update,
                    related_contracts,
                    pending.code,
                )
                .await;
            match outcome {
                Ok(UpsertOutcome::Completed(r)) => Ok(r),
                Ok(UpsertOutcome::DeferRelated(missing)) => {
                    let id = missing.first().copied().unwrap_or(contract_id);
                    tracing::warn!(
                        contract = %contract_id,
                        "Resumed delegate upsert requested a further related \
                         contract; refusing to defer twice (depth=1 cap)"
                    );
                    Err(ExecutorError::missing_related(id))
                }
                Err(err) => Err(err),
            }
        }
        // The fetch failed or timed out: surface it to the delegate rather than
        // retrying, matching the all-or-nothing semantics of the inline path.
        Err(err) => Err(err),
    };
    let result = if pending.is_put {
        publish_delegate_put(contract_handler, delegate_key, pending.key, result)
    } else {
        result
    };
    upsert_response_msg(pending.is_put, contract_id, pending.context, result)
}

/// Whether `delegate_key` already holds a subscription to `contract_id`.
///
/// Extracted so the non-idempotency guard in the SUBSCRIBE arm has a name, and
/// so it can be unit-tested without a running loop. See that call site for why
/// the guard exists: `add_local_client` is a refcount, the subscription registry
/// is a set, and wiring the network path in without this makes a re-subscribe
/// leak demand.
fn already_subscribed(
    contract_id: &freenet_stdlib::prelude::ContractInstanceId,
    delegate_key: &DelegateKey,
    op_manager: Option<&std::sync::Arc<crate::node::OpManager>>,
) -> bool {
    match op_manager {
        // PER-NODE, because the question is "has THIS node established it"
        // (#5542, Codex P2). The subscription registry is process-global and
        // carries no node identity, so consulting it alone answers for the
        // PROCESS: in an in-process multi-node run the second node to subscribe
        // the same delegate to the same contract saw the first node's entry,
        // short-circuited, and returned `Ok(())` having taken no refcount of its
        // own and established no network subscription. The first-arrival
        // process-global pattern from `testing.md`.
        //
        // Note the node-keyed hold map alone could not fix that: it made the
        // RELEASE side per-node while this gate, one level above it, still
        // answered from another node's registration and returned before any
        // hold was recorded.
        Some(op_manager) => crate::wasm_runtime::delegate_interest::holds(
            contract_id,
            delegate_key,
            op_manager.node_identity,
        ),
        // No `OpManager`: no refcount can have been taken, so the registry is
        // the only record there is, and a mock executor has exactly one node.
        None => {
            crate::wasm_runtime::delegate_subscriptions::is_subscribed(contract_id, delegate_key)
        }
    }
}

/// Build the terminal inbound message for a delegate network operation (#5542).
///
/// Pure, and deliberately separate from the code that RUNS the operation: the
/// off-loop task, the resume handler and the `ParkGuard`'s
/// panic/cancellation/timeout path all have to produce the same shapes, and
/// three inlined copies is how a failure arm silently diverges from a success
/// arm.
fn contract_op_response_msg(
    kind: delegate_park::ContractOpKind,
    contract_id: freenet_stdlib::prelude::ContractInstanceId,
    context: DelegateContext,
    outcome: delegate_park::ContractOpOutcome,
) -> InboundDelegateMsg<'static> {
    use delegate_park::{ContractOpKind, ContractOpOutcome};
    match (kind, outcome) {
        (ContractOpKind::Get, ContractOpOutcome::Fetched(state)) => {
            InboundDelegateMsg::GetContractResponse(GetContractResponse {
                contract_id,
                state,
                context,
            })
        }
        (ContractOpKind::Subscribe, ContractOpOutcome::Subscribed) => {
            InboundDelegateMsg::SubscribeContractResponse(SubscribeContractResponse {
                contract_id,
                result: Ok(()),
                context,
            })
        }
        (ContractOpKind::Get, outcome) => {
            // A GET that failed. `GetContractResponse` has no error channel, so
            // this collapses to `state: None` and the delegate cannot tell it
            // from a genuine NotFound — #5542 scope item 4, which needs a
            // freenet-stdlib wire change. Logged at warn so the operator can,
            // even though the delegate cannot.
            if let ContractOpOutcome::Failed(err) = &outcome {
                tracing::warn!(
                    contract = %contract_id,
                    error = %err,
                    "Delegate network GET failed; the delegate is told \
                     `state: None`, which it cannot distinguish from a genuine \
                     NotFound (#5542 scope item 4)"
                );
            }
            InboundDelegateMsg::GetContractResponse(GetContractResponse {
                contract_id,
                state: None,
                context,
            })
        }
        (ContractOpKind::Subscribe, outcome) => {
            let err = match outcome {
                ContractOpOutcome::Failed(err) => err,
                // Unreachable by construction: only a GET produces `Fetched`,
                // and `Subscribed` is taken by the arm above. Enumerated rather
                // than wildcarded so a new outcome variant is a compile error
                // here instead of silently landing in this string.
                //
                // Reported as a failure rather than silently rewritten as a
                // success: telling a delegate its subscription is live when the
                // node cannot say that is the class of lie #5263 removed from
                // the delegate response path.
                ContractOpOutcome::Fetched(_) | ContractOpOutcome::Subscribed => {
                    "delegate subscribe resolved with a non-subscribe outcome".to_string()
                }
            };
            InboundDelegateMsg::SubscribeContractResponse(SubscribeContractResponse {
                contract_id,
                result: Err(err),
                context,
            })
        }
    }
}

/// The release half of a delegate-subscribe interest hold (#5542).
///
/// One constructor rather than two inline copies, because there are now two
/// sites that take the refcount — the network path in
/// `apply_resolved_contract_op` and the local-state path in the SUBSCRIBE arm —
/// and a second hand-written copy is where the next divergence lives. That is
/// the "manually-inlined originator side effects" row in
/// `.claude/rules/bug-prevention-patterns.md`.
///
/// `Weak`, not `Arc`: the hold map is a process global, and a strong reference
/// there would keep a shut-down node alive for the life of the process. In the
/// in-process multi-node harness that means every node ever built. Downgrading
/// `interest_manager` and `ring` directly (both `Arc`-shared across
/// `OpManager::clone()`) ties the closure to the node itself rather than a
/// single `Arc<OpManager>` wrapper. A hold that cannot upgrade has nothing left
/// to release, because the node's `InterestManager` and `Ring` are gone.
pub(crate) fn delegate_interest_release_closure(
    op_manager: &std::sync::Arc<crate::node::OpManager>,
) -> crate::wasm_runtime::delegate_interest::InterestRelease {
    let interest_manager = std::sync::Arc::downgrade(&op_manager.interest_manager);
    let ring = std::sync::Arc::downgrade(&op_manager.ring);
    std::sync::Arc::new(move |key: &ContractKey| {
        if let Some(interest_manager) = interest_manager.upgrade() {
            interest_manager.remove_local_client(key);
        }
        // The hosting half of the same demand (#4669): see
        // `record_delegate_demand`, which registered it with the hold.
        if let Some(ring) = ring.upgrade() {
            ring.remove_delegate_subscription(key);
        }
    })
}

/// The batch form of [`delegate_interest_release_closure`], for
/// `UnregisterDelegate`'s discharge of every hold a delegate has (#6745).
///
/// Gives back the same two halves for each key, but the hosting half goes
/// through `Ring::remove_delegate_subscriptions`, which holds the Tier-0 count
/// ceiling once for the whole batch when more than one hosted contract becomes
/// unsubscribed.
pub(crate) fn delegate_interest_batch_release_closure(
    op_manager: &std::sync::Arc<crate::node::OpManager>,
) -> crate::wasm_runtime::delegate_interest::InterestBatchRelease {
    let interest_manager = std::sync::Arc::downgrade(&op_manager.interest_manager);
    let ring = std::sync::Arc::downgrade(&op_manager.ring);
    std::sync::Arc::new(move |keys: &[ContractKey]| {
        if let Some(interest_manager) = interest_manager.upgrade() {
            for key in keys {
                interest_manager.remove_local_client(key);
            }
        }
        if let Some(ring) = ring.upgrade() {
            ring.remove_delegate_subscriptions(keys);
        }
    })
}

/// Record the obligation a delegate subscribe incurred, and register the
/// subscription as LOCAL demand exactly as a WebSocket client subscription is
/// registered (#4669).
///
/// The caller has already taken one `InterestManager::add_local_client`
/// refcount for the pair. This adds the hosting half
/// (`Ring::add_delegate_subscription`), which is what `contract_in_use`, the
/// eviction ranking's local tier, renewal and governance benefit read, and
/// records the hold whose release gives back both halves. Ian, 2026-10-11:
/// "delegates act on the user's behalf therefore a contract subscription by a
/// delegate should be treated the same as any other client".
///
/// One function for every site that takes the refcount (the network subscribe
/// path, the local-state path, and the boot-time restore), so the hosting half
/// cannot be forgotten at one of them: the "manually-inlined side effects" row
/// in `.claude/rules/bug-prevention-patterns.md`.
///
/// ORDER: the hosting count is incremented BEFORE the hold is recorded and
/// undone if the record is refused. The count is arithmetic, so it only has to
/// see one increment per recorded hold and one decrement per release; adding
/// first means no release can run against this hold before its increment.
///
/// Returns `false` if this node already held the pair's obligation (a boot-time
/// restore and a live subscribe raced, #5493). Both halves of THIS subscribe's
/// demand are then given back, since the existing hold already accounts for
/// the pair.
pub(crate) fn record_delegate_demand(
    op_manager: &std::sync::Arc<crate::node::OpManager>,
    contract_id: freenet_stdlib::prelude::ContractInstanceId,
    delegate_key: &DelegateKey,
    key: ContractKey,
) -> bool {
    op_manager.ring.add_delegate_subscription(&key);
    if crate::wasm_runtime::delegate_interest::record_batched(
        contract_id,
        delegate_key.clone(),
        key,
        delegate_interest_release_closure(op_manager),
        Some(delegate_interest_batch_release_closure(op_manager)),
        op_manager.node_identity,
    ) {
        true
    } else {
        op_manager.ring.remove_delegate_subscription(&key);
        op_manager.interest_manager.remove_local_client(&key);
        false
    }
}

/// The egress ban gate, applied to delegate-originated network operations
/// (#5542 finding B2).
///
/// `reject_if_contract_banned` is called at the top of every CLIENT originator
/// entry point — `start_client_put` / `_get` / `_subscribe` / `_update` — so
/// that a banned contract's request is refused before it consumes this node's
/// outbound resources. The invariant that gate exists to hold is stated at
/// `operations.rs`: a banned contract can neither receive new state via this
/// node nor transmit new state via it.
///
/// A delegate's PUT is gated in its own entry point,
/// `put::delegate_put::start_delegate_put`. The other delegate paths call the
/// INTERNAL drivers — `start_delegate_sub_op_get`
/// and `run_executor_subscribe` — rather than those client entry points, so they
/// sat underneath the gate entirely. A delegate could originate GET, SUBSCRIBE
/// and the UPDATE self-heal fetch for a contract this node has banned, which
/// defeats the egress half of the invariant on a path the ban list cannot see.
///
/// Applied at ADMISSION rather than inside the drivers: putting it in the
/// sub-op GET driver would reshape repair callers, including the
/// phantom-repair path that restores a hosting invariant, which this PR
/// deliberately declines to do. Refusing at admission also means the delegate
/// gets the ordinary refusal it already understands rather than a driver-level
/// error it has no channel for.
///
/// `false` when there is no `OpManager`: no network operation can start without
/// one, so there is nothing to gate.
fn delegate_network_op_banned<CH>(
    contract_handler: &mut CH,
    contract_id: &freenet_stdlib::prelude::ContractInstanceId,
) -> bool
where
    CH: ContractHandler + Send + 'static,
{
    let Some(op_manager) = contract_handler.executor().op_manager_handle() else {
        return false;
    };
    crate::operations::reject_if_contract_banned(&op_manager, contract_id).is_err()
}

/// Give back the local interest that resolved-but-dropped SUBSCRIBEs took
/// (#5542 finding B3).
///
/// Called from the one path that discards a `DelegateResume` without running
/// `apply_resolved_contract_op`: a resume whose park is gone, because the
/// `PARK_TTL` backstop ended it without consuming the guard. That is reachable
/// by NODE LOAD alone — no delegate behaviour is required — and each occurrence
/// would otherwise cost one permanently unreleasable refcount.
///
/// Releases only for `(Subscribe, Subscribed)`, the same evidence
/// `delegate_interest::record_batched` gates on, so it can never decrement interest a
/// different subscriber holds. Installs no subscription-registry hook: the
/// delegate is not told it is subscribed, and nothing advertises a delivery
/// path that will not be served.
///
/// Logged at `warn!`, not `debug!`. The dropped resume is ordinary; a refcount
/// leaving with it is not, and an operator seeing this repeatedly is seeing
/// parks lose the race to the backstop.
fn release_stranded_subscribe_interest<CH>(
    contract_handler: &mut CH,
    delegate_key: &DelegateKey,
    contract_ops: &[delegate_park::ResolvedContractOp],
) where
    CH: ContractHandler + Send + 'static,
{
    let stranded: Vec<freenet_stdlib::prelude::ContractInstanceId> = contract_ops
        .iter()
        .filter(|resolved| {
            matches!(
                (resolved.pending.kind, &resolved.outcome),
                (
                    delegate_park::ContractOpKind::Subscribe,
                    delegate_park::ContractOpOutcome::Subscribed
                )
            )
        })
        .map(|resolved| resolved.pending.contract_id)
        .collect();
    if stranded.is_empty() {
        return;
    }
    let Some(op_manager) = contract_handler.executor().op_manager_handle() else {
        tracing::warn!(
            delegate = %delegate_key,
            count = stranded.len(),
            "Dropped resume carried resolved delegate subscribes but this \
             executor has no OpManager, so their local interest cannot be \
             released (#5542)"
        );
        return;
    };
    for contract_id in stranded {
        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            contract_id,
            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
        );
        let lost_interest = op_manager.interest_manager.remove_local_client(&key);
        tracing::warn!(
            contract = %contract_id,
            delegate = %delegate_key,
            lost_interest,
            "Released the local interest of a delegate SUBSCRIBE whose resume \
             was dropped on epoch mismatch; without this the refcount could \
             never be discharged (#5542 finding B3)"
        );
    }
}

/// Finish a resolved delegate network operation ON the loop (#5542).
///
/// The network work happened off-loop; what is left is the part that must be
/// serial. For a successful SUBSCRIBE that is the subscription-registry insert
/// — done HERE and only on success, so the registry never claims a delivery
/// path that was not established, and so the registry has exactly one writer on
/// this path.
fn apply_resolved_contract_op<CH>(
    contract_handler: &mut CH,
    resolved: delegate_park::ResolvedContractOp,
    delegate_key: &DelegateKey,
    origin_contract: Option<&ContractInstanceId>,
) -> InboundDelegateMsg<'static>
where
    CH: ContractHandler + Send + 'static,
{
    let delegate_park::ResolvedContractOp { pending, outcome } = resolved;
    if matches!(
        (pending.kind, &outcome),
        (
            delegate_park::ContractOpKind::Subscribe,
            delegate_park::ContractOpOutcome::Subscribed
        )
    ) {
        // Third of the three registration paths, and bounded like the other
        // two: a cap enforced at some of them would be an opt-out rather than a
        // cap. This is also the ONLY path that takes an interest refcount, so
        // if admission evicts a colder subscription to make room, that
        // subscription's hold has to be given back — `subscribe` does that
        // itself (see `SubscribeOutcome::RegisteredEvicting`), because a caller
        // that ignores the outcome compiles fine and two of the three do.
        let durable_store = contract_handler.executor().delegate_subscription_store();
        let durability = crate::wasm_runtime::delegate_subscriptions::Durability::from_store(
            durable_store.as_ref(),
        );
        // The app this run acted for is recorded as an origin of the
        // subscription only if this call creates it, so the contract's
        // notifications reach it (`served_apps`).
        crate::wasm_runtime::delegate_subscriptions::subscribe_for_app(
            pending.contract_id,
            delegate_key,
            origin_contract.copied(),
            durability,
        );
        // RECORD THE OBLIGATION THIS SUBSCRIBE JUST INCURRED (#5542).
        //
        // `run_executor_subscribe` ended in
        // `InterestManager::add_local_client`, a per-contract REFCOUNT that
        // takes no client id. Nothing on any delegate path could give it back:
        // the only decrement outside `ring/interest.rs` is keyed by `ClientId`
        // and driven by a WebSocket disconnect, which a delegate never reaches.
        // The permanent interest is not itself wrong — a delegate subscription
        // is permanent — but three ordinary paths DROP a delegate subscription
        // (`UnregisterDelegate`, contract removal, notification-channel-closed
        // cleanup), and without this record they would leave the refcount
        // standing forever, so `cleanup_contract_if_no_interest` never fires and
        // the node holds demand nothing can retire.
        //
        // Recorded HERE and nowhere else, because this is the only site that
        // takes a refcount: a subscribe answered from the local store takes
        // none. Driving release from the record rather than from the
        // subscription set is what makes over-release impossible — a decrement
        // for a pair that never incremented would fall on interest a real
        // client holds, which is strictly worse than the leak.
        //
        // The obligation is recorded whether or not the FULL key resolves, and
        // that is load-bearing rather than defensive. `run_executor_subscribe`
        // usually bootstraps the body, but `finalize_originator_subscribe` calls
        // `add_local_client` OUTSIDE its `if have_body` guard
        // (`operations/subscribe.rs`), so a subscribe whose
        // `fetch_contract_if_missing` timed out inside its 2 s window takes the
        // refcount and still returns `Ok(())` with no code blob stored. On that
        // path `lookup_key` — which resolves through
        // `ContractStore::code_hash_from_id` — is `None`. Recording only when
        // it is `Some` therefore left the whole leak standing on the feature's
        // PRIMARY path (a delegate subscribing to a contract this node has never
        // seen), reported as a `warn!` and nothing else.
        //
        // Falling back to an instance-only key is exact, not a guess.
        // `InterestManager::local_interests` is keyed by `ContractKey`, whose
        // `Hash`/`Eq` are INSTANCE-ONLY (freenet-stdlib `contract_interface/
        // key.rs`), and the hash index derives from `id().as_bytes()`
        // (`ring::interest::contract_hash`), so `remove_local_client` and
        // `cleanup_contract_if_no_interest` resolve exactly the entry
        // `add_local_client` created with the full key. Same device as the
        // `probe_key` in `node.rs`. The full key is still preferred where it is
        // available, so logs and any future code-hash-sensitive consumer see the
        // real one.
        match contract_handler.executor().op_manager_handle() {
            Some(op_manager) => {
                let key = contract_handler
                    .executor()
                    .lookup_key(&pending.contract_id)
                    .unwrap_or_else(|| {
                        ContractKey::from_id_and_code(
                            pending.contract_id,
                            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
                        )
                    });
                // A `false` means this node already held the pair's
                // obligation (the boot-time restore recorded it while this
                // subscribe was in flight, #5493); `record_delegate_demand`
                // has then given back the refcount this subscribe took.
                record_delegate_demand(&op_manager, pending.contract_id, delegate_key, key);
            }
            None => {
                // No `OpManager` means no `run_executor_subscribe` ran, so no
                // refcount was taken and there is nothing to record. Reachable
                // only from a test executor built without one.
                tracing::debug!(
                    contract = %pending.contract_id,
                    delegate_key = %delegate_key,
                    "Delegate subscribe resolved on an executor with no OpManager; \
                     no local interest was taken, so none is recorded (#5542)"
                );
            }
        }
        tracing::debug!(
            contract = %pending.contract_id,
            delegate_key = %delegate_key,
            "Delegate subscribed to a contract this node had not seen: body \
             bootstrapped, network subscription established, demand registered \
             and the notification hook installed (#5542)"
        );
    }
    contract_op_response_msg(pending.kind, pending.contract_id, pending.context, outcome)
}

/// Run one delegate-originated network operation, OFF the serial loop (#5542).
///
/// Both entry points are the node-internal ones that already exist and already
/// take a bare `ContractInstanceId`, which is all a delegate has:
///
/// * GET -> `start_delegate_sub_op_get(.., return_contract_code: true)` (#6636).
///   The code is requested so the contract arrives complete and the full
///   `ContractKey` can be formed locally, which is what makes the delegate's
///   next operation on that contract an ordinary local hit.
/// * SUBSCRIBE -> `run_executor_subscribe`, which bootstraps the body,
///   registers demand and establishes the network subscription. NOT the client
///   `Get { subscribe: true }` path: that one needs a subscription listener
///   channel, a client id and a request id, none of which a delegate has.
///
/// No timeout of its own. The caller wraps the whole off-loop body in
/// `PARK_WORK_BUDGET` (75 s, under `PARK_TTL`), so an operation that outruns
/// the budget is reported as unresolved by the `ParkGuard` and the delegate is
/// told. A sub-op GET whose receiver is dropped that way continues in the
/// background until it ends (bounded by its retries, each attempt by
/// `OPERATION_TTL`, plus stream assembly) and leaks nothing; the same is already true
/// of `Executor::local_state_or_from_network`.
///
/// RESIDUAL, on the SUBSCRIBE branch, and it is NARROWER than it first looks —
/// but only because the broader case is now actually fixed, so read both halves
/// before concluding anything from this note.
///
/// `run_executor_subscribe` reaches `finalize_originator_subscribe`, whose last
/// side effects are `interest_manager.add_local_client` (a per-contract
/// REFCOUNT, taking no client id, explicitly non-idempotent) and then
/// `broadcast_change_interests`.
///
/// The BROAD case — that nothing on any delegate path could ever decrement what
/// this takes, so the three ordinary paths that drop a delegate subscription
/// left the interest standing forever — is closed by
/// `wasm_runtime::delegate_interest`, which records the obligation at the point
/// the caller installs the subscription hook and discharges it at all three
/// removal sites. An earlier version of this note reasoned only about the
/// cancellation window below and ASSUMED the success path was balanced. It was
/// not; the balancing decrement is the client-disconnect sweep, and a delegate
/// never reaches it.
///
/// What remains: cancelling the future BETWEEN `add_local_client` and its
/// return takes the refcount while this reports `Failed`, so the caller
/// installs no hook and records no obligation, and a later retry takes a second
/// refcount for one logical subscriber. Still not compensated for, and for an
/// unchanged reason: this side of the call cannot tell whether
/// `add_local_client` ran, so a decrement on the wrong branch would release
/// interest some OTHER subscriber holds — strictly worse than the leak.
/// Closing it means making the registration transactional inside `subscribe`,
/// which is a change to that operation rather than to this caller. The window
/// is the tail of a 75 s budget and each occurrence costs one unreleased
/// interest entry.
async fn run_contract_op_off_loop(
    op_manager: std::sync::Arc<crate::node::OpManager>,
    pending: &delegate_park::PendingContractOp,
) -> delegate_park::ContractOpOutcome {
    use delegate_park::{ContractOpKind, ContractOpOutcome};
    match pending.kind {
        ContractOpKind::Get => {
            let (_tx, rx) = crate::operations::get::op_ctx_task::start_delegate_sub_op_get(
                &op_manager,
                pending.contract_id,
                /* return_contract_code */ true,
            );
            match rx.await {
                Ok(crate::operations::get::op_ctx_task::SubOpGetOutcome::Found(result)) => {
                    ContractOpOutcome::Fetched(Some(result.state))
                }
                Ok(crate::operations::get::op_ctx_task::SubOpGetOutcome::NotFound(reason)) => {
                    tracing::debug!(
                        contract = %pending.contract_id,
                        %reason,
                        "Delegate network GET: contract not found on the network"
                    );
                    ContractOpOutcome::Fetched(None)
                }
                Ok(crate::operations::get::op_ctx_task::SubOpGetOutcome::Infra(err)) => {
                    ContractOpOutcome::Failed(err.to_string())
                }
                Err(_) => ContractOpOutcome::Failed("sub-op GET task dropped".to_string()),
            }
        }
        ContractOpKind::Subscribe => {
            let executor_tx =
                crate::message::Transaction::new::<crate::operations::subscribe::SubscribeMsg>();
            match crate::operations::subscribe::run_executor_subscribe(
                op_manager,
                pending.contract_id,
                executor_tx,
            )
            .await
            {
                Ok(()) => ContractOpOutcome::Subscribed,
                Err(err) => ContractOpOutcome::Failed(err.to_string()),
            }
        }
    }
}

/// Drive the permission prompts for one delegate iteration and build the
/// `UserResponse` messages to feed back.
///
/// Extracted so the PARKED path (spawned off the loop) and the inline fallback
/// (taken only when the park cap is hit) run byte-identical logic. Inlining it
/// twice is how the denied/timed-out branch silently diverges.
async fn run_user_input_prompts<P>(
    prompter: &P,
    requests: Vec<UserInputRequest<'static>>,
    delegate_key: &DelegateKey,
    delegate_key_str: &str,
    caller: CallerIdentity,
    // The hosted user the prompts belong to: the run's own user. A hosted
    // node shows each prompt only to its owner (`user_input::UserInputPrompter`).
    owner: Option<crate::wasm_runtime::UserId>,
    // Answers are appended AS THEY ARRIVE rather than returned at the end, so a
    // caller whose overall budget expires mid-sequence still keeps the ones a
    // human already answered (#5544 S6).
    sink: &std::sync::Mutex<Vec<InboundDelegateMsg<'static>>>,
) where
    P: UserInputPrompter,
{
    for req in requests {
        let request_id = req.request_id;
        let response = match prompter
            .prompt(&req, delegate_key_str, caller.clone(), owner)
            .await
        {
            Some((_, response)) => response,
            None => {
                tracing::warn!(
                    request_id,
                    delegate = %delegate_key,
                    "User input request timed out or was denied"
                );
                // Send an empty response so the delegate knows the request
                // was denied/timed out, rather than leaving it waiting forever.
                ClientResponse::new(Vec::new())
            }
        };
        sink.lock()
            .unwrap()
            .push(InboundDelegateMsg::UserResponse(UserInputResponse {
                request_id,
                response,
                // UserInputRequest has no context field, so we use default.
                // The delegate's actual context is maintained separately in
                // the process_outbound loop in delegate.rs.
                context: DelegateContext::default(),
            }));
    }
}

/// Loop-side context that lets a delegate run PARK instead of blocking.
///
/// `None` for callers with no loop behind them (direct unit-test calls), which
/// keep the legacy inline behaviour exactly. Mirrors the
/// `deferral: Option<&mut DeferralCtx>` shape `handle_contract_event` already
/// uses for #4391.
struct ParkingCtx<'a> {
    park: &'a mut delegate_park::DelegateParkCtx,
    /// Where the residual messages go once the (possibly resumed) run finishes.
    delivery: delegate_park::Delivery,
    /// The client responder a RESUMED run is already holding (it was taken from
    /// the channel when the run first parked, so it cannot be re-taken by event
    /// id). Borrowed, not owned: if the run parks again the value moves into the
    /// new continuation, and if it completes the caller reads what is left here
    /// and answers the client. A fresh run passes `&mut None`.
    carried_responder: &'a mut Option<StashedResponder>,
    /// Whether this run's loop time is charged to the NODE duty bucket too:
    /// lifecycle and wake-up runs, not notification or client runs. Carried
    /// into the continuation so a resumed leg is charged like the first one
    /// (see `handle_delegate_resume`).
    node_wide_duty: bool,
}

/// State carried into a delegate run that is continuing an earlier one.
///
/// Bundled rather than passed as two more positional arguments to a function
/// that already carries an `allow(too_many_arguments)`.
#[derive(Default)]
struct RunSeed {
    /// Messages this delegate emitted BEFORE an earlier park, so a round-trip
    /// that parks more than once still yields one complete response.
    accumulated: Vec<OutboundDelegateMsg>,
    /// Iterations already consumed, so `MAX_CONTRACT_REQUEST_ITERATIONS`
    /// bounds the whole round-trip and a park cannot reset it (#5544 S1).
    ///
    /// Bounds the round-trip only. A contract notification is a new invocation
    /// and legitimately starts a fresh count — see the constant's rustdoc, and
    /// #5558 for the separate gap that leaves open.
    iterations: usize,
    /// Fire-and-forget self-heal GETs already started, so
    /// `MAX_NETWORK_CONTRACT_OPS_PER_PARK` bounds the whole round-trip and
    /// neither a further iteration nor a park can reset it (#5542 finding B1).
    ///
    /// It rides HERE, beside `iterations`, because it is the same kind of
    /// budget with the same failure mode, and that failure has already been
    /// found and fixed once in this file under #5544 S1. Declared as a loop
    /// local it reset on every one of up to `MAX_CONTRACT_REQUEST_ITERATIONS`
    /// iterations, so the real ceiling was 100x the documented one.
    ///
    /// Scope boundary, the same one `iterations` carries and for the same
    /// reason: this bounds a ROUND-TRIP, including across parks. A contract
    /// NOTIFICATION is a genuinely new invocation and starts a fresh budget,
    /// which is correct — and is also why #5558, a delegate notified of its own
    /// writes, is a separate unbounded loop that this does not close.
    self_heal_fetches_started: usize,
    /// Inter-delegate hops this run has already attempted, so
    /// `MAX_UNPROMPTED_HOPS_PER_RUN` bounds the whole run across iterations
    /// and parks, like `iterations`. Counted for every run; enforced only for
    /// an unprompted one.
    hops_attempted: usize,
    /// Payload bytes of hop replies this run has already accepted, so
    /// `MAX_HOP_REPLY_BYTES_PER_RUN` bounds the whole run across iterations
    /// and parks, like `hops_attempted`.
    reply_bytes_accepted: usize,
    /// Hop replies to deliver in this run's first iteration: those a parked
    /// iteration produced, carried by the continuation. Empty for a fresh
    /// run.
    replies: Vec<delegate_park::PendingReply>,
    /// What the delegate lane's `process()` call already returned for this
    /// round-trip's first leg, when the lane handed the round-trip to the
    /// loop (`delegate_lane`). The first iteration uses it instead of calling
    /// the executor, and counts as an iteration all the same.
    first_values: Option<Vec<OutboundDelegateMsg>>,
}

/// Outcome of one delegate run.
enum DelegateRunOutcome {
    /// The run finished; these are the residual outbound messages.
    Completed(Vec<OutboundDelegateMsg>),
    /// The run PARKED awaiting off-loop work and will be resumed on a later
    /// loop iteration. The caller must NOT answer the client — it must hand the
    /// client's responder to the park entry (`attach_responder`) and return, so
    /// the client sees one response covering the whole round-trip.
    Parked,
    /// The delegate's execution FAILED, or the executor answered with a variant
    /// that is not a delegate response at all.
    ///
    /// Carries #5263's propagation through parking: before that change every
    /// such failure became an empty successful `DelegateResponse`, so a client
    /// could not tell "the delegate said nothing" from "this node is confused".
    /// Parking must not reintroduce that, so the failure is a variant of the
    /// outcome rather than being folded into `Completed`.
    ///
    /// NOT the same thing as a delegate whose off-loop work did not finish —
    /// that is a park that resumes with synthesized terminal results, and the
    /// delegate is told. This is the synchronous execution failing outright,
    /// and the CLIENT is told.
    Failed(ExecutorError),
}

/// What one delegate `process()` call answered, as the messages it emitted or
/// the error the client gets. Executor-originated errors were already logged
/// once at origin and are recorded here at DEBUG; only an unexpected `Ok`
/// variant logs ERROR here.
///
/// Shared by the contract loop's round-trip
/// (`handle_delegate_with_contract_requests`) and the delegate lane
/// (`delegate_lane::serve`), so the two cannot classify the same executor
/// answer differently.
fn delegate_response_values(
    result: Result<freenet_stdlib::client_api::HostResponse, ExecutorError>,
    delegate_key: &DelegateKey,
) -> Result<Vec<OutboundDelegateMsg>, ExecutorError> {
    match result {
        Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse { key: _, values }) => {
            Ok(values)
        }
        Ok(freenet_stdlib::client_api::HostResponse::Ok) => Ok(Vec::new()),
        Ok(_other) => {
            tracing::error!(
                delegate_key = %delegate_key,
                phase = "unexpected_response",
                "Unexpected response type from delegate request"
            );
            // An internal invariant violation, not a delegate outcome: the
            // executor answered a delegate request with a variant that is
            // not a delegate response at all. Reporting it as an empty
            // success is the same lie #5263 removes from the failure arm
            // below -- the client cannot tell "the delegate said nothing"
            // from "this node is confused". Nothing legitimate reaches
            // here, so there is no working behaviour to regress.
            //
            // #5544 keeps this prohibition and re-expresses it in the
            // outcome enum: this `Err` becomes `Failed`, never `Completed`.
            Err(ExecutorError::other(anyhow::anyhow!(
                "unexpected response variant for a delegate request on {delegate_key}"
            )))
        }
        Err(err) => {
            // Downgrade "not found" to warn — expected during legacy
            // migration probes when old delegate WASM isn't on this node.
            //
            // The LOG is downgraded, the ANSWER is not (#5727): the client
            // gets the typed `DelegateError::Missing`, exactly what
            // `freenet local` answers. This used to return
            // `Completed(accumulated_messages)` — an empty successful
            // `DelegateResponse` — so a migration walk could not tell "not
            // registered here" from "registered and said nothing", and a
            // rehearsal on `freenet local` did not show what network users
            // hit (freenet/harvest#150). `Failed` carries the typed error
            // to the client; `client_events` keeps it typed rather than
            // flattening it to an `OperationError` string.
            if err.is_missing_delegate() {
                tracing::debug!(
                    delegate_key = %delegate_key,
                    "Delegate not found in store (already warned by executor)"
                );
                return Err(err);
            }
            // Caused by the request; the executor already logged it once
            // at warn with the key.
            if err.is_params_mismatch() {
                tracing::debug!(
                    delegate_key = %delegate_key,
                    "Delegate request refused: parameters do not match the delegate key"
                );
                return Err(err);
            }
            if err.is_unregister_not_local() || err.is_unregister_hosted() {
                tracing::debug!(
                    delegate_key = %delegate_key,
                    error = %err,
                    "Delegate request refused: UnregisterDelegate not allowed for this client"
                );
                return Err(err);
            }
            // A node path that did not supply the run's user; the executor
            // already logged it with the key (at warn the first time).
            if err.is_hosted_run_without_user() {
                tracing::debug!(
                    delegate_key = %delegate_key,
                    "Delegate run refused: a hosted node runs a delegate only on \
                     behalf of a user"
                );
                return Err(err);
            }
            // Every `Err` producer (executor, delegate lane, runtime pool) has
            // already logged this failure at its origin; keep this boundary at
            // DEBUG to avoid duplicate ERROR lines per failed delegate call.
            tracing::debug!(
                delegate_key = %delegate_key,
                error = %err,
                phase = "execution_failed",
                "Failed executing delegate request"
            );
            Err(err)
        }
    }
}

/// The executor call an iteration of a delegate round-trip makes, chosen by
/// [`next_call`].
struct RoundCall {
    req: DelegateRequest<'static>,
    /// `Some(target)` when this call delivers a hop reply from `target`: the
    /// call then names `target` as `caller_delegate` (and no origin
    /// contract). `None` for the iteration's batch, which carries the run's
    /// own origin.
    reply_from: Option<DelegateKey>,
}

/// Choose the ONE executor call an iteration makes: the batch `req` when it
/// has inbound, otherwise the oldest queued hop reply, otherwise `req` with
/// its empty inbound (the call an iteration that only sent messages has
/// always made).
///
/// One call per iteration is what bounds a run's work: each call's output is
/// processed before the next call, so an iteration holds at most one call's
/// output (the runtime's per-call budget), and a run makes at most
/// `MAX_CONTRACT_REQUEST_ITERATIONS` calls, the same ceiling as before
/// replies existed. The batch goes first because it answers the delegate's
/// own requests; queued replies follow, one per iteration.
///
/// A reply is delivered in a call of its own, naming the replying delegate as
/// `caller_delegate`. So while the delegate processes a reply it sees
/// `MessageOrigin::Delegate(target)`, the same origin every other inbound
/// `DelegateMessage` carries (`resolve_message_origin`: an inter-delegate
/// message replaces any WebApp or inherited origin, and a non-local
/// connection still gets none). In the batch it would run under the RUN's
/// origin, for instance a web app's attestation. Any prompt the delegate
/// raises while handling a reply is still shown under the run's own app
/// identity (`caller_identity_from_origin`), since the run is the one
/// prompting.
///
/// The origin comes from [`delegate_park::PendingReply::from`], recorded by
/// the hop that ran the target, never from a field of the message. A
/// `DelegateMessage` that reached `req` by any other route would run in the
/// batch under the run's origin, the same as before replies existed.
fn next_call(
    req: DelegateRequest<'static>,
    replies: &mut std::collections::VecDeque<delegate_park::PendingReply>,
    delegate_key: &DelegateKey,
    params: &Parameters<'static>,
) -> RoundCall {
    let empty_batch = matches!(
        &req,
        DelegateRequest::ApplicationMessages { inbound, .. } if inbound.is_empty()
    );
    if empty_batch && let Some(delegate_park::PendingReply { from, msg }) = replies.pop_front() {
        // The hop sets both from the key it ran (`split_hop_output` and the
        // `PendingReply` it builds); a second producer that let them drift
        // would show a receiver one delegate in `sender` and another as its
        // attested origin.
        debug_assert_eq!(
            from, msg.sender,
            "a hop reply's recorded origin and its sender must agree"
        );
        return RoundCall {
            req: DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: params.clone(),
                inbound: vec![InboundDelegateMsg::DelegateMessage(msg)],
            },
            reply_from: Some(from),
        };
    }
    RoundCall {
        req,
        reply_from: None,
    }
}

/// Count and log, once, `n` hop replies to `delegate_key` that were not
/// delivered or not handled, and why.
fn note_dropped_replies(
    parking: Option<&mut ParkingCtx<'_>>,
    delegate_key: &DelegateKey,
    n: u64,
    why: &'static str,
) {
    if n == 0 {
        return;
    }
    let total = parking.map(|ctx| ctx.park.count_dropped_hop_replies(n));
    tracing::info!(
        delegate_key = %delegate_key,
        dropped = n,
        total_dropped = ?total,
        why,
        "Dropped replies to this delegate's inter-delegate messages"
    );
}

/// A hop target's output, split by [`split_hop_output`].
struct HopOutput {
    /// The one reply to the caller, if the target sent one, ready to deliver
    /// as an inbound `DelegateMessage`.
    reply: Option<DelegateMessage>,
    /// `SendDelegateMessage`s that are not delivered: to any delegate other
    /// than the caller, or a second reply.
    dropped_sends: u64,
    /// Everything else the target emitted, in order.
    other: Vec<OutboundDelegateMsg>,
}

/// Report a `ContextUpdated` that reached the contract loop, which drops it.
/// `Runtime::process_outbound` consumes every one, so this is a bug in the
/// runtime. The message holds the delegate's private context, so it must not
/// go on to a client, and only its presence is logged.
fn warn_unconsumed_context_update(delegate_key: &DelegateKey) {
    tracing::warn!(
        delegate_key = %delegate_key,
        "Dropped a ContextUpdated that the delegate runtime should have consumed"
    );
}

/// Split what a hop's target emitted: the first unprocessed
/// `SendDelegateMessage` it addressed back to `caller` is the reply; every
/// other `SendDelegateMessage` (including one marked processed, which is
/// not a send) is dropped (counted only); the rest is returned untouched for
/// the caller's run to route, except a `ContextUpdated`, which is dropped: it
/// is the target's own context, and the runtime consumes it before this.
///
/// The reply is normalized here rather than trusted as the target built it:
/// - `sender` is set to `target`, the delegate the node just ran. The caller
///   authorizes the reply on this field, so it is set on the path that
///   delivers it, from the key the node itself ran.
/// - `context` is cleared, as the runtime clears it on an outbound
///   `ApplicationMessage`: the target's context is not the caller's.
fn split_hop_output(
    values: Vec<OutboundDelegateMsg>,
    caller: &DelegateKey,
    target: &DelegateKey,
) -> HopOutput {
    let mut out = HopOutput {
        reply: None,
        dropped_sends: 0,
        other: Vec::new(),
    };
    for value in values {
        match value {
            OutboundDelegateMsg::SendDelegateMessage(mut msg)
                if out.reply.is_none() && !msg.processed && msg.target == *caller =>
            {
                msg.sender = target.clone();
                msg.context = DelegateContext::default();
                out.reply = Some(msg);
            }
            OutboundDelegateMsg::SendDelegateMessage(_) => out.dropped_sends += 1,
            OutboundDelegateMsg::ContextUpdated(_) => warn_unconsumed_context_update(target),
            other @ (OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)) => out.other.push(other),
        }
    }
    out
}

/// Handle a delegate request, including any contract request messages in the response.
///
/// When a delegate emits contract request messages, this function:
/// 1. For GET: Fetches the contract state and sends GetContractResponse back
/// 2. For PUT: Upserts the contract state via `upsert_contract_state`, queues the contract to
///    be published (`publish_delegate_put`, #6409), sends PutContractResponse back
/// 3. For UPDATE: Applies a state update via `upsert_contract_state` (which broadcasts it to
///    the nodes that hold the contract), sends UpdateContractResponse back
/// 4. For SUBSCRIBE: Registers in subscription registry, sends SubscribeContractResponse back
/// 5. Repeats until no more contract request messages
///
/// Returns the final response with contract request messages filtered out.
#[allow(clippy::too_many_arguments)]
async fn handle_delegate_with_contract_requests<CH, P>(
    contract_handler: &mut CH,
    initial_req: DelegateRequest<'static>,
    origin_contract: Option<&ContractInstanceId>,
    connection_scope: crate::client_events::ConnectionScope,
    trigger: RunTrigger,
    user_context: Option<&UserSecretContext>,
    delegate_key: &DelegateKey,
    prompter: &std::sync::Arc<P>,
    mut parking: Option<ParkingCtx<'_>>,
    // State carried in from an earlier leg of this round-trip. `RunSeed::
    // default()` for a fresh run; built from the continuation for a resume.
    seed: RunSeed,
) -> DelegateRunOutcome
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    // Extract initial params from the request (only ApplicationMessages has params we need).
    // The registration variants carry no params relevant here — registration's
    // empty response exits the loop before params are read — but they are listed
    // EXPLICITLY for local consistency with this match's style; the wildcard
    // remains only to satisfy `#[non_exhaustive]`.
    // GATE THE ORIGIN BEFORE ANY CONSUMER IN THIS FUNCTION
    // (GHSA-824h-7x5x-wfmf).
    //
    // Two consumers below read `origin_contract`: the executor call (which
    // gates again internally, so it is safe either way) and
    // `caller_identity_from_origin`, which names the calling app to the HUMAN in
    // the consent prompt. The prompt was the one that mattered: a remote caller
    // could mint a token for a well-known contract id, drive a delegate that
    // emits `RequestUserInput` with attacker-chosen text, and have the prompt
    // render that contract's identity as the requester to a local user who then
    // approves it.
    //
    // Gating here rather than at the prompt call site keeps the two consumers on
    // one value, so a future third consumer cannot be added ungated by accident.
    let origin_contract = if connection_scope.is_local() {
        origin_contract
    } else {
        None
    };
    // A run the NODE started (notification, lifecycle event, wake-up) has no
    // connection to attest an app. For a delegate another app's delegate
    // created, the node supplies that app (its first inherited origin), so
    // the child runs under its parent app here and nowhere else: a client
    // request without a token gets no origin (`resolve_message_origin`).
    let inherited_origin = if origin_contract.is_none() && is_unprompted_run(trigger) {
        contract_handler
            .executor()
            .inherited_origins_of(delegate_key)
            .into_iter()
            .next()
    } else {
        None
    };
    let origin_contract = origin_contract.or(inherited_origin.as_ref());

    let initial_params = match &initial_req {
        DelegateRequest::ApplicationMessages { params, .. } => params.clone(),
        DelegateRequest::RegisterDelegate { .. } | DelegateRequest::UnregisterDelegate(_) | _ => {
            Parameters::from(Vec::new())
        }
    };

    let mut current_req = initial_req;
    let current_params = initial_params;
    // Accumulate non-contract-request messages across iterations
    let RunSeed {
        accumulated: mut accumulated_messages,
        mut iterations,
        mut self_heal_fetches_started,
        mut hops_attempted,
        mut reply_bytes_accepted,
        replies: current_replies,
        mut first_values,
    } = seed;
    // Hop replies waiting for a call of their own, oldest first (`next_call`).
    let mut current_replies: std::collections::VecDeque<delegate_park::PendingReply> =
        current_replies.into();
    // The lane hands the loop only fresh client round-trips, which carry no
    // replies; a resumed run (which may) never has `first_values`.
    debug_assert!(first_values.is_none() || current_replies.is_empty());

    loop {
        iterations += 1;
        if iterations > MAX_CONTRACT_REQUEST_ITERATIONS {
            // KNOWN GAP: this truncation is visible to the NODE and invisible
            // to the DELEGATE. We log, return whatever accumulated, and the
            // delegate is never told it was cut short or which of its requests
            // were dropped — so it cannot retry the remainder, degrade, or
            // report the failure to its app.
            //
            // Consumer impact, concretely: a Harvest delegate bootstrapping 500
            // per-address subscriptions needs 500 iterations and silently gets
            // 100, with no signal distinguishing that from "all done".
            //
            // Surfacing it properly needs a freenet-stdlib change — there is no
            // `InboundDelegateMsg` variant or response field that can carry
            // "your run was truncated", and inventing one by appending a
            // synthetic `ApplicationMessage` would be worse, since an app
            // cannot tell it from delegate output. Deliberately NOT done here;
            // tracked separately.
            tracing::error!(
                delegate_key = %delegate_key,
                iterations = iterations,
                accumulated = accumulated_messages.len(),
                "Exceeded maximum contract request iterations, possible infinite \
                 loop — returning a TRUNCATED response; the delegate is not \
                 told, see the comment here and MAX_CONTRACT_REQUEST_ITERATIONS"
            );
            // Stays a SUCCESS deliberately (`Completed`, formerly `Ok`), and
            // this is an OPEN QUESTION, not a settled decision. Exhausting the
            // iteration budget may be a legitimate outcome for a delegate that
            // simply has more work than the cap allows, in which case
            // converting it to a failure would turn working delegates into
            // client-visible errors. Nobody has established which it is, so
            // #5263 deliberately did not touch it. Confirm the intent before
            // changing this -- tracked as #5454.
            //
            // #5544 CHANGED WHO ARRIVES HERE, which #5454 needs to know: this
            // branch carries `iterations` across parks (S1), so a delegate that
            // prompts on every re-entry used to reset the count and loop
            // forever, and now TERMINATES HERE instead. The traffic through this
            // arm shifts toward PROMPTING delegates — the hardest case for the
            // question above, since a human is waiting. See also the truncation
            // gap named at `MAX_CONTRACT_REQUEST_ITERATIONS`: the delegate is
            // not told it was cut short, which is the same question from the
            // delegate's side rather than the client's.
            //
            // Hop replies still waiting for this iteration are lost with the
            // rest of its inbound; count them, so a caller missing a reply
            // shows up somewhere.
            note_dropped_replies(
                parking.as_mut(),
                delegate_key,
                current_replies.len() as u64,
                "the run reached MAX_CONTRACT_REQUEST_ITERATIONS before delivering it",
            );
            return DelegateRunOutcome::Completed(accumulated_messages);
        }

        // Execute the delegate request, unless the delegate lane already ran
        // this first call and handed the round-trip to the loop with its
        // result (`delegate_lane`): then continue from that result, so
        // `process()` is not entered twice for one inbound batch.
        let result = match first_values.take() {
            Some(values) => Ok(values),
            // ONE executor call per iteration: the batch, or one queued hop
            // reply (`next_call`). Each call's output is processed before the
            // next call is made, so an iteration holds at most one call's
            // output (the runtime's per-call budget) and a run makes at most
            // MAX_CONTRACT_REQUEST_ITERATIONS calls, as before replies existed.
            None => {
                let call = next_call(
                    current_req,
                    &mut current_replies,
                    delegate_key,
                    &current_params,
                );
                let is_reply = call.reply_from.is_some();
                // At most one of `origin_contract` and `caller_delegate`
                // (`delegate_request_as`'s invariant): a reply names the
                // delegate that sent it, the batch carries the run's origin.
                let (call_origin, call_caller) = match &call.reply_from {
                    Some(from) => (None, Some(from)),
                    None => (origin_contract, None),
                };
                let out = delegate_response_values(
                    contract_handler
                        .executor()
                        .execute_delegate_request(
                            call.req,
                            call_origin,
                            call_caller,
                            connection_scope,
                            user_context,
                        )
                        .await,
                    delegate_key,
                );
                match out {
                    Ok(out) => Ok(out),
                    // A failed REPLY call is a dropped reply, not a failed
                    // run: earlier iterations have run (and may have saved
                    // state expecting their outputs to be handled), and the
                    // target, whose reply this was, must not be able to fail
                    // the caller's run. The failed call's context is not
                    // persisted (the runtime keeps the context from before
                    // the call), but secrets it wrote before failing stay
                    // written. The executor already logged the error at origin.
                    Err(_) if is_reply => {
                        note_dropped_replies(
                            parking.as_mut(),
                            delegate_key,
                            1,
                            "the delegate failed while handling it",
                        );
                        Ok(Vec::new())
                    }
                    Err(err) => {
                        // The run fails as before; replies still queued
                        // behind it are never delivered.
                        note_dropped_replies(
                            parking.as_mut(),
                            delegate_key,
                            current_replies.len() as u64,
                            "the delegate failed on an earlier batch of this run",
                        );
                        Err(err)
                    }
                }
            }
        };
        let values = match result {
            Ok(values) => values,
            Err(err) => return DelegateRunOutcome::Failed(err),
        };

        // Check for contract request messages (GET, PUT, UPDATE, SUBSCRIBE), delegate messages,
        // and user input requests
        let mut get_requests: Vec<GetContractRequest> = Vec::new();
        let mut put_requests: Vec<PutContractRequest> = Vec::new();
        let mut update_requests: Vec<UpdateContractRequest> = Vec::new();
        let mut subscribe_requests: Vec<SubscribeContractRequest> = Vec::new();
        let mut delegate_messages: Vec<DelegateMessage> = Vec::new();
        let mut user_input_requests: Vec<UserInputRequest<'static>> = Vec::new();

        for msg in values {
            match msg {
                OutboundDelegateMsg::GetContractRequest(req) => {
                    get_requests.push(req);
                }
                OutboundDelegateMsg::PutContractRequest(req) => {
                    put_requests.push(req);
                }
                OutboundDelegateMsg::UpdateContractRequest(req) => {
                    update_requests.push(req);
                }
                OutboundDelegateMsg::SubscribeContractRequest(req) => {
                    subscribe_requests.push(req);
                }
                OutboundDelegateMsg::SendDelegateMessage(msg) => {
                    delegate_messages.push(msg);
                }
                OutboundDelegateMsg::RequestUserInput(req) => {
                    user_input_requests.push(req);
                }
                // freenet-stdlib 0.10.0 added this variant (freenet/freenet-stdlib#98);
                // core has no unsubscribe path behind it yet (tracked in #5600).
                // `Runtime::process_outbound` already rejects it upstream, so on
                // the real runtime this arm is unreachable; the mock runtime does
                // not go through that path, so keep the same answer here. Fail
                // rather than drop: a dropped request would leave the delegate
                // waiting forever for an `UnsubscribeContractResponse` nobody
                // sends, and would read as a successful unsubscribe while the
                // subscription stays live.
                OutboundDelegateMsg::UnsubscribeContractRequest(req) => {
                    tracing::warn!(
                        delegate_key = %delegate_key,
                        contract_id = %req.contract_id,
                        "Delegate requested UnsubscribeContractRequest, which this node does not implement yet (see #5600)"
                    );
                    // The run ends here; replies still queued are never
                    // delivered.
                    note_dropped_replies(
                        parking.as_mut(),
                        delegate_key,
                        current_replies.len() as u64,
                        "the run failed on an UnsubscribeContractRequest first",
                    );
                    return DelegateRunOutcome::Failed(ExecutorError::other(anyhow::anyhow!(
                        "UnsubscribeContractRequest is not implemented by this node yet (#5600)"
                    )));
                }
                OutboundDelegateMsg::ContextUpdated(_) => {
                    warn_unconsumed_context_update(delegate_key);
                }
                other @ OutboundDelegateMsg::ApplicationMessage(_) => {
                    accumulated_messages.push(other);
                }
            }
        }

        // If no contract requests, delegate messages, or user input requests,
        // and no hop replies still queued for a call of their own, we're done
        if get_requests.is_empty()
            && put_requests.is_empty()
            && update_requests.is_empty()
            && subscribe_requests.is_empty()
            && delegate_messages.is_empty()
            && user_input_requests.is_empty()
            && current_replies.is_empty()
        {
            return DelegateRunOutcome::Completed(accumulated_messages);
        }

        let mut inbound_responses: Vec<InboundDelegateMsg<'static>> = Vec::new();
        // Hop replies produced this iteration, each with the delegate that
        // produced it; queued, then delivered one per later iteration
        // (`next_call`).
        let mut pending_replies: Vec<delegate_park::PendingReply> = Vec::new();

        // UNPROMPTED-RUN BUDGET (`delegate_capabilities`). For a delegate that
        // opted into capabilities (a manifest, registered by an app that holds
        // the Background grant; every other delegate, including an ungranted
        // manifest delegate, is untouched as before this budget existed), a
        // run no client asked for —
        // a contract notification or a lifecycle event — is admitted per
        // operation (local or network) against per-delegate and node-wide
        // per-minute allowances, plus a per-(delegate, contract) write bound
        // that caps the #5558 self-notification loop. Refused operations are
        // answered at once with a refusal the delegate can see (GET has no
        // error channel, so it reads as "not found"), and counted.
        if is_unprompted_run(trigger)
            && !(get_requests.is_empty()
                && put_requests.is_empty()
                && update_requests.is_empty()
                && subscribe_requests.is_empty())
            && let Some(caps) = contract_handler.executor().delegate_capabilities()
            && caps.is_budgeted(delegate_key)
        {
            admit_unprompted_ops(
                &caps,
                delegate_key,
                &mut get_requests,
                &mut put_requests,
                &mut update_requests,
                &mut subscribe_requests,
                &mut inbound_responses,
            );
        }
        // Delegate PUT/UPDATEs whose contract asked for related contracts this
        // node does not hold. Their network fetch is off-loaded with the rest of
        // this iteration's slow work rather than awaited here (#5544 stall 1).
        let mut deferred_upserts: Vec<delegate_park::PendingUpsert> = Vec::new();
        // Delegate GET/SUBSCRIBE requests naming a contract this node has never
        // seen. Off-loaded with the rest of this iteration's slow work for the
        // same reason as `deferred_upserts` (#5542) — the work is a network
        // operation and this is the serial loop.
        let mut pending_contract_ops: Vec<delegate_park::PendingContractOp> = Vec::new();
        // NOTE on `self_heal_fetches_started`: it is bound from `RunSeed` ABOVE
        // this loop, deliberately. It counts the UPDATE arm's fire-and-forget
        // self-heal GETs, which are not in `pending_contract_ops` because
        // nothing parks them, and it shares the
        // `MAX_NETWORK_CONTRACT_OPS_PER_PARK` budget with the parked ops so the
        // documented node-wide ceiling of MAX_PARKED_DELEGATES (64) x 4 = 256
        // is a statement about ALL delegate-originated network work.
        //
        // Declaring it here — inside the loop, as the first version of this fix
        // did — reset it on every iteration and made the real ceiling 100x the
        // documented one. Do NOT move it back; the parked half tolerates a
        // loop-local count only because parking ends the run, and the self-heal
        // half has no such serialisation.
        //
        // Whether this executor can reach the network at all. `None` on the
        // mock/in-process executors used by unit tests and by
        // `handle_delegate_notification`'s test seams; those keep the
        // pre-#5542 local-only answers rather than pretending to have tried.
        let can_reach_network = contract_handler.executor().op_manager_handle().is_some();

        // Process PUT requests: store the state here, queue it to be published,
        // and send the result back. The store broadcasts the change to nodes that
        // already hold the contract; `publish_delegate_put` runs the PUT that
        // takes a new contract to the network (#6409).
        if !put_requests.is_empty() {
            tracing::debug!(
                delegate_key = %delegate_key,
                count = put_requests.len(),
                "Processing PutContractRequest messages from delegate"
            );

            for req in put_requests {
                let contract_key = req.contract.key();
                let context = req.context;

                // Refused as for a client's PUT (#2257): the PUT driver would
                // refuse to publish it, after the delegate was told `Ok`.
                if contains_debug_sections(req.contract.data()) {
                    let sections = debug_sections(req.contract.data()).join(", ");
                    let err = ContractError::DebugWasmRejected { sections };
                    tracing::warn!(
                        contract = %contract_key,
                        error = %err,
                        "A delegate's PutContractRequest failed"
                    );
                    inbound_responses.push(InboundDelegateMsg::PutContractResponse(
                        PutContractResponse {
                            contract_id: *contract_key.id(),
                            result: Err(err.to_string()),
                            context,
                        },
                    ));
                    continue;
                }

                // Deferrable: on a missing related contract this returns
                // immediately with the ids instead of awaiting a network GET on
                // the serial loop (#5544 stall 1). Where parking is
                // unavailable the fetch still happens, just inline, below.
                let update = Either::Left(req.state);
                let outcome = contract_handler
                    .executor()
                    .upsert_contract_state_deferrable(
                        contract_key,
                        update.clone(),
                        req.related_contracts.clone(),
                        Some(req.contract.clone()),
                    )
                    .await;

                let result = match outcome {
                    Ok(UpsertOutcome::Completed(r)) => Ok(r),
                    Ok(UpsertOutcome::DeferRelated(missing))
                        if parking.is_some()
                            && deferred_upserts.len()
                                < delegate_park::MAX_DEFERRED_UPSERTS_PER_PARK =>
                    {
                        deferred_upserts.push(delegate_park::PendingUpsert {
                            id: delegate_park::UpsertId::next(),
                            key: contract_key,
                            update,
                            related_contracts: req.related_contracts,
                            code: Some(req.contract),
                            is_put: true,
                            context,
                            missing,
                        });
                        continue;
                    }
                    Ok(UpsertOutcome::DeferRelated(missing)) if parking.is_some() => {
                        // Past MAX_DEFERRED_UPSERTS_PER_PARK. REFUSE — do not
                        // fall back inline (#5544 M5).
                        //
                        // My own note at the park-cap fallback says refusing to
                        // inline "is NOT defensible" when the wait is a network
                        // op, and that reasoning applies here: nothing caps
                        // `put_requests.len()`, so a delegate emitting 100
                        // deferring PUTs would serialize ~100 x
                        // RELATED_FETCH_TIMEOUT on the loop — about 16 minutes.
                        // Surfacing MissingRelated is what the depth cap already
                        // does one level up.
                        let id = missing.first().copied().unwrap_or(*contract_key.id());
                        tracing::warn!(
                            contract = %contract_key,
                            cap = delegate_park::MAX_DEFERRED_UPSERTS_PER_PARK,
                            "Refusing a delegate PUT past the per-park deferral cap \
                             rather than fetching inline on the serial loop (#5544 M5)"
                        );
                        Err(ExecutorError::missing_related(id))
                    }
                    Ok(UpsertOutcome::DeferRelated(_)) => {
                        // No parking context at all (direct unit-test calls):
                        // keep the legacy inline fetch rather than failing.
                        contract_handler
                            .executor()
                            .upsert_contract_state(
                                contract_key,
                                update,
                                req.related_contracts,
                                Some(req.contract),
                            )
                            .await
                    }
                    Err(err) => Err(err),
                };

                let put_result = match publish_delegate_put(
                    contract_handler,
                    delegate_key,
                    contract_key,
                    result,
                ) {
                    Ok(_) => Ok(()),
                    Err(err) => {
                        tracing::warn!(
                            contract = %contract_key,
                            error = %err,
                            "A delegate's PutContractRequest failed"
                        );
                        Err(format!("{err}"))
                    }
                };

                inbound_responses.push(InboundDelegateMsg::PutContractResponse(
                    PutContractResponse {
                        contract_id: *contract_key.id(),
                        result: put_result,
                        context,
                    },
                ));
            }
        }

        // Process GET requests
        if !get_requests.is_empty() {
            tracing::debug!(
                delegate_key = %delegate_key,
                count = get_requests.len(),
                "Processing GetContractRequest messages from delegate"
            );

            for req in get_requests {
                let contract_id = req.contract_id;
                let context = req.context;

                // LOCAL FIRST, and "local" means A STATE, not a known key.
                //
                // `lookup_key` answering `Some` says this node knows the
                // contract's CODE; `fetch_contract` can still return
                // `Ok((None, _))` for it, because the code and the state are
                // separately present. That third shape is not a rare corner: it
                // was observed on a live two-node run of
                // `test_delegate_get_reaches_the_network_for_an_unseen_contract`,
                // where the publishing peer's PUT had propagated the container
                // to the delegate's node without its state, and it produced
                // EXACTLY the #5542 symptom — a silent `state: None` the
                // delegate cannot tell from an empty contract — while sailing
                // past a fix that only handled the `lookup_key` miss.
                //
                // So all three local-miss shapes (no key, key but no state, key
                // but a failing read) fall through to the same network path
                // below. This mirrors `Executor::local_state_or_from_network`,
                // which likewise treats a failed `state_store.get` as a miss
                // rather than as an answer.
                let local_state = match contract_handler.executor().lookup_key(&contract_id) {
                    Some(full_key) => {
                        match contract_handler
                            .executor()
                            .fetch_contract(full_key, false)
                            .await
                        {
                            Ok((Some(state), _)) => {
                                // Local delegate read hit: count as genuine local
                                // client demand in HostingCache (#6636).
                                if let Some(op_manager) =
                                    contract_handler.executor().op_manager_handle()
                                {
                                    op_manager.ring.touch_hosting(&full_key);
                                }
                                Some(state)
                            }
                            Ok((None, _)) => None,
                            Err(err) => {
                                tracing::warn!(
                                    contract = %contract_id,
                                    error = %err,
                                    "Failed to fetch contract for delegate GetContractRequest"
                                );
                                None
                            }
                        }
                    }
                    None => None,
                };
                let state = match local_state {
                    Some(state) => Some(state),
                    None => {
                        // #5542. The contract is not in the local store, which
                        // until now ended the request: the delegate got
                        // `state: None` and no attempt was ever made to reach
                        // the network. That is what made a delegate's whole
                        // reason for existing conditional on a browser tab
                        // being open to prime the store first.
                        //
                        // NOT awaited here. This runs on the serial
                        // `contract_handling` loop, and a sub-op GET runs to
                        // SUB_OP_FETCH_TIMEOUT (120 s) — awaiting it inline
                        // would freeze every GET, PUT, UPDATE, subscribe
                        // registration and notification delivery on the node
                        // for that long. Park instead and answer on the
                        // resumed run, carrying the delegate's own
                        // `DelegateContext` across the gap.
                        if parking.is_some()
                            && can_reach_network
                            && !delegate_network_op_banned(contract_handler, &contract_id)
                            && pending_contract_ops.len() + self_heal_fetches_started
                                < delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK
                        {
                            pending_contract_ops.push(delegate_park::PendingContractOp {
                                id: delegate_park::PendingContractOp::next_id(),
                                contract_id,
                                kind: delegate_park::ContractOpKind::Get,
                                context,
                            });
                            continue;
                        }
                        // REFUSED, never run inline: see
                        // `MAX_NETWORK_CONTRACT_OPS_PER_PARK` and #5544's note
                        // at its own park-cap fallback, which says in terms
                        // that the fallback is not inheritable by a delegate
                        // operation that reaches the network.
                        //
                        // The refusal is INVISIBLE TO THE DELEGATE, and that is
                        // a real limitation rather than an oversight:
                        // `GetContractResponse` carries `Option<WrappedState>`
                        // and no error channel, so a refusal, a network
                        // NotFound and an unreachable network are all `None`.
                        // Fixing that is #5542 scope item 4 and needs a
                        // freenet-stdlib wire change; faking a distinction here
                        // would be worse than naming the gap.
                        tracing::warn!(
                            contract = %contract_id,
                            delegate_key = %delegate_key,
                            can_reach_network,
                            parking = parking.is_some(),
                            inflight = pending_contract_ops.len(),
                            "Refusing a delegate GET for a contract this node has \
                             not seen: no network reach, or past \
                             MAX_NETWORK_CONTRACT_OPS_PER_PARK. Answering with \
                             `state: None`, which the delegate cannot tell from \
                             a genuine NotFound (#5542 scope item 4)"
                        );
                        None
                    }
                };

                inbound_responses.push(InboundDelegateMsg::GetContractResponse(
                    GetContractResponse {
                        contract_id,
                        state,
                        context,
                    },
                ));
            }
        }

        // Process UPDATE requests (fire-and-forget: apply update, send result back).
        // This calls upsert_contract_state which propagates to the network
        // automatically via BroadcastStateChange when the state actually changes.
        // Only UpdateData::State and UpdateData::Delta are supported; compound variants
        // (StateAndDelta, Related*) are rejected because the delegate API doesn't
        // currently provide the related contract information needed to resolve them.
        if !update_requests.is_empty() {
            tracing::debug!(
                delegate_key = %delegate_key,
                count = update_requests.len(),
                "Processing UpdateContractRequest messages from delegate"
            );

            for req in update_requests {
                let contract_id = req.contract_id;
                let context = req.context;

                // Look up the full key from the instance id
                let result = match contract_handler.executor().lookup_key(&contract_id) {
                    Some(full_key) => {
                        let update_value: Either<WrappedState, StateDelta<'static>> = match req
                            .update
                        {
                            freenet_stdlib::prelude::UpdateData::State(state) => {
                                Either::Left(WrappedState::from(state.into_bytes()))
                            }
                            freenet_stdlib::prelude::UpdateData::Delta(delta) => {
                                Either::Right(delta)
                            }
                            // StateAndDelta, RelatedState, RelatedDelta, RelatedStateAndDelta
                            // are not supported because the delegate API doesn't provide the
                            // related contract context needed to resolve them. Future
                            // `UpdateData` variants (the enum is `#[non_exhaustive]` since
                            // stdlib 0.6.0) fall through the same "unsupported" branch and
                            // are similarly rejected with a warn-level log.
                            other @ freenet_stdlib::prelude::UpdateData::StateAndDelta {
                                ..
                            }
                            | other @ freenet_stdlib::prelude::UpdateData::RelatedState { .. }
                            | other @ freenet_stdlib::prelude::UpdateData::RelatedDelta { .. }
                            | other @ freenet_stdlib::prelude::UpdateData::RelatedStateAndDelta {
                                ..
                            }
                            | other => {
                                tracing::warn!(
                                    contract = %contract_id,
                                    variant = ?std::mem::discriminant(&other),
                                    "Unsupported UpdateData variant in delegate UpdateContractRequest \
                                     (only State and Delta are supported)"
                                );
                                inbound_responses.push(InboundDelegateMsg::UpdateContractResponse(
                                    UpdateContractResponse {
                                        contract_id,
                                        result: Err("Unsupported UpdateData variant".to_string()),
                                        context,
                                    },
                                ));
                                continue;
                            }
                        };

                        // Deferrable, exactly as the PUT arm above (#5544
                        // stall 1): a missing related contract off-loads its
                        // network GET instead of pinning the serial loop.
                        let outcome = contract_handler
                            .executor()
                            .upsert_contract_state_deferrable(
                                full_key,
                                update_value.clone(),
                                RelatedContracts::default(),
                                None,
                            )
                            .await;
                        match outcome {
                            Ok(UpsertOutcome::Completed(r)) => Ok(r),
                            Ok(UpsertOutcome::DeferRelated(missing))
                                if parking.is_some()
                                    && deferred_upserts.len()
                                        < delegate_park::MAX_DEFERRED_UPSERTS_PER_PARK =>
                            {
                                deferred_upserts.push(delegate_park::PendingUpsert {
                                    id: delegate_park::UpsertId::next(),
                                    key: full_key,
                                    update: update_value,
                                    related_contracts: RelatedContracts::default(),
                                    code: None,
                                    is_put: false,
                                    context,
                                    missing,
                                });
                                continue;
                            }
                            Ok(UpsertOutcome::DeferRelated(missing)) if parking.is_some() => {
                                // Past the per-park cap: REFUSE, same reasoning
                                // as the PUT arm (#5544 M5).
                                let id = missing.first().copied().unwrap_or(*full_key.id());
                                tracing::warn!(
                                    contract = %full_key,
                                    cap = delegate_park::MAX_DEFERRED_UPSERTS_PER_PARK,
                                    "Refusing a delegate UPDATE past the per-park \
                                     deferral cap rather than fetching inline (#5544 M5)"
                                );
                                Err(ExecutorError::missing_related(id))
                            }
                            Ok(UpsertOutcome::DeferRelated(_)) => {
                                // No parking context: keep the legacy inline
                                // fetch rather than failing the update.
                                contract_handler
                                    .executor()
                                    .upsert_contract_state(
                                        full_key,
                                        update_value,
                                        RelatedContracts::default(),
                                        None,
                                    )
                                    .await
                            }
                            Err(err) => Err(err),
                        }
                    }
                    None => {
                        // #5542 scope item 3, DECIDED rather than left to fall
                        // out of the implementation.
                        //
                        // A delegate UPDATE for a contract this node does not
                        // hold keeps FAILING -- and now ALSO self-heals in the
                        // background, so the delegate's retry succeeds. That is
                        // the contract a CLIENT UPDATE had on this node until
                        // #5809. The client driver now WAITS for the fetch and
                        // re-applies (`drive_client_update`, the
                        // `phase = "auto_fetch_originator"` site): it runs in
                        // its own task, so waiting costs nothing. This arm runs
                        // on the contract-handling loop, where waiting on a
                        // network fetch would stall every other contract, so it
                        // keeps fail-and-retry (see "NOT bootstrapped inline"
                        // below).
                        //
                        // The client path fetches with
                        // `AutoFetchReason::Originator`, which is deliberately
                        // NOT gated on `contract_in_use` -- "suppressing it
                        // would strand the client's UPDATE behind a contract
                        // that never gets fetched". A delegate is a local
                        // originator with something waiting on the retry, which
                        // is exactly the case that reason exists for.
                        //
                        // Why a SIBLING helper and not that function: it needs a
                        // `sender_addr` to resolve a first-hop peer, and a
                        // delegate UPDATE has no sender -- the delegate is the
                        // originator, here. Handing it an address that resolves
                        // to nothing makes it log, release its cooldown slot and
                        // return, i.e. a silent no-op. It also takes a
                        // `&ContractKey`, which a delegate cannot construct for
                        // a contract it has never seen. See
                        // `try_self_heal_fetch_for_local_originator`.
                        //
                        // NOT bootstrapped inline, and not parked like GET and
                        // SUBSCRIBE. Bootstrapping would widen a delegate's
                        // write reach in one step from "contracts this node
                        // already holds" to "any contract in the keyspace,
                        // named by instance id alone", on the same change that
                        // first gives delegates network reach at all and before
                        // #5543's containment ladder exists. PUT is not
                        // comparable: it carries its own code, so a delegate can
                        // only PUT contracts it can build.
                        // Charged against the SAME per-round-trip budget as the
                        // parked GET/SUBSCRIBE ops (finding 5A; see
                        // `self_heal_fetches_started`). Past the budget the
                        // UPDATE still fails with the message below, exactly as
                        // it does when the cooldown suppresses the fetch — the
                        // delegate is never told a repair is running when none
                        // is.
                        let within_fanout_budget = pending_contract_ops.len()
                            + self_heal_fetches_started
                            < delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK;
                        let healing = can_reach_network
                            && within_fanout_budget
                            && contract_handler.executor().op_manager_handle().is_some_and(
                                |op_manager| {
                                    op_manager.try_self_heal_fetch_for_local_originator(contract_id)
                                },
                            );
                        if healing {
                            self_heal_fetches_started += 1;
                        }
                        tracing::debug!(
                            contract = %contract_id,
                            healing,
                            "Contract not found locally for delegate UpdateContractRequest"
                        );
                        // The message states the TIMESCALE, because the shared
                        // cooldown is 5 minutes and a delegate that retries once
                        // and gives up would otherwise be told to retry with no
                        // idea that the answer may not be ready yet. When the
                        // fetch was suppressed by that cooldown, say so rather
                        // than promising a repair that is not running.
                        let detail = if healing {
                            "contract not known to this node; a background fetch has been \
                             started, so retry shortly. GET or SUBSCRIBE it first to wait \
                             for it deterministically (#5542)"
                        } else {
                            "contract not known to this node and no background fetch was \
                             started (already attempted within the last 5 minutes, too many \
                             delegate network operations already in flight, this node has no \
                             network handle, or it has no connections). GET or SUBSCRIBE it \
                             first (#5542)"
                        };
                        inbound_responses.push(InboundDelegateMsg::UpdateContractResponse(
                            UpdateContractResponse {
                                contract_id,
                                result: Err(detail.to_string()),
                                context,
                            },
                        ));
                        continue;
                    }
                };

                let update_result = match result {
                    Ok(_) => Ok(()),
                    Err(err) => {
                        tracing::warn!(
                            contract = %contract_id,
                            error = %err,
                            "Failed to update contract for delegate UpdateContractRequest"
                        );
                        Err(format!("{err}"))
                    }
                };

                inbound_responses.push(InboundDelegateMsg::UpdateContractResponse(
                    UpdateContractResponse {
                        contract_id,
                        result: update_result,
                        context,
                    },
                ));
            }
        }

        // Process SUBSCRIBE requests
        // A delegate subscribes by emitting SubscribeContractRequest from
        // process(); this message path is the only way into the delegate
        // subscription registry (`wasm_runtime::delegate_subscriptions`) since
        // #5637 removed the `subscribe_contract` host function.
        // Re-asserting an ESTABLISHED subscription is idempotent: `already_subscribed`
        // short-circuits it and the registry insert is a no-op. Two subscribes for the
        // same NOT-yet-established contract in ONE invocation are not: the first is
        // parked and the second is refused, naming that reason, because parking both
        // would take two interest refcounts for one logical subscriber (#5542 M2).
        // After registration, the delegate receives ContractNotification messages when
        // the subscribed contract's state changes.
        //
        // TODO(#2830): UnsubscribeContractRequest is not yet handled. Delegates can
        // only unsubscribe implicitly via UnregisterDelegate cleanup.
        if !subscribe_requests.is_empty() {
            tracing::debug!(
                delegate_key = %delegate_key,
                count = subscribe_requests.len(),
                "Processing SubscribeContractRequest messages from delegate"
            );

            for req in subscribe_requests {
                let contract_id = req.contract_id;
                let context = req.context;

                // Same "local means A STATE, not a known key" test as the GET
                // arm above, and for the same reason. Gating on `lookup_key`
                // alone let a node that holds the contract's CODE but none of
                // its state register the notification hook and answer `Ok`,
                // taking no network subscription — so the delegate believed it
                // was subscribed to a contract this node could not tell it
                // anything about. That is the silent-on-both-sides failure
                // #5467 describes, reachable without the local store being
                // empty at all.
                // The full key when this node holds BOTH the code and a state
                // for it; `None` on all three local-miss shapes. Carried rather
                // than reduced to a bool because the local branch below now
                // needs the key to register demand (#5542 finding M4/F3).
                let local_key = match contract_handler.executor().lookup_key(&contract_id) {
                    Some(full_key) => contract_handler
                        .executor()
                        .fetch_contract(full_key, false)
                        .await
                        .ok()
                        .and_then(|(state, _)| state.map(|_| full_key)),
                    None => None,
                };
                // ORDER MATTERS: `already_subscribed` is tested FIRST, ahead of
                // the local branch. It used to come second, which was harmless
                // only while the local branch took no refcount. Now that it
                // does, testing it second would let a delegate re-subscribing
                // to a LOCAL contract take a fresh refcount on every repeat —
                // the unbounded-demand failure this gate exists to prevent,
                // reintroduced on the other branch.
                // Computed ONCE for the whole arm, and consulted before the
                // local branch as well as the network one (#5542 finding N2).
                //
                // B2 gated the three paths that reach the network. M4 then added
                // an interest registration to the LOCAL branch, which emitted
                // nothing when B2 was written, and it inherited no gate. That
                // branch calls `broadcast_change_interests`, which is a real
                // outbound wire effect: `operations.rs` -> `p2p_protoc.rs` ->
                // `broadcast.rs` builds an `InterestSync { ChangeInterests }`
                // and sends it to every connected peer, who then record this
                // node as interested and add it to their UPDATE and
                // summary/delta fan-out targets. The node would be soliciting
                // inbound traffic for a contract it has banned, which is the
                // narrow claim `contract_ban_list.rs` makes in as many words
                // ("refuse to register interest").
                //
                // `add_local_client` also outlives the message: it is the
                // refcount subscriber-primary eviction ranks on (hosting
                // invariant 3), so leaving it ungated lets a delegate pin a
                // banned contract resident indefinitely — against the strongest
                // signal the node has that it wants the contract gone.
                //
                // Gated HERE and not downstream because by
                // `handle_broadcast_change_interests` the payload is
                // `Vec<u32>` interest hashes and the `ContractInstanceId` is
                // gone.
                let op_manager_for_gate = contract_handler.executor().op_manager_handle();
                let banned = delegate_network_op_banned(contract_handler, &contract_id);
                let result =
                    if already_subscribed(&contract_id, delegate_key, op_manager_for_gate.as_ref())
                    {
                        // ALREADY HELD, so re-asserting it must be a no-op.
                        //
                        // This gate is load-bearing and is not obvious from the
                        // code it guards. Both the network path and (since M4) the
                        // local path end in `InterestManager::add_local_client`,
                        // which is a REFCOUNT and is explicitly NOT idempotent (see
                        // the `!is_renewal` gate at `operations/subscribe.rs`).
                        // the subscription registry is keyed by delegate, so
                        // the pre-#5542 arm was idempotent for free and a delegate
                        // re-subscribing in a loop cost nothing. Without this gate
                        // each repeat takes another interest refcount for one
                        // logical subscriber: demand that is never released,
                        // growing without bound, on the exact path #5467 exists to
                        // make trustworthy.
                        // A repeat records no app (see `subscribe_for_app`).
                        Ok(())
                    } else if banned {
                        // Every subscribe path refuses a banned contract, local or
                        // network. Before this the local branch answered `Ok` and
                        // advertised interest for it.
                        tracing::warn!(
                            contract = %contract_id,
                            delegate_key = %delegate_key,
                            "Refusing a delegate SUBSCRIBE for a contract this node \
                             has banned (#5542 finding N2)"
                        );
                        Err("this node has banned this contract (#5542)".to_string())
                    } else if let Some(full_key) = local_key {
                        // Contract is local, WITH state. Register the notification
                        // hook — and register DEMAND, which this branch did not do
                        // before (#5542 finding M4/F3).
                        //
                        // Without demand the copy is a zero-subscriber cached
                        // contract, so under subscriber-primary eviction (hosting
                        // invariant 3) it is the FIRST victim once capacity binds.
                        // Eviction reclaims disk through
                        // `ContractStore::remove_contract`, which wipes the
                        // registry entry and releases any hold — and the delegate is
                        // never told. That is #5467's silent-on-both-sides failure
                        // on the branch this PR left unchanged, and it is the COMMON
                        // case, because any client that has ever touched the
                        // contract puts the node on this branch.
                        //
                        // This is also what the PR's own argument demands. It says
                        // three things have to happen together — bootstrap the body,
                        // register demand so the contract is not evicted out from
                        // under the subscription, and establish the subscription.
                        // On this branch the body is already here and the node is
                        // already in the mesh for it, so item 2 was the only one
                        // missing.
                        let interest_registered =
                            match contract_handler.executor().op_manager_handle() {
                                Some(op_manager) => {
                                    if op_manager.interest_manager.add_local_client(&full_key) {
                                        crate::operations::broadcast_change_interests(
                                            &op_manager,
                                            vec![full_key],
                                            vec![],
                                        )
                                        .await;
                                    }
                                    // `false` = already held (boot-time
                                    // restore won the race across the await
                                    // above, #5493); the extra refcount has
                                    // then been returned.
                                    record_delegate_demand(
                                        &op_manager,
                                        contract_id,
                                        delegate_key,
                                        full_key,
                                    );
                                    true
                                }
                                // No `OpManager` means no eviction pressure worth
                                // guarding against either: this is a mock/in-process
                                // executor, so keep the pre-#5542 local-only answer.
                                None => false,
                            };
                        tracing::debug!(
                            contract = %contract_id,
                            delegate_key = %delegate_key,
                            interest_registered,
                            "Delegate subscribed to a contract this node already holds"
                        );
                        let durable_store =
                            contract_handler.executor().delegate_subscription_store();
                        let durability =
                            crate::wasm_runtime::delegate_subscriptions::Durability::from_store(
                                durable_store.as_ref(),
                            );
                        // The app this run acted for is recorded as an origin
                        // only if this call creates the subscription
                        // (`served_apps`).
                        crate::wasm_runtime::delegate_subscriptions::subscribe_for_app(
                            contract_id,
                            delegate_key,
                            origin_contract.copied(),
                            durability,
                        );
                        Ok(())
                    } else if parking.is_some()
                        && can_reach_network
                        && !banned
                        && pending_contract_ops.len() + self_heal_fetches_started
                            < delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK
                        && !pending_contract_ops.iter().any(|op| {
                            op.contract_id == contract_id
                                && op.kind == delegate_park::ContractOpKind::Subscribe
                        })
                    {
                        // #5542. Subscribing to a contract this node has never seen
                        // is the PRIMARY use case, not an edge case: a delegate that
                        // wants to learn about a per-address contract after the tab
                        // is closed has no other way to name it.
                        //
                        // OPENING THIS GATE ALONE WOULD SHIP THE FEATURE SILENT.
                        // The arm above does one thing — insert into
                        // the subscription registry — which is a local notification
                        // hook that nothing in `ring/` reads. It establishes no
                        // network subscription, so a delegate would subscribe
                        // successfully to a contract it has never seen and then
                        // never hear anything, which is #5467's silent-on-both-sides
                        // failure reintroduced one layer up. Three things have to
                        // happen together, and `run_executor_subscribe` is chosen
                        // because it is the one entry point that does all three:
                        //
                        //   1. bootstrap the contract body
                        //      (`finalize_originator_subscribe` ->
                        //      `fetch_contract_if_missing` -> `start_sub_op_get`),
                        //   2. register demand (`interest_manager.add_local_client`,
                        //      so the contract is kept alive rather than evicted out
                        //      from under the subscription),
                        //   3. establish the real network subscription.
                        //
                        // The notification hook (the registry
                        // insert) is then done on the loop when the park resumes, and
                        // ONLY on success — so a failed subscribe leaves no hook
                        // claiming a delivery path that does not exist.
                        //
                        // The last conjunct de-duplicates WITHIN this round trip;
                        // `already_subscribed` covers repeats ACROSS round trips.
                        // Both are needed for the refcount argument above to hold.
                        pending_contract_ops.push(delegate_park::PendingContractOp {
                            id: delegate_park::PendingContractOp::next_id(),
                            contract_id,
                            kind: delegate_park::ContractOpKind::Subscribe,
                            context,
                        });
                        continue;
                    } else {
                        // REFUSED, never inline — same rule as the GET arm above.
                        // Unlike GET, `SubscribeContractResponse.result` is a
                        // `Result<(), String>`, so this refusal IS visible to the
                        // delegate and says which of the three reasons it was.
                        let why = if !can_reach_network {
                            "this node has no network handle"
                        } else if parking.is_none() {
                            "delegate parking is unavailable on this executor"
                        } else if pending_contract_ops.iter().any(|op| {
                            op.contract_id == contract_id
                                && op.kind == delegate_park::ContractOpKind::Subscribe
                        }) {
                            // #5542 finding M2. A delegate that emits two SUBSCRIBEs
                            // for the same unseen contract in ONE invocation gets an
                            // error for the second and a success for the first,
                            // where the pre-#5542 `HashSet` arm was idempotent. The
                            // duplicate cannot simply be answered `Ok`: nothing is
                            // subscribed yet, and saying so before the network
                            // subscribe exists is the lie #5263 removed from this
                            // path. Nor can it be parked twice: two
                            // `PendingContractOp`s for one pair would take two
                            // interest refcounts for one logical subscriber. So it
                            // is refused, but refused HONESTLY — the old text
                            // blamed the fan-out cap, which was simply untrue.
                            "a subscribe for this contract is already in flight in \
                         this invocation; its response answers both"
                        } else {
                            "too many delegate network operations already in flight \
                         (MAX_NETWORK_CONTRACT_OPS_PER_PARK)"
                        };
                        tracing::warn!(
                            contract = %contract_id,
                            delegate_key = %delegate_key,
                            why,
                            "Refusing a delegate SUBSCRIBE for a contract this node \
                             has not seen (#5542)"
                        );
                        Err(format!(
                            "cannot subscribe to a contract this node has not seen: {why}"
                        ))
                    };

                inbound_responses.push(InboundDelegateMsg::SubscribeContractResponse(
                    SubscribeContractResponse {
                        contract_id,
                        result,
                        context,
                    },
                ));
            }
        }

        // Deliver delegate-to-delegate messages: one reply to the caller, no
        // further chaining.
        //
        // Design notes:
        // - ONE REPLY per hop (per message delivered). If target delegate B's
        //   output contains a SendDelegateMessage addressed back to this
        //   delegate (the caller, A), the FIRST such message is delivered to
        //   A as an inbound `DelegateMessage` in a later iteration of its own
        //   (after any batch of A's other responses), so A sees
        //   `MessageOrigin::Delegate(B)` while handling it (`next_call`).
        //   Its `sender` is set to B (`split_hop_output`). Every other
        //   SendDelegateMessage from B (to a third delegate, or a second
        //   reply to A) is dropped, counted (`count_dropped_hop_sends`) and
        //   logged once per iteration. A reply over `MAX_HOP_REPLY_BYTES`, or
        //   past `MAX_HOP_REPLY_BYTES_PER_RUN` for the run, is dropped and
        //   counted too (`count_dropped_hop_replies`).
        // - No further chaining. Delivering the reply does not run B again,
        //   and B's messages are never hopped themselves; we use
        //   execute_delegate_hop (not the full delivery loop) for that reason.
        //   A, handling the reply, may hop again: those are A's own hops,
        //   counted against A's hop cap on an unprompted run, inside A's
        //   MAX_CONTRACT_REQUEST_ITERATIONS. This prevents unbounded
        //   recursion between delegates.
        // - The reply applies to every run kind. It is kept beside A's other
        //   responses with B's key recorded next to it (`PendingReply`); if A
        //   parks in the same iteration it rides the continuation
        //   (`pending_replies`) and is delivered on resume, charged against
        //   the park byte budget while parked. Each reply is delivered in an
        //   iteration of its own (one executor call per iteration, after any
        //   batch); a reply still queued when the run reaches
        //   MAX_CONTRACT_REQUEST_ITERATIONS is dropped and counted. If A
        //   fails while handling a reply, that reply is dropped and counted
        //   and the run goes on (the failed call's context is not persisted,
        //   secrets it wrote stay written); if A fails on a batch, the run
        //   fails as before and the replies still queued are counted.
        // - Target delegate runs with the params IT was registered with on this node
        //   (`registered_delegate_params`, #5616), never the caller's and never empty
        //   ones: a delegate key is `BLAKE3(code_hash ‖ params)`, so other params would
        //   run a different instance of the target. A target whose params this node
        //   cannot establish (unregistered, or its registration record is missing or
        //   corrupt) is not run; the message is dropped and logged.
        // - The caller's delegate key is passed as `caller_delegate` so the receiver
        //   sees `MessageOrigin::Delegate(caller_key)` and can authorize on it
        //   (issue #3860). The runtime attests this identity — the calling delegate
        //   cannot forge it.
        // - Delivery runs for EVERY run kind: client-driven runs, and runs the
        //   node starts itself (contract notifications, queued notifications,
        //   lifecycle events, wake-ups). See "BACKGROUND RUNS MAY MESSAGE OTHER
        //   DELEGATES" below for why node-started runs are included. A hosted
        //   node never reaches the node-started case: it starts no delegate
        //   runs of its own (see `delegate_request`'s hosted-mode refusal).
        // - A delegate may not message ITSELF: a self-hop is refused for every
        //   run kind. It would hand the delegate an attested
        //   `MessageOrigin::Delegate` naming itself, re-entering its own
        //   `process()` mid-round-trip.
        // - What a hop runs: the target's `process()` with the message, and,
        //   if the delegate lane handed the loop a pending round-trip of the
        //   target, that round-trip first (see the lane paragraph below). The
        //   target's own contract requests in its reply are NOT executed.
        // - Bounds. One reply per hop, no chaining (above). An UNPROMPTED run
        //   makes at most `MAX_UNPROMPTED_HOPS_PER_RUN` hops, for every
        //   delegate with or without a manifest; client runs are bounded by
        //   MAX_CONTRACT_REQUEST_ITERATIONS x `MAX_OUTBOUND_MSGS_PER_RUN`,
        //   which still holds with replies because each iteration makes ONE
        //   executor call into the caller (a batch or one reply, `next_call`)
        //   whose output, under the runtime's per-call budget, is processed
        //   before the next call. The
        //   hop's loop time (including a target lane round-trip it runs first,
        //   which counts as one hop) is part of the caller's run. For a
        //   BUDGETED caller (a manifest delegate with the Background grant) it
        //   is charged to the caller's duty budget with the rest of the run; a
        //   manifest-less caller has no duty budget, so for it the hop cap is
        //   the only bound. The target is never charged for a hop it receives.
        // - The target's other output (everything but SendDelegateMessages)
        //   on an UNPROMPTED run is DROPPED, counted and logged once per hop.
        //   There is no client to return it to, and the caller's residual
        //   output is fanned out to the CALLER's registered apps labelled as
        //   the caller (`route_notification_outbound`), so merging it would
        //   publish the target's output under the caller's name. The one
        //   reply above is the target's only way back to the caller. On a
        //   client run the target's other output still goes back to the
        //   client with the caller's, as before.
        //
        // BACKGROUND RUNS MAY MESSAGE OTHER DELEGATES (Ian, 2026-11-20: "the
        // core's job isn't to protect delegates from themselves"). Until then a
        // node-started run had its hops dropped (the GHSA-824h-7x5x-wfmf
        // "scope-laundering guard"). The concern was this: an off-host caller
        // drives a delegate, correctly getting NO attested origin; that
        // delegate later runs in the background under the node-local scope,
        // and its hop reaches another delegate carrying the attested
        // `MessageOrigin::Delegate(caller_key)`. That still happens, and it is
        // accepted by design (pinned by
        // `a_remote_clients_delegate_later_attests_itself_from_a_background_run`):
        // what the receiver sees is the CALLING DELEGATE's identity, which the
        // runtime attests and which is a hash of that delegate's own code and
        // parameters, never a client's identity. A delegate that once handled
        // an unattested caller's request can later speak as itself; it cannot
        // speak as anything else. Each receiving delegate authorizes on that
        // identity and must check what it acts on, including whether the
        // calling delegate could have been steered by input it received
        // earlier. BACKGROUND CONSENT IS TRANSITIVE through a hop: a delegate
        // allowed to run in the background (granted the Background capability,
        // or manifest-less and notified of a contract it subscribed to) can
        // run any other delegate on this node in the background by messaging
        // it, whether or not that target was itself granted anything. The
        // motivating case is River's chat delegate rotating private-room
        // secrets in the background and asking a separate key-vault delegate
        // to sign. What stays enforced for CLIENT-driven runs: a hop forwards
        // the ORIGINATING connection scope, so a request arriving over a
        // non-local connection yields no attested origin at the target
        // (`resolve_message_origin`); that is unchanged. A node-started run
        // has no connection; its hops use the node-local scope it runs under.
        if !delegate_messages.is_empty() {
            tracing::debug!(
                delegate_key = %delegate_key,
                count = delegate_messages.len(),
                "Delivering delegate-to-delegate messages"
            );

            // Refused hops, tallied per iteration and logged once below so a
            // delegate emitting thousands cannot flood the log.
            let mut refused_over_cap: u64 = 0;
            let mut refused_self: u64 = 0;
            // Targets' `SendDelegateMessage`s other than the one reply each,
            // tallied and logged once per iteration for the same reason.
            let mut dropped_sends: u64 = 0;
            // Replies over a byte bound, tallied the same way.
            let mut dropped_replies: u64 = 0;
            for msg in delegate_messages {
                let target_key = msg.target.clone();
                // No self-hops; see the design notes above. Checked first and
                // not charged to the hop cap: it runs nothing.
                if target_key == *delegate_key {
                    refused_self += 1;
                    continue;
                }
                // Per-run hop cap for unprompted runs
                // (`MAX_UNPROMPTED_HOPS_PER_RUN`). Counted before every check
                // below (only the self-hop refusal above comes first), so an
                // attempt that is later dropped still uses it up: the cap
                // bounds attempts, which is what costs loop time.
                if is_unprompted_run(trigger) && hops_attempted >= MAX_UNPROMPTED_HOPS_PER_RUN {
                    refused_over_cap += 1;
                    continue;
                }
                hops_attempted += 1;
                // PER-DELEGATE EXCLUSION, second door (#5544 B2).
                //
                // This is the second executor call (`execute_delegate_hop`),
                // and it invokes the TARGET delegate, not the calling one — so
                // `dispatch_delegate_request`'s check upstream says nothing
                // about it. Delivering here while the target is parked would
                // run its `process()` mid-round-trip and clobber the parked
                // continuation's `DelegateContextCache` entry: the exact
                // corruption the exclusion exists to prevent, reached through a
                // different door.
                //
                // DROPPED rather than queued, deliberately. Delivery is not
                // guaranteed (no reply arrives for a dropped message), so
                // callers cannot rely on it.
                // Queueing it would mean replaying an ATTESTED caller identity
                // (`Some(delegate_key)`, the control that replaced the deleted
                // registration-record refusal — GHSA-824h-7x5x-wfmf) at an
                // arbitrarily later time under a scope captured earlier, and
                // deferring an attestation is not something to introduce as a
                // side effect of a stall fix. Losing a message whose delivery
                // was never guaranteed beats corrupting the target's state.
                //
                // `info!`, not `debug!`: the crate sets `release_max_level_info`
                // so a `debug!` compiles out of shipped binaries and a delegate
                // author would have no way to see why their message vanished.
                //
                // The same holds for a target whose round-trip is SUSPENDED in
                // a hop further up this call chain (see the lane paragraph
                // below): it is mid-round-trip exactly as a parked one is.
                if let Some(ctx) = parking.as_mut()
                    && (ctx.park.is_parked(&target_key) || ctx.park.is_mid_hop(&target_key))
                {
                    let total = ctx.park.count_dropped_hop();
                    tracing::info!(
                        from_delegate = %delegate_key,
                        target_delegate = %target_key,
                        total_dropped = total,
                        "Dropped an inter-delegate message: the target is \
                         mid-round-trip (parked, or suspended in this hop's \
                         caller chain) and running it now would clobber its \
                         continuation (#5544)"
                    );
                    continue;
                }

                // The same exclusion against the DELEGATE LANE
                // (`delegate_lane`): wait out a lane `process()` call of the
                // target, and hold it off the target for this hop.
                //
                // A target with a round-trip the lane HANDED TO THE LOOP (a
                // pending unit) is mid-round-trip too, but unlike a park that
                // is a routine, short state under load: the lane hands off any
                // run whose output needs the loop, and the loop drains units
                // only at the top of an iteration. Dropping the message there
                // would lose inter-delegate messages in proportion to load.
                // So the hop RUNS THE TARGET'S UNIT FIRST, here, the way
                // `claim_delegate` does for every other loop entry, and then
                // delivers. The unit is a whole client round-trip of the
                // target; it may park, in which case the message is dropped as
                // for any parked target.
                //
                // Running it nests one round-trip inside another, so two
                // limits keep that safe and bounded:
                //  * this delegate is recorded as suspended for the duration
                //    (`enter_hop_unit`), so a hop from the nested round-trip
                //    back to it is dropped by the check above instead of
                //    running it mid-round-trip;
                //  * ONE level only: a hop from inside the nested round-trip to
                //    a target with its own pending unit is dropped and counted
                //    rather than nesting again, so recursion depth is 1.
                let mut hop_claim = None;
                if let Some(ctx) = parking.as_mut()
                    && let Some(gate) = ctx.park.gate()
                {
                    if ctx.park.in_hop_unit() {
                        match gate.claim_unless_pending(&target_key).await {
                            Some(claim) => hop_claim = Some(claim),
                            None => {
                                let total = ctx.park.count_dropped_hop();
                                tracing::info!(
                                    from_delegate = %delegate_key,
                                    target_delegate = %target_key,
                                    total_dropped = total,
                                    "Dropped an inter-delegate message: the target \
                                     has a round-trip the delegate lane handed to the \
                                     loop, and this hop is already nested inside \
                                     another delegate's hop"
                                );
                                continue;
                            }
                        }
                    } else {
                        let (claim, unit) = gate.claim(&target_key).await;
                        hop_claim = Some(claim);
                        if let Some(unit) = unit {
                            let mut scope = ctx.park.enter_hop_unit(delegate_key);
                            run_lane_unit_boxed(&mut *contract_handler, &mut scope, prompter, unit)
                                .await;
                            drop(scope);
                            if ctx.park.is_parked(&target_key) {
                                let total = ctx.park.count_dropped_hop();
                                tracing::info!(
                                    from_delegate = %delegate_key,
                                    target_delegate = %target_key,
                                    total_dropped = total,
                                    "Dropped an inter-delegate message: the target's \
                                     handed-off round-trip parked when run first, and \
                                     running it now would clobber its continuation"
                                );
                                continue;
                            }
                        }
                    }
                }
                let _hop_claim = hop_claim;

                // The TARGET's registered params (#5616): see the design notes
                // above. Same rule as the notification path, for the same
                // reason: no established params, no run.
                let target_params = match contract_handler
                    .executor()
                    .registered_delegate_params(&target_key)
                {
                    Ok(params) => params,
                    Err(reason) => {
                        tracing::warn!(
                            from_delegate = %delegate_key,
                            target_delegate = %target_key,
                            %reason,
                            "Dropped an inter-delegate message: cannot establish the \
                             parameters the target was registered with (#5616)"
                        );
                        continue;
                    }
                };
                // The core sets the sender of every delivered message from the
                // delegate it ran, so receivers never depend on anything else
                // for it. Only `sender` is set here; the message's other
                // fields reach the target as the caller wrote them, as they
                // always have (a reply also has `context` and `processed`
                // reset, see `split_hop_output`).
                let mut msg = msg;
                msg.sender = delegate_key.clone();
                let target_req = DelegateRequest::ApplicationMessages {
                    key: target_key.clone(),
                    params: target_params,
                    inbound: vec![InboundDelegateMsg::DelegateMessage(msg)],
                };

                match contract_handler
                    .executor()
                    // Inter-delegate hop: the target runs under the ORIGINATING
                    // user, the one whose request led to the hop. On a hosted
                    // node every delegate run belongs to a user, so the hop
                    // gets that user's secrets and that user's delegate
                    // context, and nothing else. The user comes from the
                    // connection boundary through `user_context`, never from
                    // the message. So a delegate that calls another delegate
                    // makes that target run as the same user, as on a node that
                    // is not hosted, where `user_context` is `None` and both
                    // run under the node-local secrets. The target sees the
                    // caller as the attested origin and decides what to allow.
                    //
                    // The run's own scope rides along, never a literal
                    // `Local`: for a client-driven run that is the ORIGINATING
                    // connection's scope, so a hop driven by an off-host caller
                    // does not manufacture an attested `MessageOrigin::Delegate`
                    // the caller could not have obtained directly
                    // (GHSA-824h-7x5x-wfmf). For a node-started run it is the
                    // node-local scope that run was started with. Pinned by
                    // `inter_delegate_hop_forwards_the_runs_scope` (source) and
                    // `a_remote_client_hop_reaches_the_target_unattested`
                    // (behaviour).
                    //
                    // Scope nulls the `origin` ARGUMENT only. `msg.sender` still
                    // rides through on every path, so the target can always see
                    // which delegate sent it. The core sets that field to the
                    // key of the delegate that actually ran (above), and that
                    // key is a hash of the delegate's own code, so it is
                    // self-authenticating rather than borrowed authority.
                    //
                    .execute_delegate_hop(target_req, delegate_key, connection_scope, user_context)
                    .await
                {
                    Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse {
                        values,
                        ..
                    }) => {
                        // ONE REPLY to the caller, no further chaining: see
                        // the design notes above.
                        let HopOutput {
                            reply,
                            dropped_sends: sends,
                            other,
                        } = split_hop_output(values, delegate_key, &target_key);
                        dropped_sends += sends;
                        if let Some(reply) = reply {
                            let len = reply.payload.len();
                            // Each queued reply needs an iteration of its own
                            // (`next_call`), so a queue already as long as the
                            // iterations this run has left can never deliver
                            // another: count it now rather than retain it
                            // until the cap. This bounds the queue's LENGTH,
                            // which the byte bounds do not (a reply may be
                            // empty).
                            let queued = current_replies.len() + pending_replies.len();
                            let iterations_left =
                                MAX_CONTRACT_REQUEST_ITERATIONS.saturating_sub(iterations);
                            if len > MAX_HOP_REPLY_BYTES
                                || reply_bytes_accepted.saturating_add(len)
                                    > MAX_HOP_REPLY_BYTES_PER_RUN
                                || queued >= iterations_left
                            {
                                // Over a byte bound (see the constants) or
                                // past what the run can still deliver.
                                dropped_replies += 1;
                            } else {
                                // Queued for the caller and delivered in a
                                // later iteration of its own, after any batch
                                // (`next_call`), under the
                                // origin of `target_key`, recorded here beside
                                // the message. If the caller parks in this
                                // iteration the reply rides the continuation
                                // (`pending_replies`) and is delivered on
                                // resume.
                                reply_bytes_accepted += len;
                                pending_replies.push(delegate_park::PendingReply {
                                    from: target_key.clone(),
                                    msg: reply,
                                });
                            }
                        }
                        if is_unprompted_run(trigger) {
                            // Dropped, not merged: see the design notes above.
                            // One log line per hop, not per message.
                            if !other.is_empty() {
                                let total = parking
                                    .as_mut()
                                    .map(|ctx| ctx.park.count_dropped_hop_output(other.len()));
                                tracing::info!(
                                    from_delegate = %delegate_key,
                                    target_delegate = %target_key,
                                    dropped = other.len(),
                                    total_dropped = ?total,
                                    "Dropped the output of an inter-delegate message's \
                                     target from a background run: there is no client \
                                     to return it to, and it must not reach the \
                                     caller's apps under the caller's name"
                                );
                            }
                        } else {
                            // The rest goes back to the client with the
                            // caller's output.
                            accumulated_messages.extend(other);
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(
                            target_delegate = %target_key,
                            error = %err,
                            "Failed to deliver an inter-delegate message; the caller \
                             gets no reply to it"
                        );
                    }
                }
            }
            if refused_self > 0 {
                let total = parking
                    .as_mut()
                    .map(|ctx| ctx.park.count_refused_self_hops(refused_self));
                tracing::info!(
                    delegate_key = %delegate_key,
                    refused = refused_self,
                    total_refused = ?total,
                    "Refused inter-delegate messages a delegate addressed to itself"
                );
            }
            if dropped_sends > 0 {
                let total = parking
                    .as_mut()
                    .map(|ctx| ctx.park.count_dropped_hop_sends(dropped_sends));
                tracing::info!(
                    delegate_key = %delegate_key,
                    dropped = dropped_sends,
                    total_dropped = ?total,
                    "Dropped inter-delegate messages sent by the targets of this \
                     delegate's messages: a target may send one reply to its caller \
                     per message, and nothing else"
                );
            }
            if dropped_replies > 0 {
                let total = parking
                    .as_mut()
                    .map(|ctx| ctx.park.count_dropped_hop_replies(dropped_replies));
                tracing::info!(
                    delegate_key = %delegate_key,
                    dropped = dropped_replies,
                    total_dropped = ?total,
                    max_reply_bytes = MAX_HOP_REPLY_BYTES,
                    max_run_bytes = MAX_HOP_REPLY_BYTES_PER_RUN,
                    "Dropped replies to this delegate's inter-delegate messages: \
                     over MAX_HOP_REPLY_BYTES, past MAX_HOP_REPLY_BYTES_PER_RUN \
                     for this run, or more than the run's remaining iterations \
                     can deliver"
                );
            }
            if refused_over_cap > 0 {
                let total = parking
                    .as_mut()
                    .map(|ctx| ctx.park.count_refused_unprompted_hops(refused_over_cap));
                tracing::info!(
                    delegate_key = %delegate_key,
                    refused = refused_over_cap,
                    total_refused = ?total,
                    cap = MAX_UNPROMPTED_HOPS_PER_RUN,
                    "Refused inter-delegate messages from a background run: it \
                     reached MAX_UNPROMPTED_HOPS_PER_RUN"
                );
            }
        }

        // Off-load this iteration's SLOW work rather than awaiting it on the
        // serial `contract_handling` loop (#5544). Two kinds, both of which
        // used to pin the loop:
        //
        //   * permission prompts — `prompter.prompt()` waits on a HUMAN for up
        //     to USER_INPUT_TIMEOUT (60s), and production wires the real
        //     DashboardPrompter, so any delegate that prompts froze every
        //     GET/PUT/UPDATE/subscribe on the node for a minute. ghostkeys
        //     prompts in four places.
        //   * deferred related-contract fetches — a delegate PUT/UPDATE whose
        //     contract asks for a related contract this node lacks used to
        //     await a network GET inline, up to RELATED_FETCH_TIMEOUT (10s).
        //
        // Both are parked together under ONE continuation: an iteration can
        // produce both, and two park points would mean the second kind's work
        // was silently dropped when the first parked.
        //
        // Nothing about the delegate requires us to stay here. It is already
        // suspended at the runtime level — `process_outbound` passed
        // `RequestUserInput` on and the WASM `process()` call has returned — and
        // the deferrable upsert has already rolled back its partial work. All
        // that is needed is to re-enter the delegate when the results arrive.
        if !user_input_requests.is_empty()
            || !deferred_upserts.is_empty()
            || !pending_contract_ops.is_empty()
        {
            tracing::debug!(
                delegate_key = %delegate_key,
                prompts = user_input_requests.len(),
                deferred_upserts = deferred_upserts.len(),
                network_contract_ops = pending_contract_ops.len(),
                "Off-loading slow delegate work from the contract-handling loop"
            );

            // The caller identity passed to the prompter is built from the
            // executor's runtime context, NOT from anything the delegate could
            // influence, and `origin_contract` is already gated on
            // `connection_scope.is_local()` at the top of this function
            // (GHSA-824h-7x5x-wfmf). See `caller_identity_from_origin`.
            let caller = caller_identity_from_origin(origin_contract);
            let delegate_key_str = delegate_key.to_string();
            // The prompts belong to the run's user. A hosted node shows each
            // prompt only to that user. On a hosted node every delegate run
            // belongs to a user (a client request's or, for a hop, the
            // originating user's), so only a node that is not hosted raises
            // prompts with no owner.
            let prompt_owner = user_context.map(|u| *u.user_id());

            if let Some(ctx) = parking.as_mut() {
                // The park holds the run's delegate context while it waits:
                // the context cache drops its oldest entries when it is over
                // budget, and this entry is older than anything written while
                // the run waits. `handle_delegate_resume` puts it back. The
                // context belongs to the run's user, as `prompt_owner` does.
                let parked_context = contract_handler
                    .executor()
                    .take_delegate_context(delegate_key, prompt_owner.as_ref());
                let continuation = delegate_park::Continuation {
                    params: current_params.clone(),
                    origin_contract: origin_contract.copied(),
                    connection_scope,
                    user_context: user_context.cloned(),
                    trigger,
                    accumulated: std::mem::take(&mut accumulated_messages),
                    inbound_so_far: std::mem::take(&mut inbound_responses),
                    // Replies still queued from earlier iterations first,
                    // then this iteration's, so the resumed run delivers
                    // them oldest first.
                    pending_replies: std::mem::take(&mut current_replies)
                        .into_iter()
                        .chain(std::mem::take(&mut pending_replies))
                        .collect(),
                    // Carry the counts so the caps bound the ROUND-TRIP, not
                    // each leg (#5544 S1 for iterations; #5542 finding B1 for
                    // the fan-out budget).
                    iterations,
                    self_heal_fetches_started,
                    hops_attempted,
                    reply_bytes_accepted,
                    // Attached by the caller right after we return `Parked` (it
                    // owns the channel), or carried straight through if this run
                    // is itself a resume that is parking again.
                    responder: ctx.carried_responder.take(),
                    delivery: ctx.delivery,
                    node_wide_duty: ctx.node_wide_duty,
                    context: parked_context,
                };
                // Charge what the OFF-LOOP TASK will retain, not just what the
                // continuation points at: the prompts and the deferred upserts
                // live for exactly as long as the park, and a single upsert can
                // own a full state plus related contracts plus code.
                // ONE SOURCE for the reserve and the later enforcement.
                let fetch_allowance = ctx.park.upsert_fetch_allowance();
                let task_bytes = delegate_park::task_bytes(
                    &user_input_requests,
                    &deferred_upserts,
                    &pending_contract_ops,
                    fetch_allowance,
                );
                match ctx
                    .park
                    .park(delegate_key.clone(), continuation, task_bytes)
                {
                    delegate_park::ParkAdmission::Admitted { epoch } => {
                        // What this park OWES. The guard synthesizes terminal
                        // results for anything unresolved on EVERY exit —
                        // including panic or cancellation, which reach `Drop`
                        // and never run the task's own cleanup (#5544 P2).
                        let owed: Vec<u32> =
                            user_input_requests.iter().map(|r| r.request_id).collect();
                        // Built by `delegate_park::owed_upserts` rather than
                        // inline: the CONTEXT has to ride along or a
                        // synthesized failure cannot be matched to the request
                        // that produced it, and an inline `map` here is exactly
                        // where that was got wrong and where no test could see
                        // it. See that function.
                        let owed_upserts = delegate_park::owed_upserts(&deferred_upserts);
                        // Third owed category (#5542). Same discipline as the
                        // two above: what the park OWES is recorded here, so
                        // the guard can synthesize a terminal response on
                        // EVERY exit — including a panic or cancellation, which
                        // reach `Drop` and never run the task's own cleanup.
                        let owed_contract_ops: Vec<(
                            u64,
                            ContractInstanceId,
                            delegate_park::ContractOpKind,
                            DelegateContext,
                        )> = pending_contract_ops
                            .iter()
                            .map(|op| (op.id, op.contract_id, op.kind, op.context.clone()))
                            .collect();
                        // SINKS CREATED BEFORE THE GUARD, AND SHARED WITH IT
                        // (#5544 F2). They used to be created inside the
                        // spawned future, so `ParkGuard::drop` could not see
                        // them: on a panic or cancellation it delivered empty
                        // vectors, `answered` was empty, and EVERY owed prompt
                        // was rewritten as a denial — including ones a human
                        // had already answered. The user clicks Allow and the
                        // delegate is told denied.
                        let answers_sink: std::sync::Arc<
                            std::sync::Mutex<Vec<InboundDelegateMsg<'static>>>,
                        > = Default::default();
                        let fetch_sink: std::sync::Arc<
                            std::sync::Mutex<Vec<delegate_park::ResolvedUpsert>>,
                        > = Default::default();
                        let net_op_sink: std::sync::Arc<
                            std::sync::Mutex<Vec<delegate_park::ResolvedContractOp>>,
                        > = Default::default();
                        let guard = delegate_park::ParkGuard::new(
                            ctx.park.resume_tx().clone(),
                            delegate_key.clone(),
                            epoch,
                            owed,
                            owed_upserts,
                            answers_sink.clone(),
                            fetch_sink.clone(),
                            owed_contract_ops,
                            net_op_sink.clone(),
                        );
                        let prompter = std::sync::Arc::clone(prompter);
                        let key = delegate_key.clone();
                        let op_manager = contract_handler.executor().op_manager_handle();
                        let prompts = std::mem::take(&mut user_input_requests);
                        let upserts = std::mem::take(&mut deferred_upserts);
                        let net_ops = std::mem::take(&mut pending_contract_ops);
                        // Fire-and-forget is safe precisely because of the
                        // guard: it delivers exactly one resume even if this
                        // task is dropped, panics or is cancelled, so the park
                        // always ends, its pending queue always drains and the
                        // parked client is always answered.
                        //
                        // NOTE, load-bearing: this task deliberately captures
                        // NO `ContractHandler` and no executor — only the
                        // prompter, an OpManager handle and plain data. That is
                        // what keeps delegate `process()` globally serial on the
                        // loop even though the loop is now released mid-
                        // round-trip, which is how `DelegateContextCache`'s
                        // one-`process()`-per-delegate requirement is met
                        // without a lock. Do not hand
                        // this task the handler. See `delegate_park`'s module
                        // docs, "What parking does NOT relax".
                        GlobalExecutor::spawn(async move {
                            // Prompts and fetches run CONCURRENTLY, and the whole
                            // body is capped by PARK_WORK_BUDGET. Sequentially
                            // they could sum past PARK_TTL, at which point the
                            // loop's backstop sweep would force-resume while this
                            // task was still running and its result would be
                            // discarded. Keeping the budget below the TTL gives
                            // the guard a MARGIN in that race, not a guarantee
                            // — see `PARK_WORK_BUDGET`, where the same sentence
                            // was corrected and this copy was missed.
                            let fetches = async {
                                futures::future::join_all(upserts.into_iter().map(|pending| {
                                    let op_manager = op_manager.clone();
                                    let sink = fetch_sink.clone();
                                    async move {
                                        let fetched = fetch_related_off_loop(
                                            op_manager,
                                            pending.missing.clone(),
                                            // Not Local: this park also runs for
                                            // notifications (Delivery::Apps), which a
                                            // remote peer's UPDATE can trigger.
                                            related_fetch::FetchClass::Unattributed,
                                        )
                                        .await;
                                        // Bound what is RETAINED against what
                                        // the park reserved before fetching.
                                        let fetched = within_fetch_allowance(
                                            fetched,
                                            &pending.missing,
                                            fetch_allowance,
                                        );
                                        sink.lock().unwrap_or_else(|e| e.into_inner()).push(
                                            delegate_park::ResolvedUpsert { pending, fetched },
                                        );
                                    }
                                }))
                                .await;
                            };
                            // Delegate GET/SUBSCRIBE that must reach the network
                            // (#5542). Concurrent with the prompts and the
                            // related fetches, and under the same
                            // PARK_WORK_BUDGET: run sequentially they could sum
                            // past PARK_TTL, at which point the loop's backstop
                            // would force-resume while this task was still
                            // running and discard its result.
                            //
                            // Results land in the SHARED sink as they complete,
                            // not at the end, so a budget expiry or a panic
                            // still delivers the ones that finished — the same
                            // reason the two sinks above are shared with the
                            // guard (#5544 F2).
                            let network_ops = async {
                                let op_manager = op_manager.clone();
                                futures::future::join_all(net_ops.into_iter().map(|pending| {
                                    let op_manager = op_manager.clone();
                                    let sink = net_op_sink.clone();
                                    async move {
                                        let Some(op_manager) = op_manager else {
                                            // Unreachable: the arms only enqueue
                                            // when `can_reach_network`. Recorded
                                            // as a failure rather than dropped,
                                            // so the delegate is told either way.
                                            sink.lock().unwrap_or_else(|e| e.into_inner()).push(
                                                delegate_park::ResolvedContractOp {
                                                    outcome:
                                                        delegate_park::ContractOpOutcome::Failed(
                                                            "no op manager on this executor"
                                                                .to_string(),
                                                        ),
                                                    pending,
                                                },
                                            );
                                            return;
                                        };
                                        let outcome =
                                            run_contract_op_off_loop(op_manager, &pending).await;
                                        sink.lock().unwrap_or_else(|e| e.into_inner()).push(
                                            delegate_park::ResolvedContractOp { pending, outcome },
                                        );
                                    }
                                }))
                                .await;
                            };
                            let answers = async {
                                if !prompts.is_empty() {
                                    run_user_input_prompts(
                                        prompter.as_ref(),
                                        prompts,
                                        &key,
                                        &delegate_key_str,
                                        caller,
                                        prompt_owner,
                                        &answers_sink,
                                    )
                                    .await;
                                }
                            };
                            let done =
                                tokio::time::timeout(delegate_park::PARK_WORK_BUDGET, async {
                                    tokio::join!(answers, fetches, network_ops)
                                })
                                .await;
                            // The guard reads the sinks itself, so this path
                            // and the panic/cancellation path see the same
                            // data by construction (#5544 F2). Passing results
                            // in here is what let `Drop` see none of them.
                            if done.is_err() {
                                tracing::warn!(
                                    delegate = %key,
                                    "Off-loop delegate work exceeded PARK_WORK_BUDGET; \
                                     resuming with whatever completed"
                                );
                            }
                            guard.send();
                        });
                        return DelegateRunOutcome::Parked;
                    }
                    delegate_park::ParkAdmission::Refused(continuation) => {
                        // Node-wide park cap reached. Fall through to the
                        // pre-#5544 inline waits: they stall the loop, which is
                        // what this change exists to stop, but silently losing a
                        // user's permission prompt or a delegate's write would
                        // be worse. Restore what the refused continuation held.
                        //
                        // NOT INHERITABLE BY #5542 — read this before reusing
                        // the machinery. The fallback is defensible HERE
                        // because both inline waits are self-inflicted on the
                        // user's own node and bounded by the prompt timeout
                        // (60s) or the related fetch (10s). It is NOT
                        // defensible for a delegate GET/SUBSCRIBE that reaches
                        // the network: "inline" there means a sub-op GET on the
                        // serial loop for up to SUB_OP_FETCH_TIMEOUT (120s),
                        // reachable by any delegate once 64 others are parked.
                        // #5542 must REFUSE with an error on park exhaustion,
                        // never fall back inline.
                        let continuation = *continuation;
                        accumulated_messages = continuation.accumulated;
                        inbound_responses = continuation.inbound_so_far;
                        // The continuation held the queue and this
                        // iteration's replies together, oldest first.
                        current_replies = continuation.pending_replies.into();
                        pending_replies = Vec::new();
                        iterations = continuation.iterations;
                        self_heal_fetches_started = continuation.self_heal_fetches_started;
                        hops_attempted = continuation.hops_attempted;
                        reply_bytes_accepted = continuation.reply_bytes_accepted;
                        *ctx.carried_responder = continuation.responder;
                        // The run continues inline on this loop, so its
                        // context goes back to the cache now.
                        if let Some(context) = continuation.context {
                            contract_handler.executor().restore_delegate_context(
                                delegate_key,
                                prompt_owner.as_ref(),
                                context,
                            );
                        }
                    }
                }
            }

            // #5542 network operations are REFUSED here, never run inline —
            // the one place this function's inline fallback does not apply, and
            // the park-cap fallback below says why in its own comment: a
            // delegate GET or SUBSCRIBE awaited on this loop is a network
            // operation of up to 120 s, not a self-inflicted 10-60 s local
            // wait. Refusing loudly is the whole point; dropping them would
            // leave the delegate waiting for a response nobody would send.
            for pending in std::mem::take(&mut pending_contract_ops) {
                tracing::warn!(
                    contract = %pending.contract_id,
                    delegate_key = %delegate_key,
                    "Delegate network contract operation refused: no park was \
                     available (cap reached, or no parking context). Refused \
                     rather than awaited on the serial loop (#5542)"
                );
                let msg = contract_op_response_msg(
                    pending.kind,
                    pending.contract_id,
                    pending.context,
                    delegate_park::ContractOpOutcome::Failed(
                        "no delegate park available for a network contract operation".to_string(),
                    ),
                );
                inbound_responses.push(msg);
            }
            // Inline fallback: no parking context (direct unit-test calls), or
            // the park cap was hit.
            for pending in std::mem::take(&mut deferred_upserts) {
                inbound_responses.push(
                    run_deferred_upsert_inline(contract_handler, delegate_key, pending).await,
                );
            }
            if !user_input_requests.is_empty() {
                let sink = std::sync::Mutex::new(Vec::new());
                run_user_input_prompts(
                    prompter.as_ref(),
                    std::mem::take(&mut user_input_requests),
                    delegate_key,
                    &delegate_key_str,
                    caller,
                    prompt_owner,
                    &sink,
                )
                .await;
                inbound_responses.extend(sink.into_inner().unwrap());
            }
        }

        // Create a new request to send the responses back to the delegate
        current_req = DelegateRequest::ApplicationMessages {
            key: delegate_key.clone(),
            inbound: inbound_responses,
            params: current_params.clone(),
        };
        current_replies.extend(pending_replies);
    }
}

/// Receive a delegate notification from the optional channel.
/// Returns `std::future::pending()` if the channel is `None` or closed,
/// so the `tokio::select!` branch is effectively disabled.
async fn recv_delegate_notification(
    rx: &mut Option<DelegateNotificationReceiver>,
) -> executor::DelegateNotification {
    match rx {
        Some(rx) => match rx.recv().await {
            Some(n) => n,
            None => std::future::pending().await,
        },
        None => std::future::pending().await,
    }
}

/// Try to receive a delegate notification without blocking.
/// Returns `None` if the channel is `None`, closed, or has no pending notifications.
fn try_recv_delegate_notification(
    rx: &mut Option<DelegateNotificationReceiver>,
) -> Option<executor::DelegateNotification> {
    match rx {
        Some(rx) => rx.try_recv().ok(),
        None => None,
    }
}

/// Build a `CallerIdentity` for the permission prompt UI from the executor's
/// runtime origin context (see #3857).
///
/// The mapping is intentionally narrow: today the only attested non-`None`
/// caller is a web app via `MessageOrigin::WebApp(..)`. Every other path
/// (delegate-to-delegate, local client, missing attestation) collapses to
/// `CallerIdentity::None` and renders as `"No app caller"` in the UI.
/// Issue #3860 tracks adding a `MessageOrigin::Delegate(DelegateKey)` variant
/// and the corresponding `CallerIdentity::Delegate` row; until that lands,
/// inter-delegate calls are not distinguishable here from "no caller at all".
///
/// Extracted as a free function (rather than inlined at the call site) so
/// the mapping can be unit-tested in isolation. Without this, swapping the
/// `Some` and `None` arms — or accidentally wiring a delegate-controlled
/// value into the prompter — would not fail any test.
fn caller_identity_from_origin(origin: Option<&ContractInstanceId>) -> CallerIdentity {
    match origin {
        Some(id) => CallerIdentity::WebApp(id.to_string()),
        None => CallerIdentity::None,
    }
}

/// Inject a related contract's full state into `related_contracts` for
/// downstream propagation to the contract WASM as a `RelatedState` entry.
///
/// `RelatedContracts` exposes no public `insert`, so we use the documented
/// `missing()` + `update()` pattern: `missing()` registers the id with a
/// `None` slot, and `update()` returns a mutable iterator we can use to set
/// the slot. The slot is guaranteed to exist after `missing()`; if a caller
/// previously supplied a state for the same id via the bare
/// `related_contracts` argument on `UpdateQuery`, we overwrite it — the
/// inline `RelatedStateAndDelta` payload is the atomic package the sender
/// committed to and is preferred over any out-of-band hint.
///
/// Extracted as a free function so the conversion can be unit-tested in
/// isolation. Without that, regressions in `RelatedContracts::missing()` or
/// `update()` semantics — for instance if `missing()` ever stopped
/// guaranteeing the slot exists — would silently drop the inline state and
/// surface only as missing-message bugs in higher-level integration tests.
fn inject_related_state(
    related_contracts: &mut RelatedContracts<'static>,
    related_to: ContractInstanceId,
    state: freenet_stdlib::prelude::State<'static>,
) {
    related_contracts.missing(vec![related_to]);
    let mut state_holder = Some(state);
    for (id, slot) in related_contracts.update() {
        if id == &related_to {
            *slot = state_holder.take();
            break;
        }
    }
    debug_assert!(
        state_holder.is_none(),
        "RelatedContracts::missing() must register the slot it just declared, \
         so update() should always have a slot for the requested id"
    );
}

pub(crate) async fn contract_handling<CH, P>(
    mut contract_handler: CH,
    prompter: P,
) -> Result<(), ContractError>
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    // `Arc` so a parked delegate's off-loop prompt task can hold the prompter
    // while the loop keeps running (#5544). `DashboardPrompter` is not `Clone`
    // (it owns a `Mutex`), and the task outlives this call frame.
    let prompter = std::sync::Arc::new(prompter);
    let mut delegate_rx = contract_handler.executor().take_delegate_notification_rx();
    let mut fair_queue = fair_queue::FairEventQueue::new();

    // Lifecycle events for delegates that asked for them and whose app holds
    // the Background grant (`delegate_capabilities`). Producers `try_send`
    // into the bounded channel; the loop moves them into a due-time schedule
    // and runs a few per iteration.
    let capabilities = contract_handler.executor().delegate_capabilities();
    let mut lifecycle_rx = capabilities
        .as_ref()
        .and_then(|caps| caps.take_lifecycle_rx());
    let mut lifecycle_schedule = delegate_capabilities::LifecycleSchedule::default();
    if let Some(caps) = &capabilities {
        refresh_capability_manifests(contract_handler.executor(), caps);
        seed_node_started(caps, &mut lifecycle_schedule);
    }

    // Resume channel for PUT/UPDATE operations whose related-contract fetch was
    // off-loaded from this serial loop (#4391). Off-loop waiter tasks send the
    // fetched states back here; the loop re-runs the upsert ON the loop so WASM
    // stays serial. Unbounded is acceptable per channel-safety.md's carve-out:
    // the producer count is bounded by MAX_INFLIGHT_DEFERRALS, the receiver is
    // this loop (which drains every iteration), and there is no cycle (the
    // waiter never reads what the loop produces). The waiter sends with a
    // non-blocking `unbounded_send` (no `.await`), so it can never back-pressure
    // anything.
    let (resume_tx, mut resume_rx) = tokio::sync::mpsc::unbounded_channel::<DeferredResume>();
    // Resume channel for hosted-mode EXPORTS off-loaded from this serial loop
    // (#4531 / #4381 P5). The off-loop export task sends back the executor (to
    // return to the pool) + the result (for the client). Unbounded for the same
    // channel-safety carve-out as `resume_tx`: producers bounded by
    // MAX_CONCURRENT_EXPORTS, the receiver is this loop (drains every iteration),
    // no cycle, non-blocking `unbounded_send`.
    let (export_resume_tx, mut export_resume_rx) =
        tokio::sync::mpsc::unbounded_channel::<ExportResume>();
    let mut deferral_ctx = DeferralCtx::new(resume_tx, export_resume_tx);
    // Resume channel for delegates PARKED off this loop (#5544). Same
    // channel-safety carve-out as the two above: producers are bounded by
    // MAX_PARKED_DELEGATES, the receiver is this loop (drains every
    // iteration), the off-loop task never reads what the loop produces, and
    // the send is a non-blocking `unbounded_send`.
    let (delegate_resume_tx, mut delegate_resume_rx) =
        tokio::sync::mpsc::unbounded_channel::<delegate_park::DelegateResume>();
    let park_memory_limit = contract_handler
        .executor()
        .memory_profile()
        .effective_memory_limit(
            crate::wasm_runtime::read_total_ram_bytes()
                .unwrap_or(delegate_park::PARKED_FALLBACK_TOTAL_RAM_BYTES),
        );
    let mut park_ctx =
        delegate_park::DelegateParkCtx::with_memory_limit(delegate_resume_tx, park_memory_limit);
    // Resumes taken off `delegate_resume_rx` but not yet run, because the
    // per-iteration budget ran out. Held here rather than left in the channel
    // so the TTL backstop below can SEE them: a park whose answer is already in
    // hand must not be force-resumed (#5554). Bounded by the same thing that
    // bounds the channel — one resume per park, parks capped at
    // MAX_PARKED_DELEGATES plus the guards of already-swept parks.
    let mut delegate_resumes: std::collections::VecDeque<delegate_park::DelegateResume> =
        std::collections::VecDeque::new();

    // The DELEGATE LANE (`delegate_lane`): client delegate requests are served
    // by their own task, so they do not wait behind contract WASM on this
    // loop. Started only for an executor that provides a delegate runner (the
    // production `RuntimePool`); otherwise every delegate request comes here,
    // as before. The task is aborted with this loop. If it dies, its intake
    // closes and the sender routes requests back to this loop.
    let delegate_gate = contract_handler.executor().delegate_runner().map(|runner| {
        let gate = delegate_lane::DelegateGate::new();
        let (intake_tx, intake_rx) =
            tokio::sync::mpsc::channel(delegate_lane::LANE_INTAKE_CAPACITY);
        let lane_gate = gate.clone();
        let forward: std::sync::Arc<dyn delegate_lane::LoopForward> =
            std::sync::Arc::new(contract_handler.channel().loop_forwarder());
        // A block, so the chokepoint pin's spawn scan can read the body: it
        // runs delegates only through `runner`, never through the handler.
        let handle = GlobalExecutor::spawn(async move {
            delegate_lane::run_lane(runner, lane_gate, forward, intake_rx).await;
        });
        let mut abort = crate::util::AbortOnDrop::new();
        abort.push(handle.abort_handle());
        contract_handler
            .channel()
            .install_delegate_lane(handler::DelegateLaneIntake { tx: intake_tx });
        park_ctx.set_gate(gate.clone());
        // The abort guard rides with the gate for the loop's lifetime.
        (gate, abort)
    });

    loop {
        // Work the delegate lane handed over: the rest of a round-trip whose
        // output needs this loop. Each is a full delegate run, so bounded per
        // iteration like the resumes below. Ahead of new queued work for the
        // same reason as resumes: a
        // client is waiting on it and the delegate is held for it. What is
        // left over when the batch runs out is picked up by the
        // `has_pending_unit` guard before the select below, not by a wake.
        if let Some((gate, _)) = &delegate_gate {
            for _ in 0..MAX_LANE_UNITS_PER_ITERATION {
                let Some((claim, unit)) = gate.take_next_unit() else {
                    break;
                };
                // The claim is this unit's alone: released before the client
                // is answered.
                run_charged_lane_unit(
                    &mut contract_handler,
                    &mut park_ctx,
                    &prompter,
                    &mut fair_queue,
                    unit,
                    Some(claim),
                    tokio::time::Instant::now,
                )
                .await;
            }
        }

        // Drain resumed (deferred) upserts so a completed off-loop fetch is
        // applied promptly and its client answered, ahead of new queued work —
        // but cap the batch (each resume is a full WASM upsert) and interleave
        // with the fair queue so resumes can't head-of-line-block cached GETs.
        for _ in 0..MAX_RESUME_DRAIN_BATCH {
            match resume_rx.try_recv() {
                Ok(resume) => {
                    run_charged_resume(
                        &mut contract_handler,
                        &mut deferral_ctx,
                        &mut fair_queue,
                        resume,
                        tokio::time::Instant::now,
                    )
                    .await?;
                }
                Err(_) => break,
            }
        }

        // Resume delegates whose parked work has landed (#5544), ahead of new
        // queued work: a parked delegate is holding a client responder and,
        // possibly, requests queued behind it, so finishing it first keeps
        // latency down and releases the exclusion sooner. Bounded per
        // iteration for the same reason as the deferred-upsert drain — each
        // resume re-enters WASM — and interleaved with the fair queue so
        // resumes cannot head-of-line-block ordinary contract ops.
        //
        // Take what the off-loop tasks have sent into `delegate_resumes`. This
        // is only the FIRST read of the channel in this iteration, not a
        // snapshot the rest of the iteration may rely on: the batch below
        // awaits, and `DelegateParkCtx::expired` / `should_force_resume` each
        // re-read the channel themselves for exactly that reason (#5554). A
        // resume left unrun here is still in hand, which is what stops the TTL
        // backstop force-resuming a park whose answer has already arrived and
        // throwing away the human's response it carries.
        while let Ok(resume) = delegate_resume_rx.try_recv() {
            delegate_resumes.push_back(resume);
        }
        let mut resume_budget = MAX_RESUME_DRAIN_BATCH;
        while resume_budget > 0 {
            match delegate_resumes.pop_front() {
                Some(resume) => {
                    // Spend the WHOLE cost, including the pending requests
                    // drained behind the park — each is a full delegate run
                    // (#5544 S5).
                    let runs = run_charged_delegate_resume(
                        &mut contract_handler,
                        &mut park_ctx,
                        &prompter,
                        &mut fair_queue,
                        resume,
                        tokio::time::Instant::now,
                    )
                    .await;
                    // A resume whose park is already gone did no work, but it
                    // still costs one unit: charging zero would let a run of
                    // stale resumes spin this batch without bound.
                    resume_budget = resume_budget.saturating_sub(runs.unwrap_or(0).max(1));
                }
                None => break,
            }
        }

        // Backstop sweep for parks that neither completed nor were dropped
        // (see `PARK_TTL`). Extracted so its BUDGET is testable — see
        // `sweep_expired_parks`, which also holds the reasoning that used to
        // live here. It still runs at the top of the iteration, before the
        // export/event/notification drains and the fair-queue pop, so nothing
        // about the ordering this loop depends on has moved.
        //
        // Its budget is its OWN, not what the resume batch above has left. A
        // node with a steady stream of resumes would otherwise never sweep, and
        // the backstop exists precisely for the case where something is wedged.
        //
        // RESUME-DRIVEN DELEGATE RUNS PER ITERATION: AT MOST 105.
        //
        // BOTH budgeted loops test the budget BEFORE consuming a victim's cost:
        // the batch as `while resume_budget > 0`, the sweep as
        // `if spent >= budget { break }`. So fifteen one-run victims take a
        // 16-unit budget down to its last unit, and the sixteenth is STILL
        // admitted, at up to `1 + MAX_PENDING_PER_DELEGATE +
        // MAX_PENDING_NOTIFICATION_CONTRACTS` = 25 runs (see
        // `handle_delegate_resume`). Each budgeted loop is therefore
        // `(MAX_RESUME_DRAIN_BATCH - 1) + 25` = 40, the two together 80, and the
        // unbudgeted idle-select resume arm below adds up to another 25. That
        // arm is reached only with the fair queue already empty, so it is not
        // the head-of-line shape the sweep budget is for.
        //
        // THIS COUNTS RESUME-DRIVEN RUNS ONLY. The same iteration can also run
        // up to `MAX_DELEGATE_DRAIN_BATCH` notification-driven runs,
        // `delegate_capabilities::MAX_LIFECYCLE_RUNS_PER_ITERATION` lifecycle
        // and wake-up runs, the idle-select notification arm, and the fair-queue
        // event; each is bounded by its own constant and none is in the 105. A
        // "run" can itself be several `process()` calls. Earlier versions of
        // this comment said 32 and then 80; both omitted paths, so a new
        // delegate-run path added to this loop must be added to this list.
        //
        // DELEGATE LANE UNITS (`delegate_lane`) are a fourth source, also not
        // in the 105:
        //
        //  * The drain at the TOP of this iteration runs at most
        //    `MAX_LANE_UNITS_PER_ITERATION` (4) units. Each is the rest of one
        //    client request's round-trip (the lane already made its first
        //    `process()` call). Smaller than the resume batch because units
        //    are refilled by client traffic rather than by parks: a steady
        //    stream of them gets at most 4 round-trips per fair-queue event.
        //    At most `delegate_lane::MAX_PENDING_UNITS` (16) exist at once
        //    and at most one per delegate: the lane checks the bound before
        //    it starts a run, and forwards to the fair queue instead.
        //    (Requests the lane forwards are ordinary fair-queue events, not
        //    units, and are counted by the fair queue.)
        //  * `claim_delegate` runs the claimed delegate's pending unit before
        //    the run it was called for, inside every loop entry that claims
        //    (notification, lifecycle, resume, the client-arm fallback), so
        //    each of those runs can cost one extra round-trip: at most one per
        //    claim, because a delegate has at most one pending unit and the
        //    claim stops the lane making another.
        //  * The inter-delegate hop runs its target's pending unit before
        //    delivering (never nested past one level; see the hop in
        //    `handle_delegate_with_contract_requests`). One per hop TARGET,
        //    and a round-trip may message many targets, so one iteration can
        //    run as many nested units as there are delegates with a pending
        //    unit that it messages. That is bounded by the units in existence
        //    (`MAX_PENDING_UNITS`), not by a per-iteration constant.
        //
        // `the_sweep_budget_admits_one_maximal_victim_past_the_limit` pins the
        // boundary, which the original test could not see because its victims
        // cost exactly one run each.
        sweep_expired_parks(
            &mut contract_handler,
            &mut park_ctx,
            &prompter,
            &mut fair_queue,
            &mut delegate_resume_rx,
            &mut delegate_resumes,
            tokio::time::Instant::now(),
            MAX_RESUME_DRAIN_BATCH,
        )
        .await;

        // Drain completed off-loop EXPORTS (#4531 / #4381 P5): return/replace the
        // executor and answer the parked client. Bounded by MAX_CONCURRENT_EXPORTS
        // (the export semaphore), so this batch is tiny; each iteration is a pool
        // return + a oneshot send (microseconds).
        for _ in 0..executor::runtime::MAX_CONCURRENT_EXPORTS {
            match export_resume_rx.try_recv() {
                Ok(resume) => {
                    handle_export_resume(&mut contract_handler, resume).await;
                }
                Err(_) => break,
            }
        }

        // Move waiting events from the admission lanes into the fair queue
        // (ANT-2026-K0YQ8CG4). Lane by lane in precedence order, each with
        // its own budget, so a client event reaches the fair queue's
        // `ClientLocal` tier on this iteration however much relay or
        // background work is waiting; the bounded lanes refuse at the sender
        // once full, so nothing piles up behind the budget. The control lane
        // is taken in full (what was waiting when the drain began, so the
        // drain stays finite under a concurrent producer). Each step is a
        // non-blocking try_recv plus a map insert, so the whole drain is
        // microseconds even at peak load.
        let control_waiting = contract_handler.channel().lane_len(handler::Lane::Control);
        for (lane, budget) in [
            (handler::Lane::Control, control_waiting),
            (handler::Lane::Client, fair_queue::MAX_DRAIN_BATCH),
            (handler::Lane::Relay, fair_queue::MAX_DRAIN_BATCH),
            (
                handler::Lane::Background,
                fair_queue::MAX_BACKGROUND_DRAIN_BATCH,
            ),
        ] {
            for _ in 0..budget {
                match contract_handler.channel().try_recv_lane(lane)? {
                    Some((id, event, priority)) => {
                        admit_to_fair_queue(
                            &mut contract_handler,
                            &mut fair_queue,
                            id,
                            event,
                            priority,
                        )
                        .await;
                    }
                    None => break,
                }
            }
        }

        // Lifecycle runs: move newly queued ones into the schedule, then run
        // the due ones, a bounded number per iteration so they cannot starve
        // client work. A run that cannot start yet re-schedules itself in the
        // future, so a due deadline never stays in the past (no spin).
        if let Some(rx) = lifecycle_rx.as_mut() {
            let now = lifecycle_now(capabilities.as_deref());
            for _ in 0..delegate_capabilities::LIFECYCLE_QUEUE_CAPACITY {
                match rx.try_recv() {
                    Ok(run) => {
                        schedule_queued_run(
                            capabilities.as_deref(),
                            &mut lifecycle_schedule,
                            now,
                            run,
                        );
                    }
                    Err(_) => break,
                }
            }
        }
        for _ in 0..delegate_capabilities::MAX_LIFECYCLE_RUNS_PER_ITERATION {
            let Some((run, attempts)) =
                lifecycle_schedule.pop_due(lifecycle_now(capabilities.as_deref()))
            else {
                break;
            };
            run_lifecycle(
                &mut contract_handler,
                &mut park_ctx,
                &prompter,
                &mut lifecycle_schedule,
                run,
                attempts,
            )
            .await;
        }

        // Drain delegate notifications (non-blocking, bounded) even when the fair queue
        // has work. This prevents delegate starvation under sustained contract load.
        // We drain up to MAX_DELEGATE_DRAIN_BATCH to handle bursts (e.g., a contract
        // update triggering many delegate notifications simultaneously).
        //
        // Each notification's loop time is charged to its delegate's key
        // (`run_charged_delegate_notification`), as is each park resume's
        // (`run_charged_delegate_resume`) and each lane unit's
        // (`run_charged_lane_unit`). These run ahead of the pop below, capped
        // by count per iteration, so the charge does not slow them; it delays
        // the delegate's later requests in the fair queue. The lifecycle runs
        // above are bounded by their own per-iteration limit and are not
        // charged to the fair queue.
        for _ in 0..MAX_DELEGATE_DRAIN_BATCH {
            match try_recv_delegate_notification(&mut delegate_rx) {
                Some(notification) => {
                    run_charged_delegate_notification(
                        &mut contract_handler,
                        &mut fair_queue,
                        notification,
                        &prompter,
                        Some(&mut park_ctx),
                        tokio::time::Instant::now,
                    )
                    .await;
                }
                None => break,
            }
        }

        // Process one event from the fair queue, in the order it chooses (the
        // key with the least loop time charged; see `fair_queue::PriorityTier`).
        // There is NO per-contract holding: an event for a contract whose
        // PUT/UPDATE is mid-deferral runs immediately and may observe the
        // pre-deferral state. The deferring op's own response is still delivered
        // only on commit (its responder is parked in `deferral_ctx.stashed`), so
        // its causality is preserved; concurrent same-key ops reconcile via the
        // contract's CRDT merge on resume. This reordering is intended (#4391).
        if let Some((id, event)) = fair_queue.pop() {
            // Charge the time this event held the loop to its key, so the fair
            // queue shares the loop's time between contracts, not turns.
            //
            // This is WALL time across every await in the handler (state store
            // I/O, channel waits, a module recompile), not CPU time: it is how
            // long this event kept every other event waiting. It is tokio's
            // clock, like the rest of this loop. Under a paused simulation
            // clock it reads 0 unless the handler awaits a timer, in which
            // case the clock auto-advances and that jump is charged; either way
            // it is deterministic.
            //
            // When this event defers a related-contract fetch, the resume that
            // later re-runs the upsert on the loop is charged to the same
            // contract, in this event's tier (`run_charged_resume`). Delegate
            // notifications, park resumes and lane units are charged to their
            // delegate's key (see their drains).
            let handling_started = tokio::time::Instant::now();
            let first_new_deferral = deferral_ctx.next_deferral_id;
            deferral_ctx.event_is_client_local =
                fair_queue.last_popped_priority() == Some(fair_queue::Priority::ClientLocal);
            handle_contract_event(
                &mut contract_handler,
                id,
                event,
                &prompter,
                Some(&mut deferral_ctx),
                Some(&mut park_ctx),
            )
            .await?;
            fair_queue.charge_last_popped(
                tokio::time::Instant::now().saturating_duration_since(handling_started),
            );
            deferral_ctx.record_tiers_since(first_new_deferral, fair_queue.last_popped_priority());
            continue;
        }

        // Buffered delegate resumes are work already in hand: never block in
        // the select while any remain, or they would wait on UNRELATED traffic
        // to wake the loop — and each one is holding a client responder, and
        // possibly a human's answer, until it runs (#5554).
        //
        // WHY THIS DOES NOT SPIN. Not because the buffer shrinks — it does not
        // necessarily, and an earlier version of this comment claimed it did.
        // `expired` and `should_force_resume` PUSH into it mid-iteration (they
        // re-read the channel, which is the whole point of taking the
        // receiver), so an iteration can end holding more than it started with.
        // What makes it terminate is that reaching here at all means the batch
        // above already ran at least one resume — a full delegate re-entry, not
        // a poll — and the only thing that grows the buffer is a resume an
        // off-loop task actually delivered, one per guard, each firing once.
        // So every pass does bounded real work against a supply that only
        // refills as fast as new parks are admitted. The loop is making
        // progress, not waiting on itself, and the buffer does not need to
        // shrink for that to hold.
        //
        // SECOND, LOAD-BEARING JOB (#5554): this `continue` is also what keeps
        // a DECLINED sweep from spinning the select. The sweep can decline a
        // past-due park, so `next_sweep_deadline()` can stay in the past across
        // an iteration — and `sleep_until` on a past deadline returns
        // immediately, which would be a hot wake loop. It cannot reach the
        // select: declining requires the park's resume to be in
        // `delegate_resumes`, nothing between here and there pops from it, so
        // the buffer is non-empty and this fires before the deadline is even
        // computed. Keep the two together; moving this below `park_deadline`
        // would reopen it.
        //
        // THE SWEEP'S BUDGET IS A SECOND WAY TO LEAVE THE DEADLINE IN THE PAST,
        // and this guard does NOT cover it — say so rather than let the
        // paragraph above be read as covering both. A budget-deferred park
        // leaves nothing in `delegate_resumes`, so the select is reached with a
        // past deadline and wakes immediately. That is not a spin, and the
        // reason is different from the one above: reaching the select with a
        // past-due park left over means the sweep spent its whole budget, and
        // every unit of that budget is charged only when `take_matching`
        // succeeded — i.e. a park was actually ended. So each such wake does up
        // to MAX_RESUME_DRAIN_BATCH delegate runs and strictly reduces the
        // past-due set, and the fair queue gets a turn between them, which is
        // the point of capping rather than looping inside the sweep.
        //
        // The zero-progress case is the one to check, and it is unreachable:
        // spending nothing while past-due parks remain means every victim
        // declined, and declining puts the resume in `delegate_resumes`, so
        // this guard fires and the deadline is never computed.
        if !delegate_resumes.is_empty() {
            continue;
        }

        // The same, for units the delegate lane handed over. `units_ready` is
        // a `Notify`: it stores ONE permit however many units were pushed, so
        // after the drain at the top stopped at its batch limit there may be
        // no wake left for the rest, and they would wait on unrelated
        // traffic. Not a spin: a unit still pending here means the top drain
        // ran a full batch (4 real round-trips) or the lane pushed a new one
        // during this iteration, and the next iteration runs at least one.
        if delegate_gate
            .as_ref()
            .is_some_and(|(gate, _)| gate.has_pending_unit())
        {
            continue;
        }

        // Fair queue is empty. Block-wait for a new event, a resumed deferral,
        // a delegate notification — or the park backstop deadline.
        //
        // That last arm is load-bearing (#5544 B6). Without it the sweep at the
        // top of this loop only runs when some UNRELATED event happens to wake
        // the select, so on a quiet node a wedged park would be swept late or
        // never — and a quiet node is the normal state for a background peer,
        // and precisely the condition under which a prompt goes unanswered
        // because no dashboard tab is open. A backstop whose firing depends on
        // other traffic is not a backstop.
        //
        // `pending()` when nothing is parked, so an idle node with no parks
        // still blocks indefinitely rather than spinning on a timer.
        let park_deadline = park_ctx.next_sweep_deadline();
        let lifecycle_deadline = lifecycle_schedule.next_deadline();
        let lane_gate = delegate_gate.as_ref().map(|(gate, _)| gate.clone());
        tokio::select! {
            // A unit from the delegate lane. Wake only: units run at the top
            // of the next iteration.
            () = async {
                match &lane_gate {
                    Some(gate) => gate.units_ready().await,
                    None => std::future::pending().await,
                }
            } => {}
            result = contract_handler.channel().recv_from_sender() => {
                let (id, event, priority) = result?;
                admit_to_fair_queue(
                    &mut contract_handler,
                    &mut fair_queue,
                    id,
                    event,
                    priority,
                )
                .await;
            }
            Some(resume) = resume_rx.recv() => {
                run_charged_resume(
                    &mut contract_handler,
                    &mut deferral_ctx,
                    &mut fair_queue,
                    resume,
                    tokio::time::Instant::now,
                )
                .await?;
            }
            Some(export_resume) = export_resume_rx.recv() => {
                handle_export_resume(&mut contract_handler, export_resume).await;
            }
            () = async {
                match park_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                // Wake only; the sweep itself runs at the top of the next
                // iteration, so there is exactly one sweep implementation.
            }
            Some(delegate_resume) = delegate_resume_rx.recv() => {
                // The third RESUME-driven delegate-run path in this loop body,
                // counted in the per-iteration resume bound at the top (105).
                // The `let _ =` discards a run count exactly as the TTL sweep
                // did before M2, but this arm is NOT that defect: it is in the
                // idle select, so it is reached only with the fair queue
                // already empty and cannot block anything ahead of it. If that
                // ever stops being true, this needs a budget and the bound
                // above needs re-deriving.
                let _ = run_charged_delegate_resume(
                    &mut contract_handler,
                    &mut park_ctx,
                    &prompter,
                    &mut fair_queue,
                    delegate_resume,
                    tokio::time::Instant::now,
                )
                .await;
            }
            notification = recv_delegate_notification(&mut delegate_rx) => {
                run_charged_delegate_notification(
                    &mut contract_handler,
                    &mut fair_queue,
                    notification,
                    &prompter,
                    Some(&mut park_ctx),
                    tokio::time::Instant::now,
                )
                .await;
            }
            // A newly queued lifecycle run, or a scheduled one falling due.
            // Wake only: both are handled at the top of the next iteration.
            Some(run) = async {
                match lifecycle_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                schedule_queued_run(
                    capabilities.as_deref(),
                    &mut lifecycle_schedule,
                    lifecycle_now(capabilities.as_deref()),
                    run,
                );
            }
            () = async {
                match lifecycle_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

/// The clock the lifecycle schedule runs on: the capabilities' time source,
/// which is what `run_lifecycle` uses for retry deadlines.
fn lifecycle_now(
    caps: Option<&delegate_capabilities::DelegateCapabilities>,
) -> tokio::time::Instant {
    caps.map_or_else(tokio::time::Instant::now, |c| c.now())
}

/// Put a run that arrived on the capability queue into the schedule: a
/// lifecycle event is due now, a freshly armed wake-up after
/// [`delegate_capabilities::first_wakeup_delay`]. A duplicate of a waiting run
/// is dropped (see `LifecycleSchedule::push`), and counted; for a wake-up that
/// is the normal case (every registration re-arms, and the chain already
/// running is kept as it is).
fn schedule_queued_run(
    caps: Option<&delegate_capabilities::DelegateCapabilities>,
    schedule: &mut delegate_capabilities::LifecycleSchedule,
    now: tokio::time::Instant,
    run: delegate_capabilities::LifecycleRun,
) {
    use std::sync::atomic::Ordering;
    let is_wakeup = matches!(run.event, delegate_capabilities::RunEvent::Wakeup { .. });
    let due = match &run.event {
        delegate_capabilities::RunEvent::Lifecycle(_) => now,
        delegate_capabilities::RunEvent::Wakeup { every, .. } => {
            now + delegate_capabilities::first_wakeup_delay(*every)
        }
    };
    // Already scheduled (every registration re-arms a wake-up): skip the cap
    // check, and above all its sweep, for the routine case. A duplicate
    // lifecycle run still goes to `push`, which restarts the waiting run's
    // attempt count.
    if is_wakeup && schedule.contains(&run.key, &run.event.kind()) {
        if let Some(caps) = caps {
            caps.stats
                .wakeups_already_armed
                .fetch_add(1, Ordering::Relaxed);
        }
        return;
    }
    if is_wakeup && schedule.wakeup_count() >= delegate_capabilities::MAX_SCHEDULED_WAKEUPS {
        // Entries of delegates unregistered since they were armed linger
        // until due; sweep them before refusing anything. Kept: everything
        // still eligible, and anything whose eligibility cannot be read now.
        if let Some(caps) = caps {
            schedule.retain_wakeups(|key, tag| {
                caps.wakeup_check(key, tag) != delegate_capabilities::WakeupCheck::Ineligible
            });
        }
        if schedule.wakeup_count() >= delegate_capabilities::MAX_SCHEDULED_WAKEUPS {
            if let Some(caps) = caps {
                caps.stats
                    .wakeups_schedule_full
                    .fetch_add(1, Ordering::Relaxed);
            }
            tracing::warn!(delegate = %run.key, "Wake-up schedule full; not arming this wake-up");
            return;
        }
    }
    if !schedule.push(due, run, 0)
        && let Some(caps) = caps
    {
        let counter = if is_wakeup {
            &caps.stats.wakeups_already_armed
        } else {
            &caps.stats.lifecycle_deduplicated
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Re-read the manifest of every granted delegate from its stored code, so a
/// record written by an older node (which dropped manifest fields it did not
/// know, such as `wakeups`) reflects what the delegate actually declares. Runs
/// once, before [`seed_node_started`], so wake-ups declared by a delegate
/// registered under an older release are armed on the first start of this
/// one without its app having to register it again.
///
/// Bounded by the granted records (at most `MAX_CAPABILITY_RECORDS`), and
/// only reads code this node already stores. A delegate whose code cannot be
/// loaded keeps its record unchanged.
fn refresh_capability_manifests<E: ContractExecutor>(
    executor: &E,
    caps: &delegate_capabilities::DelegateCapabilities,
) {
    let mut refreshed = 0usize;
    for key in caps.granted_record_keys() {
        let Some(code) = executor.delegate_code(&key) else {
            continue;
        };
        if let Some(manifest) = delegate_capabilities::read_manifest(&key, &code)
            && caps.refresh_manifest(&key, manifest)
        {
            refreshed += 1;
        }
    }
    if refreshed > 0 {
        tracing::info!(
            delegates = refreshed,
            "Refreshed background delegates' manifests from their stored code"
        );
    }
}

/// Schedule `NodeStarted` for every delegate that asked for it and whose app
/// holds the Background grant, spread over [`delegate_capabilities::
/// NODE_STARTED_SMEAR`] after a short start-up delay. Also arms every declared
/// wake-up of those delegates (first fire per
/// [`delegate_capabilities::first_wakeup_delay`]): wake-ups are re-armed at
/// each start rather than persisted.
///
/// Runs when the loop starts, which is after `NetworkContractHandler::build`
/// returned: the durable delegate-subscription REGISTRY is restored by then
/// (#5728), but its network re-establishment is paced in the background and
/// may still be running when NodeStarted arrives. A handler that
/// re-subscribes can race it; that race is handled by the restore
/// (`delegate_restore`), and the re-subscribe goes through the unprompted-run
/// budget like any other.
///
/// Also re-queues `Installed` for granted delegates still owed it (an earlier
/// delivery was dropped). It is scheduled first, so it normally runs before
/// NodeStarted; if it is deferred (delegate parked, duty spent) NodeStarted
/// can still arrive first.
fn seed_node_started(
    caps: &delegate_capabilities::DelegateCapabilities,
    schedule: &mut delegate_capabilities::LifecycleSchedule,
) {
    for key in caps.installed_pending_targets() {
        schedule.push(
            caps.now() + delegate_capabilities::NODE_STARTED_MIN_DELAY,
            delegate_capabilities::LifecycleRun {
                key,
                event: LifecycleEvent::Installed.into(),
            },
            0,
        );
    }
    let wakeups = caps.wakeup_start_targets();
    if !wakeups.is_empty() {
        tracing::info!(
            wakeups = wakeups.len(),
            "Arming background delegates' wake-ups"
        );
    }
    for (key, tag, every) in wakeups {
        schedule.push(
            caps.now() + delegate_capabilities::first_wakeup_delay(every),
            delegate_capabilities::LifecycleRun {
                key,
                event: delegate_capabilities::RunEvent::Wakeup { tag, every },
            },
            0,
        );
    }
    let targets = caps.node_started_targets();
    if targets.is_empty() {
        return;
    }
    let now = caps.now();
    let smear_ms = delegate_capabilities::NODE_STARTED_SMEAR.as_millis() as u64;
    tracing::info!(
        delegates = targets.len(),
        "Scheduling NodeStarted for background delegates"
    );
    for key in targets {
        let offset = std::time::Duration::from_millis(
            crate::config::GlobalRng::random_u64() % smear_ms.max(1),
        );
        schedule.push(
            now + delegate_capabilities::NODE_STARTED_MIN_DELAY + offset,
            delegate_capabilities::LifecycleRun {
                key,
                // This node does not record when it last ran yet; `None`
                // means "unknown", which the delegate must treat as "maybe
                // missed anything".
                event: LifecycleEvent::NodeStarted {
                    down_since_ms: None,
                }
                .into(),
            },
            0,
        );
    }
}

/// Re-run a deferred PUT/UPDATE upsert ON the serial loop once its related
/// contracts have been fetched off-loop, then answer the original client.
///
/// The fetched related states are injected into `related_contracts` so the
/// resumed upsert finds them locally and does NOT re-fetch. The upsert runs
/// via the deferrable path (`upsert_contract_state_deferrable`) again, so if the
/// contract *still* requests a DIFFERENT related contract it cannot defer again
/// — the second `DeferRelated` is converted to `MissingRelated` (the depth=1 /
/// one-deferral cap of #4391).
///
/// The upsert re-reads CURRENT state, so concurrent same-key deferrals (or any
/// same-key op that ran while this one was deferred) are reconciled by the
/// contract's CRDT merge — there is no lost update. The client is answered
/// exactly once via its stashed responder (the `ResumeGuard` guarantees this
/// resume runs exactly once per deferral, even if the waiter was dropped).
/// Send an `ExportUserSecretsResponse` to a still-waiting client inline (the
/// rejection paths: no deferral ctx, busy, unsupported). Logs at debug if the
/// client already disconnected.
async fn send_export_response_inline<CH>(
    contract_handler: &mut CH,
    id: handler::EventId,
    result: Result<Vec<u8>, ExecutorError>,
) where
    CH: ContractHandler + Send + 'static,
{
    if let Err(error) = contract_handler
        .channel()
        .send_to_sender(id, ContractHandlerEvent::ExportUserSecretsResponse(result))
        .await
    {
        tracing::debug!(
            error = %error,
            "Failed to send EXPORT response (client may have disconnected)"
        );
    }
}

/// Handle a completed off-loop export (#4531 / #4381 P5): return/replace the
/// executor in the pool and answer the parked client. Runs ON the loop (the
/// pool return needs `&mut contract_handler`), but the work is just a pool
/// slot-return + a oneshot send — microseconds, never the export itself.
/// It runs no contract or delegate code, so it is not part of the fair
/// queue's accounting.
async fn handle_export_resume<CH>(contract_handler: &mut CH, resume: ExportResume)
where
    CH: ContractHandler + Send + 'static,
{
    let ExportResume { done, responder } = resume;
    // Return/replace the executor and recover the result for the client.
    let result = contract_handler.executor().finish_export(done).await;
    // Answer the parked client. `responder` is `None` only if the client
    // disconnected before the export finished (we still reclaimed the executor).
    if let Some(responder) = responder {
        if let Err(error) =
            responder.respond(ContractHandlerEvent::ExportUserSecretsResponse(result))
        {
            tracing::debug!(
                error = %error,
                "Failed to deliver EXPORT resume response (client may have disconnected)"
            );
        }
    }
}

/// Send the `ImportSecretsResponse` to the waiting client. Because the live
/// import (#4592) runs fully ON the contract loop (no off-loop deferral, unlike
/// the export), this is the SOLE response path for the import and carries EVERY
/// outcome — success and failure alike — not just rejections. Logs at debug if
/// the client already disconnected.
async fn send_import_response_inline<CH>(
    contract_handler: &mut CH,
    id: handler::EventId,
    result: Result<crate::wasm_runtime::secret_export::ImportReport, ExecutorError>,
) where
    CH: ContractHandler + Send + 'static,
{
    if let Err(error) = contract_handler
        .channel()
        .send_to_sender(id, ContractHandlerEvent::ImportSecretsResponse(result))
        .await
    {
        tracing::debug!(
            error = %error,
            "Failed to send IMPORT response (client may have disconnected)"
        );
    }
}

/// Run one deferred resume on the loop and charge the loop time it took to its
/// contract ([`fair_queue::FairEventQueue::charge_resumed`]). The resume re-runs
/// the PUT/UPDATE (validate, merge, store) on this loop, so its time counts
/// toward the contract's share like a popped event's. Every place the loop
/// receives a resume goes through here; the pin
/// `the_loop_charges_each_events_handling_time_to_the_fair_queue` checks that.
///
/// `now` is the loop's clock (`tokio::time::Instant::now` in production), a
/// parameter so a test can make the elapsed time deterministic.
async fn run_charged_resume<CH>(
    contract_handler: &mut CH,
    deferral_ctx: &mut DeferralCtx,
    fair_queue: &mut fair_queue::FairEventQueue,
    resume: DeferredResume,
    now: impl Fn() -> tokio::time::Instant,
) -> Result<(), ContractError>
where
    CH: ContractHandler + Send + 'static,
{
    let resumed_contract = *resume.key.id();
    let recorded_tier = deferral_ctx.take_tier(resume.deferral_id);
    let resume_started = now();
    handle_deferred_resume(contract_handler, deferral_ctx, resume).await?;
    fair_queue.charge_resumed(
        resumed_contract,
        recorded_tier,
        now().saturating_duration_since(resume_started),
    );
    Ok(())
}

/// Run one delegate notification on the loop and charge the loop time it took
/// to the delegate ([`fair_queue::FairEventQueue::charge_delegate`]). A
/// notification runs the delegate, and any contract requests it makes, on this
/// loop, so its time counts toward the delegate's share like its own queued
/// requests. Every place the loop takes a notification goes through here; the
/// pin `the_loop_charges_each_events_handling_time_to_the_fair_queue` checks
/// that. `now` is as for [`run_charged_resume`].
async fn run_charged_delegate_notification<CH, P>(
    contract_handler: &mut CH,
    fair_queue: &mut fair_queue::FairEventQueue,
    notification: executor::DelegateNotification,
    prompter: &std::sync::Arc<P>,
    park: Option<&mut delegate_park::DelegateParkCtx>,
    now: impl Fn() -> tokio::time::Instant,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let delegate = notification.delegate_key.clone();
    let notification_started = now();
    handle_delegate_notification(contract_handler, notification, prompter, park).await;
    fair_queue.charge_delegate(
        &delegate,
        None,
        now().saturating_duration_since(notification_started),
    );
}

/// Run one parked delegate's resume on the loop and charge the loop time it
/// took to the delegate ([`fair_queue::FairEventQueue::charge_delegate`]),
/// returning [`handle_delegate_resume`]'s run count. A resume runs the
/// delegate, the contract upserts it was waiting on, and the requests queued
/// behind the park, on this loop. Every place that resumes a park goes through
/// here, including the TTL sweep; the pin
/// `the_loop_charges_each_events_handling_time_to_the_fair_queue` checks that.
/// `now` is as for [`run_charged_resume`].
async fn run_charged_delegate_resume<CH, P>(
    contract_handler: &mut CH,
    park: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    fair_queue: &mut fair_queue::FairEventQueue,
    resume: delegate_park::DelegateResume,
    now: impl Fn() -> tokio::time::Instant,
) -> Option<usize>
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let delegate = resume.delegate_key.clone();
    let resume_started = now();
    let runs = handle_delegate_resume(contract_handler, park, prompter, resume).await;
    fair_queue.charge_delegate(
        &delegate,
        None,
        now().saturating_duration_since(resume_started),
    );
    runs
}

/// Run one unit the delegate lane handed to the loop (the rest of a
/// round-trip whose first `process()` call the lane made) and charge the loop
/// time it took to the delegate, in the tier its request was admitted at
/// ([`fair_queue::FairEventQueue::charge_delegate`]). The loop's lane-unit
/// drain goes through here; units run nested inside other charged work
/// (`claim_delegate`, the inter-delegate hop) are part of that work's charge.
/// The pin `the_loop_charges_each_events_handling_time_to_the_fair_queue`
/// checks that. `now` is as for [`run_charged_resume`].
async fn run_charged_lane_unit<CH, P>(
    contract_handler: &mut CH,
    park: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    fair_queue: &mut fair_queue::FairEventQueue,
    unit: delegate_lane::LaneUnit,
    claim: Option<delegate_lane::LoopClaim>,
    now: impl Fn() -> tokio::time::Instant,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let delegate = unit.key.clone();
    let tier = unit.priority;
    let unit_started = now();
    run_lane_unit(contract_handler, park, prompter, unit, claim).await;
    fair_queue.charge_delegate(
        &delegate,
        Some(tier),
        now().saturating_duration_since(unit_started),
    );
}

/// Resume a PUT/UPDATE upsert whose related-contract fetch was deferred off-loop
/// (#4391). Runs ON the contract loop. Reclaims the parked client responder,
/// injects the off-loop-fetched related states so the re-run resolves them
/// locally (no second network round trip), re-runs the upsert in DEFERRABLE mode
/// (a further `DeferRelated` is converted to `MissingRelated` — the one-deferral
/// cap), then answers the parked client exactly once. This is the related-contract
/// upsert resume path, NOT a secrets-import path: the live import (#4592) is
/// handled on the loop, runs under the delegate executor's lock, and never
/// defers (see the `ImportSecrets` arm and [`send_import_response_inline`]).
///
/// Called only through [`run_charged_resume`], which charges its loop time.
async fn handle_deferred_resume<CH>(
    contract_handler: &mut CH,
    deferral_ctx: &mut DeferralCtx,
    resume: DeferredResume,
) -> Result<(), ContractError>
where
    CH: ContractHandler + Send + 'static,
{
    let DeferredResume {
        deferral_id,
        key,
        update,
        mut related_contracts,
        code,
        is_put,
        broadcast_policy,
        fetched,
    } = resume;

    // Reclaim the parked client responder. It may legitimately be `None` only if
    // the client disconnected (its receiver dropped); we still run the upsert for
    // its side effects.
    let responder = deferral_ctx.stashed.remove(&deferral_id);
    if responder.is_none() {
        tracing::debug!(contract = %key, "Deferred resume has no stashed responder");
    }

    let event_result = match fetched {
        Ok(states) => {
            // Inject the off-loop-fetched related states so the resumed upsert
            // resolves them locally (no second network round trip).
            //
            // These states are store re-reads: the sub-operation GET caches the
            // contract (validating it against its own key) and answers from the
            // store. Validation resolves related state from the store, not from
            // this map, so the resumed upsert depends on that store write.
            for (id, state) in states {
                inject_related_state(
                    &mut related_contracts,
                    id,
                    freenet_stdlib::prelude::State::from(state.as_ref().to_vec()),
                );
            }
            // Preserve the original incoming full state (PUT only) for the
            // NoChange response, since `update` is consumed by the upsert.
            let incoming_state = match &update {
                Either::Left(state) => Some(state.clone()),
                Either::Right(_) => None,
            };
            // Re-run the upsert ON the loop in DEFERRABLE mode again. With the
            // related states supplied, validation/merge resolves locally and
            // returns `Completed`. The one-deferral cap (#4391): if the contract
            // now requests a DIFFERENT related contract not held locally, the
            // deferrable path returns `DeferRelated` again — we convert that to
            // MissingRelated rather than spawning a second off-loop fetch, so a
            // misbehaving contract cannot defer indefinitely and the network
            // wait never re-enters the loop.
            let result = match contract_handler
                .executor()
                .upsert_contract_state_deferrable_with_policy(
                    key,
                    update,
                    related_contracts,
                    code,
                    broadcast_policy,
                )
                .instrument(tracing::info_span!("upsert_contract_state_resumed", %key))
                .await
            {
                Ok(UpsertOutcome::Completed(result)) => Ok(result),
                Ok(UpsertOutcome::DeferRelated(missing)) => {
                    tracing::debug!(
                        contract = %key,
                        missing = missing.len(),
                        "Resumed upsert still needs a related contract — surfacing \
                         MissingRelated (one-deferral cap, #4391)"
                    );
                    Err(ExecutorError::missing_related(
                        missing.first().copied().unwrap_or_else(|| *key.id()),
                    ))
                }
                Err(err) => Err(err),
            };
            if is_put {
                let incoming_state =
                    incoming_state.unwrap_or_else(|| WrappedState::new(Vec::new()));
                put_response_from_result(contract_handler, key, incoming_state, result).await?
            } else {
                update_response_from_result(contract_handler, key, result).await?
            }
        }
        Err(err) => {
            // Off-loop fetch failed/timed out: surface the related-fetch error
            // to the client (do NOT defer again).
            tracing::debug!(
                contract = %key,
                error = %err,
                "Deferred related-contract fetch failed; surfacing to client"
            );
            if is_put {
                ContractHandlerEvent::PutResponse {
                    new_value: Err(err),
                    state_changed: false,
                }
            } else {
                ContractHandlerEvent::UpdateResponse {
                    new_value: Err(err),
                    state_changed: false,
                }
            }
        }
    };

    // The resumed upsert has committed (or errored). Answer the parked client
    // exactly once.
    if let Some(responder) = responder {
        if let Err(error) = responder.respond(event_result) {
            tracing::debug!(
                error = %error,
                contract = %key,
                "Failed to deliver deferred upsert response (client may have disconnected)"
            );
        }
    }
    Ok(())
}

/// Result of attempting a deferrable upsert in the PUT/UPDATE arms.
enum DeferStep {
    /// The upsert ran to completion (no related fetch needed, or it was
    /// resolvable locally). Build the response from this result.
    Completed(Result<UpsertResult, ExecutorError>),
    /// The upsert deferred its related-contract fetch off-loop. The client
    /// responder has been parked; the arm must return immediately and let the
    /// resume path answer the client later.
    Deferred,
}

/// Run an upsert in deferrable mode when a [`DeferralCtx`] is available,
/// off-loading the related-contract network fetch from the serial loop (#4391).
///
/// When `deferral` is `None` (delegate-driven PUTs, direct unit tests), this
/// uses the legacy inline `upsert_contract_state` and always returns
/// `Completed` — preserving existing behavior for callers that don't drive the
/// serial loop.
///
/// When the in-flight deferral cap is reached, it does NOT fall back to an
/// inline network fetch (that would re-introduce the head-of-line stall on the
/// loop for the over-cap op). Instead it surfaces `MissingRelated` immediately
/// — backpressure that fails fast rather than blocking the loop (#4391 SF#4).
#[allow(clippy::too_many_arguments)]
async fn maybe_defer_upsert<CH>(
    contract_handler: &mut CH,
    deferral: Option<&mut DeferralCtx>,
    id: &handler::EventId,
    key: ContractKey,
    update: Either<WrappedState, StateDelta<'static>>,
    related_contracts: RelatedContracts<'static>,
    code: Option<ContractContainer>,
    is_put: bool,
    // The event is the local store of a PUT relayed by another peer
    // ([`PutOrigin::RelayedPutStore`]). Set from the event's own provenance,
    // never from its scheduling priority, which GET cache writes share.
    refuse_related_deferral: bool,
    broadcast_policy: executor::UpsertBroadcastPolicy,
) -> DeferStep
where
    CH: ContractHandler + Send + 'static,
{
    // No deferral context → legacy inline path (delegate-driven PUTs, direct
    // unit-test calls). Behavior is unchanged for these callers.
    let Some(deferral) = deferral else {
        return DeferStep::Completed(
            contract_handler
                .executor()
                .upsert_contract_state_with_policy(
                    key,
                    update,
                    related_contracts,
                    code,
                    broadcast_policy,
                )
                .instrument(tracing::info_span!("upsert_contract_state", %key))
                .await,
        );
    };

    let outcome = contract_handler
        .executor()
        .upsert_contract_state_deferrable_with_policy(
            key,
            update.clone(),
            related_contracts.clone(),
            code.clone(),
            broadcast_policy,
        )
        .instrument(tracing::info_span!("upsert_contract_state_deferrable", %key))
        .await;

    let missing = match outcome {
        Ok(UpsertOutcome::Completed(result)) => return DeferStep::Completed(Ok(result)),
        Ok(UpsertOutcome::DeferRelated(missing)) => missing,
        Err(err) => return DeferStep::Completed(Err(err)),
    };

    // The local store of a relayed PUT is never parked for an off-loop fetch:
    // the relay hop answers from its own store, and the driver treats
    // `MissingRelated` as "skip the local store, keep forwarding". A GET cache
    // write or a local client's PUT is not refused: it fetches the related
    // contract through this node's own fetch.
    if is_put && refuse_related_deferral {
        tracing::debug!(
            contract = %key,
            missing = missing.len(),
            "Relayed PUT needs related state not held locally: refusing, not deferring"
        );
        let id = missing.first().copied().unwrap_or_else(|| *key.id());
        return DeferStep::Completed(Err(ExecutorError::missing_related(id)));
    }

    // At the in-flight cap: fail fast with MissingRelated instead of doing an
    // inline network fetch on the loop (which would re-introduce the HoL stall
    // for the over-cap op). The deferrable upsert already rolled back any
    // partial work, so this is a clean rejection. (#4391 SF#4.)
    if deferral.at_capacity() {
        tracing::warn!(
            contract = %key,
            inflight = deferral.stashed.len(),
            limit = MAX_INFLIGHT_DEFERRALS,
            "Deferral capacity reached — failing fast with MissingRelated (not deferring)"
        );
        let id = missing.first().copied().unwrap_or_else(|| *key.id());
        return DeferStep::Completed(Err(ExecutorError::missing_related(id)));
    }

    // One slot per DEFERRAL, taken before the responder is parked and held
    // until the deferral's task ends, whether or not its GETs join a flight
    // that is already running. It is the class's cap on parked deferrals: a
    // deferral that joins a flight takes no flight slot, so without this
    // slot 255 unattributed joiners fill `MAX_INFLIGHT_DEFERRALS` and every
    // local-client deferral is refused. Each GET the deferral starts also
    // takes a slot of its own in `fetch_related_off_loop`. A deferral
    // therefore holds one slot plus one per GET it starts: a class's share
    // bounds joining deferrals at the share itself, and deferrals that each
    // start N GETs at about share / (N + 1).
    let op_manager = contract_handler.executor().op_manager_handle();
    let fetch_class = deferral.fetch_class();
    let deferral_slot = match take_deferral_slot(op_manager.as_ref(), fetch_class) {
        Ok(slot) => slot,
        Err(()) => {
            tracing::warn!(
                contract = %key,
                class = ?fetch_class,
                "Related-fetch limit for this class reached — failing fast with MissingRelated"
            );
            let id = missing.first().copied().unwrap_or_else(|| *key.id());
            return DeferStep::Completed(Err(ExecutorError::missing_related(id)));
        }
    };

    // Park the client responder so it survives the off-loop wait.
    let Some(responder) = contract_handler.channel().take_waiting_response(id) else {
        // Fire-and-forget event (no responder): nothing to answer, and there's
        // no client awaiting the resume. Fall back to the inline path so the
        // upsert's side effects (store/broadcast) still happen. (Fire-and-forget
        // upserts have no per-contract-FIFO concern: there is no client whose
        // ordering we must preserve.)
        return DeferStep::Completed(
            contract_handler
                .executor()
                .upsert_contract_state_with_policy(
                    key,
                    update,
                    related_contracts,
                    code,
                    broadcast_policy,
                )
                .instrument(tracing::info_span!("upsert_contract_state", %key))
                .await,
        );
    };

    // Park the client responder keyed by deferral_id; the (exactly-once) resume
    // answers it on commit. There is NO per-contract block: same-key events keep
    // running in normal fair-queue order and reconcile via CRDT merge on resume
    // (see DeferralCtx docs). (#4391 round 5: per-contract-FIFO machinery removed.)
    let deferral_id = deferral.next_deferral_id;
    deferral.next_deferral_id = deferral.next_deferral_id.wrapping_add(1);
    deferral.stashed.insert(deferral_id, responder);

    let resume_tx = deferral.resume_tx.clone();

    tracing::debug!(
        contract = %key,
        missing = missing.len(),
        deferral_id,
        "Off-loading related-contract fetch from the contract-handling loop (#4391)"
    );

    // Spawn the off-loop waiter. It drives the related GET(s), then delivers a
    // DeferredResume back to the loop via the `ResumeGuard`. Fire-and-forget is
    // acceptable per code-style.md ("short-lived work"): the task is bounded by
    // MAX_INFLIGHT_DEFERRALS and self-terminates at DEFERRED_RELATED_FETCH_TIMEOUT.
    // The `ResumeGuard` guarantees EXACTLY ONE terminal resume even if the task
    // is dropped/panics before sending (its Drop delivers a MissingRelated
    // resume) — so a wedged/dropped waiter cannot leak the stashed responder or
    // permanently wedge the contract. This exactly-once delivery is what lets
    // the loop omit the old TTL sweep and the stale-resume guard entirely.
    let guard = ResumeGuard::new(ResumePayload {
        resume_tx,
        deferral_id,
        key,
        update,
        related_contracts,
        code,
        is_put,
        broadcast_policy,
    });
    GlobalExecutor::spawn(async move {
        // Held for the life of the deferral.
        let _deferral_slot = deferral_slot;
        let fetched = fetch_related_off_loop(op_manager, missing, fetch_class).await;
        guard.send(fetched);
    });

    DeferStep::Deferred
}

/// Build the `PutResponse` (or fatal error) for a PUT upsert result. Shared by
/// the inline PUT arm and the deferred-resume path so both produce identical
/// responses.
///
/// `incoming_state` is the full state the PUT carried; it is returned on the
/// `NoChange` outcome (the incoming state was identical to / older than the
/// stored state), matching the legacy inline behavior exactly.
async fn put_response_from_result<CH>(
    contract_handler: &mut CH,
    key: ContractKey,
    incoming_state: WrappedState,
    put_result: Result<UpsertResult, ExecutorError>,
) -> Result<ContractHandlerEvent, ContractError>
where
    CH: ContractHandler + Send + 'static,
{
    let _ = contract_handler;
    Ok(match put_result {
        Ok(UpsertResult::NoChange) => ContractHandlerEvent::PutResponse {
            new_value: Ok(incoming_state),
            state_changed: false,
        },
        Ok(UpsertResult::Updated(new_state)) => ContractHandlerEvent::PutResponse {
            new_value: Ok(new_state),
            state_changed: true,
        },
        Ok(UpsertResult::CurrentWon(current_state)) => {
            // Merge resulted in no change (incoming state was old/already incorporated).
            ContractHandlerEvent::PutResponse {
                new_value: Ok(current_state),
                state_changed: false,
            }
        }
        Err(err) => {
            if err.is_fatal() {
                tracing::error!(
                    contract = %key,
                    error = %err,
                    phase = "fatal_error",
                    "Fatal executor error during put query"
                );
                return Err(ContractError::FatalExecutorError { key, error: err });
            }
            ContractHandlerEvent::PutResponse {
                new_value: Err(err),
                state_changed: false,
            }
        }
    })
}

/// Build the `UpdateResponse`/`UpdateNoChange` (or fatal error) for an UPDATE
/// upsert result. Shared by the inline UPDATE arm and the deferred-resume path.
async fn update_response_from_result<CH>(
    contract_handler: &mut CH,
    key: ContractKey,
    update_result: Result<UpsertResult, ExecutorError>,
) -> Result<ContractHandlerEvent, ContractError>
where
    CH: ContractHandler + Send + 'static,
{
    Ok(match update_result {
        Ok(UpsertResult::NoChange) => {
            tracing::debug!(
                contract = %key,
                phase = "update_no_change",
                "UPDATE resulted in NoChange, fetching current state to return UpdateResponse"
            );
            // When there's no change, we still need to return the current state
            // so the client gets a proper response
            match contract_handler.executor().fetch_contract(key, false).await {
                Ok((Some(current_state), _)) => {
                    tracing::debug!(
                        contract = %key,
                        phase = "fetch_complete",
                        "Successfully fetched current state for NoChange update"
                    );
                    ContractHandlerEvent::UpdateResponse {
                        new_value: Ok(current_state),
                        state_changed: false,
                    }
                }
                Ok((None, _)) => {
                    tracing::warn!(
                        contract = %key,
                        phase = "fetch_failed",
                        "No state found when fetching for NoChange update"
                    );
                    // Fallback to the old behavior if we can't fetch the state
                    ContractHandlerEvent::UpdateNoChange { key }
                }
                Err(err) => {
                    tracing::error!(
                        contract = %key,
                        error = %err,
                        phase = "fetch_error",
                        "Error fetching state for NoChange update"
                    );
                    // Fallback to the old behavior if we can't fetch the state
                    ContractHandlerEvent::UpdateNoChange { key }
                }
            }
        }
        Ok(UpsertResult::Updated(state)) => ContractHandlerEvent::UpdateResponse {
            new_value: Ok(state),
            state_changed: true,
        },
        Ok(UpsertResult::CurrentWon(current_state)) => {
            // Merge resulted in no change (incoming state was old/already incorporated).
            // Return current state with state_changed=false.
            ContractHandlerEvent::UpdateResponse {
                new_value: Ok(current_state),
                state_changed: false,
            }
        }
        Err(err) => {
            if err.is_fatal() {
                tracing::error!(
                    contract = %key,
                    error = %err,
                    phase = "fatal_error",
                    "Fatal executor error during update query"
                );
                return Err(ContractError::FatalExecutorError { key, error: err });
            }
            ContractHandlerEvent::UpdateResponse {
                new_value: Err(err),
                state_changed: false,
            }
        }
    })
}

/// Take one event received from the admission lanes: a `ClientDisconnect` is
/// handled inline, anything else goes into the fair queue.
async fn admit_to_fair_queue<CH>(
    contract_handler: &mut CH,
    fair_queue: &mut fair_queue::FairEventQueue,
    id: handler::EventId,
    event: ContractHandlerEvent,
    priority: fair_queue::Priority,
) where
    CH: ContractHandler + Send + 'static,
{
    // Process ClientDisconnect inline — it's a lightweight cleanup
    // operation that should never be delayed or compete with
    // DelegateRequest events for the default queue's limited capacity.
    if let ContractHandlerEvent::ClientDisconnect { client_id } = &event {
        let client_id = *client_id;
        contract_handler.executor().remove_client(client_id);
        // Drop any delegate-notification routing registrations
        // for this client (#3275).
        delegate_app_registry::remove_client(client_id);
        contract_handler.channel().drop_waiting_response(id);
        return;
    }
    push_with_background_eviction(contract_handler, fair_queue, id, event, priority).await;
}

/// Push an event into the fair queue, shedding queued `Background` work to make
/// room when a higher-priority (foreground) event is rejected *for lack of
/// global capacity* (#4534).
///
/// Eviction is attempted ONLY when ALL of:
/// - the rejected event is foreground (`> Background`), and
/// - the rejection reason is [`RejectReason::GlobalCapacity`] — a
///   [`RejectReason::PerContract`] rejection cannot be helped by evicting
///   Background (a different tier/contract), so we skip the wasted shed and the
///   identical-failure retry (review of #4534), and
/// - there is queued `Background` to shed.
///
/// The evicted background events get best-effort queue-full responses (they
/// re-emit on their next cycle), then the foreground event is retried once. If
/// it still cannot be admitted (or eviction did not apply), it gets the normal
/// queue-full response.
async fn push_with_background_eviction<CH>(
    contract_handler: &mut CH,
    fair_queue: &mut fair_queue::FairEventQueue,
    id: handler::EventId,
    event: ContractHandlerEvent,
    priority: fair_queue::Priority,
) where
    CH: ContractHandler + Send + 'static,
{
    let rejected = match fair_queue.try_push(id, event, priority) {
        Ok(()) => return,
        Err(rejected) => rejected,
    };

    let eviction_can_help = priority > fair_queue::Priority::Background
        && rejected.reason == fair_queue::RejectReason::GlobalCapacity
        && fair_queue.background_queued() > 0;

    if eviction_can_help {
        // Reclaim at most the reserve's worth of slots in one shot — enough to
        // admit a burst of client work without unbounded eviction churn.
        let evicted = fair_queue.evict_background(fair_queue::CLIENT_LOCAL_RESERVE);
        for shed in evicted {
            track_pending_reclamation_if_evict(contract_handler, &shed);
            send_queue_full_response(contract_handler.channel(), Box::new(shed)).await;
        }
        // Retry the foreground push now that space was freed.
        match fair_queue.try_push(rejected.id, rejected.event, rejected.priority) {
            Ok(()) => return,
            Err(still_rejected) => {
                // Terminal: eviction did not free enough room (#4917).
                fair_queue.record_terminal_rejection(still_rejected.reason);
                track_pending_reclamation_if_evict(contract_handler, &still_rejected);
                send_queue_full_response(contract_handler.channel(), still_rejected).await;
                return;
            }
        }
    }

    // Terminal: eviction could not help (wrong priority, wrong reason, or no
    // Background queued), so this event is refused (#4917).
    fair_queue.record_terminal_rejection(rejected.reason);
    track_pending_reclamation_if_evict(contract_handler, &rejected);
    send_queue_full_response(contract_handler.channel(), rejected).await;
}

/// When the fair queue rejects an `EvictContract` event (queue-full),
/// the hosting-cache entry is already gone — no later sweep would
/// re-emit on its own. Record the key in the pending-reclamation retry
/// queue so the periodic sweep retries via `reclaim_evicted_contract`.
///
/// This closes disk-leak edge case #1 in PR #4212 review round 7
/// (other variants are no-ops here — they have their own error paths).
fn track_pending_reclamation_if_evict<CH>(
    contract_handler: &mut CH,
    rejected: &fair_queue::RejectedEvent,
) where
    CH: ContractHandler + Send + 'static,
{
    if let ContractHandlerEvent::EvictContract {
        key,
        expected_generation,
    } = &rejected.event
    {
        contract_handler
            .executor()
            .track_pending_reclamation(*key, *expected_generation);
    }
}

/// Send an error response to the event sender when the per-contract queue is full.
///
/// Logs at DEBUG (per-event backpressure is not user-actionable; see #4251)
/// and sends the appropriate error response variant for the rejected event.
/// For fire-and-forget events (delegates, disconnects), no response is sent.
async fn send_queue_full_response(
    channel: &mut handler::ContractHandlerChannel<handler::ContractHandlerHalve>,
    rejected: Box<fair_queue::RejectedEvent>,
) {
    // Per-event backpressure is normal under sustained load on a hot contract
    // and is not user-actionable. Logging at WARN once per rejection drowns
    // node logs (millions of lines/day on a saturated contract). Aggregate
    // backpressure visibility belongs in metrics, not per-event logs.
    // See issue #4251 for the underlying queue-saturation tracking.
    tracing::debug!(
        event = %rejected.event,
        "Rejected event due to per-contract queue capacity limit"
    );
    // A delegate request the lane forwarded carries its loop-owned mark in
    // the event (`delegate_lane::LaneTicket`); it is released when `rejected`
    // drops at the end of this function.
    let Some(response) = queue_full_response_for(&rejected.event) else {
        channel.drop_waiting_response(rejected.id);
        return;
    };
    if let Err(error) = channel.send_to_sender(rejected.id, response).await {
        tracing::warn!(
            error = %error,
            "Failed to send queue-full response (client may have disconnected)"
        );
    }
}

/// The response a refused `event` is answered with, or `None` for an event
/// with no error response variant (the caller then drops the responder, which
/// the waiting side sees as `ContractError::NoEvHandlerResponse`).
///
/// Shared by the fair queue's refusals (`send_queue_full_response`) and the
/// admission lanes' (`ContractHandlerChannel::send_to_handler_with_timeout`),
/// so a caller cannot tell which of the two refused it.
pub(crate) fn queue_full_response_for(
    event: &ContractHandlerEvent,
) -> Option<ContractHandlerEvent> {
    // Typed `ContractQueueFull` marker powers `is_contract_queue_full` at
    // every caller; the UPDATE relay drivers gate amplification on it. #4251.
    let make_err = || ExecutorError::other(ContractQueueFull);
    let response = match event {
        ContractHandlerEvent::PutQuery { .. } => ContractHandlerEvent::PutResponse {
            new_value: Err(make_err()),
            state_changed: false,
        },
        ContractHandlerEvent::UpdateQuery { .. } => ContractHandlerEvent::UpdateResponse {
            new_value: Err(make_err()),
            state_changed: false,
        },
        ContractHandlerEvent::GetQuery { .. } => ContractHandlerEvent::GetResponse {
            key: None,
            response: Err(make_err()),
        },
        ContractHandlerEvent::GetSummaryQuery { key, .. } => {
            ContractHandlerEvent::GetSummaryResponse {
                key: *key,
                summary: Err(make_err()),
            }
        }
        ContractHandlerEvent::GetDeltaQuery { key, .. } => ContractHandlerEvent::GetDeltaResponse {
            key: *key,
            delta: Err(make_err()),
        },
        ContractHandlerEvent::GetStateAndSummaryQuery { key } => {
            ContractHandlerEvent::GetStateAndSummaryResponse {
                key: *key,
                snapshot: Err(make_err()),
            }
        }
        // Export has a typed response variant, so deliver the queue-full error
        // through it (the HTTP export handler awaits this exact variant) rather
        // than dropping the sender and surfacing a generic NoEvHandlerResponse.
        ContractHandlerEvent::ExportUserSecrets { .. } => {
            ContractHandlerEvent::ExportUserSecretsResponse(Err(make_err()))
        }
        // Import likewise has a typed response variant the HTTP handler awaits.
        ContractHandlerEvent::ImportSecrets { .. } => {
            ContractHandlerEvent::ImportSecretsResponse(Err(make_err()))
        }
        // A delegate request's answer can carry an error, so the client is
        // told why rather than seeing its response channel close.
        ContractHandlerEvent::DelegateRequest { .. } => {
            ContractHandlerEvent::DelegateResponse(Err(make_err()))
        }
        // Events without error response variants: drop the oneshot sender to
        // unblock the caller. The caller's receiver will get a RecvError, which
        // maps to ContractError::NoEvHandlerResponse. This prevents leaking
        // entries in the waiting_response map (and lets FetchCodeByHash callers
        // distinguish handler overload from a genuine local code miss).
        ContractHandlerEvent::FetchCodeByHash { .. }
        | ContractHandlerEvent::DelegateResponse(_)
        | ContractHandlerEvent::ExportUserSecretsResponse(_)
        | ContractHandlerEvent::ImportSecretsResponse(_)
        | ContractHandlerEvent::PutResponse { .. }
        | ContractHandlerEvent::GetResponse { .. }
        | ContractHandlerEvent::UpdateResponse { .. }
        | ContractHandlerEvent::UpdateNoChange { .. }
        | ContractHandlerEvent::RegisterSubscriberListener { .. }
        | ContractHandlerEvent::RegisterSubscriberListenerResponse { .. }
        | ContractHandlerEvent::UnregisterSubscriberListener { .. }
        | ContractHandlerEvent::UnregisterSubscriberListenerResponse { .. }
        | ContractHandlerEvent::QuerySubscriptions { .. }
        | ContractHandlerEvent::QuerySubscriptionsResponse
        | ContractHandlerEvent::GetSummaryResponse { .. }
        | ContractHandlerEvent::GetDeltaResponse { .. }
        | ContractHandlerEvent::GetStateAndSummaryResponse { .. }
        | ContractHandlerEvent::ClientDisconnect { .. }
        | ContractHandlerEvent::EvictContract { .. }
        | ContractHandlerEvent::FetchCodeByHashResponse { .. } => return None,
    };
    Some(response)
}

async fn handle_delegate_notification<CH, P>(
    contract_handler: &mut CH,
    notification: executor::DelegateNotification,
    prompter: &std::sync::Arc<P>,
    mut park: Option<&mut delegate_park::DelegateParkCtx>,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let executor::DelegateNotification {
        delegate_key,
        contract_id,
        new_state,
    } = notification;

    tracing::debug!(
        delegate = %delegate_key,
        contract = %contract_id,
        "Delivering contract notification to delegate"
    );

    // SWEEP OF THE delegate->apps REGISTRY, AT THE TOP, BEFORE ANY EXIT.
    //
    // This is the only production call site of `sweep_closed`, which is what
    // reaps registrations whose connection ended without a clean disconnect,
    // for every delegate rather than only the one being notified. #5263 placed
    // it before its execution-failure return, reasoning that a delegate which
    // fails on EVERY invocation must not disable the only sweep. That reasoning
    // is right and #5544 adds two more ways to leave this function that its
    // author could not have known about: the delegate is already parked and
    // this notification is queued, or this run itself parks. Both returned
    // without sweeping.
    //
    // The effect was a DELAY until the next notification that took a sweeping
    // exit, rather than #5263's unbounded loss: every park terminates, but the
    // resumed run does not sweep (see below). That bound depends on the park
    // machinery working and on further notifications arriving, and a backstop
    // must not be conditional on the thing it backs up. Hoisting to the top
    // makes "on every exit" true by position rather than by argument, which is
    // also the only form a reader can check at a glance.
    //
    // On the resume path, where this frame is long gone,
    // `route_notification_outbound` prunes closed registrations only for the
    // delegate it routes for, and only when the run produced an
    // `ApplicationMessage` to route, because that is when `route_to_apps_for` runs.
    delegate_app_registry::sweep_closed();

    // ON A HOSTED NODE THE NODE RUNS NO DELEGATE ON ITS OWN.
    //
    // On a hosted node every delegate run belongs to a user: a client request
    // runs under its connection's user, and a hop under the originating
    // user's. A contract notification is a run the node starts, not one a user
    // asked for, so a hosted node does not run it. Nothing is run, queued or
    // delivered. The sweep above still runs, because it reaps registrations
    // for every delegate. This is the second guard: the executor builds and
    // sends no notification on a hosted node in the first place
    // (`send_delegate_contract_notifications`).
    let hosted = contract_handler.executor().hosted_mode();
    if hosted {
        report_hosted_notification_skipped(&delegate_key, &contract_id);
        return;
    }

    // THE DELEGATE'S REGISTERED PARAMETERS, NOT EMPTY ONES (#5616).
    //
    // A delegate key is `BLAKE3(code_hash ‖ params)` and the params are handed
    // to `process()`. This run has no client to supply them, and it used to
    // pass empty ones, so a parameterized delegate (per room, per user) ran as
    // a different instance of itself, with no error and no log line. The
    // params go into `req`, so a run queued behind a park and a run that parks
    // and resumes (`Continuation::params`) carry them too.
    //
    // No established params means NO RUN. Running with empty ones instead is
    // the silent misbehaviour this fixes; skipping is the notification
    // pipeline's documented best-effort contract (a dropped notification), and
    // it is logged with the reason. In practice that is an unregistered
    // delegate (whose run would fail as `Missing` anyway) or a parameterized
    // delegate whose registration record is missing or damaged, which its
    // next registration normally repairs.
    let params = match contract_handler
        .executor()
        .registered_delegate_params(&delegate_key)
    {
        Ok(params) => params,
        Err(reason) => {
            tracing::warn!(
                delegate = %delegate_key,
                contract = %contract_id,
                %reason,
                "Dropped a contract notification: cannot establish the parameters \
                 the delegate was registered with, and running it with any others \
                 would run a different instance of it (#5616)"
            );
            return;
        }
    };

    // Unwrap the Arc — if this is the last subscriber the state moves without cloning,
    // otherwise a clone is made (unavoidable since ContractNotification owns the state).
    let owned_state = Arc::try_unwrap(new_state).unwrap_or_else(|arc| (*arc).clone());

    let inbound = vec![InboundDelegateMsg::ContractNotification(
        ContractNotification {
            contract_id,
            new_state: owned_state,
            context: DelegateContext::default(),
        },
    )];

    let req = DelegateRequest::ApplicationMessages {
        key: delegate_key.clone(),
        params,
        inbound,
    };

    // Fence the delegate lane off this delegate before the park check below,
    // and run a round-trip the lane handed over for it first: it started
    // before this notification and must not be overtaken (`delegate_lane`).
    let _claim = match park.as_deref_mut() {
        Some(park) => claim_delegate(contract_handler, park, prompter, &delegate_key).await,
        None => None,
    };

    // PER-DELEGATE EXCLUSION, first door (#5544 B1).
    //
    // A notification is a THIRD way into a delegate, alongside the client
    // request and the inter-delegate hop, and it is driven by a contract's
    // state changing rather than by anything this delegate did. So a delegate
    // that is parked mid-round-trip — waiting up to `USER_INPUT_TIMEOUT` on a
    // permission prompt — AND subscribed to a contract can be re-entered here
    // the moment that contract changes, clobbering the parked continuation's
    // `DelegateContextCache` entry.
    //
    // That combination is not exotic: holding a durable subscription while
    // prompting the user is the shape the delegate epic is heading for.
    //
    // Note this hazard is about INTERLEAVING, not simultaneity: this path also
    // runs on the serial loop, so nothing runs concurrently, and the global
    // one-`process()`-at-a-time property does NOT save us. A serially executed
    // notification landing INSIDE the park window corrupts the continuation
    // just as thoroughly as a concurrent one would.
    if let Some(park) = park.as_deref_mut()
        && park.is_parked(&delegate_key)
    {
        match park.queue_pending(
            &delegate_key,
            delegate_park::PendingRun::Notification { contract_id, req },
        ) {
            delegate_park::QueueOutcome::Queued => {
                tracing::debug!(
                    delegate = %delegate_key,
                    contract = %contract_id,
                    "Delegate is parked; queued this notification behind it"
                );
            }
            delegate_park::QueueOutcome::Rejected(_) => {
                // The pending queue is full. Dropping is within the
                // notification pipeline's documented best-effort contract (see
                // `send_delegate_contract_notifications`), and running it would
                // corrupt the parked continuation. `info!` so it is visible in
                // shipped binaries — a silently vanishing notification is the
                // hardest kind of bug to chase from a user report.
                tracing::info!(
                    delegate = %delegate_key,
                    contract = %contract_id,
                    "Dropped a contract notification: the delegate is parked and \
                     its pending queue is full (#5544)"
                );
            }
        }
        return;
    }

    // A notification-driven run has no client responder to carry; the slot
    // exists only to satisfy the shared `ParkingCtx` shape.
    let mut no_responder = None;
    // Charged to the delegate's duty budget, so a delegate that spends its
    // loop time on notifications waits longer for its lifecycle runs. Not
    // ENFORCED here: deferring notifications is a separate change.
    let duty_clock = contract_handler
        .executor()
        .delegate_capabilities()
        .filter(|caps| caps.is_budgeted(&delegate_key))
        .map(|caps| (caps.now(), caps));
    let outcome = handle_delegate_with_contract_requests(
        contract_handler,
        req,
        None,
        // Node-internal invocation: this descends from a contract state change,
        // not from any client connection, so there is NO scope to classify and
        // this hardcodes `Local` to keep the delegate's own inherited
        // attestation intact exactly as before.
        //
        // An inter-delegate hop from this run carries that `Local` scope, so
        // its target sees the attested `MessageOrigin::Delegate` of this
        // delegate. That is deliberate even if an off-host caller drove this
        // delegate earlier: see "BACKGROUND RUNS MAY MESSAGE OTHER DELEGATES"
        // in `handle_delegate_with_contract_requests`.
        crate::client_events::ConnectionScope::Local,
        RunTrigger::Unprompted,
        // Contract-state-change notification: not driven by a client
        // connection, so there is no user token and no per-user secret
        // namespace. Secrets stay `SecretScope::Local`.
        None,
        &delegate_key,
        prompter,
        park.map(|park| ParkingCtx {
            park,
            // No client behind a notification-driven run; residual messages fan
            // out to the registered apps it serves instead.
            delivery: delegate_park::Delivery::Apps(delegate_park::PushScope::Contract(
                contract_id,
            )),
            node_wide_duty: false,
            carried_responder: &mut no_responder,
        }),
        RunSeed::default(),
    )
    .await;
    if let Some((started, caps)) = duty_clock {
        caps.charge_duty(
            &delegate_key,
            caps.now().saturating_duration_since(started),
            false,
        );
    }

    match outcome {
        // Notification-driven run: no client responder to stash. The residual
        // messages are routed by `handle_delegate_resume` when the park
        // resolves. The registry sweep has already run at the top of this
        // function.
        DelegateRunOutcome::Parked => {}
        // Nothing to propagate: a notification has no client waiting. Already
        // logged inside `handle_delegate_with_contract_requests` (#5263).
        DelegateRunOutcome::Failed(_) => {}
        DelegateRunOutcome::Completed(outbound) => {
            let served = served_apps(
                contract_handler.executor(),
                &delegate_key,
                delegate_park::PushScope::Contract(contract_id),
            );
            route_notification_outbound(&delegate_key, hosted, None, &served, outbound);
        }
    }
}

/// Contract notifications a hosted node did not run, since start.
static HOSTED_NOTIFICATIONS_SKIPPED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Record a contract notification a hosted node did not run: once per process
/// at info, so an operator can see the rule apply, then at debug with the
/// running count, since a busy delegate is notified many times a minute.
fn report_hosted_notification_skipped(
    delegate_key: &DelegateKey,
    contract_id: &ContractInstanceId,
) {
    let total = HOSTED_NOTIFICATIONS_SKIPPED
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        .saturating_add(1);
    if total == 1 {
        tracing::info!(
            delegate = %delegate_key,
            contract = %contract_id,
            "Contract notification not run: on a hosted node every delegate run \
             belongs to a user, so the node runs no delegate on its own. Logged \
             once; later ones are counted at debug"
        );
    } else {
        tracing::debug!(
            delegate = %delegate_key,
            contract = %contract_id,
            total,
            "Contract notification not run on a hosted node"
        );
    }
}

/// Fan a notification-driven run's residual `ApplicationMessage`s out to the
/// apps registered with the delegate.
///
/// Split out of `handle_delegate_notification` because a run that PARKS
/// finishes on a later loop iteration inside `handle_delegate_resume`, by which
/// point the original call frame is gone — both paths must route identically.
///
/// On a hosted node every delegate run belongs to a user, and its output
/// reaches only that user's registrations. A hosted run with no user delivers
/// nothing. On a node that is not hosted the output reaches the local
/// registrations. Either way a registration made by an attested app receives
/// it only when that app is in `served` ([`served_apps`]); a tokenless local
/// registration receives it regardless. See [`notification_recipients`].
fn route_notification_outbound(
    delegate_key: &DelegateKey,
    hosted: bool,
    user: Option<&UserSecretContext>,
    served: &[ContractInstanceId],
    outbound: Vec<OutboundDelegateMsg>,
) {
    // Route outbound ApplicationMessages to the apps registered with this
    // delegate (#3275). handle_delegate_with_contract_requests already
    // processed the contract requests (GET/PUT/UPDATE/SUBSCRIBE) internally;
    // the residual ApplicationMessages are the delegate's replies meant for
    // connected apps. A notification-driven invocation has no originating
    // client request to answer, so we fan them out via the delegate->apps
    // registry (delegate_app_registry) — the mirror of delegate_subscriptions,
    // populated when an app talks to the delegate over its WS connection.
    let app_messages: Vec<OutboundDelegateMsg> = outbound
        .into_iter()
        .filter(|msg| match msg {
            OutboundDelegateMsg::ApplicationMessage(_) => true,
            OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_) => {
                tracing::warn!(
                    delegate = %delegate_key,
                    msg_type = ?std::mem::discriminant(msg),
                    "Delegate produced unexpected outbound message from contract notification — dropped"
                );
                false
            }
        })
        .collect();

    if app_messages.is_empty() {
        return;
    }

    let Some(recipients) = notification_recipients(hosted, user, served) else {
        tracing::debug!(
            delegate = %delegate_key,
            "Delegate output not delivered: on a hosted node a run's output goes \
             only to the user the run belongs to, and this run has no user"
        );
        return;
    };

    // One HostResponse per ApplicationMessage so an app sees each reply as a
    // distinct DelegateResponse, exactly as it would for a client-initiated
    // ApplicationMessages request.
    for app_msg in app_messages {
        let response: crate::client_events::HostResult =
            Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse {
                key: delegate_key.clone(),
                values: vec![app_msg],
            });
        let delivered =
            delegate_app_registry::route_to_apps_for(delegate_key, recipients, response);
        if delivered == 0 {
            // `debug!` on purpose. This fires once per notification, so at
            // `release_max_level_info` it would ship one line per contract-state
            // change on any node where nobody happens to be registered — a
            // headless node, or simply a closed browser tab. That is the same
            // per-room-update amplification removed from the executor's audit
            // line, and "nobody is listening" is a normal state rather than a
            // security event.
            //
            // The case that IS a security event — a registration that exists but
            // is withheld from delivery — is reported at INFO by
            // `route_to_apps_for`, once per registration.
            tracing::debug!(
                delegate = %delegate_key,
                "Delegate notification produced an ApplicationMessage but no \
                 local app is registered with this delegate — nothing to route to"
            );
        }
    }
}

/// Who a delegate run's output may reach: on a hosted node only the run's own
/// user, and nobody when the run has no user; on a node that is not hosted
/// the local registrations. In both, an app's registration only if the app is
/// in `served`.
fn notification_recipients<'a>(
    hosted: bool,
    user: Option<&'a UserSecretContext>,
    served: &'a [ContractInstanceId],
) -> Option<delegate_app_registry::Recipients<'a>> {
    match (hosted, user) {
        (true, Some(user)) => Some(delegate_app_registry::Recipients::User {
            user: user.user_id(),
            served,
        }),
        (true, None) => None,
        (false, _) => Some(delegate_app_registry::Recipients::Local { served }),
    }
}

/// The apps a node-started run's output is for, from records an app cannot
/// write for itself:
///
/// - for a contract notification, the apps whose runs CREATED the delegate's
///   subscription to that contract (`delegate_subscriptions::subscription_origins`).
///   A run that repeats an existing subscription records no app, the records
///   are persisted with the subscription and survive a restart, and tokenless
///   local clients are deliberately exempt (they receive everything);
/// - for a background run (lifecycle event, wake-up), the apps bound to the
///   delegate that hold the user's Background grant, the only apps such a run
///   happens for;
/// - in both cases, the app whose delegate created this one (its inherited
///   origins, recorded by the node from the parent run's attested origin).
///   That record is in memory, so a child delegate's pushes reach the parent
///   app only while it is live (not after a restart or its expiry).
///
/// Limits: an origin is not transferred if the creating app's contract id
/// changes; subscriptions persisted before origins were recorded have no
/// owner, so only tokenless clients get their pushes; the sqlite build's
/// `row_exists` stub returns false, so reloading a persisted owner after an
/// in-memory removal is redb-only.
///
/// Deliberately NOT used: the delegate's first-registration origin record
/// (first-writer-wins, so whoever registers first would decide) and the push
/// registry itself (any app can register any delegate, which is the reason
/// this filter exists).
fn served_apps<E: ContractExecutor + ?Sized>(
    executor: &E,
    delegate_key: &DelegateKey,
    scope: delegate_park::PushScope,
) -> Vec<ContractInstanceId> {
    let mut served = match scope {
        delegate_park::PushScope::Contract(contract) => {
            crate::wasm_runtime::delegate_subscriptions::subscription_origins(
                &contract,
                delegate_key,
            )
        }
        delegate_park::PushScope::Background => executor
            .delegate_capabilities()
            .map(|caps| caps.background_apps(delegate_key))
            .unwrap_or_default(),
    };
    for app in executor.inherited_origins_of(delegate_key) {
        if !served.contains(&app) {
            served.push(app);
        }
    }
    served
}

/// Whether a delegate run was started by the node rather than by a client.
///
/// Notification runs, queued notification runs and lifecycle/wake-up runs are
/// the callers that pass `RunTrigger::Unprompted`; client-driven runs pass
/// `RunTrigger::Client`. The continuation of a parked run carries the value
/// across the park, so a resumed run is classified like the run it continues.
/// Pinned by `unprompted_runs_are_exactly_the_unprompted_triggers`.
fn is_unprompted_run(trigger: RunTrigger) -> bool {
    trigger == RunTrigger::Unprompted
}

/// Apply the unprompted-run budget to one iteration's network operations,
/// answering refused ones in `inbound_responses`.
fn admit_unprompted_ops(
    caps: &delegate_capabilities::DelegateCapabilities,
    delegate_key: &DelegateKey,
    gets: &mut Vec<GetContractRequest>,
    puts: &mut Vec<PutContractRequest>,
    updates: &mut Vec<UpdateContractRequest>,
    subscribes: &mut Vec<SubscribeContractRequest>,
    inbound_responses: &mut Vec<InboundDelegateMsg<'static>>,
) {
    gets.retain(|req| match caps.admit_op(delegate_key, None) {
        Ok(()) => true,
        Err(_) => {
            inbound_responses.push(InboundDelegateMsg::GetContractResponse(
                GetContractResponse {
                    contract_id: req.contract_id,
                    state: None,
                    context: req.context.clone(),
                },
            ));
            false
        }
    });
    puts.retain(|req| {
        let contract_id = *req.contract.key().id();
        match caps.admit_op(delegate_key, Some(&contract_id)) {
            Ok(()) => true,
            Err(refusal) => {
                inbound_responses.push(InboundDelegateMsg::PutContractResponse(
                    PutContractResponse {
                        contract_id,
                        result: Err(refusal.message().to_string()),
                        context: req.context.clone(),
                    },
                ));
                false
            }
        }
    });
    updates.retain(
        |req| match caps.admit_op(delegate_key, Some(&req.contract_id)) {
            Ok(()) => true,
            Err(refusal) => {
                inbound_responses.push(InboundDelegateMsg::UpdateContractResponse(
                    UpdateContractResponse {
                        contract_id: req.contract_id,
                        result: Err(refusal.message().to_string()),
                        context: req.context.clone(),
                    },
                ));
                false
            }
        },
    );
    subscribes.retain(|req| match caps.admit_op(delegate_key, None) {
        Ok(()) => true,
        Err(refusal) => {
            inbound_responses.push(InboundDelegateMsg::SubscribeContractResponse(
                SubscribeContractResponse {
                    contract_id: req.contract_id,
                    result: Err(refusal.message().to_string()),
                    context: req.context.clone(),
                },
            ));
            false
        }
    });
}

/// The first inbound message in a client's request that only the node may
/// deliver, or `None` if every message is one a client may send.
///
/// A client may send `ApplicationMessage` and nothing else. Every other
/// variant reports something the NODE did or observed: a contract's state
/// changed (`ContractNotification`), a contract request the delegate made was
/// answered (`Get/Put/Update/Subscribe/UnsubscribeContractResponse`), the user
/// answered a prompt the node showed (`UserResponse`), another delegate sent a
/// message (`DelegateMessage`), the delegate was installed or the node started
/// (`Lifecycle`), or a wake-up fired (`WakeupFired`). A delegate cannot tell a
/// forged one from a real one: none of them carries an origin, and delegates
/// reasonably act on them as facts from the runtime. So a page or an
/// unattested client that could send one could hand a delegate, for example, a
/// contract state the contract never had.
///
/// An ALLOWLIST, not a list of refused variants, so a variant added to
/// `InboundDelegateMsg` later (it is `#[non_exhaustive]`) is refused until
/// someone decides a client may send it.
///
/// Every client entry point applies this: [`dispatch_delegate_request`] for a
/// network node, and `Executor::client_delegate_request` (called by
/// `node::run_local_node` and `Executor::handle_request`) for local mode. The
/// unchecked inherent methods (`Executor::delegate_request`,
/// `delegate_request_as`) are visible only inside `contract`, so code outside
/// it cannot call them directly. `ContractExecutor::execute_delegate_request`
/// is also unchecked; it is reached only from the contract loop's own
/// chokepoint, below the check. The node's own
/// deliveries (notifications, contract responses, prompts, inter-delegate
/// hops, lifecycle runs) build their requests internally and never pass
/// through those entry points.
pub(crate) fn node_only_inbound(req: &DelegateRequest<'_>) -> Option<&'static str> {
    #[allow(clippy::wildcard_enum_match_arm)]
    match req {
        DelegateRequest::ApplicationMessages { inbound, .. } => {
            inbound.iter().find_map(|msg| match msg {
                InboundDelegateMsg::ApplicationMessage(_) => None,
                InboundDelegateMsg::UserResponse(_) => Some("UserResponse"),
                InboundDelegateMsg::GetContractResponse(_) => Some("GetContractResponse"),
                InboundDelegateMsg::PutContractResponse(_) => Some("PutContractResponse"),
                InboundDelegateMsg::UpdateContractResponse(_) => Some("UpdateContractResponse"),
                InboundDelegateMsg::SubscribeContractResponse(_) => {
                    Some("SubscribeContractResponse")
                }
                InboundDelegateMsg::UnsubscribeContractResponse(_) => {
                    Some("UnsubscribeContractResponse")
                }
                InboundDelegateMsg::ContractNotification(_) => Some("ContractNotification"),
                InboundDelegateMsg::DelegateMessage(_) => Some("DelegateMessage"),
                InboundDelegateMsg::Lifecycle(_) => Some("Lifecycle"),
                InboundDelegateMsg::WakeupFired { .. } => Some("WakeupFired"),
                // `#[non_exhaustive]`: a future variant is refused until
                // someone decides a client may send it.
                _ => Some("an unrecognised inbound message"),
            })
        }
        // Registration requests carry no inbound messages. The wildcard is for
        // `#[non_exhaustive]`.
        _ => None,
    }
}

/// The error a client gets when [`node_only_inbound`] refuses its request.
pub(crate) fn node_only_inbound_error(kind: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "a client may send a delegate only ApplicationMessage; {kind} is delivered by the node"
    )
}

/// Capability work owed once a (un)registration has SUCCEEDED. Built before
/// the run, because the request is consumed by it.
enum CapabilityHook {
    Registered {
        key: DelegateKey,
        manifest: DelegateManifest,
        params: Vec<u8>,
        app: Option<delegate_capabilities::AppIdentity>,
    },
    Unregistered {
        key: DelegateKey,
        app: Option<delegate_capabilities::AppIdentity>,
    },
}

fn capability_hook(
    capabilities_enabled: bool,
    req: &DelegateRequest<'_>,
    origin_contract: Option<&ContractInstanceId>,
    connection_scope: crate::client_events::ConnectionScope,
    hosted_user: bool,
) -> Option<CapabilityHook> {
    if !capabilities_enabled {
        return None;
    }
    #[allow(clippy::wildcard_enum_match_arm)]
    match req {
        DelegateRequest::RegisterDelegate { delegate, .. } => {
            let key = delegate.key().clone();
            // No manifest (every delegate built before manifests): nothing to do.
            let manifest = delegate_capabilities::read_manifest(&key, delegate.code().data())?;
            let params = match delegate {
                DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(d)) => {
                    d.params().as_ref().to_vec()
                }
                // `#[non_exhaustive]`; registration refuses unknown versions.
                _ => return None,
            };
            // The same gate the executor applies before recording the
            // registration origin (GHSA-824h-7x5x-wfmf): only a LOCAL
            // connection's app claim binds the delegate to an app. A remote
            // caller can mint a token for any contract id.
            let app = if connection_scope.is_local() {
                origin_contract.map(|id| delegate_capabilities::AppIdentity::WebApp(*id))
            } else {
                None
            };
            Some(CapabilityHook::Registered {
                key,
                manifest,
                params,
                app,
            })
        }
        // Only a local connection may drop the record. The executor already
        // refuses a non-local UnregisterDelegate before removing anything, and
        // this hook runs only after the unregister succeeded, so with the real
        // executor a non-local one never reaches it. The scope check stays so
        // the record does not depend on that: it is also what a `ContractExecutor`
        // that does not apply the refusal (the test mock) is held to.
        //
        // A hosted user's unregister removes only that user's own push
        // registrations, so it must not drop a record every user of the
        // delegate shares.
        // Capabilities are disabled on hosted nodes today; this keeps the
        // record safe if that ever changes.
        DelegateRequest::UnregisterDelegate(key) if connection_scope.is_local() && !hosted_user => {
            Some(CapabilityHook::Unregistered {
                key: key.clone(),
                app: origin_contract.map(|id| delegate_capabilities::AppIdentity::WebApp(*id)),
            })
        }
        _ => None,
    }
}

fn finish_capability_hook<CH, P>(
    contract_handler: &mut CH,
    prompter: &std::sync::Arc<P>,
    hook: CapabilityHook,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let Some(caps) = contract_handler.executor().delegate_capabilities() else {
        return;
    };
    match hook {
        CapabilityHook::Registered {
            key,
            manifest,
            params,
            app,
        } => {
            if let Some(prompt) = caps.on_registered_manifest(&key, manifest, &params, app) {
                spawn_capability_prompt(prompter, caps, prompt);
            }
        }
        CapabilityHook::Unregistered { key, app } => caps.on_unregistered(&key, app),
    }
}

/// Ask the user for a capability grant OFF the loop: a prompt waits up to
/// `USER_INPUT_TIMEOUT` for a human, and the loop must keep serving everyone
/// else meanwhile (#5544). The answer is written straight to the grant store;
/// an Allow queues `Installed` through the lifecycle channel.
fn spawn_capability_prompt<P>(
    prompter: &std::sync::Arc<P>,
    caps: std::sync::Arc<delegate_capabilities::DelegateCapabilities>,
    prompt: delegate_capabilities::CapabilityPrompt,
) where
    P: UserInputPrompter + 'static,
{
    /// Releases the app's in-flight prompt slot however the task ends, so a
    /// panicking or dropped prompt cannot suppress every later prompt for that
    /// app until restart.
    ///
    /// Holds the capabilities WEAKLY: they own a redb handle, and a prompt
    /// can wait a minute for a human, so a strong reference would keep the
    /// database locked past a node shutdown. If the node is gone by the time
    /// the answer arrives, there is nothing to record it in.
    struct Unanswered {
        caps: std::sync::Weak<delegate_capabilities::DelegateCapabilities>,
        prompt: Option<delegate_capabilities::CapabilityPrompt>,
    }
    impl Drop for Unanswered {
        fn drop(&mut self) {
            if let Some(prompt) = self.prompt.take()
                && let Some(caps) = self.caps.upgrade()
            {
                caps.prompt_unanswered(&prompt);
            }
        }
    }

    let prompter = prompter.clone();
    // Short-lived (bounded by USER_INPUT_TIMEOUT), so fire-and-forget.
    drop(GlobalExecutor::spawn(async move {
        let mut guard = Unanswered {
            caps: std::sync::Arc::downgrade(&caps),
            prompt: Some(prompt),
        };
        drop(caps);
        let Some(prompt) = guard.prompt.clone() else {
            return;
        };
        let answer = prompter
            .prompt_capability(
                prompt.message(),
                delegate_capabilities::CapabilityPrompt::labels(),
                &prompt.delegate.to_string(),
                CallerIdentity::WebApp(prompt.app.display()),
            )
            .await;
        if let Some(index) = answer
            && let Some(caps) = guard.caps.upgrade()
        {
            guard.prompt = None;
            caps.record_answer(
                &prompt,
                index == delegate_capabilities::CapabilityPrompt::ALLOW_INDEX,
            );
        }
        // No answer: the guard drops and stores nothing, so the next
        // registration asks again.
    }));
}

/// What happened to one lifecycle run pulled off the schedule.
#[derive(Debug, PartialEq, Eq)]
enum LifecycleOutcome {
    /// Handed to the delegate.
    Ran,
    /// Not due for delivery (no grant, kind not listed, already delivered).
    Skipped,
    /// Could not start yet; re-queued.
    Deferred,
    /// Gave up after `LIFECYCLE_MAX_ATTEMPTS`.
    Dropped,
}

/// Deliver one lifecycle event or wake-up, on the loop.
///
/// Runs like a notification run: no origin, no client, `Local` scope (the
/// node, not a caller, chose to run it, so there is no caller scope to
/// forward; its inter-delegate hops carry `Local` too), residual
/// `ApplicationMessage`s fanned out to registered apps. Unlike a notification run it has no user, which is
/// why only a node that is not hosted starts one: a hosted node has no
/// delegate capabilities, and on a hosted node every delegate run belongs to a
/// user (the executor refuses one without, and its output would reach
/// nobody). Unlike a notification run it gets the delegate's
/// REGISTERED parameters, and it is admitted by the duty budget: the same one
/// for both kinds.
///
/// The grant and the manifest are checked again here rather than trusted from
/// the time the run was queued, so a revocation in between takes effect.
///
/// A wake-up re-schedules its next fire whatever happens to this one (run,
/// failed, delegate missing, or skipped after [`delegate_capabilities::
/// WAKEUP_MAX_DEFERRALS`] deferrals), so a periodic schedule is never lost to
/// one bad fire; it ends only when the delegate is no longer eligible.
async fn run_lifecycle<CH, P>(
    contract_handler: &mut CH,
    park: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    schedule: &mut delegate_capabilities::LifecycleSchedule,
    run: delegate_capabilities::LifecycleRun,
    attempts: u32,
) -> LifecycleOutcome
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    use delegate_capabilities::RunEvent;
    use std::sync::atomic::Ordering;
    let Some(caps) = contract_handler.executor().delegate_capabilities() else {
        return LifecycleOutcome::Skipped;
    };
    let key = run.key.clone();
    // `every` is `Some` for a wake-up: its CURRENT interval, from the record.
    let (params, inbound, every) = match &run.event {
        RunEvent::Lifecycle(event) => {
            let Some(params) = caps.delivery_params(&key, event.kind()) else {
                caps.stats
                    .lifecycle_dropped_not_granted
                    .fetch_add(1, Ordering::Relaxed);
                tracing::debug!(delegate = %key, event = ?run.event, "Lifecycle event not delivered: not granted or not requested");
                return LifecycleOutcome::Skipped;
            };
            (params, InboundDelegateMsg::Lifecycle(event.clone()), None)
        }
        RunEvent::Wakeup {
            tag,
            every: armed_every,
        } => match caps.wakeup_check(&key, tag) {
            delegate_capabilities::WakeupCheck::Deliver { params, every } => (
                params,
                InboundDelegateMsg::WakeupFired { tag: tag.clone() },
                Some(every),
            ),
            delegate_capabilities::WakeupCheck::Ineligible => {
                // Revoked, no longer declared, or the record is gone: the
                // chain ends here. A grant, a registration or the next node
                // start re-arms it if the delegate becomes eligible again.
                caps.stats.wakeups_stopped.fetch_add(1, Ordering::Relaxed);
                tracing::info!(delegate = %key, event = ?run.event, "Wake-up schedule ended: not granted, no longer declared, or the delegate's record is gone");
                return LifecycleOutcome::Skipped;
            }
            delegate_capabilities::WakeupCheck::Unknown => {
                // A storage error, not an answer: skip this fire and keep the
                // schedule, or one transient failure would stop the
                // delegate's wake-ups until the node restarts.
                caps.stats
                    .wakeups_storage_error
                    .fetch_add(1, Ordering::Relaxed);
                schedule.push(
                    caps.now() + delegate_capabilities::next_wakeup_delay(*armed_every),
                    run.clone(),
                    0,
                );
                return LifecycleOutcome::Deferred;
            }
        },
    };
    // The next fire of a wake-up, `delay` from now.
    let rearm = |schedule: &mut delegate_capabilities::LifecycleSchedule,
                 every: std::time::Duration| {
        if let RunEvent::Wakeup { tag, .. } = &run.event {
            schedule.push(
                caps.now() + delegate_capabilities::next_wakeup_delay(every),
                delegate_capabilities::LifecycleRun {
                    key: key.clone(),
                    event: RunEvent::Wakeup {
                        tag: tag.clone(),
                        every,
                    },
                },
                0,
            );
        }
    };

    // Fence the delegate lane off it first, running any round-trip the lane
    // handed over for it (`delegate_lane`); then the park check sees the
    // state that round-trip left.
    let _claim = claim_delegate(contract_handler, park, prompter, &key).await;

    // Per-delegate exclusion (#5544): never re-enter a parked delegate. And
    // the duty budget: a delegate that has spent its loop time waits.
    let parked = park.is_parked(&key);
    if parked || !caps.duty_available(&key) {
        if let Some(every) = every {
            caps.stats.wakeups_deferred.fetch_add(1, Ordering::Relaxed);
            if attempts >= delegate_capabilities::WAKEUP_MAX_DEFERRALS {
                // Skip this one fire; the schedule goes on.
                caps.stats.wakeups_skipped.fetch_add(1, Ordering::Relaxed);
                tracing::info!(
                    delegate = %key,
                    event = ?run.event,
                    parked,
                    "Skipping a wake-up that could not start; the next one is scheduled"
                );
                rearm(schedule, every);
                return LifecycleOutcome::Deferred;
            }
            schedule.push(
                caps.now() + delegate_capabilities::LIFECYCLE_RETRY_DELAY,
                run.clone(),
                attempts + 1,
            );
            return LifecycleOutcome::Deferred;
        }
        let counter = if parked {
            &caps.stats.lifecycle_deferred_parked
        } else {
            &caps.stats.lifecycle_deferred_duty
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if attempts + 1 >= delegate_capabilities::LIFECYCLE_MAX_ATTEMPTS {
            caps.stats
                .lifecycle_dropped_attempts
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                delegate = %key,
                event = ?run.event,
                parked,
                "Dropping a lifecycle event that could not start after repeated attempts"
            );
            return LifecycleOutcome::Dropped;
        }
        schedule.push(
            caps.now() + delegate_capabilities::LIFECYCLE_RETRY_DELAY,
            run.clone(),
            attempts + 1,
        );
        return LifecycleOutcome::Deferred;
    }

    if run.event == RunEvent::Lifecycle(LifecycleEvent::Installed) {
        // Marked before the run: a delegate that brings the node down in its
        // Installed handler must not get it again on every start.
        caps.mark_installed_delivered(&key);
    }

    let req = DelegateRequest::ApplicationMessages {
        key: key.clone(),
        params: Parameters::from(params),
        inbound: vec![inbound],
    };
    let started = caps.now();
    let mut no_responder = None;
    let outcome = handle_delegate_with_contract_requests(
        contract_handler,
        req,
        None,
        crate::client_events::ConnectionScope::Local,
        // Unprompted run: see `is_unprompted_run`.
        RunTrigger::Unprompted,
        None,
        &key,
        prompter,
        Some(ParkingCtx {
            park,
            delivery: delegate_park::Delivery::Apps(delegate_park::PushScope::Background),
            node_wide_duty: true,
            carried_responder: &mut no_responder,
        }),
        RunSeed::default(),
    )
    .await;
    caps.charge_duty(&key, caps.now().saturating_duration_since(started), true);
    if let Some(every) = every {
        rearm(schedule, every);
    }

    let (delivered, failed) = if every.is_some() {
        (&caps.stats.wakeups_delivered, &caps.stats.wakeups_failed)
    } else {
        (
            &caps.stats.lifecycle_delivered,
            &caps.stats.lifecycle_failed,
        )
    };
    match outcome {
        DelegateRunOutcome::Failed(err) if err.is_missing_delegate() => {
            // Usually unregistered since (by the CLI, another connection, or
            // a remote client). Counted apart from real failures, and the
            // record is KEPT: "missing" also covers a module that failed to
            // load from disk, and dropping a granted record on a transient
            // read error would re-deliver Installed after the app's next
            // registration. The record goes when its app unregisters it.
            caps.stats
                .lifecycle_skipped_missing
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(delegate = %key, event = ?run.event, "Lifecycle event for a delegate this node could not load; skipped");
        }
        DelegateRunOutcome::Failed(err) => {
            let n = failed.fetch_add(1, Ordering::Relaxed);
            // A wake-up that fails fails every period: log the first and
            // every 100th, so it is visible without flooding the log.
            if every.is_none() || n % 100 == 0 {
                tracing::info!(delegate = %key, event = ?run.event, error = %err, total = n + 1, "Lifecycle run failed");
            }
        }
        DelegateRunOutcome::Parked => {
            delivered.fetch_add(1, Ordering::Relaxed);
        }
        DelegateRunOutcome::Completed(outbound) => {
            delivered.fetch_add(1, Ordering::Relaxed);
            if every.is_some() {
                tracing::debug!(delegate = %key, event = ?run.event, "Delivered wake-up to delegate");
            } else {
                tracing::info!(delegate = %key, event = ?run.event, "Delivered lifecycle event to delegate");
            }
            // A lifecycle run has no user. A hosted node does not start one
            // (it has no capabilities), and if it ever did the output would
            // reach nobody rather than every local app.
            let hosted = contract_handler.executor().hosted_mode();
            let served = served_apps(
                contract_handler.executor(),
                &key,
                delegate_park::PushScope::Background,
            );
            route_notification_outbound(&key, hosted, None, &served, outbound);
        }
    }
    LifecycleOutcome::Ran
}

/// Claim `key` against the delegate lane before the loop runs it, and first
/// run the lane's pending unit for it if there is one (`delegate_lane`).
///
/// Every loop entry into a delegate goes through this (the client-request
/// arm, contract notifications, lifecycle runs and park resumes; the
/// inter-delegate hop claims its target inline, because it must also guard
/// against nesting). Holding the returned claim is what stops the lane
/// running the delegate in the middle of the loop's round-trip. `None` when
/// no lane is running. Pinned by
/// `every_loop_delegate_run_claims_the_delegate_on_the_gate`.
async fn claim_delegate<CH, P>(
    contract_handler: &mut CH,
    park: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    key: &DelegateKey,
) -> Option<delegate_lane::LoopClaim>
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let gate = park.gate()?;
    let (claim, unit) = gate.claim(key).await;
    if let Some(unit) = unit {
        // The caller still needs the claim after the unit: not released.
        run_lane_unit(contract_handler, park, prompter, unit, None).await;
    }
    Some(claim)
}

/// Run work the delegate lane handed to the loop: the rest of a round-trip
/// whose first `process()` call it already made. (Requests the lane does not
/// run reach the loop as ordinary `DelegateRequest` events instead.) The
/// caller holds the delegate's claim.
async fn run_lane_unit<CH, P>(
    contract_handler: &mut CH,
    park: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    unit: delegate_lane::LaneUnit,
    // `Some` when the caller's claim exists only for this unit: released
    // before the client is answered.
    claim: Option<delegate_lane::LoopClaim>,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let delegate_lane::LaneUnit {
        key: _,
        id,
        responder,
        req,
        origin_contract,
        connection_scope,
        user_context,
        first_values,
        priority: _,
    } = unit;
    // Into the loop's own waiting-response map, so every answer below takes
    // the path an event received from the channel takes, including being
    // queued behind a park with its id.
    let id = contract_handler
        .channel()
        .insert_waiting_response(id, responder);
    dispatch_delegate_request(
        contract_handler,
        Some(park),
        prompter,
        id,
        req,
        origin_contract,
        connection_scope,
        user_context,
        Some(first_values),
        delegate_lane::LoopRelease {
            claim,
            ticket: Default::default(),
        },
    )
    .await;
}

/// [`run_lane_unit`] behind a named, boxed future type, for the
/// inter-delegate hop in `handle_delegate_with_contract_requests`, which
/// reaches itself again through it. The explicit `Send` return type is what
/// breaks the cycle for the compiler's auto-trait check.
fn run_lane_unit_boxed<'a, CH, P>(
    contract_handler: &'a mut CH,
    park: &'a mut delegate_park::DelegateParkCtx,
    prompter: &'a std::sync::Arc<P>,
    unit: delegate_lane::LaneUnit,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    Box::pin(run_lane_unit(contract_handler, park, prompter, unit, None))
}

/// Run one client-driven delegate request, honouring per-delegate exclusion.
///
/// Shared by the `ContractHandlerEvent::DelegateRequest` arm and by the drain
/// of requests that queued behind a park, so the exclusion check cannot be
/// present on one path and missing on the other.
#[allow(clippy::too_many_arguments)]
async fn dispatch_delegate_request<CH, P>(
    contract_handler: &mut CH,
    park: Option<&mut delegate_park::DelegateParkCtx>,
    prompter: &std::sync::Arc<P>,
    id: handler::EventId,
    req: DelegateRequest<'static>,
    origin_contract: Option<ContractInstanceId>,
    connection_scope: crate::client_events::ConnectionScope,
    user_context: Option<UserSecretContext>,
    // `Some` for a round-trip the delegate lane started and handed to the
    // loop: what its first `process()` call returned. See `RunSeed`.
    first_values: Option<Vec<OutboundDelegateMsg>>,
    // The claim and loop-owned mark held for THIS run only: released just
    // before the client is answered on every path here that answers, or when
    // this returns without answering (queued behind a park, or parked).
    // That covers only what `release` holds. Some callers hold a claim of
    // their own across this call: `claim_delegate` running a pending unit
    // (it passes an empty `release`), and the resume drain in
    // `handle_delegate_resume`. On those paths the client is answered while
    // that claim is still held. That costs latency only: the client's next
    // request for the delegate is forwarded as `Busy` and waits for the
    // loop, in order.
    release: delegate_lane::LoopRelease,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let delegate_key = req.key().clone();

    // Refused before exclusion or queueing: a forged node-only message must
    // not even wait behind a park to be refused later.
    if let Some(kind) = node_only_inbound(&req) {
        if let Some(caps) = contract_handler.executor().delegate_capabilities() {
            caps.stats
                .forged_inbound_refused
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        tracing::warn!(
            delegate_key = %delegate_key,
            kind,
            "Refused a client delegate request carrying an inbound message only the \
             node delivers"
        );
        release.release();
        send_delegate_response(
            contract_handler,
            id,
            &delegate_key,
            Err(ExecutorError::other(node_only_inbound_error(kind))),
        )
        .await;
        return;
    }

    let hook = capability_hook(
        contract_handler
            .executor()
            .delegate_capabilities()
            .is_some(),
        &req,
        origin_contract.as_ref(),
        connection_scope,
        user_context.is_some(),
    );

    // INVARIANT (see `every_loop_delegate_run_goes_through_the_round_trip_chokepoint` and
    // `every_delegate_process_runs_on_the_one_delegate_executor`):
    //
    //   At most one delegate `process()` executes node-wide at any instant,
    //   and every one runs on the node's ONE delegate executor, under its lock.
    //   A delegate's round-trip is never interleaved with another run of the
    //   same delegate.
    //
    // Since the delegate lane, the loop is no longer the only task that starts
    // delegate runs: client `ApplicationMessages` requests normally arrive at
    // the lane, not here. The first sentence is now held by the executor's
    // lock (`PooledDelegateRunner`). The second, which `DelegateContextCache`'s
    // last-write-wins keying needs, is held by `DelegateGate` between the
    // lane and the loop (the caller of this function holds a claim on the
    // delegate) and by `DelegateParkCtx` on the loop (below).
    //
    // #5544 parks a delegate mid-round-trip, which releases the loop while that
    // delegate is SUSPENDED (its WASM call has already returned) — never while
    // it is RUNNING. The park entry holds a gate claim, so the lane cannot run
    // a parked delegate either, and a resume re-enters it ON the loop.
    //
    // BREAKING IT: running a delegate on anything but the delegate runner,
    // starting a loop run of a delegate without claiming it, or resuming a
    // continuation anywhere other than the loop. See `delegate_lane`'s and
    // `delegate_park`'s module docs for the full argument.
    let Some(park) = park else {
        // No loop behind us (direct unit-test calls): legacy inline behaviour,
        // stalls and all.
        let outcome = handle_delegate_with_contract_requests(
            contract_handler,
            req,
            origin_contract.as_ref(),
            connection_scope,
            RunTrigger::Client,
            user_context.as_ref(),
            &delegate_key,
            prompter,
            None,
            RunSeed {
                first_values,
                ..RunSeed::default()
            },
        )
        .await;
        let response = match outcome {
            DelegateRunOutcome::Completed(msgs) => {
                if let Some(hook) = hook {
                    finish_capability_hook(contract_handler, prompter, hook);
                }
                Ok(msgs)
            }
            // #5263: a genuine execution failure must reach the client as
            // `Err`, not as an empty successful response.
            DelegateRunOutcome::Failed(err) => Err(err),
            DelegateRunOutcome::Parked => {
                // Unreachable: a run given no `ParkingCtx` cannot park.
                tracing::error!(
                    delegate_key = %delegate_key,
                    "delegate run parked without a parking context"
                );
                return;
            }
        };
        release.release();
        send_delegate_response(contract_handler, id, &delegate_key, response).await;
        return;
    };

    // PER-DELEGATE EXCLUSION (#5544). While this delegate has a parked
    // continuation we must NOT run `process()` for it again: the context cache
    // is keyed by delegate and hosted user and each entry is last-write-wins, so a second run would overwrite
    // the parked continuation and it would resume reading the wrong bytes.
    // Queue instead, and drain on resume.
    if park.is_parked(&delegate_key) {
        if first_values.is_some() {
            // Unreachable by construction: the lane ran this delegate's first
            // leg only while it was clear of every loop claim, a park entry
            // holds one, and the claim that took this unit was held from
            // then until here. Queueing it would re-run `process()` from the
            // start for an inbound batch the delegate already consumed, so
            // answer with an error instead.
            tracing::error!(
                delegate_key = %delegate_key,
                "A delegate-lane continuation found its delegate parked; refusing it"
            );
            release.release();
            send_delegate_response(
                contract_handler,
                id,
                &delegate_key,
                Err(ExecutorError::other(anyhow::anyhow!(
                    "internal error: delegate continuation found the delegate parked"
                ))),
            )
            .await;
            return;
        }
        let pending = delegate_park::PendingRun::Client {
            id,
            req,
            origin_contract,
            connection_scope,
            user_context,
        };
        match park.queue_pending(&delegate_key, pending) {
            delegate_park::QueueOutcome::Queued => {
                tracing::debug!(
                    delegate_key = %delegate_key,
                    "Delegate is parked; queued this request behind it"
                );
            }
            delegate_park::QueueOutcome::Rejected(pending) => {
                // A refusal must not render as a successful empty run, nor as a
                // generic dropped-responder `NoEvHandlerResponse`. Return a
                // typed `DelegateResponse(Err(...))` so the client receives an
                // actionable error without triggering `ContractError` ERROR logs.
                let delegate_park::PendingRun::Client { id, .. } = *pending else {
                    // A notification never reaches this arm: `queue_pending`
                    // only returns `Rejected` for what it was handed, and the
                    // notification path handles its own rejection.
                    tracing::error!(
                        delegate = %delegate_key,
                        "non-client run rejected on the client queue path"
                    );
                    return;
                };
                tracing::warn!(
                    delegate_key = %delegate_key,
                    "Refused a delegate request: the delegate is parked and its \
                     pending queue is full; returning typed refusal error (#5544)"
                );
                send_delegate_response(
                    contract_handler,
                    id,
                    &delegate_key,
                    Err(ExecutorError::other(anyhow::anyhow!(
                        "delegate parked pending queue full"
                    ))),
                )
                .await;
            }
        }
        return;
    }

    let mut carried_responder = None;
    let outcome = handle_delegate_with_contract_requests(
        contract_handler,
        req,
        origin_contract.as_ref(),
        connection_scope,
        // Client-driven: the hop forwards THIS connection's scope, so a
        // non-local caller cannot obtain an attested caller identity
        // through it.
        RunTrigger::Client,
        user_context.as_ref(),
        &delegate_key,
        prompter,
        Some(ParkingCtx {
            park: &mut *park,
            delivery: delegate_park::Delivery::Client,
            node_wide_duty: false,
            carried_responder: &mut carried_responder,
        }),
        RunSeed {
            first_values,
            ..RunSeed::default()
        },
    )
    .await;

    // `release` (this run's claim and loop-owned mark) is released before the
    // client is answered, as the lane does, so the client's next request for
    // this delegate finds it free rather than being forwarded. It is released
    // AFTER the capability hook, so a lane run cannot see a registered
    // delegate without its manifest record (or an unregistered one with its
    // grant still present). A parked run is held by its park entry's own
    // claim.
    match outcome {
        DelegateRunOutcome::Parked => {
            release.release();
            // Move the client's responder into the park so the resumed run can
            // answer it. The client then sees ONE response covering the whole
            // round-trip, exactly as it does today when the loop blocks.
            let responder = contract_handler.channel().take_waiting_response(&id);
            park.attach_responder(&delegate_key, responder);
        }
        DelegateRunOutcome::Completed(response) => {
            if let Some(hook) = hook {
                finish_capability_hook(contract_handler, prompter, hook);
            }
            release.release();
            send_delegate_response(contract_handler, id, &delegate_key, Ok(response)).await;
        }
        // #5263 propagation, carried through parking.
        DelegateRunOutcome::Failed(err) => {
            release.release();
            send_delegate_response(contract_handler, id, &delegate_key, Err(err)).await;
        }
    }
}

/// Answer a client-driven delegate request. A dropped channel means the client
/// disconnected, which is not fatal — the delegate already ran.
async fn send_delegate_response<CH>(
    contract_handler: &mut CH,
    id: handler::EventId,
    delegate_key: &DelegateKey,
    // `Result`, not `Vec`: #5263 made a delegate execution failure visible to
    // the client instead of an empty successful response, and parking must
    // carry that through rather than flattening it back.
    response: Result<Vec<OutboundDelegateMsg>, ExecutorError>,
) where
    CH: ContractHandler + Send + 'static,
{
    if let Err(error) = contract_handler
        .channel()
        .send_to_sender(id, ContractHandlerEvent::DelegateResponse(response))
        .await
    {
        tracing::debug!(
            error = %error,
            delegate_key = %delegate_key,
            "Failed to send DELEGATE response (client may have disconnected)"
        );
    }
}

/// Force-resume every park that has outlived [`delegate_park::PARK_TTL`],
/// bounded by `budget` delegate runs. Returns the runs performed.
///
/// The backstop for parks that neither completed nor were dropped: the resume
/// drains the park's pending queue and answers its client, so a wedged delegate
/// cannot stay wedged.
///
/// THE BUDGET IS THE POINT, and it was missing. `expired` can return up to
/// `MAX_PARKED_DELEGATES` (64) victims and one force-resume costs up to
/// `1 + MAX_PENDING_PER_DELEGATE + MAX_PENDING_NOTIFICATION_CONTRACTS` (25)
/// delegate runs, so this loop could execute **1600 WASM delegate runs** in a
/// single pass with no fair-queue interleaving and no yield — every
/// GET/PUT/UPDATE/subscribe on the node waiting behind it. The triggering
/// condition is 64 parked delegates whose off-loop tasks are wedged, which is
/// exactly what this backstop exists for. `handle_delegate_resume` returns its
/// run count *specifically* so a caller can spend it, and its rustdoc says an
/// unaccounted drain "could do many of them before the fair queue got a single
/// turn — exactly the head-of-line blocking the batch cap exists to prevent";
/// the sweep discarded it with `let _ =` sixty lines below the batch that
/// spends it.
///
/// DEFERRING COSTS NOTHING, which is why a cap is the right shape here rather
/// than a yield. `expired` is recomputed from scratch on every iteration, and
/// `next_sweep_deadline()` for a park already past its TTL is an instant in the
/// PAST, so `sleep_until` returns immediately and the loop comes straight back
/// for the rest — after the fair queue has had its turn, which is the whole
/// object. A deferred victim is re-listed, not dropped.
///
/// Extracted from `contract_handling` for one reason: the budget is only
/// testable if something can call the sweep. `now` is a parameter for the same
/// reason — the loop passes `Instant::now()`, and a test passes an instant past
/// the TTL without having to pause the runtime clock and fight the
/// `PARK_WORK_BUDGET` and `USER_INPUT_TIMEOUT` timers that auto-advance would
/// fire first. See
/// `the_ttl_sweep_is_bounded_and_leaves_the_rest_for_the_next_pass`.
#[allow(clippy::too_many_arguments)]
async fn sweep_expired_parks<CH, P>(
    contract_handler: &mut CH,
    park_ctx: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    fair_queue: &mut fair_queue::FairEventQueue,
    delegate_resume_rx: &mut tokio::sync::mpsc::UnboundedReceiver<delegate_park::DelegateResume>,
    delegate_resumes: &mut std::collections::VecDeque<delegate_park::DelegateResume>,
    now: tokio::time::Instant,
    budget: usize,
) -> usize
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let mut spent = 0usize;
    // `expired` re-reads the resume channel ITSELF and excludes any park whose
    // answer has arrived — it takes the receiver precisely so this decision
    // cannot be made from the stale buffer the caller's resume batch
    // snapshotted before it started awaiting (#5554).
    for (delegate_key, epoch) in park_ctx.expired(now, delegate_resume_rx, delegate_resumes) {
        if spent >= budget {
            tracing::debug!(
                spent,
                budget,
                "TTL sweep budget spent; the remaining past-due parks are \
                 re-listed on the next iteration so the fair queue gets a turn"
            );
            break;
        }
        // ...and re-ask per victim, because THIS loop awaits too: a guard
        // firing while park X is being force-resumed is invisible to the
        // decision already made about park Y. Nothing between this check
        // and `take_matching` inside `handle_delegate_resume` suspends:
        // `handle_delegate_resume` awaits `claim_delegate` before
        // `take_matching`, but for a key that is still parked (every victim
        // here) that await does not suspend: the park entry holds a gate
        // claim, so the delegate lane is not running the delegate and has no
        // unit for it, and `DelegateGate::claim` returns at its first check.
        // Pinned by `a_claim_on_a_parked_delegate_does_not_suspend`.
        if !park_ctx.should_force_resume(&delegate_key, epoch, delegate_resume_rx, delegate_resumes)
        {
            tracing::debug!(
                delegate = %delegate_key,
                epoch,
                "Park reached PARK_TTL but its resume arrived while an \
                 earlier force-resume was running — running that instead, \
                 so the answer it carries is not discarded (#5554)"
            );
            continue;
        }
        // Force-resume the park we OBSERVED, by epoch. The off-loop task's
        // ParkGuard is untouched and still owes a resume; carrying the epoch
        // is what lets that late resume be recognised as stale and dropped
        // rather than absorbed by whatever park exists by then (#5544 H1).
        let swept = delegate_key.clone();
        let runs = run_charged_delegate_resume(
            contract_handler,
            park_ctx,
            prompter,
            fair_queue,
            delegate_park::DelegateResume {
                delegate_key,
                epoch,
                cause: delegate_park::ResumeCause::TimedOut,
                inbound: Vec::new(),
                upserts: Vec::new(),
                // The sweep does not know what the task owed; that task's
                // own guard still fires and is rejected on epoch. So the
                // owed upserts and network ops are answered zero times, not
                // twice: the delegate gets no response for them (#5834).
                unresolved_upserts: Vec::new(),
                contract_ops: Vec::new(),
                unresolved_contract_ops: Vec::new(),
            },
            tokio::time::Instant::now,
        )
        .await;
        // NOTHING WAS FORCE-RESUMED, so nothing is charged and nothing is
        // logged. Reachable when the delegate re-parked during an earlier
        // victim's force-resume: `take_matching` then finds no park at this
        // epoch and returns without touching anything. The `warn!` below fired
        // unconditionally, counting sweeps that did not happen — which degrades
        // exactly the pairing the comment on it describes.
        let Some(runs) = runs else { continue };
        spent = spent.saturating_add(runs.max(1));
        // Logged AFTER the resume, not before, so nothing sits between
        // `should_force_resume` and `take_matching` (which
        // `handle_delegate_resume` reaches with no suspension for a parked
        // key, see above) — that gap is the residual window #5554
        // narrows, and the cheapest way to keep it narrow is to put nothing in
        // it. On the service path this line is microseconds
        // (`tracing_appender::non_blocking`, which drops on overflow), so this
        // is keeping the window free of anything whose cost is not obviously
        // bounded rather than a fix for a measured cost.
        //
        // The message text is UNCHANGED on purpose: it is the log signature
        // operators grep for, paired with the later "Resume for a park that
        // no longer exists" from the stale guard. Reword it and that pairing
        // stops being findable.
        tracing::warn!(
            delegate = %swept,
            epoch,
            "Delegate park exceeded PARK_TTL — force-resuming"
        );
    }
    spent
}

/// Re-enter a delegate whose park has resolved, then drain whatever queued
/// behind it.
///
/// Runs ON the serial loop, which holds this delegate's claim on the lane gate
/// while it runs; the WASM itself runs on the one delegate executor, whose
/// lock keeps delegate runs serial. Only the WAIT happened off the loop. This
/// is the counterpart to #4391's
/// `handle_deferred_resume`.
///
/// `Some(runs)` is the number of delegate runs performed, INCLUDING the pending
/// requests drained behind the park, and is always at least 1. `None` means no
/// park matched `(key, epoch)`, so nothing ran at all.
///
/// The BATCHING callers spend the count against a budget (#5544 S5): each
/// drained request is a full delegate run, so an unaccounted drain could do
/// many of them before the fair queue got a single turn — exactly the
/// head-of-line blocking the batch cap exists to prevent. That was true of the
/// resume batch and false of the TTL sweep, which discarded the count with
/// `let _ =` while performing up to 1600 runs in one pass; see
/// `sweep_expired_parks`.
///
/// NOT "every caller", which an earlier version of this said. The idle
/// `select!` arm in `contract_handling` still discards it, and that is
/// deliberate: it runs at most ONE resume and then returns to the top of the
/// loop, where the batch's own budget governs everything that follows. Saying
/// "every" in the doc of a change whose subject is over-claiming doc comments
/// was the wrong word, and the exception is cheaper to name than to defend.
///
/// `None` is distinguished from `Some(0)` rather than folded into it because
/// the sweep needs the difference: it must log "force-resuming" only for a park
/// it actually force-resumed, and a resume for a delegate that has since
/// re-parked reaches this function and returns without touching anything.
/// Deriving that from a zero count happens to work today and would break
/// silently the first time a legitimate resume did no runs.
///
/// Worst case for ONE resume is `1 + MAX_PENDING_PER_DELEGATE +
/// MAX_PENDING_NOTIFICATION_CONTRACTS` runs: the resumed run itself, the queued
/// client requests, and the coalesced notifications. The notification lane is
/// deliberately NOT bounded by `MAX_PENDING_PER_DELEGATE` (see `PendingRun`), so
/// stating "16 x 8" here would have been wrong the moment coalescing landed —
/// which it was, until #5544 M6. Returning the real count is what keeps the
/// loop's budget honest regardless of how those caps move.
async fn handle_delegate_resume<CH, P>(
    contract_handler: &mut CH,
    park: &mut delegate_park::DelegateParkCtx,
    prompter: &std::sync::Arc<P>,
    resume: delegate_park::DelegateResume,
) -> Option<usize>
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    let delegate_park::DelegateResume {
        delegate_key,
        epoch,
        cause,
        inbound,
        upserts,
        unresolved_upserts,
        contract_ops,
        unresolved_contract_ops,
    } = resume;

    // Fence the delegate lane off this delegate for the whole resume,
    // including the pending runs drained behind it. The park entry's own
    // claim ends inside `take_matching`; this one has to be live before it
    // does, or the lane could run the delegate between the context being put
    // back and the resumed leg reading it.
    let _claim = claim_delegate(contract_handler, park, prompter, &delegate_key).await;
    let Some((continuation, pending)) = park.take_matching(&delegate_key, epoch) else {
        // REACHABLE, and the previous comment here claiming otherwise was
        // wrong. It said "the ParkGuard delivers exactly one resume per park,
        // and only a resume ends a park" — but the TTL backstop ends a park
        // WITHOUT consuming a guard, so that guard's resume still arrives.
        // `take_matching` rejects it on epoch mismatch, which is the point:
        // absorbing it would feed one round-trip's messages to another
        // (#5544 H1).
        //
        // `debug!`, not `error!`: this is now an expected consequence of the
        // backstop firing, and `take_matching` already logs the re-parked case
        // at `warn!` with both epochs.
        tracing::debug!(
            delegate = %delegate_key,
            epoch,
            "Resume for a park that no longer exists (force-resumed by the TTL \
             backstop, or already ended) — dropping"
        );
        // DISCHARGE WHAT THE DROPPED OPS ALREADY TOOK (#5542 finding B3).
        //
        // Dropping the resume drops `contract_ops` with it, so
        // `apply_resolved_contract_op` never runs and
        // `delegate_interest::record_batched` never runs. But a `Subscribed` outcome
        // means `run_executor_subscribe` ALREADY called `add_local_client` —
        // on the network path via `finalize_originator_subscribe`, or directly
        // on the local-hit path. With no hold recorded, `release_delegate` and
        // `release_contract` have nothing to discharge, so that refcount is
        // stranded permanently: exactly the leak `wasm_runtime::delegate_interest`
        // exists to close, arriving through a door this PR opened.
        //
        // Give it back directly rather than recording a hold and installing the
        // notification hook. Absorbing would keep a live network subscription,
        // which is tempting, but per-delegate exclusion queues an
        // `UnregisterDelegate` BEHIND the park, so by the time a late resume
        // arrives the delegate may already be gone — and installing its hook
        // then resurrects a subscription for a delegate that no longer exists.
        //
        // This cannot over-release. It fires only on `Subscribed`, which is the
        // same evidence `record` itself uses, and it releases through the
        // instance-only key for the reason given at
        // `delegate_subscribe_interest_handle`: `ContractKey`'s `Hash`/`Eq` are
        // instance-only, so it resolves exactly the entry `add_local_client`
        // created.
        release_stranded_subscribe_interest(contract_handler, &delegate_key, &contract_ops);
        return None;
    };
    // The resumed run itself, plus one per pending request drained below.
    let mut runs = 1usize;

    if cause == delegate_park::ResumeCause::TimedOut {
        tracing::warn!(
            delegate = %delegate_key,
            "Delegate park ended without a result (task dropped, or past \
             PARK_TTL); resuming with no inbound so the round-trip terminates \
             and the client is answered"
        );
    }

    let delegate_park::Continuation {
        iterations,
        self_heal_fetches_started,
        hops_attempted,
        reply_bytes_accepted,
        params,
        origin_contract,
        connection_scope,
        user_context,
        trigger,
        accumulated,
        inbound_so_far,
        pending_replies,
        responder,
        delivery,
        node_wide_duty,
        context,
    } = continuation;
    // Put back the context the run left when it parked, before anything below
    // can run the delegate. Every end of a park comes through here (a resume
    // and a TTL force-resume alike), so the context is put back whether or not
    // the delegate is re-entered.
    if let Some(context) = context {
        contract_handler.executor().restore_delegate_context(
            &delegate_key,
            user_context.as_ref().map(|u| u.user_id()),
            context,
        );
    }
    // The resumed leg is loop time like the first one: charge it to the same
    // duty buckets (#5748). Without this a background run that parks (every
    // off-loop contract fetch or network op does, not only prompts) spends
    // its resumed leg free, every time, and the "1% of loop time" bound does
    // not hold for exactly the delegates the budget exists for.
    let leg_clock = is_unprompted_run(trigger)
        .then(|| contract_handler.executor().delegate_capabilities())
        .flatten()
        .filter(|caps| caps.is_budgeted(&delegate_key))
        .map(|caps| (caps.now(), caps));

    let mut all_inbound = inbound_so_far;
    // Re-run any deferred upserts ON the loop (WASM stays serial; only the
    // fetch happened off it), then feed their responses back with the rest.
    for resolved in upserts {
        // AN OVER-ALLOWANCE FETCH DEGRADES TO INLINE HERE, on the serial loop,
        // which is where `run_deferred_upsert_inline` already belongs. This is
        // what makes `upsert_fetch_allowance`'s "degrades to the inline path"
        // true rather than aspirational. The cost is a second fetch under the
        // inline 10 s timeout, which can fail where the off-loop fetch
        // succeeded, and a stall for this one operation (#5831).
        match resolved.fetched {
            delegate_park::FetchDisposition::RetryInline => {
                all_inbound.push(
                    run_deferred_upsert_inline(contract_handler, &delegate_key, resolved.pending)
                        .await,
                );
            }
            delegate_park::FetchDisposition::Resolved(_) => {
                all_inbound
                    .push(apply_resolved_upsert(contract_handler, &delegate_key, resolved).await);
            }
        }
    }
    // Upserts the off-loop task never resolved (panic, cancellation, budget).
    // The delegate is TOLD they failed rather than left waiting for a response
    // nothing remains to produce (#5544 P2).
    //
    // WITH THE CONTEXT THE DELEGATE SENT. This defaulted it, on the reasoning
    // that "the `PendingUpsert` that carried it is gone by then" — true, and
    // the bug rather than the reason: the context is how a delegate correlates
    // a response with the request that produced it, so a defaulted one can be
    // applied to the wrong logical request and is unusable outright when two
    // requests target the same contract. `OwedUpsert` now carries it.
    for owed in unresolved_upserts {
        all_inbound.push(upsert_response_msg(
            owed.is_put,
            owed.contract,
            owed.context,
            Err(ExecutorError::other(anyhow::anyhow!(
                "delegate upsert did not complete: its off-loop work ended early"
            ))),
        ));
    }
    // Delegate network GET/SUBSCRIBE results (#5542). Nothing has to be re-run
    // on the loop for these — the network work is done — but a successful
    // SUBSCRIBE installs its subscription-registry hook here, on the loop and
    // only on success, so the registry never advertises a delivery path that was
    // never established.
    for resolved in contract_ops {
        all_inbound.push(apply_resolved_contract_op(
            contract_handler,
            resolved,
            &delegate_key,
            origin_contract.as_ref(),
        ));
    }
    // Network operations the off-loop task never resolved (panic, cancellation,
    // budget). Same reasoning as the unresolved upserts above: the delegate is
    // TOLD rather than left waiting, with the context the guard carried.
    for (contract_id, kind, context) in unresolved_contract_ops {
        all_inbound.push(contract_op_response_msg(
            kind,
            contract_id,
            // The delegate's OWN context, carried through the guard, not
            // `default()` (#5542 finding F7). An empty context reads to a
            // delegate state machine as "start over" rather than "this
            // operation failed".
            context,
            delegate_park::ContractOpOutcome::Failed(
                "delegate network contract operation did not complete: its \
                 off-loop work ended early"
                    .to_string(),
            ),
        ));
    }
    all_inbound.extend(inbound);

    let mut carried_responder = responder;
    #[allow(clippy::if_not_else)]
    let outcome = if all_inbound.is_empty() && pending_replies.is_empty() {
        // Nothing to feed back — a dropped park that had computed no responses
        // before it. Do NOT re-enter the delegate with an empty inbound; that
        // would run `process()` for no reason. Terminate with what we had.
        // (Pending hop replies are something to feed back: with an empty
        // inbound, `next_call` delivers them one per iteration.)
        DelegateRunOutcome::Completed(accumulated)
    } else {
        let req = DelegateRequest::ApplicationMessages {
            key: delegate_key.clone(),
            params,
            inbound: all_inbound,
        };
        handle_delegate_with_contract_requests(
            contract_handler,
            req,
            origin_contract.as_ref(),
            connection_scope,
            trigger,
            user_context.as_ref(),
            &delegate_key,
            prompter,
            Some(ParkingCtx {
                park: &mut *park,
                delivery,
                carried_responder: &mut carried_responder,
                node_wide_duty,
            }),
            // SEED, not append-afterwards (#5544 B3). What the delegate emitted
            // before the earlier park has to be inside the run, so that if this
            // run parks AGAIN it lands in the new continuation. Appending to the
            // `Completed` arm only — as this did — silently dropped every
            // pre-park message on the second park.
            RunSeed {
                accumulated,
                iterations,
                self_heal_fetches_started,
                hops_attempted,
                reply_bytes_accepted,
                replies: pending_replies,
                first_values: None,
            },
        )
        .await
    };
    if let Some((started, caps)) = leg_clock {
        caps.charge_duty(
            &delegate_key,
            caps.now().saturating_duration_since(started),
            node_wide_duty,
        );
    }

    match outcome {
        DelegateRunOutcome::Parked => {
            // Parked again (a delegate that prompts twice). `carried_responder`
            // already moved into the new continuation.
        }
        DelegateRunOutcome::Completed(messages) => match delivery {
            delegate_park::Delivery::Client => {
                if let Some(responder) = carried_responder {
                    if responder
                        .respond(ContractHandlerEvent::DelegateResponse(Ok(messages)))
                        .is_err()
                    {
                        tracing::debug!(
                            delegate = %delegate_key,
                            "Parked client disconnected before its delegate \
                             round-trip finished"
                        );
                    }
                }
            }
            // A resumed run that fans out to apps delivers to the user it
            // belongs to, carried in its continuation: on a hosted node only
            // that user's registrations, and nobody when it has no user.
            delegate_park::Delivery::Apps(scope) => {
                let hosted = contract_handler.executor().hosted_mode();
                let served = served_apps(contract_handler.executor(), &delegate_key, scope);
                route_notification_outbound(
                    &delegate_key,
                    hosted,
                    user_context.as_ref(),
                    &served,
                    messages,
                )
            }
        },
        // #5263 propagation from a RESUMED run: the client behind the park
        // still learns the execution failed, rather than getting an empty
        // success. A notification-driven run has nobody to tell.
        DelegateRunOutcome::Failed(err) => match delivery {
            delegate_park::Delivery::Client => {
                if let Some(responder) = carried_responder
                    && responder
                        .respond(ContractHandlerEvent::DelegateResponse(Err(err)))
                        .is_err()
                {
                    tracing::debug!(
                        delegate = %delegate_key,
                        "Parked client disconnected before its delegate run failed"
                    );
                }
            }
            delegate_park::Delivery::Apps(_) => {}
        },
    }

    // Drain what queued behind the park, in arrival order. Re-check the park on
    // every item: the resumed run (or an earlier drained request) may have
    // parked this delegate again, and exclusion must still hold.
    for queued in pending {
        runs += 1;
        match queued {
            delegate_park::PendingRun::Client {
                id,
                req,
                origin_contract,
                connection_scope,
                user_context,
            } => {
                dispatch_delegate_request(
                    contract_handler,
                    Some(&mut *park),
                    prompter,
                    id,
                    req,
                    origin_contract,
                    connection_scope,
                    user_context,
                    None,
                    // The resume's own claim covers the whole drain.
                    delegate_lane::LoopRelease::default(),
                )
                .await;
            }
            // A queued notification resumes through the SAME path it would have
            // taken had it not been queued, so its residual messages still fan
            // out to registered apps rather than to a client responder that does
            // not exist. `run_queued_notification` re-checks the park, so a
            // delegate that parked again during this drain re-queues instead of
            // being re-entered.
            delegate_park::PendingRun::Notification { contract_id, req } => {
                run_queued_notification(
                    contract_handler,
                    Some(&mut *park),
                    prompter,
                    &delegate_key,
                    contract_id,
                    req,
                )
                .await;
            }
        }
    }
    Some(runs)
}

/// Re-run a notification-driven delegate invocation that had been queued behind
/// a park.
///
/// Split from `handle_delegate_notification` because that function owns
/// building the `ContractNotification` from a `DelegateNotification`; by the
/// time a queued run drains, the request has already been built and the
/// notification consumed.
async fn run_queued_notification<CH, P>(
    contract_handler: &mut CH,
    mut park: Option<&mut delegate_park::DelegateParkCtx>,
    prompter: &std::sync::Arc<P>,
    delegate_key: &DelegateKey,
    contract_id: ContractInstanceId,
    req: DelegateRequest<'static>,
) where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    // The delegate may have parked again while this drain was running.
    if let Some(park) = park.as_deref_mut()
        && park.is_parked(delegate_key)
    {
        match park.queue_pending(
            delegate_key,
            delegate_park::PendingRun::Notification { contract_id, req },
        ) {
            delegate_park::QueueOutcome::Queued => {}
            delegate_park::QueueOutcome::Rejected(_) => {
                tracing::info!(
                    delegate = %delegate_key,
                    "Dropped a queued contract notification: the delegate parked \
                     again and its pending queue is full (#5544)"
                );
            }
        }
        return;
    }

    let mut no_responder = None;
    let duty_clock = contract_handler
        .executor()
        .delegate_capabilities()
        .filter(|caps| caps.is_budgeted(delegate_key))
        .map(|caps| (caps.now(), caps));
    let outcome = handle_delegate_with_contract_requests(
        contract_handler,
        req,
        None,
        crate::client_events::ConnectionScope::Local,
        RunTrigger::Unprompted,
        None,
        delegate_key,
        prompter,
        park.map(|park| ParkingCtx {
            park,
            delivery: delegate_park::Delivery::Apps(delegate_park::PushScope::Contract(
                contract_id,
            )),
            node_wide_duty: false,
            carried_responder: &mut no_responder,
        }),
        RunSeed::default(),
    )
    .await;
    if let Some((started, caps)) = duty_clock {
        caps.charge_duty(
            delegate_key,
            caps.now().saturating_duration_since(started),
            false,
        );
    }

    match outcome {
        DelegateRunOutcome::Parked => {}
        // Nothing to propagate: a notification has no client waiting. Already
        // logged inside `handle_delegate_with_contract_requests` (#5263).
        DelegateRunOutcome::Failed(_) => {}
        DelegateRunOutcome::Completed(outbound) => {
            // Notifications are queued only on a node that is not hosted.
            let hosted = contract_handler.executor().hosted_mode();
            let served = served_apps(
                contract_handler.executor(),
                delegate_key,
                delegate_park::PushScope::Contract(contract_id),
            );
            route_notification_outbound(delegate_key, hosted, None, &served, outbound);
        }
    }
}

async fn handle_contract_event<CH, P>(
    contract_handler: &mut CH,
    id: handler::EventId,
    event: ContractHandlerEvent,
    prompter: &std::sync::Arc<P>,
    deferral: Option<&mut DeferralCtx>,
    park: Option<&mut delegate_park::DelegateParkCtx>,
) -> Result<(), ContractError>
where
    CH: ContractHandler + Send + 'static,
    P: UserInputPrompter + 'static,
{
    tracing::debug!(
        event = %event,
        "Received contract handling event"
    );
    match event {
        ContractHandlerEvent::GetQuery {
            instance_id,
            return_contract_code,
        } => {
            // Look up the full key from the instance_id
            let key = contract_handler.executor().lookup_key(&instance_id);
            match key {
                Some(key) => {
                    match contract_handler
                        .executor()
                        .fetch_contract(key, return_contract_code)
                        .instrument(
                            tracing::info_span!("fetch_contract", %key, %return_contract_code),
                        )
                        .await
                    {
                        Ok((state, contract)) => {
                            tracing::debug!(
                                contract = %key,
                                with_contract_code = return_contract_code,
                                has_contract = contract.is_some(),
                                has_state = state.is_some(),
                                phase = "get_complete",
                                "Fetched contract"
                            );
                            // Send response back to caller. If the caller disconnected, just log and continue.
                            if let Err(error) = contract_handler
                                .channel()
                                .send_to_sender(
                                    id,
                                    ContractHandlerEvent::GetResponse {
                                        key: Some(key),
                                        response: Ok(StoreResponse { state, contract }),
                                    },
                                )
                                .await
                            {
                                tracing::debug!(
                                    error = %error,
                                    contract = %key,
                                    "Failed to send GET response (client may have disconnected)"
                                );
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                contract = %key,
                                error = %err,
                                phase = "get_failed",
                                "Error executing get contract query"
                            );
                            if err.is_fatal() {
                                tracing::error!(
                                    contract = %key,
                                    error = %err,
                                    phase = "fatal_error",
                                    "Fatal executor error during get query"
                                );
                                return Err(ContractError::FatalExecutorError { key, error: err });
                            }
                            // Send error response back to caller. If the caller disconnected, just log and continue.
                            if let Err(error) = contract_handler
                                .channel()
                                .send_to_sender(
                                    id,
                                    ContractHandlerEvent::GetResponse {
                                        key: Some(key),
                                        response: Err(err),
                                    },
                                )
                                .await
                            {
                                tracing::debug!(
                                    error = %error,
                                    contract = %key,
                                    "Failed to send GET error response (client may have disconnected)"
                                );
                            }
                        }
                    }
                }
                None => {
                    // Contract not found locally - return None for key
                    tracing::debug!(
                        instance_id = %instance_id,
                        phase = "not_found",
                        "Contract not found in local store"
                    );
                    if let Err(error) = contract_handler
                        .channel()
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::GetResponse {
                                key: None,
                                response: Ok(StoreResponse {
                                    state: None,
                                    contract: None,
                                }),
                            },
                        )
                        .await
                    {
                        tracing::debug!(
                            error = %error,
                            instance_id = %instance_id,
                            "Failed to send GET not-found response (client may have disconnected)"
                        );
                    }
                }
            }
        }
        ContractHandlerEvent::PutQuery {
            key,
            state,
            related_contracts,
            contract,
            origin,
        } => {
            // DEBUG: Log contract details in PutQuery handler
            if let Some(ref contract_container) = contract {
                tracing::debug!(
                    contract = %key,
                    key_code_hash = ?key.code_hash(),
                    container_key = %contract_container.key(),
                    container_code_hash = ?contract_container.key().code_hash(),
                    data_len = contract_container.data().len(),
                    phase = "put_query_debug",
                    "DEBUG PUT: In PutQuery handler with contract"
                );
            } else {
                tracing::debug!(
                    contract = %key,
                    phase = "put_query_debug",
                    "DEBUG PUT: In PutQuery handler - contract is None"
                );
            }

            // Run the upsert in deferrable mode when a deferral context is
            // present (the production loop). If the contract needs a related
            // contract that isn't held locally, the executor returns
            // `DeferRelated` instead of awaiting the network GET inline; we
            // off-load that fetch so the serial loop keeps draining other
            // events (e.g. cached GETs) — issue #4391. Without a deferral
            // context (delegate-driven PUTs, direct unit tests), this falls
            // back to the inline-fetch `upsert_contract_state`.
            let put_result = match maybe_defer_upsert(
                contract_handler,
                deferral,
                &id,
                key,
                Either::Left(state.clone()),
                related_contracts,
                contract,
                true,
                origin == PutOrigin::RelayedPutStore,
                if origin == PutOrigin::GetCacheWrite {
                    executor::UpsertBroadcastPolicy::SuppressFreshInstall
                } else {
                    executor::UpsertBroadcastPolicy::Always
                },
            )
            .await
            {
                DeferStep::Deferred => return Ok(()),
                DeferStep::Completed(result) => result,
            };

            let event_result =
                put_response_from_result(contract_handler, key, state, put_result).await?;

            // Send response back to caller. If the caller disconnected (e.g., WebSocket closed),
            // the response channel may be dropped. This is not fatal - the contract has already
            // been stored, so we just log and continue processing other events.
            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(id, event_result)
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send PUT response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::UpdateQuery {
            key,
            data,
            mut related_contracts,
        } => {
            let update_value: Either<WrappedState, StateDelta<'static>> = match data {
                UpdateInput::State(state) => Either::Left(state),
                UpdateInput::Other(freenet_stdlib::prelude::UpdateData::State(state)) => {
                    Either::Left(WrappedState::from(state.into_bytes()))
                }
                UpdateInput::Other(freenet_stdlib::prelude::UpdateData::Delta(delta)) => {
                    Either::Right(delta)
                }
                UpdateInput::Other(freenet_stdlib::prelude::UpdateData::StateAndDelta {
                    state,
                    ..
                }) => {
                    // Prefer the full state — it's authoritative and avoids
                    // an extra delta-merge round trip in the executor. The
                    // delta is dropped because `upsert_contract_state` only
                    // accepts one of the two via the `Either` argument; the
                    // full state is a strict superset of the delta's effect,
                    // so callers cannot observe a stale result. If a caller
                    // ever needs strict delta-only semantics (e.g. a write
                    // that intentionally relies on merge-time validation
                    // rejecting a full-state replacement), they should send
                    // `Delta` directly.
                    Either::Left(WrappedState::from(state.into_bytes()))
                }
                UpdateInput::Other(freenet_stdlib::prelude::UpdateData::RelatedStateAndDelta {
                    related_to,
                    state,
                    delta,
                }) => {
                    // Bundle the related contract's state into
                    // `related_contracts` so the executor's
                    // related-state-injection bridge surfaces it to the
                    // contract WASM as a `UpdateData::RelatedState` entry.
                    // The delta on this variant targets `key` itself.
                    // `RelatedContracts` exposes no public `insert`, so use
                    // `update()` to mutate the inner slot. If the caller
                    // also supplied a state for the same id via the bare
                    // `related_contracts` field, prefer the inline one —
                    // it arrived with the delta as an atomic package.
                    inject_related_state(&mut related_contracts, related_to, state);
                    Either::Right(delta)
                }
                UpdateInput::Other(
                    freenet_stdlib::prelude::UpdateData::RelatedState { .. }
                    | freenet_stdlib::prelude::UpdateData::RelatedDelta { .. },
                ) => {
                    // These variants carry a payload only for a related
                    // contract, with no main-contract state or delta. The
                    // runtime's `RequestRelated → GET → re-update` flow
                    // populates `related_contracts` itself rather than
                    // routing these variants through `UpdateQuery`, so
                    // hitting this branch indicates a misuse from a
                    // client-facing surface. Reject explicitly instead of
                    // panicking — see freenet/freenet-core#4003.
                    let err = ExecutorError::other(anyhow::anyhow!(
                        "RelatedState / RelatedDelta UpdateData variants are not \
                         accepted directly via ContractRequest::Update — they are \
                         reserved for the runtime's request-related orchestration"
                    ));
                    if let Err(send_err) = contract_handler
                        .channel()
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::UpdateResponse {
                                new_value: Err(err),
                                state_changed: false,
                            },
                        )
                        .await
                    {
                        tracing::debug!(error = %send_err, contract = %key, "Failed to send rejection");
                    }
                    return Ok(());
                }
                // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0.
                // Reject unknown future variants explicitly instead of
                // panicking the executor task; the producer at the edge
                // should validate variants before routing them here.
                UpdateInput::Other(_) => {
                    let err = ExecutorError::other(anyhow::anyhow!(
                        "Unknown UpdateData variant reached \
                         ContractHandlerEvent::UpdateQuery; add explicit \
                         handling before landing the new variant"
                    ));
                    if let Err(send_err) = contract_handler
                        .channel()
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::UpdateResponse {
                                new_value: Err(err),
                                state_changed: false,
                            },
                        )
                        .await
                    {
                        tracing::debug!(error = %send_err, contract = %key, "Failed to send rejection");
                    }
                    return Ok(());
                }
            };
            // Deferrable upsert: off-load the related-contract fetch from the
            // serial loop when the contract needs a related contract not held
            // locally (#4391). See the PUT arm above for the rationale.
            let update_result = match maybe_defer_upsert(
                contract_handler,
                deferral,
                &id,
                key,
                update_value,
                related_contracts,
                None,
                false,
                false,
                executor::UpsertBroadcastPolicy::Always,
            )
            .await
            {
                DeferStep::Deferred => return Ok(()),
                DeferStep::Completed(result) => result,
            };

            let event_result =
                update_response_from_result(contract_handler, key, update_result).await?;

            // Send response back to caller. If the caller disconnected, the response channel
            // may be dropped. This is not fatal - the update has already been applied.
            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(id, event_result)
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send UPDATE response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::DelegateRequest {
            req,
            origin_contract,
            connection_scope,
            user_context,
            lane_ticket,
        } => {
            let delegate_key = req.key().clone();
            tracing::debug!(
                delegate_key = %delegate_key,
                ?origin_contract,
                // `user_context`'s Debug redacts the dek_secret; logging the
                // (non-secret) user_id here is safe and useful for tracing
                // which namespace a hosted-mode request touched.
                ?user_context,
                "Processing delegate request"
            );

            // With a delegate lane running, this is reached by every request
            // the lane FORWARDED (its delegate was busy, the lane was at its
            // unit bound, or it is a registration/unregistration/forged
            // inbound), and by any request sent while the lane's intake was
            // closed. A forwarded one carries its loop-owned mark
            // (`lane_ticket`): held until this run is done, so the same
            // user's later requests for the delegate keep following it
            // instead of overtaking it on the lane (`delegate_lane`), and
            // released with the claim just BEFORE the client is answered
            // (`LoopRelease`), so the client's next request can find the
            // delegate free. If the run parks or queues behind a park, the
            // park's own claim takes over.
            // Claim the delegate so the lane cannot be inside it.
            let mut park = park;
            let _claim = match park.as_deref_mut() {
                Some(park) => claim_delegate(contract_handler, park, prompter, &delegate_key).await,
                None => None,
            };

            // Execute the delegate and handle any contract request messages.
            // Routed through the shared dispatcher so the #5544 per-delegate
            // exclusion applies identically here and on the post-resume drain.
            dispatch_delegate_request(
                contract_handler,
                park,
                prompter,
                id,
                req,
                origin_contract,
                connection_scope,
                user_context,
                None,
                delegate_lane::LoopRelease {
                    claim: _claim,
                    ticket: lane_ticket,
                },
            )
            .await;
        }
        ContractHandlerEvent::ExportUserSecrets {
            user_context,
            token,
        } => {
            // Hosted-mode export (P3-live of #4381). DEFERRED OFF this serial loop
            // (#4531 / #4381 P5): the enumerate+decrypt+seal is potentially long,
            // so running it inline would park the loop for its whole duration and
            // make every queued GET/PUT/UPDATE/delegate event wait behind it —
            // the authenticated DoS. Instead we check out a pooled executor
            // (`try_begin_export`) and run the export on a SPAWNED background task,
            // returning from this arm IMMEDIATELY so the loop drains the next
            // event. The task sends its result + the executor back via the
            // export-resume channel; the loop returns/replaces the executor and
            // answers the client (`handle_export_resume`).
            //
            // `user_context` is the forge-proof per-user namespace derived at the
            // connection boundary; the export reads ONLY that user's scope. Log
            // only the non-secret user_id — never the token or bundle bytes.
            tracing::debug!(
                user_id = ?user_context.user_id(),
                "Processing hosted-mode secret export request"
            );

            // Without a DeferralCtx (delegate-driven path / direct unit-test
            // calls) there is no export-resume channel to off-load onto. The
            // production hosted HTTP path always provides one; anything else
            // cannot export. Answer with the not-supported error inline.
            let Some(deferral) = deferral else {
                let err = ExecutorError::other(anyhow::anyhow!(
                    "secret export is not supported in this context"
                ));
                send_export_response_inline(contract_handler, id, Err(err)).await;
                return Ok(());
            };

            match contract_handler
                .executor()
                .try_begin_export(&user_context, token.expose())
            {
                executor::runtime::ExportAdmission::Admitted(job) => {
                    // Park the client responder so the off-loop task can answer it
                    // later via the resume channel; the arm returns now.
                    let responder = contract_handler.channel().take_waiting_response(&id);
                    let guard = ExportGuard::new(deferral.export_resume_tx.clone(), responder);
                    // Fire-and-forget background task. Bounded by
                    // MAX_CONCURRENT_EXPORTS (the export semaphore the job holds);
                    // the ExportGuard guarantees exactly-one resume even if the
                    // task is dropped/panics, so the executor is always reclaimed
                    // and the client always answered. (Same fire-and-forget shape
                    // as the #4391 deferral spawn — short-lived, capacity-bounded.)
                    GlobalExecutor::spawn(async move {
                        let done = job.run().await;
                        guard.send(done);
                    });
                }
                executor::runtime::ExportAdmission::Busy => {
                    // At MAX_CONCURRENT_EXPORTS already; do not queue on the loop.
                    let err = ExecutorError::other(ExportBusy);
                    send_export_response_inline(contract_handler, id, Err(err)).await;
                }
                executor::runtime::ExportAdmission::Unsupported => {
                    let err = ExecutorError::other(anyhow::anyhow!(
                        "secret export is not supported by this executor"
                    ));
                    send_export_response_inline(contract_handler, id, Err(err)).await;
                }
            }
        }
        ContractHandlerEvent::ImportSecrets {
            target_scope,
            bundle,
            key_material,
            key_kind,
            overwrite,
        } => {
            // Live secret import (P3-live of #4592). Handled ON this serial
            // contract loop — DELIBERATELY, unlike the hosted EXPORT which is
            // off-loop. Being on the loop is NOT what makes it safe any more
            // (the delegate lane runs delegates off the loop); the delegate
            // executor's lock is, as the next paragraph says. The loop may wait
            // for that lock behind one lane `process()` call.
            //
            // The import WRITES to the `SecretsStore`, whose write path (fixed
            // sibling `.tmp` + check-then-write collision handling) assumes
            // node-wide write serialization. Delegate `store_secret` writes all
            // run on the delegate executor under its lock, on the loop or the
            // delegate lane; the pool runs the import under that same lock, so
            // every secret WRITE stays in one serialization domain (Codex P1).
            // A pooled contract executor would race them and corrupt the file.
            //
            // Blocking the loop for the import's duration is acceptable here
            // because — unlike the export — this endpoint is gated to LOOPBACK +
            // the node's own dashboard origin (`hosted_import`): only the node's
            // operator, over loopback, in a one-shot migration, can trigger it.
            // It is NOT the authenticated-REMOTE token-holder DoS surface that
            // justified moving export off-loop (#4381 P5). The request body is
            // also bounded (`MAX_IMPORT_BUNDLE_BYTES`).
            //
            // Log only non-secret shape (bytes/scope/overwrite); never the key.
            tracing::debug!(
                bytes = bundle.expose().len(),
                ?target_scope,
                overwrite,
                "Processing live secret import request"
            );
            let result = contract_handler
                .executor()
                .import_secrets(
                    target_scope,
                    bundle.expose(),
                    key_material.expose(),
                    key_kind,
                    overwrite,
                )
                .await;
            send_import_response_inline(contract_handler, id, result).await;
        }
        ContractHandlerEvent::RegisterSubscriberListener {
            key,
            client_id,
            summary,
            subscriber_listener,
            user,
        } => {
            // #4681: surface a registration failure to the client instead of
            // returning a success response that client_events.rs would convert
            // into a fake successful subscribe. The error rides back on the
            // response variant so the subscribing client sees a real failure.
            let result = contract_handler.executor().register_contract_notifier(
                key,
                client_id,
                subscriber_listener,
                summary,
                user,
            );
            if let Err(err) = &result {
                static REG_ERR_LOG: crate::util::log_limiter::LogLimiter =
                    crate::util::log_limiter::LogLimiter::once_a_minute();
                if let Some(suppressed) = REG_ERR_LOG.permit() {
                    tracing::warn!(
                        contract = %key,
                        client = %client_id,
                        error = %err,
                        suppressed,
                        phase = "registration_failed",
                        "Error registering subscriber listener (logged at most once a minute)"
                    );
                }
            }

            // If the caller disconnected, just log and continue.
            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(
                    id,
                    ContractHandlerEvent::RegisterSubscriberListenerResponse { result },
                )
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send RegisterSubscriberListener response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::UnregisterSubscriberListener { key, client_id } => {
            let was_subscribed = contract_handler
                .executor()
                .remove_client_subscription(key, client_id);
            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(
                    id,
                    ContractHandlerEvent::UnregisterSubscriberListenerResponse { was_subscribed },
                )
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send UnregisterSubscriberListener response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::QuerySubscriptions { callback } => {
            // Get subscription information from the executor and send it through the callback
            let subscriptions = contract_handler.executor().get_subscription_info();
            let connections = vec![]; // For now, we'll populate this from the calling context
            let network_debug = crate::message::NetworkDebugInfo {
                application_subscriptions: subscriptions,
                network_subscriptions: vec![], // Contract handler only tracks application subscriptions
                connected_peers: connections,
            };
            if let Err(e) = callback
                .send(crate::message::QueryResult::NetworkDebug(network_debug))
                .await
            {
                tracing::debug!(error = %e, "failed to send network debug info via callback");
            }

            // If the caller disconnected, just log and continue.
            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(id, ContractHandlerEvent::QuerySubscriptionsResponse)
                .await
            {
                tracing::debug!(
                    error = %error,
                    "Failed to send QuerySubscriptions response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::GetSummaryQuery { key } => {
            let summary = contract_handler
                .executor()
                .summarize_contract_state(key)
                .instrument(tracing::info_span!("summarize_contract_state", %key))
                .await;

            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(
                    id,
                    ContractHandlerEvent::GetSummaryResponse { key, summary },
                )
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send GetSummary response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::GetStateAndSummaryQuery { key } => {
            // Both reads run inside this one event, and every state write runs
            // on this same loop, so the summary describes exactly the state
            // returned with it (#5842). Do not split this into two events.
            let snapshot = match contract_handler
                .executor()
                .fetch_contract(key, false)
                .instrument(tracing::info_span!("fetch_contract", %key))
                .await
            {
                Ok((Some(state), _)) => contract_handler
                    .executor()
                    .summarize_contract_state(key)
                    .instrument(tracing::info_span!("summarize_contract_state", %key))
                    .await
                    .map(|summary| (state, summary)),
                Ok((None, _)) => Err(ExecutorError::request(
                    freenet_stdlib::client_api::ContractError::Get {
                        key,
                        cause: "contract state not found".into(),
                    },
                )),
                Err(err) => Err(err),
            };

            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(
                    id,
                    ContractHandlerEvent::GetStateAndSummaryResponse { key, snapshot },
                )
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send GetStateAndSummary response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::GetDeltaQuery { key, their_summary } => {
            let delta = contract_handler
                .executor()
                .get_contract_state_delta(key, their_summary)
                .instrument(tracing::info_span!("get_contract_state_delta", %key))
                .await;

            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(id, ContractHandlerEvent::GetDeltaResponse { key, delta })
                .await
            {
                tracing::debug!(
                    error = %error,
                    contract = %key,
                    "Failed to send GetDelta response (client may have disconnected)"
                );
            }
        }
        ContractHandlerEvent::ClientDisconnect { client_id } => {
            contract_handler.executor().remove_client(client_id);
            contract_handler.channel().drop_waiting_response(id);
        }
        ContractHandlerEvent::EvictContract {
            key,
            expected_generation,
        } => {
            // Reclaim the contract's on-disk storage after it was evicted
            // from the hosting cache. Routed here (not inline-fast-pathed in
            // the drain loop) so it goes through the fair queue and is
            // serialized per-contract with any other in-flight ops on the
            // same key. Fire-and-forget: no response is sent.
            //
            // `expected_generation` is consulted by
            // `RuntimePool::remove_contract` to skip deletion if the
            // contract's state was rewritten since eviction (re-host race).
            match contract_handler
                .executor()
                .remove_contract(&key, expected_generation)
                .await
            {
                Ok(()) => {
                    tracing::info!(contract = %key, "Reclaimed on-disk storage for evicted contract");
                }
                Err(error) => {
                    tracing::warn!(
                        contract = %key,
                        error = %error,
                        "Failed to reclaim on-disk storage for evicted contract"
                    );
                }
            }
            contract_handler.channel().drop_waiting_response(id);
        }
        ContractHandlerEvent::FetchCodeByHash { code_hash } => {
            let code = contract_handler.executor().fetch_code_by_hash(&code_hash);
            if let Err(error) = contract_handler
                .channel()
                .send_to_sender(id, ContractHandlerEvent::FetchCodeByHashResponse { code })
                .await
            {
                tracing::debug!(
                    error = %error,
                    code_hash = %code_hash,
                    "Failed to send FetchCodeByHashResponse (caller disconnected)"
                );
            }
        }
        ContractHandlerEvent::DelegateResponse(_)
        | ContractHandlerEvent::ExportUserSecretsResponse(_)
        | ContractHandlerEvent::ImportSecretsResponse(_)
        | ContractHandlerEvent::PutResponse { .. }
        | ContractHandlerEvent::GetResponse { .. }
        | ContractHandlerEvent::UpdateResponse { .. }
        | ContractHandlerEvent::UpdateNoChange { .. }
        | ContractHandlerEvent::RegisterSubscriberListenerResponse { .. }
        | ContractHandlerEvent::UnregisterSubscriberListenerResponse { .. }
        | ContractHandlerEvent::QuerySubscriptionsResponse
        | ContractHandlerEvent::GetSummaryResponse { .. }
        | ContractHandlerEvent::GetDeltaResponse { .. }
        | ContractHandlerEvent::GetStateAndSummaryResponse { .. }
        | ContractHandlerEvent::FetchCodeByHashResponse { .. } => {
            unreachable!("response events should not be received by the handler")
        }
    }
    Ok(())
}

/// Prefix shared by all DWARF debug custom sections (`.debug_info`,
/// `.debug_str`, ...). Release builds (`--release`) emit none of these.
const DEBUG_SECTION_PREFIX: &str = ".debug_";

/// Scan a WASM module's custom sections and collect the names of any
/// DWARF debug sections (`.debug_*`) it contains.
///
/// Debug-compiled contracts are typically 10-100x larger than release
/// builds (e.g. ~12MB vs ~186KB for the ping contract) and can exceed
/// WebSocket message-size limits, surfacing as a confusing "Message too
/// long" transport error rather than an actionable one. We detect them
/// at PUT time by looking for the `.debug_*` custom sections the Rust
/// debug profile leaves in the module. See #2257.
///
/// Returns the matching section names in encounter order, or an empty
/// vec when the module is a release build OR cannot be fully parsed.
///
/// A module that fails to parse is treated as "no debug sections" —
/// including the case where some `.debug_*` sections were collected
/// before the parse error: we discard the partial result and return
/// empty. Malformed-WASM rejection is a separate concern handled
/// downstream by the WASM runtime with a precise error; we must not
/// short-circuit it here with a misleading "recompile with --release"
/// message, and a partial scan of a module we can't fully parse is not
/// trustworthy evidence of a debug build. We only trust the `.debug_*`
/// signal on a module that parses cleanly end to end.
pub(crate) fn debug_sections(wasm: &[u8]) -> Vec<String> {
    let mut found = Vec::new();
    for payload in wasmparser::Parser::new(0).parse_all(wasm) {
        match payload {
            Ok(wasmparser::Payload::CustomSection(reader)) => {
                let name = reader.name();
                if name.starts_with(DEBUG_SECTION_PREFIX) {
                    found.push(name.to_string());
                }
            }
            // A parse error anywhere voids the whole scan: section
            // boundaries past it can't be trusted, and any `.debug_*`
            // names collected BEFORE it are not reliable evidence on a
            // module we can't fully parse. Treat the module as "no debug
            // sections" (see doc comment) so the runtime surfaces the real
            // malformed-WASM error instead of "recompile with --release".
            Err(_) => return Vec::new(),
            // Non-custom sections are irrelevant to debug detection.
            Ok(_) => {}
        }
    }
    found
}

/// Returns true if the WASM module contains any DWARF debug section,
/// i.e. it was compiled in debug mode. See [`debug_sections`].
pub(crate) fn contains_debug_sections(wasm: &[u8]) -> bool {
    !debug_sections(wasm).is_empty()
}

/// Validates that `wasm` parses cleanly as a WebAssembly module end to end and
/// contains no DWARF `.debug_*` sections (#5707).
///
/// Unlike [`contains_debug_sections`] (which intentionally treats parse errors
/// as "no debug sections" so the runtime surfaces the precise malformed-WASM
/// error), code-hash-first paths call this before caching or reconstructing a
/// remote module so non-WASM garbage cannot poison the shared code cache.
pub(crate) fn wasm_is_valid_without_debug_sections(wasm: &[u8]) -> Result<(), &'static str> {
    if wasm.len() > crate::wasm_runtime::MAX_MODULE_BYTES {
        return Err("contract wasm exceeds MAX_MODULE_BYTES");
    }
    let mut saw_version = false;
    for payload in wasmparser::Parser::new(0).parse_all(wasm) {
        match payload {
            Ok(wasmparser::Payload::Version { .. }) => saw_version = true,
            Ok(wasmparser::Payload::CustomSection(reader)) => {
                if reader.name().starts_with(DEBUG_SECTION_PREFIX) {
                    return Err("contract wasm contains disallowed debug sections");
                }
            }
            Ok(_) => {}
            Err(_) => return Err("contract wasm failed structural parse"),
        }
    }
    if !saw_version {
        return Err("contract wasm is empty or missing version header");
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ContractError {
    #[error("handler channel dropped")]
    ChannelDropped(Box<ContractHandlerEvent>),
    #[error("{0}")]
    IOError(#[from] std::io::Error),
    #[error("no response received from handler")]
    NoEvHandlerResponse,
    #[error("timed out waiting for handler response after {0:?}")]
    HandlerTimeout(std::time::Duration),
    #[error("fatal executor error for contract {key}: {error}")]
    FatalExecutorError {
        key: ContractKey,
        error: ExecutorError,
    },
    /// The contract WASM contains DWARF debug sections (`.debug_*`),
    /// indicating it was compiled in debug mode. Debug builds are
    /// typically 10-100x larger than release builds and can exceed
    /// WebSocket message-size limits, producing confusing "Message too
    /// long" errors. Rejected at PUT time so the problem surfaces with
    /// an actionable message instead of a transport failure. See #2257.
    #[error(
        "contract appears to be compiled in debug mode \
         (contains {sections} section(s)). Debug WASM is typically \
         10-100x larger than release builds and may exceed message-size \
         limits. Recompile the contract with `--release` before publishing."
    )]
    DebugWasmRejected { sections: String },
    /// A contract this node does not hold arrived with parameters over
    /// [`crate::wasm_runtime::MAX_PARAMETERS_SIZE`]. Rejected before it is
    /// stored or forwarded.
    #[error("{0}")]
    ParametersTooLarge(crate::wasm_runtime::ParametersTooLarge),
}

#[cfg(test)]
#[allow(clippy::wildcard_enum_match_arm)]
mod tests {
    use super::*;
    use crate::config::GlobalExecutor;
    use std::time::Duration;

    /// Pin the rejection log site to DEBUG.
    ///
    /// Demoting `Rejected event due to per-contract queue capacity limit`
    /// from WARN to DEBUG was the user-visible point of the #4251 fix —
    /// at WARN it produced millions of lines/day on saturated contracts.
    /// A future refactor that re-promotes it would silently restore that
    /// regression. This is a source-level pin (per
    /// `.claude/rules/bug-prevention-patterns.md`'s precedent for
    /// regression-guard pins) rather than a tracing-subscriber capture,
    /// because the level is the *only* thing being asserted and a string
    /// scan over our own source is more robust than runtime-subscriber
    /// state-machine plumbing.
    #[test]
    fn send_queue_full_response_logs_at_debug_not_warn_pin_test() {
        // file!() returns a workspace-rooted path but tests run from
        // CARGO_MANIFEST_DIR. Anchor explicitly.
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/contract.rs");
        let source = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("must read own source at {}: {e}", path.display()));
        let needle = "Rejected event due to per-contract queue capacity limit";
        let idx = source
            .find(needle)
            .expect("rejection log message must still exist in source");
        // Anchor on the closest preceding `tracing::` macro (rfind) rather
        // than a fixed byte window, so the assertion is immune to refactors
        // that move this site relative to other nearby tracing macros.
        // Adopted from the #4272 pin tests; see
        // `operations/update.rs::no_targets_propagation_logs_at_debug_pin_test`.
        let preceding = &source[..idx];
        let macro_idx = preceding
            .rfind("tracing::")
            .expect("a tracing macro must precede the rejection log site");
        let line_start = preceding[..macro_idx].rfind('\n').map_or(0, |n| n + 1);
        let line_prefix = &preceding[line_start..macro_idx];
        assert!(
            line_prefix.chars().all(char::is_whitespace),
            "rfind matched `tracing::` inside a string literal or comment, \
             not a macro invocation. Prefix on its line: {line_prefix:?}"
        );
        let after_macro = &preceding[macro_idx + "tracing::".len()..];
        let macro_name = after_macro.split('!').next().unwrap_or("");
        // Char-boundary-safe last-200-bytes window: a raw byte slice could
        // start mid-UTF-8-char and panic while building the failure message.
        let tail_start = preceding
            .char_indices()
            .map(|(i, _)| i)
            .find(|&i| preceding.len() - i <= 200)
            .unwrap_or(0);
        let context = &preceding[tail_start..];
        // Equality against "debug" rejects WARN/INFO (and any other level)
        // implicitly: re-promotion is exactly the issue #4251 regression.
        assert_eq!(
            macro_name, "debug",
            "Rejected-event log site must be at DEBUG, not WARN/INFO \
             (closest preceding macro is `tracing::{macro_name}!`). \
             Re-promotion restores the issue #4251 log-volume regression.\n\
             Preceding source (last 200 bytes):\n{context}"
        );
    }

    /// Pin: the PUT and UPDATE arms of `handle_contract_event` route their
    /// upsert through `maybe_defer_upsert` (the #4391 off-load path) rather than
    /// calling `upsert_contract_state` directly inline. A refactor that
    /// re-inlined the blocking upsert into the arm would silently re-introduce
    /// the head-of-line stall the fix removes. Anchored on the two arm bodies.
    #[test]
    fn put_update_arms_route_through_maybe_defer_upsert_pin_test() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/contract.rs");
        let source = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("must read own source at {}: {e}", path.display()));

        // Extract the body of `handle_contract_event` (the dispatch fn), then
        // check each arm delegates to maybe_defer_upsert.
        let body = source
            .split("async fn handle_contract_event")
            .nth(1)
            .expect("handle_contract_event must exist");

        // PutQuery arm.
        let put_arm = body
            .split("ContractHandlerEvent::PutQuery {")
            .nth(1)
            .expect("PutQuery arm must exist");
        let put_arm = put_arm
            .split("ContractHandlerEvent::UpdateQuery {")
            .next()
            .expect("PutQuery arm bounded by UpdateQuery arm");
        assert!(
            put_arm.contains("maybe_defer_upsert"),
            "PUT arm must route its upsert through maybe_defer_upsert (#4391); \
             re-inlining upsert_contract_state restores the HoL stall"
        );

        // UpdateQuery arm.
        let update_arm = body
            .split("ContractHandlerEvent::UpdateQuery {")
            .nth(1)
            .expect("UpdateQuery arm must exist");
        let update_arm = update_arm
            .split("ContractHandlerEvent::DelegateRequest {")
            .next()
            .expect("UpdateQuery arm bounded by DelegateRequest arm");
        assert!(
            update_arm.contains("maybe_defer_upsert"),
            "UPDATE arm must route its upsert through maybe_defer_upsert (#4391)"
        );
    }

    fn make_contract_key() -> ContractKey {
        let code = ContractCode::from(vec![42u8; 32]);
        let params = Parameters::from(vec![7u8; 8]);
        ContractKey::from_params_and_code(&params, &code)
    }

    /// This file's PRODUCTION text: everything above the first test module,
    /// with comments removed.
    ///
    /// Every source-scrape pin in this file must start here. Two vacuity traps
    /// have shipped in this repo, and one shared helper is cheaper than
    /// remembering both at each pin:
    ///
    ///  * `include_str!` pulls in the test modules, so a pin's own assertion
    ///    literal can satisfy the pin (#5450). `mod tests` is the FIRST test
    ///    module in this file, so truncating there removes `hol_4391_tests`
    ///    too.
    ///  * **A commented-out call is still text.** A scrape that does not strip
    ///    comments cannot tell `foo();` from `// foo();`, so it stays green
    ///    over a call that no longer runs — and commenting a line out is
    ///    exactly what someone does while debugging, which is precisely when
    ///    the pin is the only thing still watching. Three #5554-era pins in
    ///    this file were defeatable that way, including the GHSA-824h-7x5x-wfmf
    ///    consent gate; a pin that lets a security gate be commented out is
    ///    worse than no pin, because it reads as coverage.
    pub(super) fn production_code() -> String {
        let full = include_str!("contract.rs");
        // `.expect`, not `.unwrap_or(full)`. Falling back to the whole file
        // silently includes every test module, so each pin's own assertion
        // literal can satisfy it and every pin here widens to vacuous with no
        // signal at all. That happened during #5542's M1 work: `mod tests` was
        // briefly renamed, this anchor stopped matching, and two pins went green
        // over changes they exist to catch. Fail closed instead — a missing
        // anchor is a broken pin, not a permissive one.
        let cutoff = full
            .find("\nmod tests {")
            .expect("contract.rs must have a top-level `mod tests` for pins to cut at");
        strip_comments(&full[..cutoff])
    }

    /// Remove `//` line comments and `/* */` block comments, preserving
    /// newlines so line-oriented reasoning still works.
    ///
    /// Internal shared Rust comment/literal scanner. When `blank_literals` is
    /// `true`, replaces the interiors of string, raw-string, and char literals
    /// with spaces (preserving quotes and newlines) so brace/token scanners
    /// cannot be confused by `{`, `}`, or identifier text inside literals.
    fn strip_comments_impl(src: &str, blank_literals: bool) -> String {
        enum S {
            Code,
            Line,
            Block(usize),
        }
        let is_ident_continue = |ch: char| ch.is_ascii_alphanumeric() || ch == '_';
        let push_lit_char = |out: &mut String, ch: char| {
            if blank_literals && ch != '\n' {
                out.push(' ');
            } else {
                out.push(ch);
            }
        };
        let chars: Vec<char> = src.chars().collect();
        let mut out = String::with_capacity(src.len());
        let mut state = S::Code;
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            let next = chars.get(i + 1).copied();
            match state {
                S::Code => {
                    // Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#.
                    // Reject `r` inside a longer identifier such as `str` or `for`.
                    let raw_start = if c == 'r' {
                        let prev_ok = match i.checked_sub(1).map(|p| chars[p]) {
                            None => true,
                            Some('b' | 'c') => i < 2 || !is_ident_continue(chars[i - 2]),
                            Some(prev) => !is_ident_continue(prev),
                        };
                        if prev_ok {
                            let mut j = i + 1;
                            while j < chars.len() && chars[j] == '#' {
                                j += 1;
                            }
                            if j < chars.len() && chars[j] == '"' {
                                Some((j - (i + 1), j))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some((hashes, quote_idx)) = raw_start {
                        for &ch in &chars[i..=quote_idx] {
                            out.push(ch);
                        }
                        i = quote_idx + 1;
                        while i < chars.len() {
                            let ch = chars[i];
                            i += 1;
                            if ch == '"'
                                && i + hashes <= chars.len()
                                && chars[i..i + hashes].iter().all(|&h| h == '#')
                            {
                                out.push('"');
                                for &h in &chars[i..i + hashes] {
                                    out.push(h);
                                }
                                i += hashes;
                                break;
                            }
                            push_lit_char(&mut out, ch);
                        }
                        continue;
                    }
                    // Normal string literal (with backslash escapes).
                    if c == '"' {
                        out.push(c);
                        i += 1;
                        while i < chars.len() {
                            let ch = chars[i];
                            i += 1;
                            if ch == '\\' {
                                push_lit_char(&mut out, ch);
                                if i < chars.len() {
                                    push_lit_char(&mut out, chars[i]);
                                    i += 1;
                                }
                            } else if ch == '"' {
                                out.push('"');
                                break;
                            } else {
                                push_lit_char(&mut out, ch);
                            }
                        }
                        continue;
                    }
                    // Char literal (`'a'`, `'/'`, `'"'`, `'\''`, `'\u{1234}'`)
                    // without mistaking a lifetime (`'static`, `'a`) for a char.
                    if c == '\'' {
                        if next == Some('\\') {
                            out.push('\'');
                            push_lit_char(&mut out, '\\');
                            i += 2;
                            if i < chars.len() {
                                push_lit_char(&mut out, chars[i]);
                                i += 1;
                            }
                            while i < chars.len() && chars[i] != '\n' {
                                let ch = chars[i];
                                i += 1;
                                if ch == '\'' {
                                    out.push('\'');
                                    break;
                                }
                                push_lit_char(&mut out, ch);
                            }
                            continue;
                        }
                        if next.is_some_and(|n| n != '\'' && n != '\n')
                            && chars.get(i + 2) == Some(&'\'')
                        {
                            out.push('\'');
                            push_lit_char(&mut out, chars[i + 1]);
                            out.push('\'');
                            i += 3;
                            continue;
                        }
                    }
                    if c == '/' && next == Some('/') {
                        state = S::Line;
                        i += 2;
                        continue;
                    }
                    if c == '/' && next == Some('*') {
                        state = S::Block(1);
                        i += 2;
                        continue;
                    }
                    out.push(c);
                }
                S::Line => {
                    if c == '\n' {
                        state = S::Code;
                        out.push('\n');
                    }
                }
                S::Block(depth) => {
                    if c == '/' && next == Some('*') {
                        state = S::Block(depth + 1);
                        i += 2;
                        continue;
                    }
                    if c == '*' && next == Some('/') {
                        if depth == 1 {
                            state = S::Code;
                            // Emit a separating space so `let mut/*c*/x` never
                            // pastes adjacent tokens into `let mutx`.
                            out.push(' ');
                        } else {
                            state = S::Block(depth - 1);
                        }
                        i += 2;
                        continue;
                    }
                    if c == '\n' {
                        out.push('\n');
                    }
                }
            }
            i += 1;
        }
        out
    }

    /// Block comments as well as line comments: `/* */` around a call is the
    /// same defeat one syntax over, and a guard that catches only the variant
    /// you thought of is a search with a blind spot.
    ///
    /// Models nested Rust block comments (`/* /* inner */ outer */`) and skips
    /// string, raw-string (`r#*"..."#*`, `br#*"..."#*`, `cr#*"..."#*`), and
    /// char literals (without misclassifying lifetimes like `'static`) so `//`
    /// and `/*` inside literals never start a false comment and inner `*/`
    /// never leaks commented-out code back into the output.
    pub(crate) fn strip_comments(src: &str) -> String {
        strip_comments_impl(src, false)
    }

    /// Like [`strip_comments`], and also blanks the contents of string,
    /// raw-string, and char literals to spaces so brace counters and token
    /// searches cannot be spoofed or desynchronized by literal contents.
    pub(crate) fn strip_comments_and_literals(src: &str) -> String {
        strip_comments_impl(src, true)
    }

    #[test]
    fn strip_comments_handles_nested_blocks_and_string_literals() {
        // Nested block comments must not leak commented-out code after the inner `*/`.
        let nested = "/* /* inner */ hidden_call(); */ live_call();";
        let stripped = strip_comments(nested);
        assert!(
            !stripped.contains("hidden_call"),
            "nested block comment leaked code: {stripped:?}"
        );
        assert!(stripped.contains("live_call()"));

        // Single-line block comments must separate tokens rather than pasting them.
        let pasted = strip_comments("let mut/*c*/_epoch_guard = 1; /* \" */ let ok = 2;");
        assert!(
            pasted.contains("let mut _epoch_guard = 1;"),
            "block comment pasted tokens: {pasted:?}"
        );
        assert!(pasted.contains("let ok = 2;"));

        // `//` and `/*` inside normal, escaped, raw, and char literals must not start comments.
        let with_strings = r###"
            let a = "https://example.com /* not a comment";
            let b = "escaped \" /* still string";
            let b2 = "\\";
            let b3 = "\\\"";
            let c = r#"/* raw comment-like "#;
            let c2 = r"";
            let c3 = cr#"/* c-raw "#;
            let d = br##"/* "# still raw"##;
            let e = '/';
            let f = '"';
            let g = '\'';
            let h = '\\';
            let i = b'"';
            let j = b'\\';
            fn keep<'a>(s: &'a str) -> &'static str { "ok" }
            // trailing line comment
        "###;
        let stripped = strip_comments(with_strings);
        assert!(
            stripped.contains("let b ="),
            "string truncated code: {stripped}"
        );
        assert!(
            stripped.contains("let b2 ="),
            "escaped quote broke string: {stripped}"
        );
        assert!(
            stripped.contains("let c ="),
            "escaped backslash broke string: {stripped}"
        );
        assert!(
            stripped.contains("let d ="),
            "raw string broke parsing: {stripped}"
        );
        assert!(
            stripped.contains("fn keep<'a>"),
            "char/raw string ate code: {stripped}"
        );
        assert!(
            !stripped.contains("trailing line comment"),
            "line comment was not stripped"
        );

        // `strip_comments_and_literals` must blank literal interiors including braces.
        let blanked = strip_comments_and_literals(
            r##"let _ = "{"; let _ = r#"}"#; let _ = '}'; let ok = 1;"##,
        );
        assert!(!blanked.contains('{') && !blanked.contains('}'));
        assert!(blanked.contains("let ok = 1;"));
    }

    /// Byte index just past the `}` matching the `{` at `open`.
    ///
    /// SKIPS COMMENTS AND LITERALS, and that is not a refinement. Counting
    /// bytes naively, a single `}` written inside a comment ends the region
    /// early: a reviewer demonstrated it by injecting one line of the form
    /// `// note: closing brace } for context` into the middle of
    /// `handle_delegate_notification` and watching the scraped region lose
    /// about 3.8 KB, with no panic and no failed assertion. The guard simply
    /// examined less.
    ///
    /// THE ASYMMETRY IS WHAT MAKES IT WORTH THE CODE. A stray OPENING brace
    /// runs the counter off the end of the file and panics, loudly. A stray
    /// CLOSING brace truncates and says nothing. And "the closing brace `}`"
    /// is the more natural phrase to write in prose, so the silent direction
    /// is also the likelier typo. This helper is the replacement for a text
    /// anchor that failed open, in a change whose whole argument is that a
    /// guard which can fail open is not a guard; inheriting a quieter version
    /// of the same failure would have been that argument losing to itself.
    ///
    /// Panics rather than returning on unbalanced braces: a scrape that cannot
    /// bound its region must fail loudly, never silently scan the rest of the
    /// file.
    ///
    /// WHAT IT DOES NOT HANDLE, stated rather than implied: raw strings
    /// (`r#"..."#`) and nested block comments are not parsed. Neither appears
    /// in the regions this is used on. It is a scrape, not a lexer, and the
    /// point is only that ordinary prose and ordinary string literals cannot
    /// move the boundary.
    pub(super) fn end_of_block(code: &str, open: usize) -> usize {
        let bytes = code.as_bytes();
        assert_eq!(
            bytes.get(open),
            Some(&b'{'),
            "end_of_block must be given the index of an opening brace"
        );
        let mut depth = 0usize;
        let mut i = open;
        while i < bytes.len() {
            let b = bytes[i];
            let next = bytes.get(i + 1).copied();
            match b {
                // Line comment: everything to the newline is prose.
                b'/' if next == Some(b'/') => {
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                // Block comment. Not nested-aware; see the doc above.
                b'/' if next == Some(b'*') => {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i += 2;
                    continue;
                }
                b'"' => {
                    i += 1;
                    while i < bytes.len() && bytes[i] != b'"' {
                        // A backslash escapes the next byte, including a quote.
                        i += if bytes[i] == b'\\' { 2 } else { 1 };
                    }
                    i += 1;
                    continue;
                }
                // A char literal, distinguished from a lifetime (`'a`) by the
                // closing quote. `'{'` and `'}'` are both real Rust.
                b'\'' => {
                    let close = if next == Some(b'\\') { i + 3 } else { i + 2 };
                    if bytes.get(close) == Some(&b'\'') {
                        i = close + 1;
                        continue;
                    }
                    i += 1;
                    continue;
                }
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return i + 1;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unbalanced braces from byte {open}: the scrape cannot bound this block");
    }

    #[test]
    fn end_of_block_is_not_moved_by_a_brace_in_prose_or_a_literal() {
        // THE REVIEWER'S EXACT DEMONSTRATION, reduced. Naive byte counting
        // ended the region at the `}` inside the comment, silently.
        let with_comment =
            "fn f() {\n    // note: closing brace } for context\n    g();\n}\nfn after() {}\n";
        let open = with_comment.find('{').expect("a body");
        assert_eq!(
            &with_comment[open..end_of_block(with_comment, open)],
            "{\n    // note: closing brace } for context\n    g();\n}",
            "a closing brace inside a line comment must not end the region"
        );

        for (label, src) in [
            ("block comment", "fn f() {\n    /* } */\n    g();\n}\n"),
            (
                "string literal",
                "fn f() {\n    let s = \"}\";\n    g();\n}\n",
            ),
            (
                "escaped quote",
                "fn f() {\n    let s = \"\\\"}\";\n    g();\n}\n",
            ),
            ("char literal", "fn f() {\n    let c = '}';\n    g();\n}\n"),
            (
                "escaped char",
                "fn f() {\n    let c = '\\'';\n    let d = '}';\n    g();\n}\n",
            ),
            // A lifetime is NOT a char literal, and mis-parsing one as a
            // three-byte token would skip real code after it.
            (
                "lifetime",
                "fn f<'a>() {\n    let x: &'a str = \"\";\n    g();\n}\n",
            ),
        ] {
            let open = src.find('{').expect("a body");
            let region = &src[open..end_of_block(src, open)];
            assert!(
                region.ends_with("g();\n}"),
                "{label}: region ended early at {region:?}"
            );
        }

        // An OPENING brace in prose still panics rather than truncating,
        // because the counter runs off the end. Kept as a positive assertion
        // so the comment-skipping above cannot be "fixed" into ignoring an
        // unbalanced region.
        let unbalanced = "fn f() {\n    g();\n";
        let open = unbalanced.find('{').expect("a body");
        assert!(
            std::panic::catch_unwind(|| end_of_block(unbalanced, open)).is_err(),
            "an unterminated block must panic, never return a truncated region"
        );
    }

    /// The text of one function, bounded by BRACE MATCHING rather than by the
    /// next `fn` keyword.
    ///
    /// Bounding on "the next `\nasync fn `" looks equivalent and is not: it
    /// misses `pub async fn`, `pub(crate) async fn` and every other visibility
    /// prefix, and a miss widens the region to the end of the file instead of
    /// failing — which turns a `contains` assertion vacuous. Brace matching
    /// cannot widen.
    pub(super) fn fn_region<'a>(code: &'a str, signature: &str) -> &'a str {
        let start = code.find(signature).unwrap_or_else(|| {
            panic!(
                "`{signature}` must exist in the scanned production source. \
                 If it was renamed, give this pin the new name — do not let it \
                 quietly scan nothing."
            )
        });
        let open = start
            + code[start..]
                .find('{')
                .unwrap_or_else(|| panic!("`{signature}` must have a body"));
        &code[start..end_of_block(code, open)]
    }

    /// The body of every task this file spawns off the serial loop.
    ///
    /// Used by the chokepoint pin to check what runs OFF the loop. Panics on a
    /// spawn form it does not recognise, so a new one is reviewed rather than
    /// silently skipped.
    ///
    /// THAT SENTENCE USED TO BE FALSE, in the two independent ways a scan like
    /// this can be false, and both were demonstrated against the real file:
    ///
    ///  * It matched the fixed literals `spawn(` and `spawn_blocking(`, so any
    ///    other spawn token was not matched AT ALL — not panicked on, skipped.
    ///    `tokio::task::spawn_local(async move { .. })` placed inside
    ///    `dispatch_delegate_request` (an ALLOWED function, so checks 1 and 2
    ///    are satisfied) left the chokepoint pin GREEN, while the identical
    ///    injection written `GlobalExecutor::spawn(` went red. `spawn_on`,
    ///    `spawn_pinned` and `spawn_local` are all that shape, and enumerating
    ///    `spawn_blocking(` as a second literal was itself evidence that the
    ///    prefix problem was already known.
    ///  * It bound the task body to "the first `{` within 40 characters after
    ///    the paren", which is a guess about layout, not about syntax. Handing
    ///    a pre-built future to a RECOGNISED spawn —
    ///    `let fut = async move { .. }; GlobalExecutor::spawn(fut);` followed
    ///    by any short block — latched the scan onto that unrelated block and
    ///    never scanned the future at all. Also green.
    ///
    /// So the scan is now anchored on SYNTAX at both ends. Every identifier
    /// containing `spawn` that is applied as a call is a candidate, and its
    /// first argument must be a literal block-producing expression — `async
    /// {`, `async move {`, a closure — whose brace is where the body starts.
    /// Anything else reaches the panic the paragraph above promises, which is
    /// the point: an unfamiliar spawn form is a thing to review, not a thing to
    /// skip.
    pub(super) fn spawned_bodies(code: &str) -> Vec<&str> {
        fn is_ident(b: u8) -> bool {
            b.is_ascii_alphanumeric() || b == b'_'
        }
        fn skip_ws(code: &str, mut i: usize) -> usize {
            while code
                .as_bytes()
                .get(i)
                .is_some_and(|b| b.is_ascii_whitespace())
            {
                i += 1;
            }
            i
        }
        /// Consume `kw` at `i`, but only where it is a WHOLE identifier — so
        /// `moved` is not read as `move` and the scan does not walk into the
        /// middle of a name.
        fn eat_kw(code: &str, i: usize, kw: &str) -> Option<usize> {
            let end = i + kw.len();
            let boundary = !code.as_bytes().get(end).copied().is_some_and(is_ident);
            (code.get(i..end) == Some(kw) && boundary).then_some(end)
        }

        let bytes = code.as_bytes();
        let mut out = Vec::new();
        let mut cursor = 0usize;
        while let Some(rel) = code[cursor..].find("spawn") {
            let hit = cursor + rel;
            // Widen to the whole identifier this occurrence sits in, so the
            // candidate set is "every spawn-family name" rather than a list
            // somebody has to remember to extend.
            let mut start = hit;
            while start > 0 && is_ident(bytes[start - 1]) {
                start -= 1;
            }
            let mut name_end = hit + "spawn".len();
            while bytes.get(name_end).copied().is_some_and(is_ident) {
                name_end += 1;
            }
            cursor = name_end;
            // Only a CALL spawns anything. A mention of the name in a type, a
            // path or a binding spawns no task and has no body to scan. A
            // turbofish (`spawn::<T>(`) is still a call: step over it to the
            // paren, or `GlobalExecutor::spawn::<_>(async move { .. })` would
            // be skipped entirely.
            let mut paren = name_end;
            if code[name_end..].starts_with("::<") {
                let mut depth = 0usize;
                for (off, b) in bytes[name_end + 2..].iter().enumerate() {
                    let at = name_end + 2 + off;
                    match b {
                        b'<' => depth += 1,
                        // `->` inside `Fn() -> T` is not a closing bracket.
                        b'>' if bytes[at - 1] != b'-' => {
                            depth -= 1;
                            if depth == 0 {
                                paren = at + 1;
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                // Once a turbofish is entered, landing anywhere but on the
                // call's paren is a form this scan does not understand.
                assert_eq!(
                    bytes.get(paren),
                    Some(&b'('),
                    "unrecognised spawn form: `{}` at byte {start} has a turbofish \
                     this scan could not step over",
                    &code[start..name_end]
                );
            }
            if bytes.get(paren) != Some(&b'(') {
                continue;
            }
            let ident = &code[start..name_end];
            // A call to a function DEFINED IN THE SCANNED TEXT is not itself a
            // spawn: whatever it spawns is written inside its own body, which
            // this same loop reaches and scans where it is written
            // (`spawn_capability_prompt`, #5730, is the first). Four
            // conditions keep that from becoming a hole:
            //
            //  * The call is UNQUALIFIED. `other::spawn_x(` or `obj.spawn_x(`
            //    may name a different function than the local `fn spawn_x`,
            //    and `GlobalExecutor::spawn(` must never be exempted by a
            //    local `fn spawn`.
            //  * The local declaration HAS A BODY. A trait method declared
            //    here with `;` has its body somewhere this scan never reads.
            //  * The helper does NOT TAKE A FUTURE OR CLOSURE: its signature
            //    names no `Future` and no `Fn`. A helper that does is a spawn
            //    by another name, so it falls through to the literal-block rule
            //    below, exactly like `GlobalExecutor::spawn(`. Otherwise
            //    `let fut = async move { .. }; spawn_detached(fut);` would
            //    scan only `(fut)` here and `{ f.await }` in the helper. A
            //    type alias hiding `Future` defeats this; none exists in the
            //    scanned text.
            //  * The call's ARGUMENTS are still scanned, as a body of their
            //    own, so nothing written inline in the call is hidden, and the
            //    scan continues inside them for nested spawns.
            //
            // A helper that fails any of these reaches the panic below.
            //
            // KNOWN LIMITS of this text scan, none of which occurs in the
            // scanned code today: a trait bound standing in for `Future`
            // (`fn spawn_x<T: Job>`), a multi-byte char literal or a raw string
            // inside a helper's arguments (both can misalign the literal
            // skipping), and a local method sharing a free function's name.
            let before = code[..start].trim_end();
            // A DECLARATION (`fn spawn_x(`) is not a call and spawns nothing.
            if let Some(head) = before.strip_suffix("fn")
                && !head.bytes().last().is_some_and(is_ident)
            {
                continue;
            }
            let qualified = before.ends_with([':', '.']);
            let exemptible_local_helper = || {
                [format!("fn {ident}("), format!("fn {ident}<")]
                    .iter()
                    .filter_map(|decl| code.find(decl.as_str()))
                    .any(|at| {
                        let rest = &code[at..];
                        let signature_end = match (rest.find('{'), rest.find(';')) {
                            (Some(open), Some(semi)) if open < semi => open,
                            (Some(open), None) => open,
                            _ => return false,
                        };
                        let signature = &rest[..signature_end];
                        !signature.contains("Future") && !signature.contains("Fn")
                    })
            };
            if !qualified && exemptible_local_helper() {
                // Paren matching that steps over string and char literals, so
                // a `)` inside one cannot close the span early and drop the
                // rest of the arguments from the scan.
                let mut depth = 0usize;
                let mut close = None;
                let mut k = paren;
                while k < bytes.len() {
                    match bytes[k] {
                        b'"' => {
                            k += 1;
                            while k < bytes.len() && bytes[k] != b'"' {
                                if bytes[k] == b'\\' {
                                    k += 1;
                                }
                                k += 1;
                            }
                        }
                        b'\''
                            if bytes.get(k + 2) == Some(&b'\'')
                                || (bytes.get(k + 1) == Some(&b'\\')
                                    && bytes.get(k + 3) == Some(&b'\'')) =>
                        {
                            k += if bytes[k + 1] == b'\\' { 3 } else { 2 };
                        }
                        b'(' => depth += 1,
                        b')' => {
                            depth -= 1;
                            if depth == 0 {
                                close = Some(k);
                                break;
                            }
                        }
                        _ => {}
                    }
                    k += 1;
                }
                let close = close.unwrap_or_else(|| {
                    panic!("`{ident}` at byte {start} opens an argument list that is never closed")
                });
                out.push(&code[paren..=close]);
                // Continue INSIDE the arguments, not past them: a spawn written
                // in an argument still has to meet the literal-block rule.
                cursor = paren + 1;
                continue;
            }

            let mut i = skip_ws(code, paren + 1);
            if let Some(next) = eat_kw(code, i, "async") {
                i = skip_ws(code, next);
            }
            if let Some(next) = eat_kw(code, i, "move") {
                i = skip_ws(code, next);
            }
            if bytes.get(i) == Some(&b'|') {
                let close = i
                    + 1
                    + code[i + 1..].find('|').unwrap_or_else(|| {
                        panic!(
                            "`{ident}` at byte {start} opens a closure parameter \
                             list that is never closed"
                        )
                    });
                i = skip_ws(code, close + 1);
            }
            assert_eq!(
                bytes.get(i),
                Some(&b'{'),
                "unrecognised spawn form: `{ident}` at byte {start} is not \
                 handed a literal block (`async {{`, `async move {{`, or a \
                 closure). This pin bounds a spawned task by the block it is \
                 given, so a task handed a pre-built future or a named function \
                 would go UNSCANNED — and an unscanned spawn is exactly how a \
                 delegate run gets off the serial loop without this pin \
                 noticing. Teach it the new form rather than letting it skip."
            );
            out.push(&code[i..end_of_block(code, i)]);
        }
        out
    }

    /// Whether the `fn ` at `at` opens a DECLARATION, rather than appearing in
    /// a function-pointer type (`f: fn (u8)`), a path, or a string. True when
    /// everything between the start of that line and `at` is whitespace or a
    /// declaration modifier.
    pub(super) fn is_fn_declaration(code: &str, at: usize) -> bool {
        let line_start = code[..at].rfind('\n').map_or(0, |i| i + 1);
        code[line_start..at].split_whitespace().all(|tok| {
            matches!(tok, "async" | "const" | "unsafe" | "extern" | "pub")
                || tok.starts_with("pub(")
                || tok.starts_with('"') // extern "C"
        })
    }

    /// The name of the nearest preceding `fn` DECLARATION, whatever modifiers
    /// precede it, or `""` when there is none.
    ///
    /// THE SAME DEFECT AS `spawned_bodies`', one scan over, and it was live.
    /// The version this replaced anchored on `"\nfn "` and `"\nasync fn "` —
    /// a declaration in column 0 with no visibility prefix. This file's
    /// production text contains `pub(crate) async fn contract_handling`,
    /// `pub(crate) fn set_off_loop_fetch_override` and a dozen indented `impl`
    /// methods, none of which that scan can see. So a
    /// `.execute_delegate_request(` placed in a new `pub async fn` declared
    /// immediately after an ALLOWED function was attributed to that allowed
    /// function, and both of the chokepoint pin's first two checks passed.
    /// `fn_region`'s own rustdoc already warns about this exact needle ("it
    /// misses `pub async fn`, `pub(crate) async fn` and every other visibility
    /// prefix"); the warning had simply never been applied here.
    pub(super) fn enclosing_fn(code: &str, idx: usize) -> &str {
        code[..idx]
            .match_indices("fn ")
            .filter(|(i, _)| is_fn_declaration(code, *i))
            .last()
            .map(|(i, m)| {
                let after = &code[i + m.len()..];
                after
                    .split(|c: char| !c.is_alphanumeric() && c != '_')
                    .next()
                    .unwrap_or("")
            })
            .unwrap_or("")
    }

    /// The scrape helpers above are themselves guards, so they get guards.
    ///
    /// Every one of these cases was found GREEN against the real file by a
    /// post-merge audit of #5554 — that is, the chokepoint pin passed while the
    /// invariant it names was violated. They are unit tests on synthetic source
    /// rather than injections into this file because that is the only form that
    /// SURVIVES: a one-off injection verifies the scan once, on the day it is
    /// done, and this workstream has now found four separate pins that passed
    /// while their invariant was broken. A scan nobody can re-falsify is the
    /// thing that keeps going wrong.
    #[test]
    fn the_spawn_scan_sees_every_spawn_family_call() {
        // The literal `spawn(`/`spawn_blocking(` list matched none of these, so
        // each was silently skipped rather than reaching the panic the rustdoc
        // promises. `spawn_local` is the one the audit actually demonstrated.
        for token in [
            "GlobalExecutor::spawn",
            "tokio::task::spawn_local",
            "tokio::task::spawn_blocking",
            "handle.spawn_on",
            "pool.spawn_pinned",
        ] {
            let code = format!("async fn allowed() {{ {token}(async move {{ NEEDLE }}); }}");
            let bodies = spawned_bodies(&code);
            assert_eq!(bodies.len(), 1, "`{token}` must be scanned, not skipped");
            assert!(
                bodies[0].contains("NEEDLE"),
                "`{token}`'s task body must be what is scanned, got {:?}",
                bodies[0]
            );
        }
    }

    /// A mention of a spawn-family name that is not a CALL spawns nothing, so
    /// it must not be scanned — and must not panic either, or the pin fails on
    /// perfectly ordinary code and gets softened by the next person to hit it.
    #[test]
    fn the_spawn_scan_ignores_names_that_are_not_calls() {
        let code = "fn f() { let spawn_handle: JoinHandle<()> = h; drop(spawn_handle); }";
        assert!(spawned_bodies(code).is_empty());
    }

    /// A closure body is a task body: `spawn_blocking(move || { .. })` must be
    /// scanned through the parameter list, not stop at it.
    #[test]
    fn the_spawn_scan_bounds_a_closure_body() {
        let code = "fn f() { spawn_blocking(move || { NEEDLE }); }";
        let bodies = spawned_bodies(code);
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].contains("NEEDLE"));
    }

    /// A call to a spawn HELPER defined in the scanned text is skipped, and
    /// the spawn inside the helper's own body is what gets scanned. Both halves
    /// are asserted: skipping the call without scanning the helper's body
    /// would hide the task entirely.
    #[test]
    fn the_spawn_scan_reads_a_local_helper_at_its_definition() {
        let code = "fn caller() { spawn_helper(a, b); } \
                    fn spawn_helper<P>(a: P, b: u8) { GlobalExecutor::spawn(async move { NEEDLE }); }";
        let bodies = spawned_bodies(code);
        assert!(
            bodies.iter().any(|b| b.contains("NEEDLE")),
            "the helper's own spawn must be scanned at its definition, got {bodies:?}"
        );
    }

    /// ...and a spawn helper with NO definition in the scanned text (imported
    /// from elsewhere) still panics: its body is never scanned here.
    #[test]
    #[should_panic(expected = "unrecognised spawn form")]
    fn a_spawn_helper_defined_elsewhere_still_panics() {
        let code = "fn caller() { other::spawn_helper(a, b); }";
        let _ = spawned_bodies(code);
    }

    /// A QUALIFIED call is not exempted by a same-named local function: the
    /// path may name a different one.
    #[test]
    #[should_panic(expected = "unrecognised spawn form")]
    fn a_qualified_call_is_not_exempted_by_a_local_namesake() {
        let code = "fn caller() { other::spawn_helper(a, b); } \
                    fn spawn_helper(a: u8, b: u8) { }";
        let _ = spawned_bodies(code);
    }

    /// A local declaration with no body (a trait method) does not exempt the
    /// call: the body that runs is somewhere this scan never reads.
    #[test]
    #[should_panic(expected = "unrecognised spawn form")]
    fn a_bodiless_local_declaration_does_not_exempt_the_call() {
        let code = "trait S { fn spawn_task(&self, f: F); } \
                    fn caller() { spawn_task(fut); }";
        let _ = spawned_bodies(code);
    }

    /// A helper that TAKES A FUTURE is a spawn by another name: a block handed
    /// to it runs off the loop, and its own body shows only `f.await`. It is
    /// held to the literal-block rule, so the block is scanned...
    #[test]
    fn a_block_handed_to_a_future_taking_helper_is_scanned() {
        let code = "fn caller() { spawn_detached(async move { NEEDLE }); } \
                    fn spawn_detached(f: impl Future<Output = ()>) { \
                    GlobalExecutor::spawn(async move { f.await }); }";
        let bodies = spawned_bodies(code);
        assert!(
            bodies.iter().any(|b| b.contains("NEEDLE")),
            "the block passed to the helper must be scanned, got {bodies:?}"
        );
    }

    /// ...and a PREBUILT future handed to it panics, as it does for
    /// `GlobalExecutor::spawn(fut)`. Exempting the helper would scan only
    /// `(fut)` at the call and `{ f.await }` in the helper.
    #[test]
    #[should_panic(expected = "unrecognised spawn form")]
    fn a_prebuilt_future_handed_to_a_future_taking_helper_panics() {
        let code = "fn caller() { let fut = async move { NEEDLE }; spawn_detached(fut); } \
                    fn spawn_detached<F: Future>(f: F) { \
                    GlobalExecutor::spawn(async move { f.await }); }";
        let _ = spawned_bodies(code);
    }

    /// A non-future helper's arguments are scanned whole: a `)` inside a
    /// string literal must not end the span early.
    #[test]
    fn a_local_helper_s_arguments_are_scanned_past_a_paren_in_a_string() {
        let code = "fn caller() { spawn_note(\":)\", { NEEDLE }); } \
                    fn spawn_note(a: &str, b: u8) { }";
        let bodies = spawned_bodies(code);
        assert!(
            bodies.iter().any(|b| b.contains("NEEDLE")),
            "the argument after the string must be scanned, got {bodies:?}"
        );
    }

    /// A spawn NESTED in a local helper's arguments still meets the
    /// literal-block rule: the scan continues inside the arguments.
    #[test]
    #[should_panic(expected = "unrecognised spawn form")]
    fn a_spawn_nested_in_a_local_helper_s_arguments_is_checked() {
        let code = "fn caller() { spawn_note(a, { GlobalExecutor::spawn(fut); b }); } \
                    fn spawn_note(a: u8, b: u8) { }";
        let _ = spawned_bodies(code);
    }

    /// A turbofish whose type contains `->` is stepped over, not mistaken
    /// for its closing bracket.
    #[test]
    fn the_spawn_scan_steps_over_an_arrow_in_a_turbofish() {
        let code =
            "fn f() { tokio::task::spawn_blocking::<Box<dyn Fn() -> u8>>(move || { NEEDLE }); }";
        let bodies = spawned_bodies(code);
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].contains("NEEDLE"));
    }

    /// A turbofish call is still a call.
    #[test]
    fn the_spawn_scan_sees_a_turbofish_call() {
        let code = "fn f() { GlobalExecutor::spawn::<_>(async move { NEEDLE }); }";
        let bodies = spawned_bodies(code);
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].contains("NEEDLE"));
    }

    /// The second audit defeat, and the subtler one: it uses a RECOGNISED spawn
    /// token. Bounding the body by "the first `{` within 40 characters" is a
    /// guess about layout, so handing the spawn a pre-built future latched the
    /// scan onto an unrelated nearby block and never scanned the task at all.
    /// The scan must PANIC here, which is what its rustdoc has always claimed.
    #[test]
    #[should_panic(expected = "unrecognised spawn form")]
    fn a_spawn_handed_a_prebuilt_future_panics_instead_of_scanning_the_next_block() {
        let code = "fn f() { let fut = async move { NEEDLE }; \
                    GlobalExecutor::spawn(fut); if c { let _x = 1; } }";
        let _ = spawned_bodies(code);
    }

    /// The owner scan must see a declaration behind a visibility prefix. Where
    /// it does not, a call in the new function is attributed to whichever
    /// prefix-free declaration happens to precede it — which for a function
    /// declared just after the chokepoint is the chokepoint itself, so checks 1
    /// and 2 both report a true answer about the wrong function.
    #[test]
    fn the_owner_scan_sees_declarations_behind_a_visibility_prefix() {
        for decl in [
            "fn evil",
            "async fn evil",
            "pub fn evil",
            "pub async fn evil",
            "pub(crate) async fn evil",
            "pub(super) fn evil",
            "    fn evil", // an indented `impl` method
        ] {
            let code = format!("async fn allowed() {{}}\n{decl}() {{ NEEDLE }}\n");
            let idx = code.find("NEEDLE").expect("needle");
            assert_eq!(
                enclosing_fn(&code, idx),
                "evil",
                "`{decl}` must be recognised as the enclosing declaration"
            );
        }
    }

    /// ...and must NOT mistake a function-pointer type or a path for one, or it
    /// reports a nonsense owner and the pin fails on correct code.
    #[test]
    fn the_owner_scan_ignores_fn_that_is_not_a_declaration() {
        let code = "async fn allowed() {\n    let f: fn (u8) = g;\n    NEEDLE\n}\n";
        let idx = code.find("NEEDLE").expect("needle");
        assert_eq!(enclosing_fn(code, idx), "allowed");
    }

    /// A hop reply (`delegate_park::PendingReply`) is BUILT in exactly one
    /// place: the hop, which records the delegate it ran as the reply's
    /// origin. `next_call` turns `from` into an attested
    /// `MessageOrigin::Delegate(from)`, so a second producer could mint that
    /// attestation for any key. `PendingReply` is `pub(super)` in
    /// `delegate_park`, so only the `contract` module tree can build one;
    /// this scans all of its production sources.
    ///
    /// FALSIFY: build a `PendingReply` anywhere else in `contract`
    /// production code, or record anything but `target_key` as `from`.
    #[test]
    fn a_hop_reply_is_built_in_one_place() {
        fn sites_in(code: &str, file: &str, out: &mut Vec<(String, usize)>) {
            for (idx, _) in code.match_indices("PendingReply {") {
                let rest = &code[idx..];
                // The definition and the destructuring pattern in
                // `next_call` are not constructions.
                if code[..idx].ends_with("struct ")
                    || rest.starts_with("PendingReply { from, msg }")
                {
                    continue;
                }
                out.push((file.to_string(), idx));
            }
        }
        fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("readable source directory") {
                let path = entry.expect("directory entry").path();
                if path.is_dir() {
                    rust_files(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }

        let mut sites = Vec::new();
        let code = production_code();
        sites_in(&code, "contract.rs", &mut sites);
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/contract");
        let mut files = Vec::new();
        rust_files(&dir, &mut files);
        assert!(
            files.len() > 5,
            "the scan found almost no files under {}, so it measures nothing",
            dir.display()
        );
        for path in files {
            let name = path.display().to_string();
            // Test-only files may build replies for their own fixtures.
            if name.ends_with("tests.rs") || name.ends_with("test.rs") {
                continue;
            }
            let full = std::fs::read_to_string(&path).expect("readable source file");
            let production = match full.find("mod tests {") {
                Some(cut) => &full[..cut],
                None => &full[..],
            };
            sites_in(&strip_comments(production), &name, &mut sites);
        }

        assert_eq!(
            sites.len(),
            1,
            "a hop reply must be built in exactly one place, the hop: {sites:?}"
        );
        let (file, idx) = &sites[0];
        assert_eq!(file, "contract.rs", "{sites:?}");
        assert_eq!(
            enclosing_fn(&code, *idx),
            "handle_delegate_with_contract_requests"
        );
        let built = &code[*idx..(*idx + 200).min(code.len())];
        assert!(
            built.contains("from: target_key.clone()"),
            "the hop must record the delegate it ran as the reply's origin: {built}"
        );
    }

    /// PIN, half 1 of 2: the LOOP's delegate runs all go through one
    /// chokepoint, and that chokepoint is entered only from the loop.
    ///
    /// The invariant, since the delegate lane (`delegate_lane`):
    ///
    /// > At most one delegate `process()` executes node-wide at any instant,
    /// > and every one executes on the node's ONE delegate executor, under its
    /// > lock (`PooledDelegateRunner`). A delegate's round-trip is never
    /// > interleaved with another run of the same delegate.
    ///
    /// The first sentence is held by the LOCK, pinned by half 2,
    /// `every_delegate_process_runs_on_the_one_delegate_executor`. It used to
    /// be held by every route to `process()` being awaited from the one
    /// `contract_handling` task, with no lock at all; the lane is a second task
    /// that starts delegate runs, so the lock replaced that argument.
    ///
    /// The second sentence is what `DelegateContextCache`'s last-write-wins
    /// keying needs. It is held between the lane and the loop by
    /// `DelegateGate` (every loop entry claims the delegate, a park entry holds
    /// a claim, the lane runs only a delegate with no claim), and on the loop
    /// by this chokepoint plus `DelegateParkCtx`'s exclusion. The loop side is
    /// what this test pins: a loop run that bypassed the chokepoint would also
    /// bypass the claims taken by its callers.
    ///
    /// What else rests on the single executor: every delegate secret write
    /// going through one `SecretsStore`, whose in-memory index and the hosted
    /// per-user quota counter assume one serialized writer
    /// (`secrets_store::quota`), and the live secret import, which takes the
    /// same lock.
    ///
    /// Anchored on the PROPERTY, not on a helper's name: it asserts the
    /// chokepoint is still a chokepoint, and that the set of functions allowed
    /// to enter it is still the documented on-loop set. Adding a caller is not
    /// forbidden — it fails this test, which asks you to confirm the new caller
    /// is awaited from `contract_handling` and then to say so here.
    ///
    /// FALSIFY: add a call to `handle_delegate_with_contract_requests` in a new
    /// function, call `execute_delegate_request` from anywhere but the
    /// chokepoint, or — the case checks 1 and 2 could not see — put either
    /// call inside a `GlobalExecutor::spawn` body WITHIN one of the
    /// allowed functions. All three fail. Verified by doing all three.
    ///
    /// Two further falsifications, added after a post-merge audit found this
    /// pin GREEN under both. Each defeated a SCAN rather than the property, so
    /// the fix was to the scan and each now has its own unit test beside the
    /// helper it belongs to:
    ///  * `tokio::task::spawn_local(async move { ..chokepoint.. })` inside an
    ///    allowed function — an unenumerated spawn token, skipped rather than
    ///    panicked on (see `spawned_bodies`);
    ///  * `.execute_delegate_request(` in a new `pub async fn` declared
    ///    immediately after the chokepoint — a declaration form the owner scan
    ///    could not see (see `enclosing_fn`).
    #[test]
    fn every_loop_delegate_run_goes_through_the_round_trip_chokepoint() {
        // Production text only, comments stripped. Both needles occur in this
        // test's own prose and in the module's doc comments, and a scrape that
        // counted those would report a true fact about the wrong text (#5450).
        let code = production_code();

        // 1. The executor calls are reached through ONE chokepoint. There are
        //    two entry points: the main call and the inter-delegate hop, which
        //    has its own method so it can name the run's context user.
        let chokepoint = "handle_delegate_with_contract_requests";
        let executor_calls = [".execute_delegate_request(", ".execute_delegate_hop("];
        for needle in executor_calls {
            for (idx, _) in code.match_indices(needle) {
                let owner = enclosing_fn(&code, idx);
                assert_eq!(
                    owner, chokepoint,
                    "`{needle}` must be reached only from `{chokepoint}`, \
                     which is what makes the node-wide serialization argument checkable. \
                     Found a call in `{owner}`. If that function is genuinely awaited \
                     from `contract_handling`, widen this pin deliberately and say why."
                );
            }
            assert_eq!(
                code.matches(needle).count(),
                1,
                "expected exactly one `{needle}` call: the main call and the \
                 inter-delegate hop each have one"
            );
        }

        // 2. Only the documented on-loop functions enter the chokepoint.
        //    Every one of these is awaited from `contract_handling`.
        let allowed = [
            "handle_delegate_notification",
            "dispatch_delegate_request",
            "handle_delegate_resume",
            "run_queued_notification",
            // Lifecycle events (`delegate_capabilities`): called from the
            // lifecycle block at the top of `contract_handling`'s loop.
            "run_lifecycle",
        ];
        let mut callers: Vec<&str> = code
            .match_indices(&format!("{chokepoint}("))
            .map(|(idx, _)| enclosing_fn(&code, idx))
            .filter(|owner| *owner != chokepoint)
            .collect();
        callers.sort_unstable();
        callers.dedup();
        for caller in &callers {
            assert!(
                allowed.contains(caller),
                "`{caller}` calls `{chokepoint}`, and it is not one of the \
                 functions known to be awaited from the serial `contract_handling` \
                 loop: {allowed:?}. At most one delegate `process()` may execute \
                 node-wide at any instant; a call from a spawned task, a pooled \
                 executor or a second loop breaks that, and with it the \
                 `DelegateContextCache` keying. \
                 If this caller IS on the loop, add it here with the reason."
            );
        }
        assert!(
            !callers.is_empty(),
            "the scrape found no callers at all, so it is measuring nothing"
        );

        // 3. Neither needle may appear inside a SPAWNED task.
        //
        //    Checks 1 and 2 ask only which TOP-LEVEL function encloses a call,
        //    so a `GlobalExecutor::spawn(async move { ... })` block placed
        //    inside one of the allowed functions passes both unchanged —
        //    while doing exactly what the message above says breaks the
        //    invariant ("a call from a spawned task, a pooled executor or a
        //    second loop"). The guard returned a true answer about the wrong
        //    thing, which is the defect this workstream keeps finding.
        //
        //    The "does it exist to be absent from" half is carried by the two
        //    assertions above: each executor call is pinned at exactly one
        //    occurrence and `callers` is pinned non-empty, so
        //    neither needle can be renamed away while this check reports a
        //    clean zero. `spawned_bodies` panics on an unrecognised spawn form
        //    rather than skipping it, and the assertion below pins that it
        //    found some.
        let spawned = spawned_bodies(&code);
        assert!(
            !spawned.is_empty(),
            "this file spawns tasks off the loop (the park task, the deferred \
             fetch, the export) and the scan found none — it is measuring \
             nothing, so a delegate run inside a spawned task would pass"
        );
        // The allowed callers are needles too: `spawn(async move {
        // this.dispatch_delegate_request(req).await })` would otherwise pass
        // all three checks, because check 2 attributes the chokepoint call to
        // the allowed function and the spawned body names neither needle.
        //
        // This is ONE HOP. A spawned body calling a caller of an allowed
        // function (`handle_contract_event`, `sweep_expired_parks`, or a new
        // wrapper) is not caught here. What stops that in practice is the type
        // system: those paths need the loop's `&mut` handler, which cannot move
        // into a `'static` spawned task. This scan catches the textual
        // shortcuts; it does not prove the property on its own.
        let allowed_calls: Vec<String> = allowed.iter().map(|a| format!("{a}(")).collect();
        for body in &spawned {
            for needle in [chokepoint]
                .into_iter()
                .chain(executor_calls)
                .chain(allowed_calls.iter().map(String::as_str))
            {
                assert!(
                    !body.contains(needle),
                    "`{needle}` appears inside a SPAWNED task body. Whatever \
                     top-level function encloses the spawn, the spawned block \
                     does not run on the serial loop, so this breaks the \
                     node-wide one-`process()`-at-a-time invariant that the \
                     `DelegateContextCache` keying rests on. Body: {body}"
                );
            }
        }
    }

    /// Only the delegate executor's store deletes temporary `.reg` records:
    /// a contract executor's store can be built (a replacement, on the loop)
    /// while the delegate executor is repairing a record on the lane.
    ///
    /// FALSIFY: set `clean_delegate_tmp_records: true` in
    /// `SharedStores::new`; drop it from `create_delegate_executor`; or pass
    /// `false` instead of the flag to `DelegateStore::new_with_shared` in
    /// `get_runtime_stores`.
    #[test]
    fn only_the_delegate_executor_cleans_temporary_delegate_records() {
        let pool = strip_comments(include_str!("contract/executor/runtime/pool.rs"));
        let shared = strip_comments(include_str!("wasm_runtime.rs"));
        let executor = strip_comments(include_str!("contract/executor.rs"));
        let stores = fn_region(&executor, "    pub(crate) fn get_runtime_stores(");
        let call = stores
            .split_once("DelegateStore::new_with_shared(")
            .expect("the pool executors' delegate store is built with new_with_shared")
            .1;
        let args = &call[..call.find(")?").expect("the call's end")];
        assert!(
            args.trim_end()
                .trim_end_matches(',')
                .ends_with("shared.clean_delegate_tmp_records"),
            "the flag reaches the store: {args}"
        );
        assert_eq!(
            pool.matches("clean_delegate_tmp_records: true").count(),
            1,
            "one executor cleans"
        );
        assert!(
            fn_region(&pool, "    async fn create_delegate_executor(")
                .contains("clean_delegate_tmp_records: true"),
            "and it is the delegate executor"
        );
        let new = fn_region(&shared, "    pub fn new(max_size: u64) -> Self {");
        assert!(
            new.contains("clean_delegate_tmp_records: false"),
            "every other executor's stores do not"
        );
        let with_code = fn_region(
            &shared,
            "    pub fn with_contract_code(max_size: u64, contract_code: SharedCodeCache) -> Self {",
        );
        assert!(
            with_code.contains("clean_delegate_tmp_records: false"),
            "SharedStores::with_contract_code must also keep clean_delegate_tmp_records: false"
        );
    }

    /// PIN, half 2 of 2 (half 1 is
    /// `every_loop_delegate_run_goes_through_the_round_trip_chokepoint`): every delegate
    /// `process()` on a production node runs on the ONE delegate executor,
    /// under its lock, whether the loop or the delegate lane started it.
    ///
    /// Scraped from `pool.rs` and `delegate_lane.rs` (comments stripped, test
    /// modules cut off):
    ///
    ///  1. `pool.rs` calls `.delegate_request(` exactly once, inside the
    ///     `DelegateRunner::run` impl of `PooledDelegateRunner`, which takes
    ///     the lock (`with_executor`).
    ///  2. The pool's `execute_delegate_request` and `execute_delegate_hop`
    ///     go to `self.delegate_runner`, and neither pops a pooled executor.
    ///  3. The live secret import runs under the same lock.
    ///  4. The lane enters a delegate only through its runner (`.run(`, once,
    ///     in `serve`) and names no contract handler or executor method that
    ///     could run one another way.
    ///
    /// FALSIFY: in `execute_delegate_request`, go back to
    /// `self.pop_executor().await` and `executor.delegate_request(..)`
    /// (checks 1 and 2 fail); in `import_secrets`, pop a pooled executor
    /// instead of `with_executor` (check 3); in `serve`, add a second
    /// `runner.run(` call (check 4).
    #[test]
    fn every_delegate_process_runs_on_the_one_delegate_executor() {
        fn cut_tests(src: &str, what: &str) -> String {
            let cutoff = src
                .find("\n#[cfg(test)]\nmod tests {")
                .unwrap_or_else(|| panic!("{what} must have a `#[cfg(test)] mod tests` to cut at"));
            strip_comments(&src[..cutoff])
        }
        let pool = cut_tests(include_str!("contract/executor/runtime/pool.rs"), "pool.rs");
        let lane = cut_tests(
            include_str!("contract/delegate_lane.rs"),
            "delegate_lane.rs",
        );

        // 1.
        assert_eq!(
            pool.matches(".delegate_request(").count(),
            1,
            "pool.rs must run a delegate in exactly one place: PooledDelegateRunner::run"
        );
        let run = fn_region(&pool, "    fn run<'a>(");
        assert!(
            run.contains(".delegate_request(") && run.contains("self.with_executor("),
            "PooledDelegateRunner::run must run the delegate inside `with_executor`, \
             which holds the delegate executor's lock: {run}"
        );
        let forwarded: String = run.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            forwarded.contains(
                "executor.delegate_request(req,origin_contract,caller_delegate,connection_scope,user_context,)"
            ),
            "PooledDelegateRunner::run must hand the executor every argument it was \
             given, the hosted user's context included: {run}"
        );
        let with_executor = fn_region(&pool, "    async fn with_executor<R>(");
        assert!(
            with_executor.contains("self.executor.lock().await"),
            "`with_executor` must take the delegate executor's lock"
        );
        // A panic out of `f` skips the post-call health check, so the next
        // call must replace a suspect executor BEFORE running on it, and must
        // not run at all if that replacement failed.
        assert!(
            with_executor.contains("run_guarded(") && with_executor.contains("&self.suspect"),
            "`with_executor` must run through `run_guarded`: {with_executor}"
        );
        let guarded = fn_region(&pool, "pub(crate) async fn run_guarded<");
        let at = |needle: &str| {
            guarded
                .find(needle)
                .unwrap_or_else(|| panic!("`run_guarded` must contain `{needle}`"))
        };
        assert!(
            at("suspect.is_set()") < at("f(executor)")
                && at(".recover(") < at("f(executor)")
                && at("return None;") < at("f(executor)")
                && at("suspect.begin()") < at("f(executor)")
                && at("call.done()") > at("f(executor)"),
            "`run_guarded` must replace an executor whose last call panicked \
             before running on it, refuse the call if that failed, arm the mark \
             before the call and disarm it after: {guarded}"
        );

        // 2.
        for signature in [
            "    async fn execute_delegate_request(",
            "    async fn execute_delegate_hop(",
        ] {
            let body = fn_region(&pool, signature);
            assert!(
                body.contains("self.delegate_runner") && !body.contains("pop_executor"),
                "`{signature}` must run on the delegate executor, not a pooled one: {body}"
            );
        }

        // 3.
        let import = fn_region(&pool, "    async fn import_secrets(");
        assert!(
            import.contains("self.delegate_runner")
                && import.contains(".with_executor(")
                && !import.contains("pop_executor"),
            "the secret import must write under the delegate executor's lock: {import}"
        );

        // 4.
        assert_eq!(
            lane.matches(".run(").count(),
            1,
            "the lane must enter a delegate in exactly one place"
        );
        let serve = fn_region(&lane, "async fn serve(");
        assert!(
            serve.contains(".run("),
            "the lane's one delegate entry must be in `serve`"
        );
        for forbidden in [
            "execute_delegate_request",
            "execute_delegate_hop",
            "ContractHandler +",
            "ContractHandler>",
            "delegate_request_as(",
        ] {
            assert!(
                !lane.contains(forbidden),
                "the lane must not reach a delegate except through its runner; found `{forbidden}`"
            );
        }
    }

    /// In `dispatch_delegate_request`, a completed run's capability hook
    /// (manifest record on register, grant removal on unregister) runs
    /// BEFORE the claim and mark are released, and both come before the
    /// client is answered. Released first, a lane run of the same delegate
    /// could observe the registration without its capability record.
    ///
    /// FALSIFY: move `release.release();` above the `finish_capability_hook`
    /// call in the `Completed` arm, or below `send_delegate_response`.
    #[test]
    fn a_completed_run_releases_after_its_capability_hook_and_before_answering() {
        let code = production_code();
        let dispatch = fn_region(&code, "async fn dispatch_delegate_request<");
        let completed = dispatch
            .split_once("DelegateRunOutcome::Completed(response) =>")
            .expect("the parked-path Completed arm")
            .1
            .split_once("DelegateRunOutcome::Failed(")
            .expect("the Completed arm is followed by the Failed arm")
            .0;
        let at = |needle: &str| {
            let hits: Vec<_> = completed.match_indices(needle).collect();
            assert_eq!(hits.len(), 1, "`{needle}` once in the Completed arm");
            hits[0].0
        };
        let hook = at("finish_capability_hook(");
        let release = at("release.release();");
        let answer = at("send_delegate_response(");
        assert!(hook < release, "release after the capability hook");
        assert!(release < answer, "release before answering");
    }

    /// PIN: every LOOP path that starts a delegate run claims the delegate on
    /// the delegate lane's gate first (`delegate_lane::DelegateGate`).
    ///
    /// The claim is what stops the lane running a delegate in the middle of a
    /// round-trip the loop is driving (`DelegateContextCache` is
    /// last-write-wins). It is easy to lose: the mock runtime runs with no lane
    /// unless a test opts in, so the existing delegate suites stay green with
    /// any claim deleted. `a_lane_request_does_not_run_inside_a_loop_notification_round_trip`
    /// holds one entry behaviourally; this holds all of them.
    ///
    /// The scan: every production function that calls a delegate-running
    /// function (the round-trip and the functions that reach it on their
    /// caller's claim) must either be one of those functions itself, or be a
    /// listed CLAIMER. For a claimer, EACH call must be IN SCOPE of a claim:
    /// a `let` binding of the claim (`let _claim =`, `let (_claim, ..)`,
    /// `let Some((_claim, ..))`, `let (claim, unit) =`) whose statement takes
    /// the claim, which appears before the call in a block that ENCLOSES the
    /// call (so a claim in another match arm does not count), and which is not
    /// `drop`ped before the call. `let _ = claim_delegate(..)` is not a
    /// binding: it drops the claim at once. A new caller fails until it is
    /// listed with its claim. Fails closed on a rename: every name is looked
    /// up with `fn_region`, which panics on a miss, and every claimer must
    /// still call something it is listed for.
    ///
    /// The inter-delegate hop is checked the same way: `.execute_delegate_hop(`
    /// must be in scope of `let _hop_claim = hop_claim;`, and `hop_claim` is
    /// taken by `gate.claim(&target_key)` or
    /// `gate.claim_unless_pending(&target_key)`.
    ///
    /// FALSIFY: delete the `claim_delegate(..)` call (keeping the
    /// `let _claim = None;` shape) in `handle_delegate_notification`,
    /// `run_lifecycle`, `handle_delegate_resume` or the client arm of
    /// `handle_contract_event`; write `let _ = claim_delegate(..)`; add
    /// `drop(_claim);` before the run; or move the claim into another arm.
    #[test]
    fn every_loop_delegate_run_claims_the_delegate_on_the_gate() {
        let code = production_code();
        // Run a delegate on the claim their CALLER holds.
        let on_callers_claim = [
            "handle_delegate_with_contract_requests",
            "dispatch_delegate_request",
            "run_lane_unit",
            "run_lane_unit_boxed",
            // The loop's lane-unit drain, which passes the unit's claim in.
            "run_charged_lane_unit",
            "run_queued_notification",
        ];
        // Take the claim themselves, and the call that takes it.
        let claimers = [
            ("handle_delegate_notification", "claim_delegate("),
            ("run_lifecycle", "claim_delegate("),
            ("handle_delegate_resume", "claim_delegate("),
            ("handle_contract_event", "claim_delegate("),
            ("contract_handling", ".take_next_unit("),
            ("claim_delegate", ".claim("),
            // The hop's nested run of the target's unit.
            (
                "handle_delegate_with_contract_requests",
                "gate.claim(&target_key)",
            ),
        ];
        for name in on_callers_claim {
            fn_region(&code, &format!("fn {name}<"));
        }

        // Every call to a delegate-running function, by enclosing function.
        let mut calls: Vec<(&str, usize, &str)> = Vec::new();
        for callee in on_callers_claim {
            let needle = format!("{callee}(");
            for (idx, _) in code.match_indices(&needle) {
                // Skip the declaration itself and longer names that end the
                // same way (`run_lane_unit(` inside `fn run_lane_unit(`).
                let before = &code[..idx];
                if before.ends_with("fn ")
                    || before
                        .chars()
                        .last()
                        .is_some_and(|c| c.is_alphanumeric() || c == '_')
                {
                    continue;
                }
                calls.push((enclosing_fn(&code, idx), idx, callee));
            }
        }
        assert!(
            calls.len() >= 8,
            "the scan found only {} calls into delegate-running functions; it is \
             measuring nothing",
            calls.len()
        );

        /// The innermost `{` enclosing byte `at`, scanning from `from` (a
        /// position outside any block of interest) with the same comment,
        /// string and char-literal handling as `end_of_block`.
        fn innermost_open(code: &str, from: usize, at: usize) -> usize {
            let bytes = code.as_bytes();
            let mut stack: Vec<usize> = Vec::new();
            let mut i = from;
            while i < at {
                let b = bytes[i];
                let next = bytes.get(i + 1).copied();
                match b {
                    b'/' if next == Some(b'/') => {
                        while i < at && bytes[i] != b'\n' {
                            i += 1;
                        }
                        continue;
                    }
                    b'"' => {
                        i += 1;
                        while i < at && bytes[i] != b'"' {
                            i += if bytes[i] == b'\\' { 2 } else { 1 };
                        }
                        i += 1;
                        continue;
                    }
                    b'\'' => {
                        let close = if next == Some(b'\\') { i + 3 } else { i + 2 };
                        if bytes.get(close) == Some(&b'\'') {
                            i = close + 1;
                            continue;
                        }
                    }
                    b'{' => stack.push(i),
                    b'}' => {
                        stack.pop();
                    }
                    _ => {}
                }
                i += 1;
            }
            *stack.last().expect("the position is inside a block")
        }

        /// Whether `between` (the code from a claim's binding to the call)
        /// gives up one of `names`: a `drop` or `forget` of it (any path:
        /// `drop(`, `mem::drop(`, `std::mem::forget(`), or a `spawn(`, whose
        /// body would run without the parent's claim.
        fn releases_claim(between: &str, names: &[&str]) -> bool {
            between.contains("spawn(")
                || names.iter().any(|name| {
                    ["drop(", "forget("]
                        .iter()
                        .any(|f| between.contains(&format!("{f}{name})")))
                })
        }

        /// Whether the call at `idx` is in scope of a claim binding whose
        /// statement contains `token`.
        fn claimed_in_scope(code: &str, fn_start: usize, idx: usize, token: &str) -> bool {
            const BINDINGS: [&str; 6] = [
                "let _claim =",
                "let _claim:",
                "let (_claim,",
                "let Some((_claim,",
                "let Some((claim, unit))",
                "let (claim, unit) =",
            ];
            let body = &code[fn_start..idx];
            BINDINGS.iter().any(|binding| {
                body.match_indices(binding).any(|(rel, _)| {
                    let b = fn_start + rel;
                    let stmt_end = code[b..].find(';').map_or(code.len(), |e| b + e);
                    if stmt_end > idx || !code[b..stmt_end].contains(token) {
                        return false;
                    }
                    let open = innermost_open(code, fn_start, b);
                    let scope_ends = end_of_block(code, open) > idx;
                    let between = &code[stmt_end..idx];
                    scope_ends && !releases_claim(between, &["_claim", "claim"])
                })
            })
        }

        for (caller, idx, callee) in &calls {
            if let Some((_, token)) = claimers.iter().find(|(name, _)| name == caller) {
                let start = code[..*idx]
                    .rfind(&format!("fn {caller}"))
                    .expect("enclosing function declaration");
                // The round-trip calls itself only through the hop.
                if *caller == "handle_delegate_with_contract_requests"
                    && *callee != "run_lane_unit_boxed"
                {
                    panic!(
                        "`{caller}` calls `{callee}`; only the hop's \
                         `run_lane_unit_boxed` is expected there"
                    );
                }
                assert!(
                    claimed_in_scope(&code, start, *idx, token),
                    "`{caller}` calls `{callee}` without a claim in scope (`{token}` \
                     bound by `let _claim = ..` or similar in a block enclosing \
                     the call, and not dropped first). A loop run of a delegate \
                     the lane may be running interleaves with it and clobbers its \
                     context"
                );
            } else {
                assert!(
                    on_callers_claim.contains(caller),
                    "`{caller}` calls `{callee}`, which runs a delegate, and it is \
                     neither a listed claimer nor a function that runs on its \
                     caller's claim. Claim the delegate (`claim_delegate`) before \
                     the call and list it here with its claiming call"
                );
            }
        }
        for (claimer, _) in claimers {
            assert!(
                calls.iter().any(|(caller, _, _)| *caller == claimer),
                "`{claimer}` is listed as a claimer but calls no delegate-running \
                 function any more; remove it or fix the scan"
            );
        }

        // The hop: `.execute_delegate_hop(` in scope of the target's claim.
        let start = code
            .find("async fn handle_delegate_with_contract_requests")
            .expect("the round-trip");
        let round_trip = fn_region(&code, "async fn handle_delegate_with_contract_requests");
        let hop = start
            + round_trip
                .find(".execute_delegate_hop(")
                .expect("the round-trip must contain the inter-delegate hop");
        let before_hop = &code[start..hop];
        let binding = before_hop
            .rfind("let _hop_claim = hop_claim;")
            .map(|rel| start + rel)
            .expect("the hop must bind its target claim as `let _hop_claim = hop_claim;`");
        let open = innermost_open(&code, start, binding);
        assert!(
            end_of_block(&code, open) > hop
                && !releases_claim(&code[binding..hop], &["_hop_claim", "hop_claim"]),
            "the hop's target claim must be in scope at `.execute_delegate_hop(`"
        );
        for token in [
            "hop_claim = Some(claim)",
            "gate.claim(&target_key)",
            "gate.claim_unless_pending(&target_key)",
        ] {
            assert!(
                before_hop.contains(token),
                "the inter-delegate hop must take its target claim (`{token}`)"
            );
        }
    }

    /// Pin: a wrong response variant must NOT be reported to the client as a
    /// success.
    ///
    /// PROHIBITION (unchanged from #5263, restated behaviourally): the executor
    /// answering a delegate request with a variant that is not a delegate
    /// response is an internal invariant violation, and the client must be able
    /// to tell it from "the delegate said nothing".
    ///
    /// The original asserted `return Err(` and `!contains("return Ok(...)")`.
    /// #5544 changed the return TYPE, not the prohibition: the function now
    /// yields `DelegateRunOutcome`, where `Failed` is the only variant that
    /// reaches the client as `Err` and `Completed` the only one that reaches it
    /// as `Ok` (see the two `send_delegate_response` call sites). So the same
    /// two-sided assertion is expressed one type removed — positive AND
    /// negative, so a silent flip to success is still forbidden rather than
    /// merely requiring an error somewhere in the arm.
    ///
    /// That the prohibition survives without quoting the old code is the signal
    /// this pin was guarding behaviour rather than shape.
    ///
    /// KNOWN LIMIT, and the reason this is no longer the only guard. It is a
    /// TEXT scrape, so it constrains what the arm says, not what it does:
    /// `return unexpected_response_outcome();` behind a new helper satisfies
    /// both assertions while the arm reports the violation to the client as an
    /// empty success. A mutation campaign confirmed exactly that defeat. Comment
    /// stripping (added here) closes the commented-out variant; nothing a text
    /// scrape can do closes the indirection.
    ///
    /// So the PROHIBITION is now held behaviourally by
    /// `hol_4391_tests::an_unexpected_executor_response_reaches_the_client_as_an_error`,
    /// and this pin is kept for what a scrape is good at: catching the arm
    /// being deleted or inverted in place. The claim that no fixture could
    /// drive it was true when written — every mock path returned
    /// `DelegateResponse` or `Err` — and stopped being true when the mock grew
    /// `delegate_wrong_variant`, which exists for this test. A prohibition
    /// worth pinning is worth being able to execute.
    #[test]
    fn unexpected_response_variant_does_not_become_a_fake_success() {
        // `production_code()`, NOT raw `include_str!`. #5554's commit message
        // said both widened pins "strip line comments before scraping"; that
        // was true of the TTL-sweep pin and FALSE of this one, which scraped
        // raw. The asymmetry is what made the mutation campaign's defeat work:
        // replacing the arm with a helper call and leaving a stale
        // `// was DelegateRunOutcome::Failed(...)` comment kept this green
        // while the arm reported an internal invariant violation to the client
        // as an EMPTY SUCCESS. A commit message describing a property the code
        // does not have is its own instance of the pattern this workstream
        // keeps finding.
        //
        // `fn_region` bounds by brace matching rather than by "the next
        // `\nasync fn `" — the same widening hazard `fn_region`'s own rustdoc
        // describes, which this pin's hand-rolled bound had.
        let src = production_code();
        // The arm lives in `delegate_response_values`, which classifies one
        // executor answer for both the loop's round-trip and the delegate
        // lane, so a single arm covers both paths.
        let classify = fn_region(&src, "fn delegate_response_values(");
        let arm = classify
            .find("phase = \"unexpected_response\"")
            .expect("the unexpected-response arm must exist");
        let after = &classify[arm..];
        let arm_end = after.find("Err(err) => {").unwrap_or(after.len());
        let arm = &after[..arm_end];
        assert!(
            arm.contains("Err(ExecutorError::other("),
            "the unexpected-response arm must yield an error, which is what \
             reaches the client as Err. Reporting an internal invariant \
             violation as a success is the lie #5263 removed. Arm: {arm:?}"
        );
        assert!(
            !arm.contains("Ok("),
            "the unexpected-response arm must not fall back to a success. Arm: {arm:?}"
        );

        // ...and both consumers turn that error into a failure the client sees.
        let round_trip = fn_region(&src, "async fn handle_delegate_with_contract_requests");
        assert!(
            round_trip.contains("Err(err) => return DelegateRunOutcome::Failed(err)"),
            "the round-trip must turn a classified error into `Failed`"
        );
        let lane = strip_comments(include_str!("contract/delegate_lane.rs"));
        let serve = fn_region(&lane, "async fn serve(");
        assert!(
            serve.contains("respond(responder, id, Err(err))"),
            "the lane must answer a classified error with Err: {serve}"
        );
    }

    #[test]
    fn delegate_response_values_does_not_duplicate_executor_error_log() {
        let key = DelegateKey::new(
            [0x51; 32],
            freenet_stdlib::prelude::CodeHash::new([0x52; 32]),
        );
        let (logs, guard) = crate::util::test_log_capture::install();
        let err = ExecutorError::other(anyhow::anyhow!("delegate failed"));
        let res = super::delegate_response_values(Err(err), &key);
        drop(guard);
        assert!(res.is_err());
        {
            let captured = logs.lock().unwrap();
            assert!(
                !captured.iter().any(|l| l.starts_with("ERROR")),
                "delegate_response_values must not duplicate ERROR log on Err: {captured:?}"
            );
            assert!(
                captured
                    .iter()
                    .any(|l| l.starts_with("DEBUG") && l.contains("execution_failed")),
                "delegate_response_values must record Err at DEBUG with execution_failed: {captured:?}"
            );
        }

        // Unexpected Ok variant is a real invariant violation and must still log ERROR.
        let (logs, guard) = crate::util::test_log_capture::install();
        let res_unexpected = super::delegate_response_values(
            Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
                freenet_stdlib::client_api::ContractResponse::UpdateResponse {
                    key: ContractKey::from_id_and_code(
                        ContractInstanceId::new([0x53; 32]),
                        freenet_stdlib::prelude::CodeHash::new([0x54; 32]),
                    ),
                    summary: freenet_stdlib::prelude::StateSummary::from(vec![]),
                },
            )),
            &key,
        );
        drop(guard);
        assert!(res_unexpected.is_err());
        let captured = logs.lock().unwrap();
        assert!(
            captured
                .iter()
                .any(|l| l.starts_with("ERROR") && l.contains("unexpected_response")),
            "unexpected response variant must still log ERROR: {captured:?}"
        );
    }

    /// Pin: the delegate->apps registry sweep must not be skippable by ANY exit
    /// from the notification path.
    ///
    /// PROHIBITION (from #5263, restated behaviourally and WIDENED): this is the
    /// only production call site of the sweep, which is what reaps registrations
    /// whose connection died without a clean disconnect. It must not become
    /// conditional on the delegate doing anything in particular.
    ///
    /// The original asserted the sweep appears before "the execution-failure
    /// early return" — anchoring on one named exit, because that was the only
    /// one its author could see. #5544 added two more (the delegate is already
    /// parked and this notification is queued; or this run itself parks), and
    /// the anchor was precisely the part that could not survive a third exit.
    ///
    /// So this asserts the STRONGER property the original was reaching for: the
    /// sweep precedes EVERY exit, by sitting before the first of them. That
    /// forbids everything the original forbade — its failure return is one of
    /// the exits — plus the two parking introduced.
    ///
    /// KNOWN LIMIT, and it is exactly the one this pin's own assertion message
    /// oversells. It pins POSITION. The message says the sweep "must not become
    /// conditional on the delegate doing anything in particular", and position
    /// cannot express conditionality: wrapping the sweep in
    /// `if std::hint::black_box(false) { .. }` WITHOUT MOVING IT leaves this
    /// green while the sweep never runs. A mutation campaign confirmed that.
    /// Same lesson as the drain-before-sweep pin this file already records —
    /// position is the right tool for order and the wrong tool for everything
    /// else — and the same remedy: the property is now held behaviourally by
    /// `hol_4391_tests::the_notification_path_actually_runs_the_registry_sweep`,
    /// and this keeps only the ordering claim a scrape can really make.
    ///
    /// The source is truncated at the test module BEFORE scraping: the needles
    /// also occur in this function's own text, which `include_str!` pulls in
    /// (see #5450).
    #[test]
    fn registry_sweep_precedes_every_exit_from_the_notification_path() {
        let full = include_str!("contract.rs");
        let cutoff = full
            .find("\nmod tests {")
            .expect("contract.rs must have a top-level `mod tests`");
        let src = &full[..cutoff];

        // BRACE MATCHING, NOT THE NEXT `\nasync fn `. This bounded the region
        // on that needle until a reviewer measured it: 242 lines scraped
        // against a 163-line function, so it had already swallowed the
        // following item and stopped at some later declaration. Benign today,
        // because every needle it finds is inside the real function and the
        // `min` over exits is unchanged. It fails OPEN, though: delete the
        // sweep from the notification path while a neighbouring function
        // inside the widened window has one, and `find` succeeds against the
        // neighbour while the notification path no longer sweeps.
        //
        // `fn_region`'s own rustdoc warns about this needle, ten lines from
        // where `fn_region` is used, and this change applied that lesson to
        // `enclosing_fn` and to the P5b pin and left this one. That is the rule
        // this change adds to `.claude/rules/bug-prevention-patterns.md`
        // ("Finishing the sentence and stopping there") failing on its own
        // author, which is the third instance and the reason the entry says to
        // grep for every other consumer of the anchor.
        let body = fn_region(src, "async fn handle_delegate_notification");

        // STRIP LINE COMMENTS FIRST. The needles below occur in this
        // function's own prose — the sweep's comment explains which exits used
        // to skip it, and the word "return" appears there. Scanning raw text
        // found an "exit" inside a comment ABOVE the sweep and failed a
        // correct implementation. Same hazard as #5450, one needle over.
        let code: String = body
            .lines()
            .map(|line| match line.find("//") {
                Some(i) => &line[..i],
                None => line,
            })
            .collect::<Vec<_>>()
            .join("\n");

        let sweep = code
            .find("delegate_app_registry::sweep_closed()")
            .expect("the notification path must sweep the delegate->apps registry");

        // EVERY way out of this function, not one named one. `return` covers
        // the queued-behind-a-park exit; `match outcome` covers the park and
        // completion exits, which leave via the tail.
        let first_exit = code
            .match_indices("return")
            .map(|(i, _)| i)
            .chain(code.match_indices("match outcome").map(|(i, _)| i))
            .min()
            .expect("the function must have at least one exit");

        assert!(
            sweep < first_exit,
            "the registry sweep must precede EVERY exit from the notification path, \
             not just the execution-failure one. It is the registry's only sweep \
             and must not be conditional on how this invocation happens to \
             leave — #5263's case was a delegate failing every time; #5544 \
             added a delegate PARKING every time. sweep at {sweep}, first exit \
             at {first_exit}"
        );
    }

    /// H2 — the control that REPLACED the deleted registration-record gate.
    ///
    /// Removing a control is only safe if the thing standing in for it is
    /// itself pinned. The inter-delegate hop is safe for client-driven runs
    /// because it forwards the ORIGINATING connection scope, so a non-local
    /// caller cannot launder its lack of attestation through a delegate.
    /// Nothing enforced that: passing a literal `ConnectionScope::Local` at
    /// the hop compiled and broke nothing.
    ///
    /// The hop forwards the run's `connection_scope` VARIABLE, never a literal.
    /// For a node-started run that variable is `Local` (it has no connection),
    /// and its hops are delivered by design (Ian, 2026-11-20); that half is
    /// covered behaviourally by `a_notification_run_can_message_a_delegate`
    /// and `a_wakeup_run_can_update_a_contract_and_message_a_delegate` in
    /// `capability_loop_tests`.
    /// The behavioural counterpart of THIS pin, for a client run over a
    /// non-local connection, is
    /// `a_remote_client_hop_reaches_the_target_unattested`.
    ///
    /// KNOWN LIMIT, the same one carried by
    /// `consent_prompt_identity_comes_from_the_gated_origin`: this is a claim
    /// about the TOKEN at the call site, not about the value it carries.
    /// Rebinding `connection_scope` to a literal beforehand satisfies it; the
    /// behavioural test above is what catches that.
    #[test]
    fn inter_delegate_hop_forwards_the_runs_scope() {
        // Comments stripped (`production_code`): without that, commenting the
        // hop out left every assertion below satisfied by the commented text,
        // so the scope-laundering bug could be reinstated under a green pin.
        let src = production_code();
        let body = fn_region(&src, "async fn handle_delegate_with_contract_requests");

        // The forbidden literal must EXIST somewhere in production, or the
        // negative assertion below is satisfied by a rename rather than by the
        // code being right. It legitimately appears on the node-started paths.
        assert!(
            src.contains("ConnectionScope::Local"),
            "the literal this pin forbids at the hop no longer appears anywhere \
             in production. Either the variant was renamed (in which case this \
             pin now forbids nothing) or the node-started paths stopped \
             hardcoding it, in which case rewrite this pin deliberately."
        );

        // Isolate the hop's own executor call.
        let hop = body
            .split(".execute_delegate_hop(")
            .nth(1)
            .expect("the inter-delegate hop calls execute_delegate_hop");
        // Bound on `.await`, not on the first `)`: the argument list itself
        // contains parentheses (`user_context.map(..)`).
        let hop_args = hop
            .split(".await")
            .next()
            .expect("the call is bounded by its .await");
        assert!(
            !hop_args.contains("ConnectionScope::Local"),
            "the hop must NOT hardcode a scope — that is the laundering bug this \
             replaced the removed registration-record gate to avoid; got args: {hop_args}"
        );
        // The whole argument list, in order: the target request, the calling
        // delegate, the run's scope, and the originating user, under whose
        // secrets and delegate context the target runs.
        let args: String = hop_args.chars().filter(|c| !c.is_whitespace()).collect();
        assert_eq!(
            args, "target_req,delegate_key,connection_scope,user_context)",
            "the hop's arguments; got: {hop_args}"
        );
    }

    /// GHSA-824h-7x5x-wfmf: the identity rendered to the HUMAN in a consent
    /// prompt must come from the GATED origin.
    ///
    /// `caller_identity_from_origin` feeds `CallerIdentity` to
    /// `DashboardPrompter`, which names the requesting app to the user deciding
    /// whether to approve. Fed the raw `origin_contract`, a caller the node
    /// cannot prove is local could mint a token for a well-known contract id,
    /// drive a delegate that emits `RequestUserInput` with attacker-chosen text,
    /// and have the prompt attribute the request to that app.
    ///
    /// This is a source pin rather than a behavioural test because reaching the
    /// prompt needs a full delegate + prompter harness; what it must catch is
    /// the gate being deleted or moved below its consumer, which it does. The
    /// region is bounded to the function so the pin cannot match its own
    /// assertion strings further down the file.
    ///
    /// KNOWN LIMIT, so nobody reads this as stronger than it is: it asserts
    /// POSITION — the gate is present and precedes its consumer — and nothing
    /// about dataflow. Re-shadowing `origin_contract` with the ungated value
    /// between the two (`let origin_contract = raw_origin;`) leaves both
    /// `find`s satisfied and the ordering true while the gate is inert, and
    /// this pin stays green. Only a reader or a behavioural test closes that;
    /// keep the gate as the LAST binding of `origin_contract` before the
    /// prompt.
    ///
    /// It scrapes `production_code()`, which strips comments, and that is
    /// load-bearing rather than tidiness: the earlier version scraped raw text,
    /// so commenting the gate out left both `find`s satisfied and the ordering
    /// assertion true, and the pin stayed green with the gate GONE. A pin that
    /// lets a security gate be commented out is worse than no pin, because it
    /// reads as coverage.
    #[test]
    fn consent_prompt_identity_comes_from_the_gated_origin() {
        let src = production_code();
        let body = fn_region(&src, "async fn handle_delegate_with_contract_requests");

        let gate = body
            .find("let origin_contract = if connection_scope.is_local()")
            .expect(
                "handle_delegate_with_contract_requests must gate `origin_contract` on \
                 the connection scope before using it",
            );
        let prompt_use = body
            .find("caller_identity_from_origin(origin_contract)")
            .expect("the prompter's caller identity must be built from origin_contract");
        assert!(
            gate < prompt_use,
            "the connection-scope gate must run BEFORE the origin reaches the \
             consent prompt, or a non-local caller's forged app identity is \
             rendered to the user"
        );
    }

    // Regression test for issue #3857: the executor's origin context must be
    // mapped onto the prompter's CallerIdentity correctly. Without this test,
    // accidentally swapping the Some/None arms — or wiring the wrong
    // variable into the prompter call — would not fail any other test in
    // the suite (the prompter unit tests pass `CallerIdentity` in directly).
    #[test]
    fn test_caller_identity_from_origin() {
        // None origin (delegate-to-delegate, local client, missing
        // attestation) collapses to CallerIdentity::None.
        assert_eq!(caller_identity_from_origin(None), CallerIdentity::None);

        // Some(ContractInstanceId) becomes CallerIdentity::WebApp(<id>),
        // with the id stringified via its Display impl.
        let key = make_contract_key();
        let id = *key.id();
        let mapped = caller_identity_from_origin(Some(&id));
        assert_eq!(mapped, CallerIdentity::WebApp(id.to_string()));

        // Sanity check: the produced string must not be empty (would
        // render as "Freenet app " with a dangling space in the UI).
        match mapped {
            CallerIdentity::WebApp(s) => assert!(!s.is_empty()),
            other => panic!("expected WebApp, got {other:?}"),
        }
    }

    // Regression tests for the `UpdateQuery` arm rewrite that landed in
    // PR #4004: previously every variant other than `State` and `Delta`
    // hit `unreachable!()` and panicked the executor task. The conversion
    // now decomposes `RelatedStateAndDelta` and `StateAndDelta` instead;
    // these tests exercise the `inject_related_state` helper directly so
    // a regression in the conversion (silent state drop, wrong slot, lost
    // related id) fails fast without needing the full runtime stack.

    #[test]
    fn inject_related_state_writes_inline_state_to_slot() {
        // When `RelatedStateAndDelta` arrives with an inline `state` for
        // `related_to`, the inline state must end up in the
        // `RelatedContracts` slot for that id so the executor's
        // related-state-injection bridge surfaces it as a
        // `UpdateData::RelatedState` entry to the contract WASM.
        let related_id = *make_contract_key().id();
        let inline_state = freenet_stdlib::prelude::State::from(vec![1, 2, 3, 4]);

        let mut related = RelatedContracts::default();
        inject_related_state(&mut related, related_id, inline_state.clone());

        let states: Vec<_> = related.states().collect();
        assert_eq!(states.len(), 1, "expected exactly one related entry");
        let (id, slot) = states[0];
        assert_eq!(id, &related_id);
        let stored = slot.as_ref().expect("slot must hold the inline state");
        assert_eq!(stored.as_ref(), inline_state.as_ref());
    }

    #[test]
    fn inject_related_state_overrides_existing_slot() {
        // If the caller already populated `related_contracts` with a state
        // for the same id (e.g. via a separate `related_contracts` arg on
        // `UpdateQuery`), the inline state from `RelatedStateAndDelta`
        // wins. The inline payload arrived alongside the delta as an
        // atomic package and is the sender's authoritative intent.
        let related_id = *make_contract_key().id();

        let prior = freenet_stdlib::prelude::State::from(vec![9, 9]);
        let inline = freenet_stdlib::prelude::State::from(vec![1, 2, 3]);

        let mut map = std::collections::HashMap::new();
        map.insert(related_id, Some(prior));
        let mut related = RelatedContracts::from(map);

        inject_related_state(&mut related, related_id, inline.clone());

        let states: Vec<_> = related.states().collect();
        assert_eq!(states.len(), 1);
        let stored = states[0].1.as_ref().expect("slot must be Some");
        assert_eq!(
            stored.as_ref(),
            inline.as_ref(),
            "inline state must override pre-existing slot"
        );
    }

    /// Helper: send an event through the sender halve and receive it on the handler side,
    /// then wrap it as a RejectedEvent. This simulates the normal drain path where
    /// try_recv_from_sender inserts into waiting_response, followed by queue rejection.
    async fn setup_rejected_event(
        send_halve: handler::ContractHandlerChannel<handler::SenderHalve>,
        rcv_halve: &mut handler::ContractHandlerChannel<handler::ContractHandlerHalve>,
        event: ContractHandlerEvent,
    ) -> (
        Box<fair_queue::RejectedEvent>,
        tokio::task::JoinHandle<Result<ContractHandlerEvent, anyhow::Error>>,
    ) {
        // Spawn the sender — it blocks until the response arrives
        let handle = GlobalExecutor::spawn(async move {
            send_halve
                .send_to_handler(event)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))
        });

        // Receive on the handler side (populates waiting_response)
        let (id, received_event, priority) =
            tokio::time::timeout(Duration::from_millis(200), rcv_halve.recv_from_sender())
                .await
                .expect("timeout waiting for event")
                .expect("channel should be open");

        let rejected = Box::new(fair_queue::RejectedEvent {
            id,
            event: received_event,
            priority,
            reason: fair_queue::RejectReason::GlobalCapacity,
        });

        (rejected, handle)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_put_query() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::PutQuery {
                key,
                state: WrappedState::new(vec![1, 2, 3]),
                related_contracts: RelatedContracts::default(),
                contract: None,
                origin: crate::contract::PutOrigin::LocalClient,
            },
        )
        .await;

        send_queue_full_response(&mut rcv_halve, rejected).await;

        let response = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete")
            .expect("should get response");

        match response {
            ContractHandlerEvent::PutResponse {
                new_value,
                state_changed,
            } => {
                assert!(new_value.is_err(), "should be an error response");
                assert!(!state_changed);
            }
            other => panic!("expected PutResponse, got {other}"),
        }
    }

    /// A forwarded delegate request the FAIR QUEUE refuses releases its
    /// loop-owned mark: the mark rides in the event and goes when the
    /// refused event is dropped, so the lane can run the delegate again.
    /// Driven through the real queue at its per-slot cap.
    ///
    /// FALSIFY: `std::mem::forget(rejected)` at the end of
    /// `send_queue_full_response` (or make `LoopOwned::drop` not decrement);
    /// the delegate stays loop-owned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_forwarded_request_releases_its_mark() {
        let (_send, mut rcv_halve, _) = handler::contract_handler_channel();
        let gate = delegate_lane::DelegateGate::new();
        let key = DelegateKey::new(
            [0x5A; 32],
            freenet_stdlib::prelude::CodeHash::new([0x5A; 32]),
        );
        let event = |ticket| ContractHandlerEvent::DelegateRequest {
            req: DelegateRequest::UnregisterDelegate(key.clone()),
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: ticket,
        };
        let mut queue = fair_queue::FairEventQueue::new();
        // Fill the client slot to its cap.
        let mut n = 0u64;
        while queue
            .try_push(
                handler::EventId { id: n },
                event(Default::default()),
                fair_queue::Priority::ClientLocal,
            )
            .is_ok()
        {
            n += 1;
            assert!(n < 100_000, "the queue never refused");
        }
        let rejected = queue
            .try_push(
                handler::EventId { id: n + 1 },
                event(gate.ticket_for_test(&key, None)),
                fair_queue::Priority::ClientLocal,
            )
            .expect_err("the slot is full");
        assert!(gate.is_tracking(&key), "marked while in flight");
        send_queue_full_response(&mut rcv_halve, rejected).await;
        assert!(
            !gate.is_tracking(&key),
            "the refusal released the loop-owned mark"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_get_query() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::GetQuery {
                instance_id: *key.id(),
                return_contract_code: false,
            },
        )
        .await;

        send_queue_full_response(&mut rcv_halve, rejected).await;

        let response = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete")
            .expect("should get response");

        match response {
            ContractHandlerEvent::GetResponse { response, .. } => {
                assert!(response.is_err(), "should be an error response");
            }
            other => panic!("expected GetResponse, got {other}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_update_query() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::UpdateQuery {
                key,
                data: UpdateData::Delta(StateDelta::from(vec![1])).into(),
                related_contracts: RelatedContracts::default(),
            },
        )
        .await;

        send_queue_full_response(&mut rcv_halve, rejected).await;

        let response = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete")
            .expect("should get response");

        match response {
            ContractHandlerEvent::UpdateResponse {
                new_value,
                state_changed,
            } => {
                assert!(new_value.is_err(), "should be an error response");
                assert!(!state_changed);
            }
            other => panic!("expected UpdateResponse, got {other}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_get_summary_query() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::GetSummaryQuery { key },
        )
        .await;

        send_queue_full_response(&mut rcv_halve, rejected).await;

        let response = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete")
            .expect("should get response");

        match response {
            ContractHandlerEvent::GetSummaryResponse {
                key: resp_key,
                summary,
            } => {
                assert_eq!(resp_key, key);
                assert!(summary.is_err(), "should be an error response");
            }
            other => panic!("expected GetSummaryResponse, got {other}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_get_delta_query() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::GetDeltaQuery {
                key,
                their_summary: StateSummary::from(vec![1, 2]),
            },
        )
        .await;

        send_queue_full_response(&mut rcv_halve, rejected).await;

        let response = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete")
            .expect("should get response");

        match response {
            ContractHandlerEvent::GetDeltaResponse {
                key: resp_key,
                delta,
            } => {
                assert_eq!(resp_key, key);
                assert!(delta.is_err(), "should be an error response");
            }
            other => panic!("expected GetDeltaResponse, got {other}"),
        }
    }

    /// Issue #4251: the queue-full response MUST carry the typed
    /// `ContractQueueFull` marker, not just an opaque anyhow error, so
    /// callers can suppress amplification side effects (auto-fetch,
    /// ResyncRequest, ERROR logs) via
    /// `ExecutorError::is_contract_queue_full`. A regression here would
    /// silently bring back the storm-on-saturation behavior.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_carries_typed_queue_full_marker() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::UpdateQuery {
                key,
                data: UpdateData::Delta(StateDelta::from(vec![1])).into(),
                related_contracts: RelatedContracts::default(),
            },
        )
        .await;

        send_queue_full_response(&mut rcv_halve, rejected).await;

        let response = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete")
            .expect("should get response");

        match response {
            ContractHandlerEvent::UpdateResponse { new_value, .. } => {
                let err = new_value.expect_err("UpdateResponse should carry an error");
                assert!(
                    err.is_contract_queue_full(),
                    "queue-full response MUST be classified by is_contract_queue_full; \
                     got err = {err:?}. If you removed this classification, you have also \
                     re-enabled the auto-fetch / ResyncRequest amplification storm — see \
                     issue #4251."
                );
                // Disjointness from other predicates is covered by
                // `test_contract_queue_full_disjoint_from_other_predicates`
                // in executor.rs.
            }
            other => panic!("expected UpdateResponse, got {other}"),
        }
    }

    /// Verify that fire-and-forget events (RegisterSubscriberListener, delegates, etc.)
    /// have their waiting_response entry cleaned up via drop_waiting_response when rejected.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_queue_full_response_fire_and_forget_cleans_waiting_response() {
        let (send_halve, mut rcv_halve, _) = handler::contract_handler_channel();
        let key = make_contract_key();

        let (rejected, handle) = setup_rejected_event(
            send_halve,
            &mut rcv_halve,
            ContractHandlerEvent::RegisterSubscriberListener {
                key: *key.id(),
                client_id: crate::client_events::ClientId::next(),
                summary: None,
                subscriber_listener: tokio::sync::mpsc::channel(64).0,
                user: None,
            },
        )
        .await;

        // Verify waiting_response was populated
        assert!(
            rcv_halve.has_waiting_response(&rejected.id),
            "waiting_response should contain the event"
        );

        let rejected_id = handler::EventId { id: rejected.id.id };
        send_queue_full_response(&mut rcv_halve, rejected).await;

        // Verify waiting_response was cleaned up
        assert!(
            !rcv_halve.has_waiting_response(&rejected_id),
            "waiting_response should be cleaned up after rejection"
        );

        // The sender should get a RecvError (NoEvHandlerResponse) since we dropped the oneshot
        let result = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("timeout")
            .expect("task should complete");
        assert!(
            result.is_err(),
            "fire-and-forget rejection should produce an error"
        );
    }

    // ======================================================================
    // End-to-end UpdateQuery dispatch tests (issue #4005)
    // ======================================================================
    //
    // These drive an `UpdateData` variant through the *full* dispatch arm in
    // `handle_contract_event` via the `ContractHandlerChannel`, then assert on
    // the `UpdateResponse` that flows back to the sender. Unlike the
    // `inject_related_state_*` unit tests (which call the helper in isolation)
    // and `send_queue_full_response_update_query` (which only exercises the
    // rejection path), these tests would catch a regression that reintroduced
    // `unreachable!()` in the dispatch arm itself — the exact failure mode
    // PR #4004 fixed. A revert of the `StateAndDelta` or `RelatedStateAndDelta`
    // conversion arms now fails CI here.

    /// Drive a single `UpdateQuery` event end-to-end through
    /// `handle_contract_event` over a real `ContractHandlerChannel` backed by a
    /// `MemoryContractHandler` (mock executor), returning the response the
    /// sender observes.
    ///
    /// Mirrors the production driver loop (`contract_handling`): the sender's
    /// `send_to_handler` blocks awaiting the response; the handler side
    /// `recv_from_sender`s to register the waiting-response slot and obtain the
    /// `EventId`, then `handle_contract_event` runs the dispatch arm and
    /// fulfils the sender's oneshot via `send_to_sender`.
    async fn dispatch_update_query_e2e(
        handler: &mut MemoryContractHandler,
        send_halve: &handler::ContractHandlerChannel<handler::SenderHalve>,
        key: ContractKey,
        data: UpdateData<'static>,
        related_contracts: RelatedContracts<'static>,
    ) -> ContractHandlerEvent {
        let event = ContractHandlerEvent::UpdateQuery {
            key,
            data: data.into(),
            related_contracts,
        };
        // Run the sender concurrently with the handler-side dispatch via
        // `tokio::join!` (the handler is borrowed, so it cannot move into a
        // spawned task). `send_to_handler` awaits the oneshot until the
        // dispatch arm replies via `send_to_sender`; the dispatch never blocks,
        // so the two futures make progress cooperatively to completion.
        let send_fut = send_halve.send_to_handler(event);
        let recv_fut = async {
            let (id, received, _priority) = handler
                .channel()
                .recv_from_sender()
                .await
                .expect("handler channel should be open");
            handle_contract_event(
                handler,
                id,
                received,
                &std::sync::Arc::new(user_input::AutoApprovePrompter),
                None,
                None,
            )
            .await
            .expect("dispatch must not error for a well-formed UpdateQuery");
        };
        let (send_res, ()) = tokio::join!(send_fut, recv_fut);
        send_res.expect("sender must receive a response")
    }

    /// Seed an initial state for `contract` via a `PutQuery` so subsequent
    /// `UpdateQuery`s have an existing state to merge against (the mock
    /// executor rejects an update with no prior state via `MissingContract`).
    async fn seed_contract_state(
        handler: &mut MemoryContractHandler,
        send_halve: &handler::ContractHandlerChannel<handler::SenderHalve>,
        contract: ContractContainer,
        initial: WrappedState,
    ) {
        let key = contract.key();
        let event = ContractHandlerEvent::PutQuery {
            key,
            state: initial,
            related_contracts: RelatedContracts::default(),
            contract: Some(contract),
            origin: crate::contract::PutOrigin::LocalClient,
        };
        let send_fut = send_halve.send_to_handler(event);
        let recv_fut = async {
            let (id, received, _priority) = handler
                .channel()
                .recv_from_sender()
                .await
                .expect("handler channel should be open");
            handle_contract_event(
                handler,
                id,
                received,
                &std::sync::Arc::new(user_input::AutoApprovePrompter),
                None,
                None,
            )
            .await
            .expect("seed PutQuery must not error");
        };
        let (send_res, ()) = tokio::join!(send_fut, recv_fut);
        match send_res.expect("seed PutQuery must respond") {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                new_value.expect("seed PutQuery must store state");
            }
            other => panic!("expected PutResponse from seed, got {other}"),
        }
    }

    /// `StateAndDelta` must survive dispatch (not panic) AND the conversion
    /// must prefer the full `state` over the `delta`. We seed a contract, then
    /// send `StateAndDelta { state, delta }` where `state` is chosen to win the
    /// mock's hash-comparison merge and `delta` is distinct, non-empty bytes.
    /// If the dispatch arm wrongly routed the delta into the executor, the
    /// stored result would be `seed ++ delta` (the mock's delta-concat merge);
    /// asserting the response equals the full `state` bytes proves the
    /// full-state path was taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_query_state_and_delta_dispatch_prefers_full_state_e2e() {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MemoryContractHandler::new(
            rcv_halve,
            None,
            "update_query_state_and_delta_dispatch_prefers_full_state",
        )
        .await;

        let contract = executor::mock_runtime::test::create_test_contract(b"sad_e2e");
        let key = contract.key();

        // Seed with bytes whose hash is the smaller of the two, so the update's
        // full state deterministically wins the mock's "larger hash wins"
        // merge and we observe `Updated(full_state)`.
        let candidate_a = WrappedState::new(vec![0xAA; 16]);
        let candidate_b = WrappedState::new(vec![0xBB; 16]);
        let (seed_state, winning_full_state) = if blake3::hash(candidate_a.as_ref()).as_bytes()
            < blake3::hash(candidate_b.as_ref()).as_bytes()
        {
            (candidate_a, candidate_b)
        } else {
            (candidate_b, candidate_a)
        };

        seed_contract_state(&mut handler, &send_halve, contract, seed_state.clone()).await;

        // A delta distinct from the full state. If the dispatch arm used this
        // delta instead of the state, the mock would store `seed ++ delta`,
        // which is neither `winning_full_state` nor equal in length to it.
        let distinct_delta = StateDelta::from(vec![0xCC; 8]);
        let data = UpdateData::StateAndDelta {
            state: freenet_stdlib::prelude::State::from(winning_full_state.as_ref().to_vec()),
            delta: distinct_delta,
        };

        let response = dispatch_update_query_e2e(
            &mut handler,
            &send_halve,
            key,
            data,
            RelatedContracts::default(),
        )
        .await;

        match response {
            ContractHandlerEvent::UpdateResponse {
                new_value,
                state_changed,
            } => {
                let stored = new_value.expect("StateAndDelta update must succeed");
                assert_eq!(
                    stored.as_ref(),
                    winning_full_state.as_ref(),
                    "dispatch must store the full state, not seed++delta — \
                     a regression here means the conversion arm routed the \
                     delta instead of the authoritative full state"
                );
                assert!(
                    state_changed,
                    "full state differs from seed, so the merge changed state"
                );
            }
            other => panic!("expected UpdateResponse, got {other}"),
        }
    }

    /// `RelatedStateAndDelta` must survive dispatch (not panic) and route
    /// through `inject_related_state` + the delta path. We seed a contract,
    /// then send `RelatedStateAndDelta { related_to, state, delta }`. The
    /// dispatch arm injects the related state into `related_contracts` and
    /// feeds the `delta` to the executor for `key`. The mock applies the delta
    /// (seed ++ delta), so the response is a successful `UpdateResponse`
    /// reflecting the delta application — proving the arm reaches the executor
    /// rather than panicking. (The injection itself is unit-tested in
    /// `inject_related_state_*`; this test covers the wiring.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_query_related_state_and_delta_dispatch_routes_through_helper_e2e() {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MemoryContractHandler::new(
            rcv_halve,
            None,
            "update_query_related_state_and_delta_dispatch_routes_through_helper",
        )
        .await;

        let contract = executor::mock_runtime::test::create_test_contract(b"rsad_e2e");
        let key = contract.key();
        let related_contract = executor::mock_runtime::test::create_test_contract(b"rsad_related");
        let related_id = *related_contract.key().id();

        let seed_state = WrappedState::new(vec![1, 2, 3]);
        seed_contract_state(&mut handler, &send_halve, contract, seed_state.clone()).await;

        // The mock applies a delta by concatenating `seed ++ delta` and only
        // stores the result if its hash beats the current state's hash
        // (otherwise `NoChange`). Pick a delta whose concatenation
        // deterministically wins, so the test is independent of incidental
        // hash ordering and reliably observes `Updated(seed ++ delta)`.
        let seed_hash = *blake3::hash(seed_state.as_ref()).as_bytes();
        let delta_bytes = (0u8..=255)
            .map(|n| vec![n; 4])
            .find(|candidate| {
                let mut merged = seed_state.as_ref().to_vec();
                merged.extend_from_slice(candidate);
                *blake3::hash(&merged).as_bytes() > seed_hash
            })
            .expect("some 4-byte delta must produce a winning concatenation hash");
        let data = UpdateData::RelatedStateAndDelta {
            related_to: related_id,
            state: freenet_stdlib::prelude::State::from(vec![9, 9, 9]),
            delta: StateDelta::from(delta_bytes.clone()),
        };

        let response = dispatch_update_query_e2e(
            &mut handler,
            &send_halve,
            key,
            data,
            RelatedContracts::default(),
        )
        .await;

        match response {
            ContractHandlerEvent::UpdateResponse { new_value, .. } => {
                let stored = new_value.expect(
                    "RelatedStateAndDelta must reach the executor and apply the \
                     delta — an Err here (or a panic) means the dispatch arm \
                     regressed to rejecting/unreachable!() the variant",
                );
                // The mock concatenates the delta onto the seed; the result must
                // therefore contain the delta bytes as a suffix, confirming the
                // delta (not the related state) drove the `key` update.
                assert!(
                    stored.as_ref().ends_with(&delta_bytes),
                    "stored state {:?} must end with the delta bytes {:?}, \
                     proving the delta arm of RelatedStateAndDelta was used",
                    stored.as_ref(),
                    delta_bytes
                );
            }
            other => panic!("expected UpdateResponse, got {other}"),
        }
    }

    /// The `RelatedState` and `RelatedDelta` variants carry a payload only for
    /// a *related* contract, with no main-contract state/delta. They used to
    /// hit `unreachable!()`; the fix returns a structured
    /// `UpdateResponse { new_value: Err, state_changed: false }`. This test
    /// drives both through dispatch end-to-end and asserts the structured
    /// rejection (no panic, error returned via the channel, no state change).
    ///
    /// The unknown-`_` arm cannot be exercised from test code: `UpdateData` is
    /// `#[non_exhaustive]` *outside* its defining crate, but within freenet-core
    /// every existing variant is matched explicitly, so there is no constructible
    /// value that reaches the `_` arm. It remains as defensive handling for a
    /// future stdlib variant; the two reachable rejection variants are covered
    /// here.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_query_rejection_arms_return_structured_error_e2e() {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MemoryContractHandler::new(
            rcv_halve,
            None,
            "update_query_rejection_arms_return_structured_error",
        )
        .await;

        let contract = executor::mock_runtime::test::create_test_contract(b"reject_e2e");
        let key = contract.key();
        let related_id = *executor::mock_runtime::test::create_test_contract(b"reject_related")
            .key()
            .id();

        // Seed so a *correct* main-contract update would succeed — this rules
        // out "rejected because the contract was missing" and isolates the
        // rejection to the variant itself.
        seed_contract_state(
            &mut handler,
            &send_halve,
            contract,
            WrappedState::new(vec![7, 7, 7]),
        )
        .await;

        let rejection_variants = [
            UpdateData::RelatedState {
                related_to: related_id,
                state: freenet_stdlib::prelude::State::from(vec![1, 1]),
            },
            UpdateData::RelatedDelta {
                related_to: related_id,
                delta: StateDelta::from(vec![2, 2]),
            },
        ];

        for data in rejection_variants {
            let label = format!("{data:?}");
            let response = dispatch_update_query_e2e(
                &mut handler,
                &send_halve,
                key,
                data,
                RelatedContracts::default(),
            )
            .await;

            match response {
                ContractHandlerEvent::UpdateResponse {
                    new_value,
                    state_changed,
                } => {
                    assert!(
                        new_value.is_err(),
                        "{label} must be rejected with a structured error, \
                         not applied as an update"
                    );
                    assert!(
                        !state_changed,
                        "{label} rejection must report state_changed = false"
                    );
                }
                other => panic!("expected UpdateResponse for {label}, got {other}"),
            }
        }
    }

    /// Anti-rot pin for #4917: every TERMINAL admission rejection in
    /// `push_with_background_eviction` must record itself.
    ///
    /// The counter deliberately does not live in `try_push`, because a
    /// capacity failure there is often recovered by shedding Background and
    /// retrying — counting it would report a client-visible reject for an
    /// operation that succeeded. That correctness depends on the terminal arms
    /// remembering to call `record_terminal_rejection`, so pin it: a new
    /// terminal path that forgets would silently under-report queue-full
    /// failures on the dashboard.
    #[test]
    fn terminal_rejection_paths_record_the_rejection() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/contract.rs");
        let source = std::fs::read_to_string(&path).expect("read own source");
        let start = source
            .find("async fn push_with_background_eviction")
            .expect("push_with_background_eviction must exist");
        let rest = &source[start..];
        let end = rest
            .find("\n/// ")
            .map(|o| start + o)
            .unwrap_or(source.len());
        let body = &source[start..end];

        let records = body.matches("record_terminal_rejection(").count();
        assert_eq!(
            records, 2,
            "expected exactly two terminal rejection sites (eviction retry \
             exhausted, and eviction-cannot-help), found {records}. If you \
             added a terminal path, record the rejection there too; if you \
             removed one, update this pin deliberately. See #4917."
        );

        // The shed loop also calls send_queue_full_response, for Background
        // work that is re-emitted on its next cycle. That is a shed, not an
        // admission rejection, and must NOT be counted as one.
        let shed_loop = body
            .find("for shed in evicted {")
            .expect("the Background shed loop must exist");
        let shed_end = body[shed_loop..]
            .find('}')
            .map(|o| shed_loop + o)
            .expect("shed loop must close");
        assert!(
            !body[shed_loop..shed_end].contains("record_terminal_rejection"),
            "a shed Background event is not an admission rejection; counting \
             it would inflate the client-visible failure count (#4917)"
        );
    }
}

// ============================================================================
// Head-of-line blocking regression tests (issue #4391)
// ============================================================================
//
// The serial `contract_handling` loop used to await a PUT/UPDATE's related-
// contract NETWORK fetch INLINE, pinning the loop for up to
// RELATED_FETCH_TIMEOUT and blocking every queued event behind it — including
// local-store-hit GETs that need no network at all. These tests drive the REAL
// `contract_handling` loop and assert the fix off-loads that wait so unrelated
// work keeps draining.
/// Source-pin helpers shared with pins in OTHER modules (#5542 M1).
///
/// Declared here, AFTER `mod tests`, on purpose: everything before that anchor
/// is what `tests::production_code` hands to a scrape, and a helper living
/// inside that slice would add its own text to every pin's haystack.
#[cfg(test)]
pub(crate) mod source_pin_util {
    /// See [`super::tests::strip_comments`]. Re-exported so a pin in another
    /// module gets the same comment stripping rather than a third copy of it —
    /// the copies are what drift.
    pub(crate) fn strip_comments(src: &str) -> String {
        super::tests::strip_comments(src)
    }

    /// See [`super::tests::strip_comments_and_literals`].
    pub(crate) fn strip_comments_and_literals(src: &str) -> String {
        super::tests::strip_comments_and_literals(src)
    }
}

/// The related-fetch reserve is for the node's own client: a deferral takes
/// the `Local` class only when the event being handled came off the
/// `ClientLocal` lane, and every other event is `Unattributed`.
#[cfg(test)]
mod related_fetch_class_tests {
    use super::*;
    use related_fetch::FetchClass;

    fn ctx() -> DeferralCtx {
        let (resume_tx, _resume_rx) = tokio::sync::mpsc::unbounded_channel();
        let (export_tx, _export_rx) = tokio::sync::mpsc::unbounded_channel();
        DeferralCtx::new(resume_tx, export_tx)
    }

    #[test]
    fn only_a_client_lane_event_may_use_the_reserve() {
        let mut deferral = ctx();
        assert_eq!(deferral.fetch_class(), FetchClass::Unattributed);
        deferral.event_is_client_local = true;
        assert_eq!(deferral.fetch_class(), FetchClass::Local);
    }

    /// The loop sets the mark from the lane the event was served from, as a
    /// statement of its own, before it handles the event.
    ///
    /// FALSIFY: set the mark to `true`, or remove the statement.
    #[test]
    fn the_loop_marks_each_event_by_the_lane_it_came_from() {
        let src = include_str!("contract.rs");
        let code = tests::strip_comments(src);
        let squashed: String = code.chars().filter(|c| !c.is_whitespace()).collect();
        let marked = concat!(
            "deferral_ctx.event_is_client_local=",
            "fair_queue.last_popped_priority()==Some(fair_queue::Priority::ClientLocal);",
            "handle_contract_event("
        );
        assert_eq!(
            squashed.matches(marked).count(),
            1,
            "the loop marks the event, then handles it"
        );
    }
}

#[cfg(test)]
#[allow(clippy::wildcard_enum_match_arm)]
// These tests intentionally discard `JoinHandle`/`timeout` results in cleanup
// paths (the assertions that matter run before cleanup).
#[allow(clippy::let_underscore_must_use)]
mod hol_4391_tests {
    use super::*;
    use crate::config::GlobalExecutor;
    use crate::contract::executor::mock_wasm_runtime::{ScriptedRun, ValidateOverride};
    use std::sync::Arc;
    use std::time::Duration;

    /// Serializes these tests: `OFF_LOOP_FETCH_OVERRIDE` is a process-global
    /// hook, so two of these tests running concurrently would clobber each
    /// other's stub. Each test holds this guard for its duration. An
    /// async-aware mutex so the guard can be held across the tests' `.await`s.
    static TEST_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// RAII wrapper around `set_off_loop_fetch_override`: installs a stub on
    /// construction and clears it on `Drop`, so a panicking test can't leak a
    /// stale stub into the next test even though they share the process-global
    /// hook. (#4391 SF#5.)
    struct OverrideGuard;
    impl OverrideGuard {
        fn install(stub: OffLoopFetchStub) -> Self {
            // THE MARGIN IS CHECKED HERE, not asserted in a comment somewhere
            // else. `within_fetch_allowance` increments a process-global
            // refusal counter, and
            // `an_oversized_related_fetch_is_refused_and_counted` asserts on
            // that counter EXACTLY. Its `#[serial_test::serial]` attribute is
            // not what makes that safe: these tests serialise among themselves
            // through `TEST_GUARD`, a different mechanism, so they can run
            // alongside it. What makes it safe is that no stub here returns a
            // state big enough to take the refusal branch.
            //
            // That was a fact about the tests that happened to exist. Wrapping
            // every stub installed THROUGH THIS GUARD makes it a fact about
            // those, including the ones nobody has written. Tests that call
            // `set_off_loop_fetch_override` directly bypass it, so a new test
            // should install through here. It fails the test that made the
            // mistake: an oversized stub records the reason, and `Drop` below
            // panics with it in that test's own thread. It does not panic
            // HERE, because this closure runs inside the spawned off-loop task,
            // where a panic is absorbed by the task and surfaces only as a
            // synthesized upsert failure, which a test expecting failure would
            // read as a pass.
            //
            // The check is on the SUM per call, because that is what
            // `within_fetch_allowance` refuses on: two states each under the
            // floor can still take the refusal branch together.
            //
            // For scale: every stub today returns seven bytes against a floor
            // allowance of 512 KiB, so this is not load-bearing now. It is here
            // for the test that is not written yet.
            let floor = delegate_park::min_upsert_fetch_allowance();
            // A violation left by an earlier test's still-running task must
            // not be blamed on this one.
            STUB_OVER_FLOOR
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            let checked: OffLoopFetchStub = Arc::new(move |missing| {
                let inner = stub(missing);
                Box::pin(async move {
                    let out = inner.await;
                    if let Ok(states) = &out {
                        let total: delegate_park::ByteCount = states
                            .iter()
                            .map(|(_, state)| delegate_park::ByteCount::new(state.as_ref().len()))
                            .sum();
                        if total > floor {
                            let reason = format!(
                                "off-loop fetch stub returned {total} bytes for {} \
                                 contract(s), over the floor per-fetch allowance of \
                                 {floor}. That reaches the refusal branch of \
                                 `within_fetch_allowance`, which increments the \
                                 process-global REFUSED_OVERSIZED_FETCHES and breaks \
                                 `an_oversized_related_fetch_is_refused_and_counted`'s \
                                 exact-equality assertion intermittently. Either shrink \
                                 the stub, or join that test's \
                                 `#[serial_test::serial(oversized_fetch_counter)]` group \
                                 and say why",
                                states.len()
                            );
                            STUB_OVER_FLOOR
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get_or_insert(reason);
                        }
                    }
                    out
                })
            });
            set_off_loop_fetch_override(Some(checked));
            OverrideGuard
        }
    }
    impl Drop for OverrideGuard {
        fn drop(&mut self) {
            set_off_loop_fetch_override(None);
            let violation = STUB_OVER_FLOOR
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(reason) = violation
                && !std::thread::panicking()
            {
                panic!("{reason}");
            }
        }
    }

    /// The first oversized-stub violation seen while an `OverrideGuard` is
    /// installed, reported by its `Drop` on the test's own thread. Tests that
    /// install a stub serialise on `TEST_GUARD`, so one slot is enough.
    static STUB_OVER_FLOOR: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

    fn make_contract(code_bytes: &[u8]) -> ContractContainer {
        let code = ContractCode::from(code_bytes.to_vec());
        let params = Parameters::from(vec![]);
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(code),
            params,
        )))
    }

    /// Build a handler over a `MockWasmRuntime` executor (no `op_manager`), with
    /// the given per-contract validate overrides installed, plus the sender
    /// halve used to drive it.
    async fn build_handler(
        overrides: Vec<(ContractInstanceId, ValidateOverride)>,
    ) -> (
        MockWasmContractHandler,
        handler::ContractHandlerChannel<handler::SenderHalve>,
    ) {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(rcv_halve, None, "hol_4391").await;
        for (id, ov) in overrides {
            handler.runtime_mut().validate_overrides.insert(id, ov);
        }
        (handler, send_halve)
    }

    /// PUT a contract with no related dependencies (a plain local store).
    async fn put_local(
        send: &handler::ContractHandlerChannel<handler::SenderHalve>,
        contract: ContractContainer,
        state: WrappedState,
    ) -> ContractHandlerEvent {
        send.send_to_handler(ContractHandlerEvent::PutQuery {
            key: contract.key(),
            state,
            related_contracts: RelatedContracts::default(),
            contract: Some(contract),
            origin: crate::contract::PutOrigin::LocalClient,
        })
        .await
        .expect("PUT must respond")
    }

    /// The core regression: a PUT whose related fetch hangs must NOT block a
    /// subsequent local-store-hit GET on the serial loop. Before the fix the
    /// GET would wait the full related-fetch timeout; after the fix the fetch
    /// is off-loaded and the GET returns promptly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deferred_related_fetch_does_not_block_local_get() {
        let _guard = TEST_GUARD.lock().await;
        // Contract A requests related contract B (which is never local). The
        // off-loop fetch hangs until we release `gate`, simulating a slow /
        // unavailable network GET.
        let contract_a = make_contract(b"hol_a_blocking");
        let key_a = contract_a.key();
        let id_b = *make_contract(b"hol_b_missing").key().id();

        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        // Off-loop fetch hangs on this gate, then reports B as missing so A
        // ultimately fails with MissingRelated (we only care that it does NOT
        // block the loop while it hangs).
        let gate = Arc::new(tokio::sync::Notify::new());
        let gate_for_stub = gate.clone();
        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            let gate = gate_for_stub.clone();
            Box::pin(async move {
                gate.notified().await;
                Err(ExecutorError::missing_related(missing[0]))
            })
        })));

        // Seed a locally-stored contract C (no related, plain local store).
        let contract_c = make_contract(b"hol_c_cached");
        let key_c = contract_c.key();

        // Share the sender across the test task and the background PUT task
        // (the channel itself is not `Clone`).
        let send = Arc::new(send);

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Store C so a later GET for it is a pure local-store hit.
        let put_c = put_local(
            send.as_ref(),
            contract_c,
            WrappedState::new(b"c_state".to_vec()),
        )
        .await;
        assert!(
            matches!(
                put_c,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "seed PUT for C must succeed, got {put_c}"
        );

        // Fire the related-needing PUT for A on a background task: it will defer
        // (off-loop fetch hangs on the gate) and not respond until we release it.
        let send_a = send.clone();
        let a_state = WrappedState::new(b"a_state".to_vec());
        let a_task: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move {
                send_a
                    .send_to_handler(ContractHandlerEvent::PutQuery {
                        key: key_a,
                        state: a_state,
                        related_contracts: RelatedContracts::default(),
                        contract: Some(contract_a),
                        origin: crate::contract::PutOrigin::LocalClient,
                    })
                    .await
            });

        // Give the loop a beat to pick up A's PUT and enter the deferral path.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // The crux: a local-store-hit GET for C must complete PROMPTLY while
        // A's fetch is still hanging. Before the fix this would block on A's
        // inline network wait. Use a tight timeout — well under the deferred
        // fetch timeout — so a regression (inline blocking) fails the test.
        let get_c = tokio::time::timeout(
            Duration::from_secs(2),
            send.send_to_handler(ContractHandlerEvent::GetQuery {
                instance_id: *key_c.id(),
                return_contract_code: false,
            }),
        )
        .await
        .expect("GET for cached C must NOT block behind A's deferred network fetch (#4391)")
        .expect("GET for C must respond");

        match get_c {
            ContractHandlerEvent::GetResponse { response, .. } => {
                let store = response.expect("GET for C must succeed");
                assert_eq!(
                    store.state.expect("C has state").as_ref(),
                    b"c_state",
                    "GET must return C's stored state"
                );
            }
            other => panic!("expected GetResponse for C, got {other}"),
        }

        // Release the gate: A's deferred fetch reports B missing, so A's PUT
        // resolves (with a MissingRelated error) and its client is answered.
        gate.notify_one();
        let a_resp = tokio::time::timeout(Duration::from_secs(5), a_task)
            .await
            .expect("A's PUT must eventually resolve after the fetch completes")
            .expect("A task join")
            .expect("A's PUT must respond");
        match a_resp {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                assert!(
                    new_value.is_err(),
                    "A's PUT must surface MissingRelated once the off-loop fetch fails"
                );
            }
            other => panic!("expected PutResponse for A, got {other}"),
        }

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    /// The OFF-LOOP related fetch must not be cut shorter than the GET sub-op's
    /// own budget. The fetch runs in a spawned waiter (not on the serial loop),
    /// so a short cap no longer serves a "don't stall the loop" purpose; an
    /// inline-era 10s value prematurely failed slow-but-successful related GETs
    /// on lossy/cross-node paths — the exact #4391 / freenet-mail scenario.
    #[test]
    fn off_loop_related_fetch_budget_is_at_least_operation_ttl() {
        assert!(
            DEFERRED_RELATED_FETCH_TIMEOUT >= crate::config::OPERATION_TTL,
            "off-loop related-fetch budget {:?} must be >= GET OPERATION_TTL {:?} \
             so a slow-but-successful related GET is not failed prematurely (#4391)",
            DEFERRED_RELATED_FETCH_TIMEOUT,
            crate::config::OPERATION_TTL,
        );
    }

    /// Round 5 (no FIFO block): TWO same-key PUTs can both defer CONCURRENTLY
    /// (the stash is keyed by unique `deferral_id`, not by contract key), and
    /// BOTH clients must receive their own response — neither responder is lost
    /// or evicted by the other. This is the headline behavior the per-contract
    /// FIFO deletion enables; the deleted machinery used to serialize same-key
    /// ops, which would have masked a lost-responder bug class. (#4391)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_same_key_deferrals_both_clients_answered() {
        let _guard = TEST_GUARD.lock().await;

        let key_seed = b"concurrent_a";
        let key_a = make_contract(key_seed).key();
        let id_b = *make_contract(b"concurrent_b").key().id();
        let b_state = WrappedState::new(b"concurrent_b_state".to_vec());

        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        // Off-loop fetch returns B's state, gated by a semaphore so BOTH PUTs
        // park before either resumes — two same-key deferrals live at once.
        // (A semaphore avoids the Notify registration race for two waiters.)
        let sem = Arc::new(tokio::sync::Semaphore::new(0));
        let sem_for_stub = sem.clone();
        let b_for_stub = b_state.clone();
        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            let sem = sem_for_stub.clone();
            let b = b_for_stub.clone();
            Box::pin(async move {
                let _permit = sem.acquire_owned().await.expect("sem open");
                Ok(vec![(missing[0], b.clone())])
            })
        })));

        let send = Arc::new(send);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Fire TWO same-key PUTs; each defers and parks its own responder.
        let send1 = send.clone();
        let contract1 = make_contract(key_seed);
        let put1 = GlobalExecutor::spawn(async move {
            send1
                .send_to_handler(ContractHandlerEvent::PutQuery {
                    key: contract1.key(),
                    state: WrappedState::new(b"a_state_1".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    contract: Some(contract1),
                    origin: crate::contract::PutOrigin::LocalClient,
                })
                .await
        });
        let send2 = send.clone();
        let contract2 = make_contract(key_seed);
        let put2 = GlobalExecutor::spawn(async move {
            send2
                .send_to_handler(ContractHandlerEvent::PutQuery {
                    key: contract2.key(),
                    state: WrappedState::new(b"a_state_2".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    contract: Some(contract2),
                    origin: crate::contract::PutOrigin::LocalClient,
                })
                .await
        });

        // Let the loop pick up both PUTs and enter the deferral path for each.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Release BOTH parked fetches at once.
        sem.add_permits(2);

        // BOTH clients must be answered (neither responder lost) — the core
        // invariant of deferral_id-keyed stashing. (We assert each gets a
        // PutResponse, not a specific Ok/Err, so the test is robust to the
        // mock's merge semantics; the lost-responder failure class would show
        // up as one of these hanging.)
        let r1 = tokio::time::timeout(Duration::from_secs(5), put1)
            .await
            .expect("put1 must not hang")
            .expect("put1 join")
            .expect("put1 responds");
        let r2 = tokio::time::timeout(Duration::from_secs(5), put2)
            .await
            .expect("put2 must not hang")
            .expect("put2 join")
            .expect("put2 responds");
        assert!(
            matches!(r1, ContractHandlerEvent::PutResponse { .. }),
            "put1 client must get its own PutResponse, got {r1}"
        );
        assert!(
            matches!(r2, ContractHandlerEvent::PutResponse { .. }),
            "put2 client must get its own PutResponse, got {r2}"
        );

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    /// Round 5 (accepted reordering): a SAME-KEY GET issued while a PUT for that
    /// key is mid-deferral runs PROMPTLY — it is NOT held behind the deferring
    /// PUT. This is the intended behavior after the per-contract-FIFO machinery
    /// was removed: the GET observes the pre-PUT state (here: not-found, since
    /// the contract was never stored before the deferring PUT), while the PUT's
    /// own response is still delivered only on commit. The point of this test is
    /// the absence of holding — the GET must not wait for the gated fetch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn same_key_get_during_deferred_put_runs_promptly() {
        let _guard = TEST_GUARD.lock().await;

        // Contract A requests related B (never local); its off-loop fetch hangs
        // on the gate, so A's PUT stays mid-deferral.
        let contract_a = make_contract(b"reorder_a");
        let key_a = contract_a.key();
        let id_b = *make_contract(b"reorder_b").key().id();

        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        let gate = Arc::new(tokio::sync::Notify::new());
        let gate_for_stub = gate.clone();
        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            let gate = gate_for_stub.clone();
            Box::pin(async move {
                gate.notified().await;
                Err(ExecutorError::missing_related(missing[0]))
            })
        })));

        let send = Arc::new(send);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Fire A's related-needing PUT in the background: it defers and parks.
        let send_a = send.clone();
        let a_task: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move {
                send_a
                    .send_to_handler(ContractHandlerEvent::PutQuery {
                        key: key_a,
                        state: WrappedState::new(b"a_state".to_vec()),
                        related_contracts: RelatedContracts::default(),
                        contract: Some(contract_a),
                        origin: crate::contract::PutOrigin::LocalClient,
                    })
                    .await
            });

        // Let the loop pick up A's PUT and enter the deferral path.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // A SAME-KEY GET for A must resolve PROMPTLY (NOT held behind the gated
        // PUT). With no holding, it runs immediately and observes the pre-PUT
        // state — the contract isn't stored yet, so a not-found GetResponse.
        let get_a = tokio::time::timeout(
            Duration::from_secs(2),
            send.send_to_handler(ContractHandlerEvent::GetQuery {
                instance_id: *key_a.id(),
                return_contract_code: false,
            }),
        )
        .await
        .expect("same-key GET must NOT be held behind the deferring PUT (#4391 round 5)")
        .expect("GET for A must respond");
        match get_a {
            ContractHandlerEvent::GetResponse { .. } => {
                // Either a not-found response (contract not stored yet) — the
                // expected pre-PUT observation. We only assert it RAN promptly.
            }
            other => panic!("expected GetResponse for A, got {other}"),
        }

        // Release the gate so A's PUT resolves and its client is answered.
        gate.notify_one();
        let a_resp = tokio::time::timeout(Duration::from_secs(5), a_task)
            .await
            .expect("A's PUT must resolve after the fetch completes")
            .expect("A task join")
            .expect("A's PUT must respond");
        assert!(
            matches!(a_resp, ContractHandlerEvent::PutResponse { .. }),
            "A's PUT must still receive its own response on resume"
        );

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    /// A PUT relayed from a remote peer that needs related state this node does
    /// not hold is answered `MissingRelated` at once and never parked for an
    /// off-loop fetch; the same PUT from this node's own client IS deferred.
    ///
    /// The refusal is keyed on the event's provenance, not its scheduling
    /// priority: a GET cache write at the same `NetworkRelay` priority is
    /// deferred like a local client's PUT.
    ///
    /// FALSIFY: drop the `refuse_related_deferral` branch in
    /// `maybe_defer_upsert` (the relayed PUT is deferred and the off-loop
    /// fetch runs), or pass `priority == NetworkRelay` as the flag (the GET
    /// cache write is refused).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn relayed_put_needing_related_state_is_refused_not_deferred() {
        let _guard = TEST_GUARD.lock().await;
        for (origin, priority, deferred) in [
            (
                PutOrigin::RelayedPutStore,
                fair_queue::Priority::NetworkRelay,
                false,
            ),
            (
                PutOrigin::GetCacheWrite,
                fair_queue::Priority::NetworkRelay,
                true,
            ),
            (
                PutOrigin::LocalClient,
                fair_queue::Priority::ClientLocal,
                true,
            ),
        ] {
            let contract_a = make_contract(b"hol_relay_refuse_a");
            let key_a = contract_a.key();
            let id_b = *make_contract(b"hol_relay_refuse_b").key().id();
            let (handler, send) = build_handler(vec![(
                *key_a.id(),
                ValidateOverride::RequestRelated(vec![id_b]),
            )])
            .await;
            let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let runs_inner = runs.clone();
            set_off_loop_fetch_override(Some(Arc::new(move |_missing| {
                runs_inner.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move { Ok(Vec::new()) })
            })));
            let handle = GlobalExecutor::spawn(contract_handling(
                handler,
                crate::contract::user_input::AutoApprovePrompter,
            ));
            let resp = tokio::time::timeout(
                Duration::from_secs(5),
                send.send_to_handler_prioritized(
                    ContractHandlerEvent::PutQuery {
                        key: key_a,
                        state: WrappedState::new(b"a_state".to_vec()),
                        related_contracts: RelatedContracts::default(),
                        contract: Some(contract_a),
                        origin,
                    },
                    priority,
                ),
            )
            .await
            .expect("the PUT must be answered")
            .expect("PUT must respond");
            match resp {
                ContractHandlerEvent::PutResponse { new_value, .. } => {
                    let err = new_value.expect_err("related state is not held");
                    assert!(err.is_missing_related(), "{origin:?}: {err}");
                }
                other => panic!("expected PutResponse, got {other}"),
            }
            assert_eq!(
                runs.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(deferred),
                "{origin:?}: off-loop fetch runs unless the store is a relayed PUT's"
            );
            set_off_loop_fetch_override(None);
            handle.abort();
        }
    }

    /// A GET whose contract needs related state this node does not hold: the
    /// cache write the GET makes (`PutOrigin::GetCacheWrite`, sent at the
    /// default `NetworkRelay` priority) fetches the related contract through
    /// this node's own fetch and stores, so the GET succeeds.
    ///
    /// FALSIFY: refuse by priority (`NetworkRelay`) instead of by provenance
    /// (the cache write is answered `MissingRelated` and the GET fails).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn get_cache_write_needing_related_state_fetches_and_stores() {
        let _guard = TEST_GUARD.lock().await;
        let contract_a = make_contract(b"get_cache_related_a");
        let key_a = contract_a.key();
        let contract_b = make_contract(b"get_cache_related_b");
        let id_b = *contract_b.key().id();
        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;
        let b_stored = Arc::new(tokio::sync::Notify::new());
        let b_stored_inner = b_stored.clone();
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let runs_inner = runs.clone();
        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            let b_stored = b_stored_inner.clone();
            runs_inner.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                b_stored.notified().await;
                Ok(missing
                    .into_iter()
                    .map(|id| (id, WrappedState::new(b"fetched_b".to_vec())))
                    .collect())
            })
        })));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        let cache_write = send.send_to_handler_prioritized(
            ContractHandlerEvent::PutQuery {
                key: key_a,
                state: WrappedState::new(b"a_state".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(contract_a),
                origin: PutOrigin::GetCacheWrite,
            },
            fair_queue::Priority::NetworkRelay,
        );
        let store_b = async {
            put_local(&send, contract_b, WrappedState::new(b"fetched_b".to_vec())).await;
            b_stored.notify_one();
        };
        let (resp, _) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(cache_write, store_b)
        })
        .await
        .expect("the cache write must resume and respond");
        assert_eq!(
            runs.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the cache write must have fetched the related contract"
        );
        match resp.expect("the cache write must respond") {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                new_value.expect("the GET's cache write must succeed once B is fetched");
            }
            other => panic!("expected PutResponse, got {other}"),
        }
        set_off_loop_fetch_override(None);
        handle.abort();
    }

    async fn build_op_manager_for_gcw(
        id: &str,
    ) -> (
        Arc<crate::node::OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any + Send>,
    ) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::executor::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");

        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();

        let op_manager = Arc::new(
            crate::node::OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);

        let guards: Box<dyn std::any::Any + Send> =
            Box::new((ch_channel, wait_for_event, result_router_rx, task_monitor));
        (op_manager, notification_rx, guards)
    }

    fn drain_broadcasts_for(
        notifications: &mut crate::node::EventLoopNotificationsReceiver,
        target_key: ContractKey,
    ) -> Vec<WrappedState> {
        let mut out = Vec::new();
        let mut kept = Vec::new();
        while let Ok(ev) = notifications.notifications_receiver.try_recv() {
            match ev {
                Either::Right(crate::message::NodeEvent::BroadcastStateChange {
                    key,
                    new_state,
                    ..
                }) if key == target_key => {
                    out.push(new_state);
                }
                other => kept.push(other),
            }
        }
        let _ = kept;
        out
    }

    /// Fresh `PutOrigin::GetCacheWrite` installs store locally fetched GET state
    /// without triggering a network `BroadcastStateChange` (the network already
    /// holds that state), while still running local fan-out (subscribed
    /// delegates and WebSocket clients). Overwrites and CRDT merges of an
    /// already-hosted contract ALWAYS broadcast so downstream subscribers do not
    /// stay stuck on stale state. `LocalClient`, `RelayedPutStore`, and
    /// `UpdateAutoFetch` always broadcast.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn get_cache_write_suppresses_broadcast_while_preserving_local_fanout_and_merges() {
        use crate::contract::executor::mock_wasm_runtime::UpdateOverride;

        struct DelegateSubGuard {
            id: ContractInstanceId,
            delegate: DelegateKey,
        }
        impl Drop for DelegateSubGuard {
            fn drop(&mut self) {
                crate::wasm_runtime::delegate_subscriptions::unsubscribe(
                    &self.id,
                    &self.delegate,
                    crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
                );
            }
        }

        let (op_manager, mut notifications, _guards) =
            build_op_manager_for_gcw("gcw-suppress-broadcast").await;
        let (send, rcv, _) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv, Some(op_manager.clone()), "gcw_bcast").await;

        let contract_a = make_contract(b"gcw_suppress_contract_a");
        let key_a = contract_a.key();
        let contract_merge = make_contract(b"gcw_suppress_contract_merge");
        let key_merge = contract_merge.key();
        let contract_local = make_contract(b"gcw_suppress_contract_local");
        let key_local = contract_local.key();
        let contract_relayed = make_contract(b"gcw_suppress_contract_relayed");
        let key_relayed = contract_relayed.key();
        let contract_autofetch = make_contract(b"gcw_suppress_contract_autofetch");
        let key_autofetch = contract_autofetch.key();

        // Register a local delegate and a local WebSocket notifier on contract_a.
        let delegate = DelegateKey::new([0x41; 32], CodeHash::new([0x41; 32]));
        crate::wasm_runtime::delegate_subscriptions::subscribe(
            *key_a.id(),
            &delegate,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
        let _sub_guard = DelegateSubGuard {
            id: *key_a.id(),
            delegate: delegate.clone(),
        };
        let (delegate_tx, mut delegate_rx) = tokio::sync::mpsc::channel(8);
        handler.executor().set_delegate_notification_tx(delegate_tx);

        let (ws_tx, mut ws_rx) = tokio::sync::mpsc::channel(8);
        handler
            .executor()
            .register_contract_notifier(
                *key_a.id(),
                crate::client_events::ClientId::FIRST,
                ws_tx,
                None,
                None,
            )
            .expect("register WS notifier");

        // CRDT merge contract: concatenates current + incoming when distinct,
        // producing a synthesized state strictly different from incoming.
        handler.runtime_mut().update_overrides.insert(
            *key_merge.id(),
            UpdateOverride::MergeWith(|cur, inc| {
                if cur == inc {
                    cur.to_vec()
                } else {
                    let mut out = cur.to_vec();
                    out.extend_from_slice(inc);
                    out
                }
            }),
        );

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        async fn send_put(
            send: &handler::ContractHandlerChannel<handler::SenderHalve>,
            contract: ContractContainer,
            state: &[u8],
            origin: PutOrigin,
        ) -> WrappedState {
            let key = contract.key();
            let state = WrappedState::new(state.to_vec());
            let resp = send
                .send_to_handler(ContractHandlerEvent::PutQuery {
                    key,
                    state,
                    related_contracts: RelatedContracts::default(),
                    contract: Some(contract),
                    origin,
                })
                .await
                .expect("PUT must respond");
            match resp {
                ContractHandlerEvent::PutResponse { new_value, .. } => {
                    new_value.expect("PUT must succeed")
                }
                other => panic!("expected PutResponse, got {other}"),
            }
        }

        // 1. Fresh install via GetCacheWrite: no network broadcast, local legs still fire.
        send_put(
            &send,
            contract_a.clone(),
            b"gcw_v1",
            PutOrigin::GetCacheWrite,
        )
        .await;
        let bcasts_a1 = drain_broadcasts_for(&mut notifications, key_a);
        assert!(
            bcasts_a1.is_empty(),
            "fresh GetCacheWrite must NOT emit NodeEvent::BroadcastStateChange; got {}",
            bcasts_a1.len()
        );
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key_a.id())
                .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
            1,
            "fresh GetCacheWrite suppression must record SuppressedFreshInstallBroadcast"
        );
        let d_note = tokio::time::timeout(Duration::from_secs(2), delegate_rx.recv())
            .await
            .expect("delegate notification must arrive on GetCacheWrite install")
            .expect("delegate channel open");
        assert_eq!(d_note.new_state.as_ref().as_ref(), b"gcw_v1");
        let ws_note = tokio::time::timeout(Duration::from_secs(2), ws_rx.recv())
            .await
            .expect("WS notification must arrive on GetCacheWrite install")
            .expect("WS channel open");
        assert!(
            matches!(
                ws_note.as_result(),
                Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
                    freenet_stdlib::client_api::ContractResponse::UpdateNotification { .. }
                ))
            ),
            "expected WS UpdateNotification, got {ws_note:?}"
        );

        // 2. Stale overwrite via GetCacheWrite on an already-hosted contract:
        //    MUST broadcast so downstream subscribers do not stay stuck on stale
        //    state, AND local delegate still receives the update.
        send_put(
            &send,
            contract_a.clone(),
            b"gcw_v2",
            PutOrigin::GetCacheWrite,
        )
        .await;
        let bcasts_a2 = drain_broadcasts_for(&mut notifications, key_a);
        assert_eq!(
            bcasts_a2.len(),
            1,
            "GetCacheWrite overwrite of already-hosted contract MUST emit BroadcastStateChange"
        );
        assert_eq!(bcasts_a2[0].as_ref(), b"gcw_v2");
        let d_note2 = tokio::time::timeout(Duration::from_secs(2), delegate_rx.recv())
            .await
            .expect("delegate notification must arrive on GetCacheWrite overwrite")
            .expect("delegate channel open");
        assert_eq!(d_note2.new_state.as_ref().as_ref(), b"gcw_v2");

        // 3. CRDT merge synthesis via GetCacheWrite (updated_state != incoming): MUST broadcast.
        send_put(
            &send,
            contract_merge.clone(),
            b"local",
            PutOrigin::GetCacheWrite,
        )
        .await;
        assert!(
            drain_broadcasts_for(&mut notifications, key_merge).is_empty(),
            "initial GetCacheWrite on merge contract must not broadcast"
        );
        send_put(
            &send,
            contract_merge.clone(),
            b"+remote",
            PutOrigin::GetCacheWrite,
        )
        .await;
        let bcasts_merge = drain_broadcasts_for(&mut notifications, key_merge);
        assert_eq!(
            bcasts_merge.len(),
            1,
            "GetCacheWrite CRDT merge synthesizing updated_state != incoming MUST broadcast"
        );
        assert_eq!(bcasts_merge[0].as_ref(), b"local+remote");

        // 4. LocalClient PUT MUST broadcast.
        send_put(&send, contract_local, b"local_put", PutOrigin::LocalClient).await;
        let bcasts_local = drain_broadcasts_for(&mut notifications, key_local);
        assert_eq!(
            bcasts_local.len(),
            1,
            "LocalClient PUT must emit BroadcastStateChange"
        );

        // 5. RelayedPutStore PUT MUST broadcast.
        send_put(
            &send,
            contract_relayed,
            b"relayed_put",
            PutOrigin::RelayedPutStore,
        )
        .await;
        let bcasts_relayed = drain_broadcasts_for(&mut notifications, key_relayed);
        assert_eq!(
            bcasts_relayed.len(),
            1,
            "RelayedPutStore PUT must emit BroadcastStateChange"
        );

        // 6. UpdateAutoFetch PUT (fresh install from UPDATE auto-fetch) MUST broadcast.
        send_put(
            &send,
            contract_autofetch,
            b"autofetch_put",
            PutOrigin::UpdateAutoFetch,
        )
        .await;
        let bcasts_autofetch = drain_broadcasts_for(&mut notifications, key_autofetch);
        assert_eq!(
            bcasts_autofetch.len(),
            1,
            "UpdateAutoFetch PUT must emit BroadcastStateChange"
        );
        for k in [key_local, key_relayed, key_autofetch] {
            assert_eq!(
                op_manager
                    .update_propagation_stats
                    .events_for_test(k.id())
                    .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
                0,
                "Always-policy PUT must not record SuppressedFreshInstallBroadcast"
            );
        }

        handle.abort();
    }

    /// A `PutOrigin::GetCacheWrite` that defers for a missing related contract
    /// must preserve `UpsertBroadcastPolicy::SuppressFreshInstall` through
    /// `ResumePayload` / `DeferredResume` / `handle_deferred_resume`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deferred_get_cache_write_preserves_broadcast_suppression_across_resume() {
        let _guard = TEST_GUARD.lock().await;
        let (op_manager, mut notifications, _guards) =
            build_op_manager_for_gcw("gcw-deferred-resume").await;
        let contract_a = make_contract(b"gcw_defer_a");
        let key_a = contract_a.key();
        let contract_b = make_contract(b"gcw_defer_b");
        let key_b = contract_b.key();
        let id_b = *key_b.id();

        let (send, rcv, _) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv, Some(op_manager.clone()), "gcw_defer").await;
        handler
            .runtime_mut()
            .validate_overrides
            .insert(*key_a.id(), ValidateOverride::RequestRelated(vec![id_b]));

        let b_stored = Arc::new(tokio::sync::Notify::new());
        let b_stored_inner = b_stored.clone();
        let fetch_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch_count_inner = fetch_count.clone();
        let _override_guard = OverrideGuard::install(Arc::new(move |missing| {
            let b_stored = b_stored_inner.clone();
            let fetch_count = fetch_count_inner.clone();
            Box::pin(async move {
                fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                b_stored.notified().await;
                Ok(missing
                    .into_iter()
                    .map(|id| (id, WrappedState::new(b"fetched_b".to_vec())))
                    .collect())
            })
        }));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let cache_write = send.send_to_handler_prioritized(
            ContractHandlerEvent::PutQuery {
                key: key_a,
                state: WrappedState::new(b"a_state".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(contract_a),
                origin: PutOrigin::GetCacheWrite,
            },
            fair_queue::Priority::NetworkRelay,
        );
        let store_b = async {
            put_local(&send, contract_b, WrappedState::new(b"fetched_b".to_vec())).await;
            b_stored.notify_one();
        };

        let (resp, _) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(cache_write, store_b)
        })
        .await
        .expect("deferred GetCacheWrite must resume and respond");

        match resp.expect("deferred GetCacheWrite must respond") {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                new_value.expect("deferred GetCacheWrite must succeed");
            }
            other => panic!("expected PutResponse, got {other}"),
        }

        let mut saw_a = 0usize;
        let mut saw_b = 0usize;
        while let Ok(ev) = notifications.notifications_receiver.try_recv() {
            if let Either::Right(crate::message::NodeEvent::BroadcastStateChange { key, .. }) = ev {
                if key == key_a {
                    saw_a += 1;
                } else if key == key_b {
                    saw_b += 1;
                }
            }
        }
        assert_eq!(
            saw_b, 1,
            "LocalClient store of B must emit BroadcastStateChange"
        );
        assert_eq!(
            fetch_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "off-loop related-contract fetch must have actually deferred and resumed"
        );
        assert_eq!(
            saw_a, 0,
            "deferred GetCacheWrite of A must NOT emit BroadcastStateChange after resume"
        );
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key_a.id())
                .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
            1,
            "deferred GetCacheWrite suppression must record SuppressedFreshInstallBroadcast"
        );
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key_b.id())
                .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
            0
        );

        handle.abort();
    }

    /// Deferred PUTs with `UpsertBroadcastPolicy::Always` (`LocalClient` and
    /// `UpdateAutoFetch`) MUST still emit `BroadcastStateChange` after resuming
    /// from an off-loop related-contract fetch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deferred_always_policy_put_still_broadcasts_after_resume() {
        let _guard = TEST_GUARD.lock().await;
        for (idx, origin) in [PutOrigin::LocalClient, PutOrigin::UpdateAutoFetch]
            .into_iter()
            .enumerate()
        {
            let label = format!("gcw-deferred-always-{idx}");
            let (op_manager, mut notifications, _guards) = build_op_manager_for_gcw(&label).await;
            let contract_a = make_contract(format!("always_defer_a_{idx}").as_bytes());
            let key_a = contract_a.key();
            let contract_b = make_contract(format!("always_defer_b_{idx}").as_bytes());
            let key_b = contract_b.key();
            let id_b = *key_b.id();

            let (send, rcv, _) = handler::contract_handler_channel();
            let mut handler = MockWasmContractHandler::new_test(
                rcv,
                Some(op_manager.clone()),
                &format!("always_defer_{idx}"),
            )
            .await;
            handler
                .runtime_mut()
                .validate_overrides
                .insert(*key_a.id(), ValidateOverride::RequestRelated(vec![id_b]));

            let b_stored = Arc::new(tokio::sync::Notify::new());
            let b_stored_inner = b_stored.clone();
            let fetch_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let fetch_count_inner = fetch_count.clone();
            let _override_guard = OverrideGuard::install(Arc::new(move |missing| {
                let b_stored = b_stored_inner.clone();
                let fetch_count = fetch_count_inner.clone();
                Box::pin(async move {
                    fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    b_stored.notified().await;
                    Ok(missing
                        .into_iter()
                        .map(|id| (id, WrappedState::new(b"fetched_b".to_vec())))
                        .collect())
                })
            }));

            let handle = GlobalExecutor::spawn(contract_handling(
                handler,
                crate::contract::user_input::AutoApprovePrompter,
            ));

            let deferred_put = send.send_to_handler_prioritized(
                ContractHandlerEvent::PutQuery {
                    key: key_a,
                    state: WrappedState::new(b"a_state".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    contract: Some(contract_a),
                    origin,
                },
                fair_queue::Priority::NetworkRelay,
            );
            let store_b = async {
                put_local(&send, contract_b, WrappedState::new(b"fetched_b".to_vec())).await;
                b_stored.notify_one();
            };

            let (resp, _) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(deferred_put, store_b)
            })
            .await
            .expect("deferred Always-policy PUT must resume and respond");
            match resp.expect("deferred PUT response") {
                ContractHandlerEvent::PutResponse { new_value, .. } => {
                    new_value.expect("deferred Always-policy PUT must succeed");
                }
                other => panic!("expected PutResponse, got {other}"),
            }

            let mut saw_a = 0usize;
            while let Ok(ev) = notifications.notifications_receiver.try_recv() {
                if let Either::Right(crate::message::NodeEvent::BroadcastStateChange {
                    key, ..
                }) = ev
                {
                    if key == key_a {
                        saw_a += 1;
                    }
                }
            }
            assert_eq!(
                fetch_count.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "{origin:?}: must have deferred and resumed"
            );
            assert_eq!(
                saw_a, 1,
                "{origin:?}: deferred Always-policy PUT MUST emit BroadcastStateChange after resume"
            );
            assert_eq!(
                op_manager
                    .update_propagation_stats
                    .events_for_test(key_a.id())
                    .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
                0
            );
            handle.abort();
        }
    }

    /// A fresh `PutOrigin::GetCacheWrite` MUST still emit `BroadcastStateChange`
    /// whenever `ring.contract_in_use(&key)` is true at commit time (pre-existing
    /// downstream subscriber, pre-existing local client subscription, or a
    /// downstream subscriber arriving while a deferred `GetCacheWrite` is suspended).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn get_cache_write_broadcasts_when_contract_in_use_including_deferred_race() {
        let _guard = TEST_GUARD.lock().await;
        let (op_manager, mut notifications, _guards) =
            build_op_manager_for_gcw("gcw-in-use-race").await;

        let contract_sub = make_contract(b"gcw_in_use_downstream");
        let key_sub = contract_sub.key();
        let contract_cli = make_contract(b"gcw_in_use_client");
        let key_cli = contract_cli.key();
        let contract_race = make_contract(b"gcw_in_use_race_a");
        let key_race = contract_race.key();
        let contract_b = make_contract(b"gcw_in_use_race_b");
        let id_b = *contract_b.key().id();

        let (send, rcv, _) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv, Some(op_manager.clone()), "gcw_in_use").await;
        handler
            .runtime_mut()
            .validate_overrides
            .insert(*key_race.id(), ValidateOverride::RequestRelated(vec![id_b]));

        // Register a pre-existing downstream subscriber for contract_sub and a
        // pre-existing local client subscription for contract_cli.
        let peer_sub = crate::ring::PeerKey::from(
            crate::transport::TransportPublicKey::from_bytes([0x51; 32]),
        );
        let _ = op_manager
            .ring
            .add_downstream_subscriber(&key_sub, peer_sub);
        let _ = op_manager
            .ring
            .add_client_subscription(key_cli.id(), crate::client_events::ClientId::FIRST);

        let fetch_entered = Arc::new(tokio::sync::Notify::new());
        let fetch_entered_inner = fetch_entered.clone();
        let allow_resume = Arc::new(tokio::sync::Notify::new());
        let allow_resume_inner = allow_resume.clone();
        let _override_guard = OverrideGuard::install(Arc::new(move |missing| {
            let fetch_entered = fetch_entered_inner.clone();
            let allow_resume = allow_resume_inner.clone();
            Box::pin(async move {
                fetch_entered.notify_one();
                allow_resume.notified().await;
                Ok(missing
                    .into_iter()
                    .map(|id| (id, WrappedState::new(b"fetched_b".to_vec())))
                    .collect())
            })
        }));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let send_gcw = |c: ContractContainer, bytes: &[u8]| {
            let send = &send;
            let key = c.key();
            let state = WrappedState::new(bytes.to_vec());
            async move {
                let resp = send
                    .send_to_handler_prioritized(
                        ContractHandlerEvent::PutQuery {
                            key,
                            state,
                            related_contracts: RelatedContracts::default(),
                            contract: Some(c),
                            origin: PutOrigin::GetCacheWrite,
                        },
                        fair_queue::Priority::NetworkRelay,
                    )
                    .await
                    .expect("GCW PutQuery response");
                match resp {
                    ContractHandlerEvent::PutResponse { new_value, .. } => {
                        new_value.expect("GCW PutResponse ok");
                    }
                    other => panic!("expected PutResponse, got {other}"),
                }
            }
        };

        let count_broadcasts = |rx: &mut crate::node::EventLoopNotificationsReceiver,
                                target: ContractKey| {
            let mut n = 0usize;
            while let Ok(ev) = rx.notifications_receiver.try_recv() {
                if let Either::Right(crate::message::NodeEvent::BroadcastStateChange {
                    key, ..
                }) = ev
                {
                    if key == target {
                        n += 1;
                    }
                }
            }
            n
        };

        // 1. Pre-existing downstream subscriber => MUST broadcast.
        send_gcw(contract_sub, b"sub_state").await;
        assert_eq!(
            count_broadcasts(&mut notifications, key_sub),
            1,
            "fresh GetCacheWrite with downstream subscriber MUST emit BroadcastStateChange"
        );
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key_sub.id())
                .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
            0
        );

        // 2. Pre-existing local client subscription => MUST broadcast.
        send_gcw(contract_cli, b"cli_state").await;
        assert_eq!(
            count_broadcasts(&mut notifications, key_cli),
            1,
            "fresh GetCacheWrite with local client subscription MUST emit BroadcastStateChange"
        );
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key_cli.id())
                .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
            0
        );

        // 3. Deferred race: contract_race starts NOT in_use, defers for related B;
        //    while suspended, a downstream subscriber attaches; on resume it MUST broadcast.
        assert!(!op_manager.ring.contract_in_use(&key_race));
        let race_put = send_gcw(contract_race, b"race_state");
        let race_driver = async {
            fetch_entered.notified().await;
            let peer_race = crate::ring::PeerKey::from(
                crate::transport::TransportPublicKey::from_bytes([0x52; 32]),
            );
            let _ = op_manager
                .ring
                .add_downstream_subscriber(&key_race, peer_race);
            put_local(&send, contract_b, WrappedState::new(b"fetched_b".to_vec())).await;
            allow_resume.notify_one();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(race_put, race_driver)
        })
        .await
        .expect("raced deferred GetCacheWrite must complete");

        assert_eq!(
            count_broadcasts(&mut notifications, key_race),
            1,
            "downstream subscriber arriving before deferred GetCacheWrite commits MUST trigger BroadcastStateChange"
        );
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key_race.id())
                .get(crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast),
            0
        );

        handle.abort();
    }

    /// Happy path: a deferred PUT whose off-loop fetch SUCCEEDS resumes and
    /// stores the contract, answering the original client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deferred_related_fetch_success_resumes_and_completes() {
        let _guard = TEST_GUARD.lock().await;
        let contract_a = make_contract(b"hol_resume_a");
        let key_a = contract_a.key();
        let contract_b = make_contract(b"hol_resume_b");
        let id_b = *contract_b.key().id();

        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        // The off-loop fetch is a sub-operation GET, which stores B before it
        // answers; validation on resume reads B from the store. The stub
        // waits until the test has stored B to model that ordering.
        let b_stored = Arc::new(tokio::sync::Notify::new());
        let b_stored_inner = b_stored.clone();
        let off_loop_runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let off_loop_runs_inner = off_loop_runs.clone();
        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            let b_stored = b_stored_inner.clone();
            off_loop_runs_inner.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                b_stored.notified().await;
                Ok(missing
                    .into_iter()
                    .map(|id| (id, WrappedState::new(b"fetched_b".to_vec())))
                    .collect())
            })
        })));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // A is deferred, so the loop is free: store B the way the GET would.
        let put_a = send.send_to_handler_prioritized(
            ContractHandlerEvent::PutQuery {
                key: key_a,
                state: WrappedState::new(b"a_state".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(contract_a),
                origin: crate::contract::PutOrigin::LocalClient,
            },
            fair_queue::Priority::ClientLocal,
        );
        let store_b = async {
            put_local(&send, contract_b, WrappedState::new(b"fetched_b".to_vec())).await;
            b_stored.notify_one();
        };
        let (resp, _) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(put_a, store_b)
        })
        .await
        .expect("deferred PUT must resume and respond");
        let resp = resp.expect("PUT must respond");

        assert_eq!(
            off_loop_runs.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the PUT must have been deferred to the off-loop fetch, or this test \
             checks nothing about the deferral"
        );
        match resp {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                new_value.expect("deferred PUT must succeed once B is stored off-loop");
            }
            other => panic!("expected PutResponse, got {other}"),
        }

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    /// Failure path: a deferred PUT whose off-loop fetch FAILS surfaces
    /// MissingRelated to the client (and does not hang or defer again).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deferred_related_fetch_failure_surfaces_missing_related() {
        let _guard = TEST_GUARD.lock().await;
        let contract_a = make_contract(b"hol_fail_a");
        let key_a = contract_a.key();
        let id_b = *make_contract(b"hol_fail_b").key().id();

        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            Box::pin(async move { Err(ExecutorError::missing_related(missing[0])) })
        })));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(ContractHandlerEvent::PutQuery {
                key: key_a,
                state: WrappedState::new(b"a_state".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(contract_a),
                origin: crate::contract::PutOrigin::LocalClient,
            }),
        )
        .await
        .expect("deferred PUT must resolve (not hang) when the fetch fails")
        .expect("PUT must respond");

        match resp {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                assert!(
                    new_value.is_err(),
                    "a failed off-loop fetch must surface an error to the client"
                );
            }
            other => panic!("expected PutResponse, got {other}"),
        }

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    /// A PUT whose related contract IS already local must NOT defer — it
    /// behaves exactly as before (no off-loop fetch invoked). We prove this by
    /// installing an override that PANICS if called, then PUTting a contract
    /// whose only related dependency was stored locally first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn all_related_local_does_not_defer() {
        let _guard = TEST_GUARD.lock().await;
        // B is stored locally first, then A requests B — validation must
        // resolve B from the local store and never reach the off-loop fetch.
        let contract_b = make_contract(b"hol_local_b");
        let key_b = contract_b.key();
        let contract_a = make_contract(b"hol_local_a");
        let key_a = contract_a.key();

        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![*key_b.id()]),
        )])
        .await;

        // Override panics if the off-loop fetch is ever invoked — proving the
        // all-local path never defers.
        set_off_loop_fetch_override(Some(Arc::new(|_missing| {
            Box::pin(async move {
                panic!("off-loop fetch must NOT be invoked when all related contracts are local");
            })
        })));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Store B locally so A's RequestRelated([B]) resolves without network.
        let put_b = put_local(&send, contract_b, WrappedState::new(b"b_state".to_vec())).await;
        assert!(
            matches!(
                put_b,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "seed PUT for B must succeed, got {put_b}"
        );

        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(ContractHandlerEvent::PutQuery {
                key: key_a,
                state: WrappedState::new(b"a_state".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(contract_a),
                origin: crate::contract::PutOrigin::LocalClient,
            }),
        )
        .await
        .expect("local-resolvable PUT must complete inline")
        .expect("PUT must respond");

        match resp {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                new_value.expect("A must store successfully when B is already local");
            }
            other => panic!("expected PutResponse, got {other}"),
        }

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    /// One-deferral cap: a contract that requests a related contract on EVERY
    /// validate call (even after the first round's states are supplied) must
    /// surface MissingRelated after a single deferral — it must NOT spawn a
    /// second off-loop fetch or loop forever. We prove the off-loop fetch runs
    /// at most once by counting stub invocations.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn second_related_request_after_resume_does_not_defer_again() {
        let _guard = TEST_GUARD.lock().await;
        let contract_a = make_contract(b"hol_cap_a");
        let key_a = contract_a.key();
        let id_b = *make_contract(b"hol_cap_b").key().id();

        // AlwaysRequestRelated: returns RequestRelated([B]) on EVERY call, so
        // even after B is supplied on resume the contract asks again — the
        // depth>1 / one-deferral cap must kick in.
        let (handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::AlwaysRequestRelated(vec![id_b]),
        )])
        .await;

        // Count how many times the off-loop fetch is invoked. The cap requires
        // it be invoked AT MOST once (the first/only deferral); the resume must
        // not spawn a second fetch.
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_stub = calls.clone();
        set_off_loop_fetch_override(Some(Arc::new(move |missing| {
            calls_stub.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                Ok(missing
                    .into_iter()
                    .map(|id| (id, WrappedState::new(b"fetched".to_vec())))
                    .collect())
            })
        })));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler_prioritized(
                ContractHandlerEvent::PutQuery {
                    key: key_a,
                    state: WrappedState::new(b"a_state".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    contract: Some(contract_a),
                    origin: crate::contract::PutOrigin::LocalClient,
                },
                fair_queue::Priority::ClientLocal,
            ),
        )
        .await
        .expect("deferred-then-resumed PUT must resolve, not loop forever")
        .expect("PUT must respond");

        match resp {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                assert!(
                    new_value.is_err(),
                    "a contract that keeps requesting related contracts must be \
                     rejected after one deferral (depth=1 / one-deferral cap)"
                );
            }
            other => panic!("expected PutResponse, got {other}"),
        }

        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the off-loop fetch must run exactly once — the resume must NOT \
             defer again (#4391 one-deferral cap)"
        );

        set_off_loop_fetch_override(None);
        handle.abort();
    }

    // ========================================================================
    // SHOULD-FIX #5: UPDATE-path deferral, real off-loop fetch, cap, disconnect
    // ========================================================================

    /// An UPDATE whose `update_state` returns `requires(missing)` for a related
    /// contract not held locally must defer off-loop and, on success, resume and
    /// apply the merge — exercising the UPDATE response path through the loop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn update_path_deferral_resumes_and_applies() {
        use crate::contract::executor::mock_wasm_runtime::UpdateOverride;
        let _guard = TEST_GUARD.lock().await;

        let contract_k = make_contract(b"upd_defer_k");
        let key_k = contract_k.key();
        let id_b = *make_contract(b"upd_defer_related").key().id();

        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(rcv_halve, None, "upd_defer").await;
        handler
            .runtime_mut()
            .update_overrides
            .insert(*key_k.id(), UpdateOverride::RequiresRelated(vec![id_b]));
        let send = Arc::new(send_halve);

        let _override =
            OverrideGuard::install(Arc::new(move |missing: Vec<ContractInstanceId>| {
                Box::pin(async move {
                    Ok(missing
                        .into_iter()
                        .map(|id| (id, WrappedState::new(b"b_state".to_vec())))
                        .collect())
                })
            }));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Seed K's initial state (no override fires for a State PUT, only the
        // delta UPDATE triggers RequiresRelated).
        let put = put_local(send.as_ref(), contract_k, WrappedState::new(vec![0])).await;
        assert!(matches!(
            put,
            ContractHandlerEvent::PutResponse {
                new_value: Ok(_),
                ..
            }
        ));

        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(ContractHandlerEvent::UpdateQuery {
                key: key_k,
                data: freenet_stdlib::prelude::UpdateData::Delta(StateDelta::from(vec![1])).into(),
                related_contracts: RelatedContracts::default(),
            }),
        )
        .await
        .expect("deferred UPDATE must resume and respond")
        .expect("UPDATE responds");
        match resp {
            ContractHandlerEvent::UpdateResponse { new_value, .. } => {
                new_value.expect("UPDATE must succeed once B is supplied off-loop");
            }
            ContractHandlerEvent::UpdateNoChange { .. } => {}
            other => panic!("expected UpdateResponse, got {other}"),
        }

        handle.abort();
    }

    /// An UPDATE-path deferral whose off-loop fetch FAILS surfaces an
    /// UpdateResponse error (not a hang, not a PUT response).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn update_path_deferral_failure_surfaces_update_error() {
        use crate::contract::executor::mock_wasm_runtime::UpdateOverride;
        let _guard = TEST_GUARD.lock().await;

        let contract_k = make_contract(b"upd_fail_k");
        let key_k = contract_k.key();
        let id_b = *make_contract(b"upd_fail_related").key().id();

        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(rcv_halve, None, "upd_fail").await;
        handler
            .runtime_mut()
            .update_overrides
            .insert(*key_k.id(), UpdateOverride::RequiresRelated(vec![id_b]));
        let send = Arc::new(send_halve);

        let _override =
            OverrideGuard::install(Arc::new(move |missing: Vec<ContractInstanceId>| {
                Box::pin(async move { Err(ExecutorError::missing_related(missing[0])) })
            }));

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let put = put_local(send.as_ref(), contract_k, WrappedState::new(vec![0])).await;
        assert!(matches!(
            put,
            ContractHandlerEvent::PutResponse {
                new_value: Ok(_),
                ..
            }
        ));

        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(ContractHandlerEvent::UpdateQuery {
                key: key_k,
                data: freenet_stdlib::prelude::UpdateData::Delta(StateDelta::from(vec![1])).into(),
                related_contracts: RelatedContracts::default(),
            }),
        )
        .await
        .expect("deferred UPDATE must resolve (not hang) when the fetch fails")
        .expect("UPDATE responds");
        match resp {
            ContractHandlerEvent::UpdateResponse { new_value, .. } => {
                assert!(
                    new_value.is_err(),
                    "a failed off-loop fetch must surface an UpdateResponse error"
                );
            }
            other => panic!("expected UpdateResponse error, got {other}"),
        }

        handle.abort();
    }

    /// Unit-test the production `SubOpGetOutcome → Result` mapping that backs
    /// the REAL `fetch_related_off_loop` (the path the stubbed loop tests skip).
    /// `Found` → the fetched state; `NotFound`/`Infra` → `MissingRelated`. This
    /// is deterministic (no OpManager / network timing), covering the mapping
    /// without a flaky real-network harness. (#4391 SF#5.)
    #[test]
    fn off_loop_sub_op_outcome_mapping() {
        use crate::operations::get::op_ctx_task::SubOpGetOutcome;
        let found = SubOpGetOutcome::Found(crate::operations::get::GetResult::new(
            WrappedState::new(b"fetched".to_vec()),
            None,
        ));
        match related_fetch::outcome_state(found) {
            Some(state) => assert_eq!(state.as_ref(), b"fetched"),
            None => panic!("Found must map to the fetched state"),
        }

        let not_found = SubOpGetOutcome::NotFound("nope".to_string());
        assert!(
            related_fetch::outcome_state(not_found).is_none(),
            "NotFound must map to MissingRelated"
        );

        let infra = SubOpGetOutcome::Infra(crate::operations::OpError::UnexpectedOpState);
        assert!(
            related_fetch::outcome_state(infra).is_none(),
            "Infra must map to MissingRelated"
        );
    }

    /// A client that disconnects mid-deferral (drops its response receiver) must
    /// NOT leak the stashed responder or wedge the contract. Proven by: after the
    /// client drops, a fresh same-key op resolves promptly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn client_disconnect_during_deferral_does_not_wedge() {
        let _guard = TEST_GUARD.lock().await;

        let contract_k = make_contract(b"disc_k");
        let key_k = contract_k.key();
        let id_b = *make_contract(b"disc_related").key().id();

        let (handler, send) = build_handler(vec![(
            *key_k.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        // Off-loop fetch resolves quickly so the deferral completes shortly
        // after the client has gone away.
        let _override =
            OverrideGuard::install(Arc::new(move |missing: Vec<ContractInstanceId>| {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok(missing
                        .into_iter()
                        .map(|id| (id, WrappedState::new(b"b_state".to_vec())))
                        .collect())
                })
            }));

        let send = Arc::new(send);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Fire K's PUT with a SHORT client-side timeout so the client gives up
        // (drops its receiver) while the fetch is still in flight.
        let send_k = send.clone();
        let contract_k_owned = contract_k;
        let disconnect_task = GlobalExecutor::spawn(async move {
            let _ = tokio::time::timeout(
                Duration::from_millis(50),
                send_k.send_to_handler(ContractHandlerEvent::PutQuery {
                    key: key_k,
                    state: WrappedState::new(vec![9]),
                    related_contracts: RelatedContracts::default(),
                    contract: Some(contract_k_owned),
                    origin: crate::contract::PutOrigin::LocalClient,
                }),
            )
            .await;
            // On timeout, the future is dropped → response receiver dropped →
            // the client has "disconnected".
        });
        let _ = disconnect_task.await;

        // Let the deferral resume and discover the dropped responder.
        tokio::time::sleep(Duration::from_millis(400)).await;

        // A fresh same-key GET must resolve promptly — proving the disconnected
        // deferral didn't wedge the contract or leak its responder.
        let resp = tokio::time::timeout(
            DEFERRED_RELATED_FETCH_TIMEOUT + Duration::from_secs(2),
            send.send_to_handler(ContractHandlerEvent::GetQuery {
                instance_id: *key_k.id(),
                return_contract_code: false,
            }),
        )
        .await
        .expect("same-key op after a disconnected deferral must not hang")
        .expect("GET responds");
        assert!(
            matches!(resp, ContractHandlerEvent::GetResponse { .. }),
            "expected a GetResponse"
        );

        handle.abort();
    }

    /// The in-flight deferral cap is enforced: once `MAX_INFLIGHT_DEFERRALS`
    /// PUTs are deferred (gated open), the next related-needing PUT must FAIL
    /// FAST with MissingRelated rather than (a) deferring a 257th waiter or
    /// (b) falling back to an inline network fetch that would re-stall the loop.
    /// (#4391 MUST-FIX #2 boundary / SHOULD-FIX #4.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deferral_cap_fails_fast_with_missing_related() {
        let _guard = TEST_GUARD.lock().await;

        // All deferrals hang until `released` is set, so they stay in-flight,
        // saturating the cap. Poll the flag (release-all) so every parked stub
        // drains on cleanup, not just one.
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let released_stub = released.clone();
        let _override =
            OverrideGuard::install(Arc::new(move |missing: Vec<ContractInstanceId>| {
                let released = released_stub.clone();
                Box::pin(async move {
                    while !released.load(std::sync::atomic::Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(ExecutorError::missing_related(missing[0]))
                })
            }));

        // Build a handler whose contracts each request a distinct related id.
        // Use MAX_INFLIGHT_DEFERRALS distinct contracts to saturate the cap,
        // plus one more to probe the over-cap behavior.
        let n = MAX_INFLIGHT_DEFERRALS;
        let mut overrides = Vec::with_capacity(n + 1);
        let mut put_keys = Vec::with_capacity(n + 1);
        let mut put_contracts = Vec::with_capacity(n + 1);
        for i in 0..=n {
            let c = make_contract(format!("cap_{i}").as_bytes());
            let related = *make_contract(format!("cap_rel_{i}").as_bytes()).key().id();
            overrides.push((
                *c.key().id(),
                ValidateOverride::RequestRelated(vec![related]),
            ));
            put_keys.push(c.key());
            put_contracts.push(c);
        }

        let (handler, send) = build_handler(overrides).await;
        let send = Arc::new(send);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        // Fire the first N PUTs in the background; each defers and parks (gate
        // held), saturating the cap. We don't await them.
        let mut tasks = Vec::with_capacity(n);
        for i in 0..n {
            let send_i = send.clone();
            let key_i = put_keys[i];
            let contract_i = put_contracts[i].clone();
            tasks.push(GlobalExecutor::spawn(async move {
                let _ = send_i
                    .send_to_handler(ContractHandlerEvent::PutQuery {
                        key: key_i,
                        state: WrappedState::new(vec![i as u8]),
                        related_contracts: RelatedContracts::default(),
                        contract: Some(contract_i),
                        origin: crate::contract::PutOrigin::LocalClient,
                    })
                    .await;
            }));
        }

        // Wait until the cap is saturated (all N deferrals registered). Poll by
        // giving the loop time to process all N PUTs into deferrals.
        tokio::time::sleep(Duration::from_millis(800)).await;

        // The (N+1)th related-needing PUT must FAIL FAST: at capacity, the loop
        // surfaces MissingRelated immediately instead of deferring or doing an
        // inline fetch. It must respond well within the off-loop timeout
        // (which would apply if it had wrongly deferred behind the gate).
        let over = tokio::time::timeout(
            Duration::from_secs(3),
            send.send_to_handler(ContractHandlerEvent::PutQuery {
                key: put_keys[n],
                state: WrappedState::new(vec![0xFF]),
                related_contracts: RelatedContracts::default(),
                contract: Some(put_contracts[n].clone()),
                origin: crate::contract::PutOrigin::LocalClient,
            }),
        )
        .await
        .expect("over-cap PUT must FAIL FAST, not block behind the gated cap")
        .expect("over-cap PUT responds");
        match over {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                assert!(
                    new_value.is_err(),
                    "over-cap related-needing PUT must surface MissingRelated"
                );
            }
            other => panic!("expected PutResponse error at cap, got {other}"),
        }

        // Release all gated deferrals so the saturating PUTs drain, then clean up.
        released.store(true, std::sync::atomic::Ordering::SeqCst);
        for t in tasks {
            let _ = tokio::time::timeout(Duration::from_secs(10), t).await;
        }
        handle.abort();
    }

    // ========================================================================
    // ResumeGuard exactly-once delivery + off-loop fetch mapping (unit)
    // ========================================================================

    fn instance_id(seed: &[u8]) -> ContractInstanceId {
        *make_contract(seed).key().id()
    }

    /// Round-4 (unit): the `ResumeGuard` delivers a terminal MissingRelated
    /// resume when the off-loop waiter is DROPPED before sending (task
    /// cancelled / panicked). Driving that resume through `handle_deferred_resume`
    /// must answer the parked client with MissingRelated — the wedge-prevention
    /// comes from the drop-guard's exactly-once delivery.
    #[tokio::test]
    async fn dropped_waiter_guard_answers_client_missing_related() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DeferredResume>();
        // This test exercises the related-fetch resume path only; the export
        // resume channel is unused here.
        let (export_tx, _export_rx) = tokio::sync::mpsc::unbounded_channel::<ExportResume>();
        let mut ctx = DeferralCtx::new(tx.clone(), export_tx);
        let mut handler =
            MockWasmContractHandler::new_test(handler::contract_handler_channel().1, None, "drop")
                .await;

        let contract = make_contract(b"drop_guard_k");
        let key = contract.key();

        // Stash the client responder (as `maybe_defer_upsert` would) for an
        // in-flight deferral whose waiter is about to be dropped.
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        ctx.stashed
            .insert(7, StashedResponder::for_test(7, resp_tx));

        // Build the waiter's guard and DROP it WITHOUT calling `send` (simulating
        // the waiter task being cancelled/dropped before the fetch reports).
        {
            let guard = ResumeGuard::new(ResumePayload {
                resume_tx: tx,
                deferral_id: 7,
                key,
                update: Either::Left(WrappedState::new(vec![1])),
                related_contracts: RelatedContracts::default(),
                code: Some(contract),
                is_put: true,
                broadcast_policy: executor::UpsertBroadcastPolicy::Always,
            });
            drop(guard);
        }

        // The guard's Drop must have delivered exactly one terminal resume.
        let resume = rx.try_recv().expect("Drop must deliver one resume");
        assert_eq!(resume.deferral_id, 7);
        assert!(
            resume.fetched.is_err(),
            "dropped-waiter resume must carry a MissingRelated fetch error"
        );
        assert!(rx.try_recv().is_err(), "exactly one resume — no extra");

        // Process it on the loop: the parked client is answered with a PUT error.
        handle_deferred_resume(&mut handler, &mut ctx, resume)
            .await
            .expect("resume handled");
        assert!(
            !ctx.stashed.contains_key(&7),
            "the stashed responder must be consumed (no leak)"
        );

        let (_id, ev) = resp_rx.await.expect("client must be answered");
        match ev {
            ContractHandlerEvent::PutResponse { new_value, .. } => {
                assert!(
                    new_value.is_err(),
                    "dropped-waiter PUT must surface MissingRelated"
                );
            }
            other => panic!("expected PutResponse error, got {other}"),
        }
    }

    /// `run_charged_resume` charges a resume the time it took, to its
    /// contract, in the tier recorded when the deferring event was popped, and
    /// consumes that record. This drives the helper directly; that both
    /// places the loop receives a resume (the drain and the idle `select!`
    /// arm) go through it is pinned by
    /// `the_loop_charges_each_events_handling_time_to_the_fair_queue`.
    #[tokio::test]
    async fn run_charged_resume_charges_its_contract_in_the_recorded_tier() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DeferredResume>();
        let (export_tx, _export_rx) = tokio::sync::mpsc::unbounded_channel::<ExportResume>();
        let mut ctx = DeferralCtx::new(tx.clone(), export_tx);
        let mut handler =
            MockWasmContractHandler::new_test(handler::contract_handler_channel().1, None, "idle")
                .await;
        let mut queue = fair_queue::FairEventQueue::new();

        let contract = make_contract(b"idle_resume_k");
        let key = contract.key();
        let (resp_tx, _resp_rx) = tokio::sync::oneshot::channel();
        ctx.stashed
            .insert(4, StashedResponder::for_test(4, resp_tx));
        ctx.next_deferral_id = 5;
        ctx.record_tiers_since(4, Some(fair_queue::Priority::Background));

        drop(ResumeGuard::new(ResumePayload {
            resume_tx: tx,
            deferral_id: 4,
            key,
            update: Either::Left(WrappedState::new(vec![1])),
            related_contracts: RelatedContracts::default(),
            code: Some(contract),
            is_put: true,
            broadcast_policy: executor::UpsertBroadcastPolicy::Always,
        }));
        let resume = rx.try_recv().expect("the guard delivers one resume");

        // The clock reads `base` when the resume starts and 250 ms later when
        // it ends.
        let base = tokio::time::Instant::now();
        let reads = std::cell::Cell::new(0u32);
        let now = || {
            reads.set(reads.get() + 1);
            if reads.get() == 1 {
                base
            } else {
                base + Duration::from_millis(250)
            }
        };
        run_charged_resume(&mut handler, &mut ctx, &mut queue, resume, now)
            .await
            .expect("resume handled");

        assert_eq!(reads.get(), 2, "the resume is timed once, start and end");
        assert_eq!(
            queue.charged_us(*key.id(), fair_queue::Priority::Background),
            Some(250_000),
            "the resume's time is charged to its contract in the recorded tier"
        );
        assert_eq!(
            queue.charged_us(*key.id(), fair_queue::Priority::NetworkRelay),
            None,
            "and not in the fallback tier"
        );
        assert!(ctx.take_tier(4).is_none(), "the tier record is consumed");
        assert!(!ctx.stashed.contains_key(&4), "the responder is consumed");
    }

    /// `record_tiers_since` records a tier only for the deferrals the event
    /// parked (ids from `first_id` up to `next_deferral_id` still stashed),
    /// `take_tier` removes the record, and a record whose deferral is no
    /// longer stashed is swept so the map stays bounded by `stashed`.
    #[test]
    fn deferral_tiers_are_recorded_taken_and_swept() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DeferredResume>();
        let (export_tx, _export_rx) = tokio::sync::mpsc::unbounded_channel::<ExportResume>();
        let mut ctx = DeferralCtx::new(tx, export_tx);
        let stash = |ctx: &mut DeferralCtx, id: u64| {
            let (resp_tx, _resp_rx) = tokio::sync::oneshot::channel();
            ctx.stashed
                .insert(id, StashedResponder::for_test(id, resp_tx));
        };
        // An older deferral, parked before this event.
        stash(&mut ctx, 2);
        // The event parked 5 and 7; 6 was allocated but answered at once.
        stash(&mut ctx, 5);
        stash(&mut ctx, 7);
        ctx.next_deferral_id = 8;

        ctx.record_tiers_since(5, None);
        assert!(ctx.stashed_tiers.is_empty(), "no tier, nothing recorded");

        ctx.record_tiers_since(5, Some(fair_queue::Priority::ClientLocal));
        let mut recorded: Vec<u64> = ctx.stashed_tiers.keys().copied().collect();
        recorded.sort_unstable();
        assert_eq!(recorded, vec![5, 7], "only this event's stashed deferrals");

        assert_eq!(ctx.take_tier(5), Some(fair_queue::Priority::ClientLocal));
        assert_eq!(ctx.take_tier(5), None, "taken once");
        assert_eq!(ctx.take_tier(2), None, "never recorded");

        // 2, 5 and 7 are answered, 7 without its record being taken. Once
        // the records outnumber the stashed deferrals, a later event's
        // recording sweeps the stale one.
        ctx.stashed.remove(&2);
        ctx.stashed.remove(&5);
        ctx.stashed.remove(&7);
        stash(&mut ctx, 8);
        ctx.next_deferral_id = 9;
        ctx.record_tiers_since(8, Some(fair_queue::Priority::Background));
        let mut recorded: Vec<u64> = ctx.stashed_tiers.keys().copied().collect();
        recorded.sort_unstable();
        assert_eq!(recorded, vec![8], "the stale record for 7 is swept");
        assert!(ctx.stashed_tiers.len() <= ctx.stashed.len());
    }

    /// Round-4 (unit): the success path delivers EXACTLY ONE resume — the
    /// explicit `send` consumes the payload, so the guard's `Drop` is a no-op
    /// (never a double-send).
    #[tokio::test]
    async fn resume_guard_success_sends_exactly_one_resume() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DeferredResume>();
        let key = make_contract(b"once_k").key();

        let guard = ResumeGuard::new(ResumePayload {
            resume_tx: tx,
            deferral_id: 3,
            key,
            update: Either::Left(WrappedState::new(vec![1])),
            related_contracts: RelatedContracts::default(),
            code: None,
            is_put: false,
            broadcast_policy: executor::UpsertBroadcastPolicy::Always,
        });
        // Success send, then the guard is dropped at end of scope.
        guard.send(Ok(vec![]));

        let resume = rx.try_recv().expect("success path must deliver one resume");
        assert_eq!(resume.deferral_id, 3);
        assert!(
            resume.fetched.is_ok(),
            "success resume must carry the real fetch result"
        );
        assert!(
            rx.try_recv().is_err(),
            "exactly one resume — Drop must NOT send again after a success send"
        );
    }

    /// Hold every GET of `ids` until the returned gate is notified.
    fn hold_gets(ids: &[ContractInstanceId]) -> Arc<tokio::sync::Notify> {
        let gate = Arc::new(tokio::sync::Notify::new());
        for id in ids {
            let gate = gate.clone();
            related_fetch::GET_HOOKS.insert(
                *id,
                Arc::new(move |_id| {
                    let gate = gate.clone();
                    Box::pin(async move {
                        gate.notified().await;
                        true
                    })
                }),
            );
        }
        gate
    }

    /// A deferral naming several related ids holds one slot per GET, not one
    /// for the batch, so the node-wide cap counts GETs.
    ///
    /// FALSIFY: take one slot for the whole `fetch_related_off_loop` call
    /// instead of one per id in `fetch_shared`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_deferral_holds_one_slot_per_related_id() {
        let _guard = TEST_GUARD.lock().await;
        set_off_loop_fetch_override(None);
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "deferral-slot-per-id",
                0,
            )
            .await;
        let ids: Vec<ContractInstanceId> = (0..3)
            .map(|i| ContractInstanceId::new([41 + i as u8; 32]))
            .collect();
        let gate = hold_gets(&ids);
        let task = tokio::spawn(fetch_related_off_loop(
            Some(op_manager.clone()),
            ids.clone(),
            related_fetch::FetchClass::Unattributed,
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(op_manager.related_fetches.in_flight(), 3, "one slot per id");
        gate.notify_waiters();
        assert!(task.await.unwrap().is_ok());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(op_manager.related_fetches.in_flight(), 0);
        for id in &ids {
            related_fetch::GET_HOOKS.remove(id);
        }
    }

    /// A deferral that names more ids than its class may hold GETs for is
    /// refused (MissingRelated), and the refusal is counted; it does not take
    /// slots past the class share.
    ///
    /// FALSIFY: drop the unattributed share check in `try_acquire`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_deferral_over_its_class_share_is_refused() {
        let _guard = TEST_GUARD.lock().await;
        set_off_loop_fetch_override(None);
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "deferral-over-share",
                0,
            )
            .await;
        let n = related_fetch::UNATTRIBUTED_SHARE + 1;
        let ids: Vec<ContractInstanceId> = (0..n)
            .map(|i| {
                let mut b = [0u8; 32];
                b[0] = 77;
                b[1] = i as u8;
                ContractInstanceId::new(b)
            })
            .collect();
        let gate = hold_gets(&ids);
        let task = tokio::spawn(fetch_related_off_loop(
            Some(op_manager.clone()),
            ids.clone(),
            related_fetch::FetchClass::Unattributed,
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            op_manager.related_fetches.in_flight(),
            related_fetch::UNATTRIBUTED_SHARE,
            "no slot past the share"
        );
        assert_eq!(
            op_manager
                .related_fetches
                .refused(related_fetch::FetchClass::Unattributed),
            1
        );
        gate.notify_waiters();
        assert!(task.await.unwrap().is_err(), "all or nothing");
        tokio::time::sleep(Duration::from_millis(10)).await;
        for id in &ids {
            related_fetch::GET_HOOKS.remove(id);
        }
    }

    /// Deferrals that join a running flight start no GET and take no flight
    /// slot, so the per-deferral slot is what limits how many of them a class
    /// may park: past its share they are refused, and the node's own client
    /// still gets one (the reserve).
    ///
    /// FALSIFY: make `take_deferral_slot` return `Ok(None)`, or drop its call
    /// or the held `_deferral_slot` in `maybe_defer_upsert` (the source checks
    /// below fail).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn deferrals_that_join_a_flight_are_limited_by_their_class() {
        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "deferral-slot-class",
                0,
            )
            .await;
        let unattributed = related_fetch::FetchClass::Unattributed;
        let held: Vec<_> = (0..related_fetch::UNATTRIBUTED_SHARE)
            .map(|_| {
                take_deferral_slot(Some(&op_manager), unattributed)
                    .expect("within the share")
                    .expect("an op_manager yields a slot")
            })
            .collect();
        assert!(
            take_deferral_slot(Some(&op_manager), unattributed).is_err(),
            "the unattributed class cannot park more deferrals than its share"
        );
        assert!(
            take_deferral_slot(Some(&op_manager), related_fetch::FetchClass::Local).is_ok(),
            "the node's own client still gets a slot"
        );
        drop(held);
        assert!(take_deferral_slot(Some(&op_manager), unattributed).is_ok());

        // The slot is taken before the responder is parked and held for the
        // life of the deferral's task.
        let src = include_str!("contract.rs");
        let from = src
            .find("async fn maybe_defer_upsert")
            .expect("maybe_defer_upsert exists");
        let body = &src[from..];
        let body = &body[..body
            .find("DeferStep::Deferred\n}")
            .expect("end of maybe_defer_upsert")];
        let take = body.find("take_deferral_slot(").expect("the slot is taken");
        let park = body
            .find("take_waiting_response(id)")
            .expect("the responder is parked");
        let held = body
            .find("let _deferral_slot = deferral_slot;")
            .expect("held by the task");
        assert!(take < park, "the slot comes before the responder is parked");
        assert!(park < held, "the task holds the slot");
    }

    /// SHOULD-FIX (unit): with no op_manager, the real `fetch_related_off_loop`
    /// (override cleared) surfaces MissingRelated for the missing ids — covers
    /// the orchestration's `op_manager.is_none()` branch.
    #[tokio::test]
    async fn fetch_related_off_loop_no_op_manager_is_missing_related() {
        let _guard = TEST_GUARD.lock().await;
        set_off_loop_fetch_override(None);
        let id = instance_id(b"off_loop_none");
        let result =
            fetch_related_off_loop(None, vec![id], related_fetch::FetchClass::Unattributed).await;
        assert!(
            result.is_err(),
            "no op_manager must surface MissingRelated, got {result:?}"
        );
    }

    /// Regression for #4681 (partial hardening): when `register_contract_notifier`
    /// fails (here: the per-contract subscriber limit is exhausted), the
    /// `RegisterSubscriberListener` handler MUST return a
    /// `RegisterSubscriberListenerResponse { result: Err(_) }` so the subscribing
    /// client sees a real failure. Before the fix the handler always returned a
    /// success response, which `client_events.rs` converted into a fake
    /// successful subscribe.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(subscriber_logs)]
    async fn register_subscriber_listener_surfaces_registration_failure() {
        use crate::contract::executor::{ContractExecutor, MAX_SUBSCRIBERS_PER_CONTRACT};

        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(rcv_halve, None, "reg_fail_4681").await;

        let instance_id = *make_contract(b"reg_fail_4681").key().id();

        // Saturate the per-contract subscriber cap directly on the executor so
        // the next registration through the handler event path is rejected.
        for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
            let (tx, _rx) = tokio::sync::mpsc::channel(64);
            handler
                .executor()
                .register_contract_notifier(
                    instance_id,
                    crate::client_events::ClientId::next(),
                    tx,
                    None,
                    None,
                )
                .expect("registration within limit should succeed");
        }

        // One more registration, driven through `handle_contract_event`, must
        // fail — and that failure must ride back on the response variant.
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let event = ContractHandlerEvent::RegisterSubscriberListener {
            key: instance_id,
            client_id: crate::client_events::ClientId::next(),
            summary: None,
            subscriber_listener: tx,
            user: None,
        };
        let send_fut = send_halve.send_to_handler(event);
        let recv_fut = async {
            let (id, received, _priority) = handler
                .channel()
                .recv_from_sender()
                .await
                .expect("handler channel should be open");
            handle_contract_event(
                &mut handler,
                id,
                received,
                &std::sync::Arc::new(user_input::AutoApprovePrompter),
                None,
                None,
            )
            .await
            .expect("dispatch must not error");
        };
        let (send_res, ()) = tokio::join!(send_fut, recv_fut);
        match send_res.expect("must receive a response") {
            ContractHandlerEvent::RegisterSubscriberListenerResponse { result } => {
                assert!(
                    result.is_err(),
                    "a registration rejected by the subscriber limit must surface \
                     an error to the client, not a fake success"
                );
            }
            other => panic!("expected RegisterSubscriberListenerResponse, got {other}"),
        }
    }

    /// Verify that `handle_contract_event` forwards `RegisterSubscriberListener.user`
    /// verbatim into `executor().register_contract_notifier`: after saturating
    /// one hosted user's 256 slots, a different hosted user succeeds through the
    /// handler hop, while the same hosted user hits the per-user cap and a
    /// tokenless (`user: None`) caller hits the non-hosted 256 cap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(subscriber_logs)]
    async fn register_subscriber_listener_forwards_hosted_user_to_executor() {
        use crate::contract::executor::{ContractExecutor, MAX_SUBSCRIBERS_PER_CONTRACT};
        use crate::wasm_runtime::UserSecretContext;

        let (mut send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, None, "reg_hosted_hop").await;
        let instance_id = *make_contract(b"reg_hosted_hop").key().id();

        let user_a = *UserSecretContext::from_token(b"handler-hop-user-a").user_id();
        let user_b = *UserSecretContext::from_token(b"handler-hop-user-b").user_id();

        let mut receivers = Vec::with_capacity(MAX_SUBSCRIBERS_PER_CONTRACT + 1);
        for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            handler
                .executor()
                .register_contract_notifier(
                    instance_id,
                    crate::client_events::ClientId::next(),
                    tx,
                    None,
                    Some(user_a),
                )
                .expect("registration within user_a cap should succeed");
            receivers.push(rx);
        }

        async fn dispatch_reg(
            send_halve: &mut handler::ContractHandlerChannel<handler::SenderHalve>,
            handler: &mut MockWasmContractHandler,
            instance_id: freenet_stdlib::prelude::ContractInstanceId,
            user: Option<crate::wasm_runtime::UserId>,
        ) -> (
            Result<(), Box<freenet_stdlib::client_api::RequestError>>,
            tokio::sync::mpsc::Receiver<crate::client_events::HostNotification>,
        ) {
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            let event = ContractHandlerEvent::RegisterSubscriberListener {
                key: instance_id,
                client_id: crate::client_events::ClientId::next(),
                summary: None,
                subscriber_listener: tx,
                user,
            };
            let send_fut = send_halve.send_to_handler(event);
            let recv_fut = async {
                let (id, received, _priority) = handler
                    .channel()
                    .recv_from_sender()
                    .await
                    .expect("handler channel should be open");
                handle_contract_event(
                    handler,
                    id,
                    received,
                    &std::sync::Arc::new(user_input::AutoApprovePrompter),
                    None,
                    None,
                )
                .await
                .expect("dispatch must not error");
            };
            let (send_res, ()) = tokio::join!(send_fut, recv_fut);
            match send_res.expect("must receive a response") {
                ContractHandlerEvent::RegisterSubscriberListenerResponse { result } => (result, rx),
                other => panic!("expected RegisterSubscriberListenerResponse, got {other}"),
            }
        }

        // 1. Different hosted user succeeds past 256 via the handler hop.
        let (res_b, rx_b) =
            dispatch_reg(&mut send_halve, &mut handler, instance_id, Some(user_b)).await;
        assert!(
            res_b.is_ok(),
            "different hosted user must succeed past 256 through handle_contract_event, got: {res_b:?}"
        );
        receivers.push(rx_b);

        // 2. Same hosted user (user_a) is rejected with the per-user cap error.
        let (res_a, _rx_a) =
            dispatch_reg(&mut send_halve, &mut handler, instance_id, Some(user_a)).await;
        let err_a = res_a.expect_err("257th registration for user_a must fail");
        assert!(
            err_a.to_string().contains(&format!(
                "per-user subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected per-user cap message through handler hop, got: {err_a}"
        );

        // 3. Tokenless (`user: None`) caller is rejected with the non-hosted 256 cap error.
        let (res_none, _rx_none) =
            dispatch_reg(&mut send_halve, &mut handler, instance_id, None).await;
        let err_none = res_none.expect_err("tokenless registration past 256 must fail");
        assert!(
            err_none.to_string().contains(&format!(
                "subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected non-hosted 256 cap message through handler hop, got: {err_none}"
        );
    }

    /// Regression for #5263: when a delegate's execution fails, the client
    /// driving `ContractHandlerEvent::DelegateRequest` through
    /// `handle_contract_event` MUST see the failure ride back as
    /// `DelegateResponse(Err(_))`, not a fake empty successful response.
    ///
    /// `MockWasmRuntime::execute_delegate_request` unconditionally returns a
    /// generic `ExecutorError::other(...)` for an unscripted delegate request
    /// — not the `is_missing_delegate()` case, which is pinned separately by
    /// `delegate_request_to_unregistered_delegate_surfaces_missing_5727` — so
    /// no delegate needs to be registered to exercise the genuine
    /// execution-failure branch this test targets.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegate_request_surfaces_execution_failure_5263() {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(rcv_halve, None, "del_fail_5263").await;

        let delegate_key = DelegateKey::new([7u8; 32], CodeHash::new([0u8; 32]));
        let req = DelegateRequest::ApplicationMessages {
            key: delegate_key,
            params: Parameters::from(vec![]),
            inbound: vec![],
        };
        let event = ContractHandlerEvent::DelegateRequest {
            req,
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        };
        let send_fut = send_halve.send_to_handler(event);
        let recv_fut = async {
            let (id, received, _priority) = handler
                .channel()
                .recv_from_sender()
                .await
                .expect("handler channel should be open");
            handle_contract_event(
                &mut handler,
                id,
                received,
                &std::sync::Arc::new(user_input::AutoApprovePrompter),
                None,
                None,
            )
            .await
            .expect("dispatch must not error");
        };
        let (send_res, ()) = tokio::join!(send_fut, recv_fut);
        match send_res.expect("must receive a response") {
            ContractHandlerEvent::DelegateResponse(result) => {
                assert!(
                    result.is_err(),
                    "a delegate execution failure must surface an error to the \
                     client, not a fake empty success (#5263)"
                );
            }
            other => panic!("expected DelegateResponse, got {other}"),
        }
    }

    /// Regression for #5727: a network-mode node answering a request to a
    /// delegate it never registered must send the typed
    /// `DelegateError::Missing(key)`, the same answer `freenet local` gives —
    /// not an empty successful `DelegateResponse`.
    ///
    /// The empty answer is what a registered delegate that emits nothing also
    /// returns, so a migration walk could not tell "not here" from "here and
    /// silent" (freenet/harvest#150: a rehearsal on `freenet local` saw
    /// `Missing`, while every network node answered empty).
    ///
    /// The script holds a run that WOULD succeed, so if the missing arm were
    /// bypassed the delegate would answer `Ok` rather than fail for an
    /// unrelated reason. The assertion is on the typed variant and its key,
    /// not merely `is_err()`, because an unscripted mock request also errors.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegate_request_to_unregistered_delegate_surfaces_missing_5727() {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, None, "del_missing_5727").await;

        let delegate_key = DelegateKey::new([27u8; 32], CodeHash::new([57u8; 32]));
        handler
            .runtime_mut()
            .unregistered_delegates
            .lock()
            .unwrap()
            .insert(delegate_key.clone());
        handler
            .runtime_mut()
            .delegate_script
            .lock()
            .unwrap()
            .push_back(ScriptedRun::from(vec![]));

        let event = ContractHandlerEvent::DelegateRequest {
            req: DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: Parameters::from(vec![]),
                inbound: vec![],
            },
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        };

        let send_fut = send_halve.send_to_handler(event);
        let recv_fut = async {
            let (id, received, _priority) = handler
                .channel()
                .recv_from_sender()
                .await
                .expect("handler channel should be open");
            handle_contract_event(
                &mut handler,
                id,
                received,
                &std::sync::Arc::new(user_input::AutoApprovePrompter),
                None,
                None,
            )
            .await
            .expect("dispatch must not error");
        };
        let (send_res, ()) = tokio::join!(send_fut, recv_fut);

        match send_res.expect("must receive a response") {
            ContractHandlerEvent::DelegateResponse(result) => {
                let err = result.expect_err(
                    "a request to a never-registered delegate must answer with an \
                     ERROR, not an empty success that reads as a registered delegate \
                     with nothing to say (#5727)",
                );
                assert!(
                    err.is_missing_delegate(),
                    "the error must be the typed DelegateError::Missing that local \
                     mode sends, got: {err}"
                );
                match err.unwrap_request() {
                    freenet_stdlib::client_api::RequestError::DelegateError(
                        freenet_stdlib::client_api::DelegateError::Missing(k),
                    ) => assert_eq!(k, delegate_key, "Missing must name the requested key"),
                    other => panic!("expected DelegateError::Missing, got {other}"),
                }
            }
            other => panic!("expected DelegateResponse, got {other}"),
        }
        assert!(
            handler
                .runtime_mut()
                .delegate_calls
                .lock()
                .unwrap()
                .is_empty(),
            "an unregistered delegate must not have been entered"
        );
    }

    /// The executor loop's half of the same guarantee as
    /// `unsubscribe_contract_request_fails_the_run_rather_than_being_dropped`
    /// in `wasm_runtime::delegate::test`: an `UnsubscribeContractRequest` a
    /// delegate emits must reach the CLIENT as a failure.
    ///
    /// freenet-stdlib 0.10.0 added the variant (freenet/freenet-stdlib#98) and
    /// core has no unsubscribe path behind it yet (#5600). Both dispatchers are
    /// pinned separately because they fail through different machinery and a
    /// regression in either one alone would be invisible: `process_outbound`
    /// returns `Err(DelegateExecError)`, while this loop returns
    /// `DelegateRunOutcome::Failed(ExecutorError)`. The mock runtime does not
    /// go through `process_outbound` at all, so this is the only cover for the
    /// loop's arm.
    ///
    /// The assertion is on the error TEXT, not merely `is_err()`. `#5263`'s
    /// test shows why: a delegate request against this handler can fail for
    /// unrelated reasons (an exhausted script yields a generic error), so
    /// asserting only that something failed would pass just as happily if the
    /// unsubscribe arm were deleted tomorrow.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegate_unsubscribe_request_surfaces_not_implemented_to_the_client() {
        let (send_halve, rcv_halve, _) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, None, "del_unsub_5600").await;

        // Script the delegate to emit exactly the request core cannot serve.
        let contract_id = ContractInstanceId::new([21u8; 32]);
        handler
            .runtime_mut()
            .delegate_script
            .lock()
            .unwrap()
            .push_back(ScriptedRun::from(vec![
                OutboundDelegateMsg::UnsubscribeContractRequest(
                    freenet_stdlib::prelude::UnsubscribeContractRequest::new(contract_id),
                ),
            ]));

        let delegate_key = DelegateKey::new([21u8; 32], CodeHash::new([22u8; 32]));
        let event = ContractHandlerEvent::DelegateRequest {
            req: DelegateRequest::ApplicationMessages {
                key: delegate_key,
                params: Parameters::from(vec![]),
                inbound: vec![],
            },
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        };

        let send_fut = send_halve.send_to_handler(event);
        let recv_fut = async {
            let (id, received, _priority) = handler
                .channel()
                .recv_from_sender()
                .await
                .expect("handler channel should be open");
            handle_contract_event(
                &mut handler,
                id,
                received,
                &std::sync::Arc::new(user_input::AutoApprovePrompter),
                None,
                None,
            )
            .await
            .expect("dispatch must not error");
        };
        let (send_res, ()) = tokio::join!(send_fut, recv_fut);

        match send_res.expect("must receive a response") {
            ContractHandlerEvent::DelegateResponse(result) => {
                let err = result.expect_err(
                    "an unsubscribe this node cannot serve must surface an ERROR to the \
                     client; a success (even an empty one) reads as an unsubscribe that \
                     happened, while the subscription is in fact still live",
                );
                let rendered = err.to_string();
                assert!(
                    rendered.contains("UnsubscribeContractRequest") && rendered.contains("5600"),
                    "the client-visible failure must name the request and its tracking \
                     issue, not a generic delegate error, got: {rendered}"
                );
            }
            other => panic!("expected DelegateResponse, got {other}"),
        }
    }

    // ---- #5544: a parked delegate must not stall the loop, and must not be
    // ---- re-entered while parked.

    /// Wait until `cond` holds, or fail with `label`.
    ///
    /// Replaces fixed sleeps before POSITIVE assertions. These tests run the
    /// real `contract_handling` loop on a machine that may be compiling several
    /// other worktrees at once, and a wall-clock sleep that is obviously long
    /// enough on an idle machine is a flaky test under load — which is a broken
    /// test, not an unlucky one. Polling for the condition is both faster in
    /// the common case and correct in the slow one.
    ///
    /// Deliberately NOT used before negative assertions ("this must NOT have
    /// happened"): a non-event cannot be waited for, so those keep an explicit
    /// sleep, and each says so.
    async fn wait_until(label: &str, mut cond: impl FnMut() -> bool) {
        const LIMIT: Duration = Duration::from_secs(10);
        let deadline = std::time::Instant::now() + LIMIT;
        while std::time::Instant::now() < deadline {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out after {LIMIT:?} waiting for: {label}");
    }

    /// A prompter that hangs until released, standing in for a human who has
    /// not clicked yet. The real `DashboardPrompter` waits up to
    /// `USER_INPUT_TIMEOUT` (60s) for exactly this.
    struct GatedPrompter {
        /// One permit per prompt the test lets through. A `Notify` will not do:
        /// it stores at most ONE permit, so a test that has to release two
        /// prompts could silently lose a release.
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl user_input::UserInputPrompter for GatedPrompter {
        async fn prompt(
            &self,
            _request: &UserInputRequest<'static>,
            _delegate_key: &str,
            _caller: user_input::CallerIdentity,
            _owner: Option<crate::wasm_runtime::UserId>,
        ) -> Option<(usize, ClientResponse<'static>)> {
            self.gate
                .acquire()
                .await
                .expect("prompt gate closed")
                .forget();
            Some((0, ClientResponse::new(b"approved".to_vec())))
        }
    }

    fn test_delegate_key() -> DelegateKey {
        DelegateKey::new([7u8; 32], freenet_stdlib::prelude::CodeHash::new([7u8; 32]))
    }

    /// A prompter that answers at once and records the owner of every prompt
    /// it is asked to show.
    #[derive(Default)]
    struct OwnerRecordingPrompter {
        owners: Arc<std::sync::Mutex<Vec<Option<crate::wasm_runtime::UserId>>>>,
    }

    impl user_input::UserInputPrompter for OwnerRecordingPrompter {
        async fn prompt(
            &self,
            _request: &UserInputRequest<'static>,
            _delegate_key: &str,
            _caller: user_input::CallerIdentity,
            owner: Option<crate::wasm_runtime::UserId>,
        ) -> Option<(usize, ClientResponse<'static>)> {
            self.owners.lock().unwrap().push(owner);
            Some((0, ClientResponse::new(b"approved".to_vec())))
        }
    }

    fn delegate_event_for(
        key: &DelegateKey,
        user_context: Option<UserSecretContext>,
    ) -> ContractHandlerEvent {
        match delegate_event(key) {
            ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract,
                connection_scope,
                ..
            } => ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract,
                connection_scope,
                user_context,
                lane_ticket: Default::default(),
            },
            other => panic!("delegate_event built {other}"),
        }
    }

    /// A prompt raised by a parked delegate run belongs to the run's user, on
    /// the first leg and on the resumed leg that prompts again. A run with no
    /// user raises a prompt with no owner.
    ///
    /// FALSIFY: pass `None` instead of `prompt_owner` to
    /// `run_user_input_prompts` at the parked call site in
    /// `handle_delegate_with_contract_requests`, or derive `prompt_owner` as
    /// `None`; the recorded owners are `None`.
    #[tokio::test]
    async fn a_parked_delegate_prompt_belongs_to_the_runs_user() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        // First leg prompts and parks; the resumed leg prompts again; the
        // third leg finishes. Then a run with no user prompts once.
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(Vec::new().into());
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(Vec::new().into());

        let prompter = OwnerRecordingPrompter::default();
        let owners = prompter.owners.clone();
        let handle = GlobalExecutor::spawn(contract_handling(handler, prompter));

        let user = UserSecretContext::from_token(b"prompt-owner-user");
        let key = test_delegate_key();
        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event_for(&key, Some(user.clone()))),
        )
        .await
        .expect("the user's delegate run must complete")
        .expect("the run must be answered");
        assert!(matches!(resp, ContractHandlerEvent::DelegateResponse(_)));
        assert_eq!(
            owners.lock().unwrap().as_slice(),
            &[Some(*user.user_id()), Some(*user.user_id())],
            "both prompts of the user's run, before and after the resume, must \
             belong to that user"
        );

        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event_for(&key, None)),
        )
        .await
        .expect("the run with no user must complete")
        .expect("the run must be answered");
        assert!(matches!(resp, ContractHandlerEvent::DelegateResponse(_)));
        assert_eq!(
            owners.lock().unwrap().last().copied(),
            Some(None),
            "a run with no user raises a prompt with no owner"
        );
        handle.abort();
    }

    /// The inline path (no parking context, or the park cap reached) gives a
    /// prompt the run's user too.
    ///
    /// FALSIFY: pass `None` instead of `prompt_owner` to
    /// `run_user_input_prompts` at the inline call site.
    #[tokio::test]
    async fn an_inline_delegate_prompt_belongs_to_the_runs_user() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(Vec::new().into());

        let prompter = Arc::new(OwnerRecordingPrompter::default());
        let owners = prompter.owners.clone();
        let user = UserSecretContext::from_token(b"inline-prompt-owner-user");
        let key = test_delegate_key();
        let ContractHandlerEvent::DelegateRequest { req, .. } = delegate_event(&key) else {
            panic!("delegate_event builds a DelegateRequest");
        };
        let outcome = handle_delegate_with_contract_requests(
            &mut handler,
            req,
            None,
            crate::client_events::ConnectionScope::Local,
            RunTrigger::Client,
            Some(&user),
            &key,
            &prompter,
            None,
            RunSeed::default(),
        )
        .await;
        assert!(
            matches!(outcome, DelegateRunOutcome::Completed(_)),
            "with no parking context the prompt runs inline and the run completes"
        );
        assert_eq!(owners.lock().unwrap().as_slice(), &[Some(*user.user_id())]);
    }

    /// When the park cap is reached the run continues inline, and the context
    /// taken out for the refused park is put back first, so the next leg reads
    /// what the first leg wrote.
    ///
    /// FALSIFY: drop the `restore_delegate_context` call in the
    /// `ParkAdmission::Refused` arm: the second leg reads no context.
    #[tokio::test]
    async fn a_refused_park_puts_the_context_back_before_the_inline_leg() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: prompt_outbound(),
            writes_context: Some(b"written-before-the-refused-park".to_vec()),
        });
        script.lock().unwrap().push_back(Vec::new().into());

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);
        for n in 0..delegate_park::MAX_PARKED_DELEGATES {
            let filler = DelegateKey::new(
                [0xE0; 32],
                freenet_stdlib::prelude::CodeHash::new([n as u8; 32]),
            );
            assert!(
                matches!(
                    park.park(
                        filler,
                        parked_continuation(),
                        delegate_park::ByteCount::default()
                    ),
                    delegate_park::ParkAdmission::Admitted { .. }
                ),
                "filling the park registry to its cap"
            );
        }

        let key = test_delegate_key();
        let ContractHandlerEvent::DelegateRequest { req, .. } = delegate_event(&key) else {
            panic!("delegate_event builds a DelegateRequest");
        };
        let mut carried = None;
        let outcome = handle_delegate_with_contract_requests(
            &mut handler,
            req,
            None,
            crate::client_events::ConnectionScope::Local,
            RunTrigger::Client,
            None,
            &key,
            &Arc::new(crate::contract::user_input::AutoApprovePrompter),
            Some(ParkingCtx {
                park: &mut park,
                delivery: delegate_park::Delivery::Client,
                carried_responder: &mut carried,
                node_wide_duty: false,
            }),
            RunSeed::default(),
        )
        .await;
        assert!(
            matches!(outcome, DelegateRunOutcome::Completed(_)),
            "with the park cap reached the prompt runs inline and the run completes"
        );
        let seen: Vec<Option<Vec<u8>>> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.observed_context.clone())
            .collect();
        assert_eq!(
            seen,
            vec![None, Some(b"written-before-the-refused-park".to_vec())],
            "the inline leg must read the context the first leg wrote"
        );
    }

    /// A hop reply survives the refused-park FALLBACK: the caller hops and
    /// prompts in one iteration with the park registry full, so the prompt
    /// runs inline, and the next iteration still delivers the reply (from the
    /// restored `inbound_so_far`), under the target's origin.
    #[tokio::test]
    async fn a_reply_survives_the_refused_park_fallback() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();
        let key = test_delegate_key();
        let target = DelegateKey::new(
            [0xD7; 32],
            freenet_stdlib::prelude::CodeHash::new([0xD7; 32]),
        );
        let mut first = prompt_outbound();
        first.push(OutboundDelegateMsg::SendDelegateMessage(
            DelegateMessage::new(target.clone(), key.clone(), b"sign".to_vec()),
        ));
        script.lock().unwrap().extend([
            ScriptedRun::from(first),
            ScriptedRun::from(vec![OutboundDelegateMsg::SendDelegateMessage(
                DelegateMessage::new(key.clone(), target.clone(), b"signature".to_vec()),
            )]),
            ScriptedRun::default(),
            ScriptedRun::default(),
        ]);

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);
        for n in 0..delegate_park::MAX_PARKED_DELEGATES {
            let filler = DelegateKey::new(
                [0xE1; 32],
                freenet_stdlib::prelude::CodeHash::new([n as u8; 32]),
            );
            assert!(matches!(
                park.park(
                    filler,
                    parked_continuation(),
                    delegate_park::ByteCount::default()
                ),
                delegate_park::ParkAdmission::Admitted { .. }
            ));
        }
        let ContractHandlerEvent::DelegateRequest { req, .. } = delegate_event(&key) else {
            panic!("delegate_event builds a DelegateRequest");
        };
        let mut carried = None;
        let outcome = handle_delegate_with_contract_requests(
            &mut handler,
            req,
            None,
            crate::client_events::ConnectionScope::Local,
            RunTrigger::Client,
            None,
            &key,
            &Arc::new(crate::contract::user_input::AutoApprovePrompter),
            Some(ParkingCtx {
                park: &mut park,
                delivery: delegate_park::Delivery::Client,
                carried_responder: &mut carried,
                node_wide_duty: false,
            }),
            RunSeed::default(),
        )
        .await;
        assert!(matches!(outcome, DelegateRunOutcome::Completed(_)));
        assert!(!park.is_parked(&key), "the park was refused");
        let obs = observations.lock().unwrap().clone();
        let seen: Vec<_> = obs
            .iter()
            .map(|o| {
                (
                    o.delegate_key.clone(),
                    o.inbound_kinds.clone(),
                    o.delegate_message_senders.clone(),
                )
            })
            .collect();
        assert_eq!(
            seen[1..].to_vec(),
            vec![
                (target.clone(), vec!["DelegateMessage"], vec![key.clone()]),
                (key.clone(), vec!["UserResponse"], vec![]),
                (key.clone(), vec!["DelegateMessage"], vec![target.clone()]),
            ],
            "the hop, then the inline prompt's answer, then the reply: {seen:?}"
        );
        assert_eq!(
            obs[3].origin,
            Some(freenet_stdlib::prelude::MessageOrigin::Delegate(target))
        );
    }

    /// `run_user_input_prompts` hands every prompt the owner it was given.
    ///
    /// FALSIFY: pass `None` instead of `owner` to `prompter.prompt` in
    /// `run_user_input_prompts`.
    #[tokio::test]
    async fn run_user_input_prompts_forwards_the_owner_to_every_prompt() {
        let prompter = OwnerRecordingPrompter::default();
        let owner = Some(*UserSecretContext::from_token(b"forwarded-owner").user_id());
        let requests = [prompt_outbound(), prompt_outbound()]
            .into_iter()
            .flatten()
            .map(|m| match m {
                OutboundDelegateMsg::RequestUserInput(r) => r,
                other => panic!("prompt_outbound built {other:?}"),
            })
            .collect();
        let sink = std::sync::Mutex::new(Vec::new());
        run_user_input_prompts(
            &prompter,
            requests,
            &test_delegate_key(),
            "dkey",
            user_input::CallerIdentity::None,
            owner,
            &sink,
        )
        .await;
        assert_eq!(prompter.owners.lock().unwrap().as_slice(), &[owner, owner]);
        assert_eq!(sink.into_inner().unwrap().len(), 2);
    }

    /// An `ApplicationMessage` carrying `payload`, followed by the prompt that
    /// makes the delegate park. Used to prove pre-park output survives a park —
    /// see `a_delegate_that_parks_twice_still_answers_its_client_once`.
    fn payload_then_prompt(payload: &[u8]) -> Vec<OutboundDelegateMsg> {
        let mut out = vec![OutboundDelegateMsg::ApplicationMessage(
            freenet_stdlib::prelude::ApplicationMessage::new(payload.to_vec()),
        )];
        out.extend(prompt_outbound());
        out
    }

    /// One scripted `RequestUserInput`, which is what makes the delegate park.
    fn prompt_outbound() -> Vec<OutboundDelegateMsg> {
        let message = freenet_stdlib::prelude::NotificationMessage::try_from(&serde_json::json!({
            "message": "allow?"
        }))
        .expect("notification message");
        vec![OutboundDelegateMsg::RequestUserInput(UserInputRequest {
            request_id: 1,
            message,
            responses: vec![ClientResponse::new(b"yes".to_vec())],
        })]
    }

    fn delegate_event(key: &DelegateKey) -> ContractHandlerEvent {
        ContractHandlerEvent::DelegateRequest {
            req: DelegateRequest::ApplicationMessages {
                key: key.clone(),
                params: Parameters::from(Vec::new()),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(
                    freenet_stdlib::prelude::ApplicationMessage::new(b"go".to_vec()),
                )],
            },
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        }
    }

    // ---- Delegate lane (`delegate_lane`) ----------------------------------

    fn app_out(payload: &[u8]) -> OutboundDelegateMsg {
        OutboundDelegateMsg::ApplicationMessage(freenet_stdlib::prelude::ApplicationMessage::new(
            payload.to_vec(),
        ))
    }

    fn app_payloads(ev: &ContractHandlerEvent) -> Vec<Vec<u8>> {
        match ev {
            ContractHandlerEvent::DelegateResponse(Ok(values)) => values
                .iter()
                .filter_map(|m| match m {
                    OutboundDelegateMsg::ApplicationMessage(msg) => Some(msg.payload.clone()),
                    _ => None,
                })
                .collect(),
            other => panic!("expected a successful DelegateResponse, got {other}"),
        }
    }

    /// Releases a [`BlockingGate`] when dropped, so a test that panics while
    /// the loop is held does not leave a runtime worker blocked forever (the
    /// runtime's shutdown would wait for it, and the failure would read as a
    /// hang with no message).
    struct ReleaseOnDrop(Arc<crate::contract::executor::mock_wasm_runtime::BlockingGate>);

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    /// Start the loop with a delegate lane, and hold it inside a contract
    /// validate (standing in for a long contract WASM call) until the
    /// returned gate is released. Returns once the loop is inside it.
    async fn loop_held_in_contract_wasm(
        extra: impl FnOnce(&mut MockWasmContractHandler),
        lane: bool,
    ) -> (
        Arc<handler::ContractHandlerChannel<handler::SenderHalve>>,
        Arc<crate::contract::executor::mock_wasm_runtime::BlockingGate>,
        tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>>,
        tokio::task::JoinHandle<Result<(), ContractError>>,
    ) {
        let blocking = make_contract(b"lane_blocking_contract");
        let gate = Arc::new(crate::contract::executor::mock_wasm_runtime::BlockingGate::default());
        let (mut handler, send) = build_handler(vec![(
            *blocking.key().id(),
            ValidateOverride::Block(gate.clone()),
        )])
        .await;
        if lane {
            handler.runtime_mut().enable_delegate_lane();
        }
        extra(&mut handler);
        let send = Arc::new(send);
        let loop_handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        let send_put = send.clone();
        let put = GlobalExecutor::spawn(async move {
            send_put
                .send_to_handler(ContractHandlerEvent::PutQuery {
                    key: blocking.key(),
                    state: WrappedState::new(b"s".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    contract: Some(blocking),
                    origin: crate::contract::PutOrigin::LocalClient,
                })
                .await
        });
        let probe = gate.clone();
        wait_until("the loop to enter the blocking contract validate", || {
            probe.entered()
        })
        .await;
        (send, gate, put, loop_handle)
    }

    /// THE REGRESSION TEST for the delegate lane: a client delegate request
    /// is answered while the contract loop is stuck inside contract WASM.
    ///
    /// Production (2026-11-05): River chat-delegate signing requests that take
    /// ~1.4 ms waited behind ~250 ms River room-contract calls on the one
    /// `contract_handling` loop, p99 855 ms, max 6.2 s.
    ///
    /// The loop here is held inside a contract validate that BLOCKS ITS
    /// THREAD until released, so nothing on the loop can answer the request
    /// while the gate is closed. Decisive: with `lane = false` (every
    /// delegate request on the loop, as on origin/main) the request times out
    /// and this test fails; that is `the_same_request_waits_without_a_lane`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delegate_request_is_answered_while_the_loop_is_inside_contract_wasm() {
        let _guard = TEST_GUARD.lock().await;
        let mut script = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| script = Some(h.runtime_mut().delegate_script.clone()),
            true,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        script.unwrap().lock().unwrap().push_back(ScriptedRun {
            outbound: vec![app_out(b"signed")],
            writes_context: None,
        });

        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event(&test_delegate_key())),
        )
        .await
        .expect("the delegate request must not wait for the contract loop")
        .expect("answered");
        assert_eq!(app_payloads(&response), vec![b"signed".to_vec()]);
        assert!(
            !put.is_finished(),
            "the contract op must still be blocked, or this measured nothing"
        );

        gate.release();
        tokio::time::timeout(Duration::from_secs(5), put)
            .await
            .expect("the PUT completes once released")
            .expect("join")
            .expect("PUT answered");
        handle.abort();
    }

    /// The counterfactual for the test above, kept as a test so the harness
    /// stays decisive: with no lane, the same request is NOT answered while
    /// the loop is held. If this ever passes trivially (the request answered
    /// anyway), the harness stopped holding the loop and the test above
    /// stopped measuring the lane.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_same_request_waits_without_a_lane() {
        let _guard = TEST_GUARD.lock().await;
        let mut script = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| script = Some(h.runtime_mut().delegate_script.clone()),
            false,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        script.unwrap().lock().unwrap().push_back(ScriptedRun {
            outbound: vec![app_out(b"signed")],
            writes_context: None,
        });
        let send_d = send.clone();
        let request = GlobalExecutor::spawn(async move {
            send_d
                .send_to_handler(delegate_event(&test_delegate_key()))
                .await
        });
        // A negative assertion: a sleep by necessity (see the park tests).
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            !request.is_finished(),
            "without a lane the request must wait for the held loop"
        );
        gate.release();
        let response = tokio::time::timeout(Duration::from_secs(5), request)
            .await
            .expect("answered once the loop is free")
            .expect("join")
            .expect("answered");
        assert_eq!(app_payloads(&response), vec![b"signed".to_vec()]);
        put.await.expect("join").expect("PUT answered");
        handle.abort();
    }

    /// Requests from one client to one delegate are processed in the order
    /// they were sent, and each gets its own answer.
    ///
    /// The three sends are polled in order by one `join!`, so they enter the
    /// lane in that order; the script hands out answers in `process()` call
    /// order, so a reordering shows as a mismatched payload.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_lane_keeps_one_clients_requests_in_order() {
        let _guard = TEST_GUARD.lock().await;
        let mut script = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| script = Some(h.runtime_mut().delegate_script.clone()),
            true,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        {
            let script = script.unwrap();
            let mut script = script.lock().unwrap();
            for payload in [b"first", b"secnd", b"third"] {
                script.push_back(ScriptedRun {
                    outbound: vec![app_out(payload)],
                    writes_context: None,
                });
            }
        }
        let key = test_delegate_key();
        let (a, b, c) = tokio::time::timeout(Duration::from_secs(5), async {
            futures::join!(
                send.send_to_handler(delegate_event(&key)),
                send.send_to_handler(delegate_event(&key)),
                send.send_to_handler(delegate_event(&key)),
            )
        })
        .await
        .expect("all three answered while the loop is held");
        assert_eq!(app_payloads(&a.unwrap()), vec![b"first".to_vec()]);
        assert_eq!(app_payloads(&b.unwrap()), vec![b"secnd".to_vec()]);
        assert_eq!(app_payloads(&c.unwrap()), vec![b"third".to_vec()]);
        gate.release();
        put.await.expect("join").expect("PUT answered");
        handle.abort();
    }

    /// A round-trip the lane hands to the loop (its first `process()` asked
    /// for something only the loop provides, here a user prompt) keeps the
    /// delegate to itself until it finishes: a later request for the same
    /// delegate must not run in between, or it would read and overwrite the
    /// context the round-trip's next leg depends on.
    ///
    /// The context model in the mock is last-write-wins per delegate, like
    /// the real cache, so the observations show any interleaving: B must
    /// observe what A's LAST leg wrote.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_handed_off_round_trip_is_not_overtaken_by_the_next_request() {
        let _guard = TEST_GUARD.lock().await;
        let mut handles = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                let rt = h.runtime_mut();
                handles = Some((
                    rt.delegate_script.clone(),
                    rt.delegate_calls.clone(),
                    rt.delegate_observations.clone(),
                ));
            },
            true,
        )
        .await;
        let (script, calls, observations) = handles.unwrap();
        {
            let mut script = script.lock().unwrap();
            // A, first leg (on the lane): prompts, so it needs the loop.
            script.push_back(ScriptedRun {
                outbound: prompt_outbound(),
                writes_context: Some(b"a1".to_vec()),
            });
            // A, resumed leg (on the loop).
            script.push_back(ScriptedRun {
                outbound: vec![app_out(b"a-done")],
                writes_context: Some(b"a2".to_vec()),
            });
            // B.
            script.push_back(ScriptedRun {
                outbound: vec![app_out(b"b-done")],
                writes_context: Some(b"b".to_vec()),
            });
        }
        let key = test_delegate_key();
        let send_ab = send.clone();
        let k = key.clone();
        let both = GlobalExecutor::spawn(async move {
            futures::join!(
                send_ab.send_to_handler(delegate_event(&k)),
                send_ab.send_to_handler(delegate_event(&k)),
            )
        });
        let probe = calls.clone();
        wait_until("A's first leg to run on the lane", || {
            probe.lock().unwrap().len() == 1
        })
        .await;
        // Negative assertion: sleep by necessity.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "B must wait for A's round-trip, which is waiting for the loop"
        );

        gate.release();
        let (a, b) = tokio::time::timeout(Duration::from_secs(10), both)
            .await
            .expect("both answered once the loop is free")
            .expect("join");
        assert_eq!(app_payloads(&a.unwrap()), vec![b"a-done".to_vec()]);
        assert_eq!(app_payloads(&b.unwrap()), vec![b"b-done".to_vec()]);
        let seen: Vec<Option<Vec<u8>>> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.observed_context.clone())
            .collect();
        assert_eq!(
            seen,
            vec![None, Some(b"a1".to_vec()), Some(b"a2".to_vec())],
            "A's resumed leg must read A's first leg, and B must run after A ended"
        );
        put.await.expect("join").expect("PUT answered");
        handle.abort();
    }

    /// The lane path keeps #5263's prohibition: an executor answering a
    /// delegate request with a variant that is not a delegate response
    /// reaches the client as an error, never as an empty success.
    ///
    /// FALSIFY: in `delegate_response_values`, make the `Ok(_other)` arm
    /// return `Ok(Vec::new())`; this test fails (it sees a successful empty
    /// response).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_lane_answers_an_unexpected_response_variant_with_an_error() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        handler.runtime_mut().enable_delegate_lane();
        handler
            .runtime_mut()
            .delegate_wrong_variant
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        // One loop round-trip first, so that the lane is installed (see
        // `a_forwarded_request_gives_its_delegate_back_to_the_lane`).
        put_local(
            &send,
            make_contract(b"lane_wrong_variant_warmup"),
            WrappedState::new(b"w".to_vec()),
        )
        .await;
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event(&test_delegate_key())),
        )
        .await
        .expect("answered")
        .expect("answered");
        assert!(
            matches!(response, ContractHandlerEvent::DelegateResponse(Err(_))),
            "an unexpected executor variant must reach the client as Err, got {response}"
        );
        handle.abort();
    }

    /// A delegate's context never reaches the client, on the loop or through
    /// the lane. The runtime consumes every `ContextUpdated`; this covers the
    /// contract loop's own refusal to pass one on, with a scripted executor
    /// that emits it raw.
    ///
    /// FALSIFY: accumulate `ContextUpdated` in
    /// `handle_delegate_with_contract_requests` (fails without the lane), or
    /// accept it in `delegate_lane::completes_without_loop` (fails with it).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_context_update_is_not_returned_to_the_client() {
        let _guard = TEST_GUARD.lock().await;
        for lane in [false, true] {
            let (mut handler, send) = build_handler(vec![]).await;
            if lane {
                handler.runtime_mut().enable_delegate_lane();
            }
            let script = handler.runtime_mut().delegate_script.clone();
            script.lock().unwrap().push_back(
                vec![
                    app_out(b"reply"),
                    OutboundDelegateMsg::ContextUpdated(DelegateContext::new(b"private".to_vec())),
                ]
                .into(),
            );
            let handle = GlobalExecutor::spawn(contract_handling(
                handler,
                crate::contract::user_input::AutoApprovePrompter,
            ));
            // One loop round-trip first, so that the lane is installed: a
            // request sent before that goes to the loop, and `lane = true`
            // would test the loop again (see
            // `a_forwarded_request_gives_its_delegate_back_to_the_lane`).
            put_local(
                &send,
                make_contract(b"context_update_warmup"),
                WrappedState::new(b"w".to_vec()),
            )
            .await;
            let response = tokio::time::timeout(
                Duration::from_secs(5),
                send.send_to_handler(delegate_event(&test_delegate_key())),
            )
            .await
            .expect("answered")
            .expect("answered");
            let ContractHandlerEvent::DelegateResponse(Ok(values)) = response else {
                panic!("expected a successful delegate response, got {response}");
            };
            assert!(
                matches!(
                    values.as_slice(),
                    [OutboundDelegateMsg::ApplicationMessage(m)] if m.payload == b"reply"
                ),
                "lane={lane}: only the reply may reach the client, got {values:?}"
            );
            handle.abort();
        }
    }

    /// A hosted user's request run on the lane runs under that user: the
    /// executor is handed the request's `user_context`, so the run gets that
    /// user's secrets and context.
    ///
    /// FALSIFY: in `delegate_lane::serve`, pass `None` instead of
    /// `user_context.as_ref()` to `runner.run`; the observed user is `None`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_lane_runs_a_hosted_request_under_its_user() {
        let _guard = TEST_GUARD.lock().await;
        let mut handles = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                let rt = h.runtime_mut();
                handles = Some((rt.delegate_script.clone(), rt.delegate_observations.clone()));
            },
            true,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        let (script, observations) = handles.unwrap();
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: vec![app_out(b"for-user")],
            writes_context: None,
        });
        let user = UserSecretContext::from_token(b"delegate-lane-hosted-user");
        let uid = *user.user_id();
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event_for(&test_delegate_key(), Some(user))),
        )
        .await
        .expect("answered on the lane while the loop is held")
        .expect("answered");
        assert_eq!(app_payloads(&response), vec![b"for-user".to_vec()]);
        let seen: Vec<_> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.secret_user)
            .collect();
        assert_eq!(
            seen,
            vec![Some(uid)],
            "the lane run must carry the request's user"
        );
        gate.release();
        put.await.expect("join").expect("PUT answered");
        handle.abort();
    }

    /// A client request carrying an inbound message only the node may deliver
    /// is forwarded to the loop by the lane and refused there, as before the
    /// lane: the delegate is never entered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_lane_forwards_a_forged_node_only_message_to_the_loops_refusal() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        handler.runtime_mut().enable_delegate_lane();
        let calls = handler.runtime_mut().delegate_calls.clone();
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        let key = test_delegate_key();
        let forged = ContractHandlerEvent::DelegateRequest {
            req: DelegateRequest::ApplicationMessages {
                key: key.clone(),
                params: Parameters::from(Vec::new()),
                inbound: vec![InboundDelegateMsg::UserResponse(
                    freenet_stdlib::prelude::UserInputResponse {
                        request_id: 1,
                        response: ClientResponse::new(b"yes".to_vec()),
                        context: DelegateContext::default(),
                    },
                )],
            },
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        };
        let response = tokio::time::timeout(Duration::from_secs(5), send.send_to_handler(forged))
            .await
            .expect("answered")
            .expect("answered");
        assert!(
            matches!(response, ContractHandlerEvent::DelegateResponse(Err(_))),
            "a forged node-only message must be refused, got {response}"
        );
        assert!(
            calls.lock().unwrap().is_empty(),
            "the delegate must not run"
        );
        handle.abort();
    }

    /// A prompter that records each prompt it is asked to show and then
    /// hangs until released, like a human who has not clicked yet. Unlike
    /// [`GatedPrompter`] a test can wait for the prompt to be SHOWN, which is
    /// the moment the delegate is parked.
    #[derive(Clone)]
    struct ObservedGatedPrompter {
        shown: Arc<std::sync::atomic::AtomicUsize>,
        release: Arc<tokio::sync::Semaphore>,
    }

    impl Default for ObservedGatedPrompter {
        fn default() -> Self {
            Self {
                shown: Arc::default(),
                release: Arc::new(tokio::sync::Semaphore::new(0)),
            }
        }
    }

    impl user_input::UserInputPrompter for ObservedGatedPrompter {
        async fn prompt(
            &self,
            _request: &UserInputRequest<'static>,
            _delegate_key: &str,
            _caller: user_input::CallerIdentity,
            _owner: Option<crate::wasm_runtime::UserId>,
        ) -> Option<(usize, ClientResponse<'static>)> {
            self.shown.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.release
                .acquire()
                .await
                .expect("prompt gate closed")
                .forget();
            Some((0, ClientResponse::new(b"approved".to_vec())))
        }
    }

    fn delegate_key_n(n: u8) -> DelegateKey {
        DelegateKey::new([n; 32], freenet_stdlib::prelude::CodeHash::new([n; 32]))
    }

    fn send_to(target: &DelegateKey, sender: &DelegateKey) -> OutboundDelegateMsg {
        OutboundDelegateMsg::SendDelegateMessage(freenet_stdlib::prelude::DelegateMessage::new(
            target.clone(),
            sender.clone(),
            b"hop".to_vec(),
        ))
    }

    /// A round-trip the lane handed to the loop that then PARKS (a prompt a
    /// human has not answered) keeps its delegate off the lane for the whole
    /// park: the park entry holds a gate claim. Deterministic: the prompt is
    /// held open until the test releases it, so the parked window is
    /// guaranteed to contain B's arrival.
    ///
    /// FALSIFY: in `DelegateParkCtx::park`, do not take `gate.hold(&key)` (set
    /// `_lane_claim: None`); B runs on the lane while A is parked and the
    /// call count reaches 2 before the release.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_parked_lane_round_trip_keeps_its_delegate_off_the_lane() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        handler.runtime_mut().enable_delegate_lane();
        let rt = handler.runtime_mut();
        let (script, calls, observations) = (
            rt.delegate_script.clone(),
            rt.delegate_calls.clone(),
            rt.delegate_observations.clone(),
        );
        {
            let mut script = script.lock().unwrap();
            script.push_back(ScriptedRun {
                outbound: prompt_outbound(),
                writes_context: Some(b"a1".to_vec()),
            });
            script.push_back(ScriptedRun {
                outbound: vec![app_out(b"a-done")],
                writes_context: Some(b"a2".to_vec()),
            });
            script.push_back(ScriptedRun {
                outbound: vec![app_out(b"b-done")],
                writes_context: Some(b"b".to_vec()),
            });
        }
        let prompter = ObservedGatedPrompter::default();
        let handle = GlobalExecutor::spawn(contract_handling(handler, prompter.clone()));
        let send = Arc::new(send);
        let key = test_delegate_key();

        let (s, k) = (send.clone(), key.clone());
        let a = GlobalExecutor::spawn(async move { s.send_to_handler(delegate_event(&k)).await });
        let shown = prompter.shown.clone();
        wait_until("A to park on its prompt", || {
            shown.load(std::sync::atomic::Ordering::SeqCst) == 1
        })
        .await;
        let (s, k) = (send.clone(), key.clone());
        let b = GlobalExecutor::spawn(async move { s.send_to_handler(delegate_event(&k)).await });
        // Negative assertion: a sleep by necessity.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "B must not run while A is parked mid-round-trip"
        );
        assert!(!b.is_finished());

        prompter.release.add_permits(1);
        let a = tokio::time::timeout(Duration::from_secs(5), a)
            .await
            .expect("A answered")
            .expect("join")
            .expect("answered");
        let b = tokio::time::timeout(Duration::from_secs(5), b)
            .await
            .expect("B answered")
            .expect("join")
            .expect("answered");
        assert_eq!(app_payloads(&a), vec![b"a-done".to_vec()]);
        assert_eq!(app_payloads(&b), vec![b"b-done".to_vec()]);
        let seen: Vec<Option<Vec<u8>>> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.observed_context.clone())
            .collect();
        assert_eq!(seen, vec![None, Some(b"a1".to_vec()), Some(b"a2".to_vec())]);
        handle.abort();
    }

    /// Units the lane hands over are not stranded when more arrive than the
    /// loop drains per iteration. `units_ready` stores ONE permit however
    /// many units are pushed, so without the `has_pending_unit` guard before
    /// the select, everything past two batches waits for unrelated traffic.
    ///
    /// FALSIFY: remove the `gate.has_pending_unit()` `continue` in
    /// `contract_handling`; the last requests time out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lane_units_past_two_drain_batches_are_not_stranded() {
        let _guard = TEST_GUARD.lock().await;
        let mut handles = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                let rt = h.runtime_mut();
                handles = Some((rt.delegate_script.clone(), rt.delegate_calls.clone()));
            },
            true,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        let (script, calls) = handles.unwrap();
        // Every unit the lane may hold at once: more than two drain batches
        // (`MAX_LANE_UNITS_PER_ITERATION` each) while the loop is held.
        let n = delegate_lane::MAX_PENDING_UNITS;
        assert!(n > 2 * MAX_LANE_UNITS_PER_ITERATION);
        let sink = delegate_key_n(0x70);
        let keys: Vec<DelegateKey> = (0..n).map(|i| delegate_key_n(0x80 + i as u8)).collect();
        {
            let mut script = script.lock().unwrap();
            // Each first leg sends a message to another delegate: work only the
            // loop does, so every run is handed off as a unit.
            for k in &keys {
                script.push_back(vec![send_to(&sink, k)].into());
            }
        }
        let mut requests = Vec::new();
        for k in keys.clone() {
            let s = send.clone();
            requests.push(GlobalExecutor::spawn(async move {
                s.send_to_handler(delegate_event(&k)).await
            }));
        }
        let probe = calls.clone();
        wait_until("every first leg to run on the lane and hand off", || {
            probe.lock().unwrap().len() == n
        })
        .await;

        gate.release();
        for (i, r) in requests.into_iter().enumerate() {
            tokio::time::timeout(Duration::from_secs(5), r)
                .await
                .unwrap_or_else(|_| panic!("request {i} of {n} was stranded"))
                .expect("join")
                .expect("answered");
        }
        put.await.expect("join").expect("PUT answered");
        handle.abort();
    }

    /// An inter-delegate message to a target whose round-trip the lane has
    /// handed to the loop is DELIVERED, after that round-trip: the hop runs
    /// the target's pending unit first, as every other loop entry does. It
    /// used to be dropped, a silent loss that grows with load.
    ///
    /// Shape: D's and then T's first legs run on the lane while the loop is
    /// held, and both hand off. The loop drains D's unit first; D messages T,
    /// which still has its unit pending.
    ///
    /// FALSIFY: in the hop, go back to `gate.claim_unless_pending(&target_key)`
    /// and drop on `None`; T never receives D's message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_hop_runs_its_targets_handed_off_round_trip_and_then_delivers() {
        let _guard = TEST_GUARD.lock().await;
        let d = delegate_key_n(0x63);
        let t = delegate_key_n(0x64);
        let z = delegate_key_n(0x65);
        let mut handles = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                let rt = h.runtime_mut();
                handles = Some((
                    rt.delegate_script.clone(),
                    rt.delegate_calls.clone(),
                    rt.delegate_observations.clone(),
                ));
            },
            true,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        let (script, calls, observations) = handles.unwrap();
        {
            let mut script = script.lock().unwrap();
            script.push_back(vec![send_to(&t, &d)].into()); // D, first leg
            script.push_back(vec![send_to(&z, &t)].into()); // T, first leg
        }
        let (s, k) = (send.clone(), d.clone());
        let d_req =
            GlobalExecutor::spawn(async move { s.send_to_handler(delegate_event(&k)).await });
        let probe = calls.clone();
        wait_until("D's first leg on the lane", || {
            probe.lock().unwrap().len() == 1
        })
        .await;
        let (s, k) = (send.clone(), t.clone());
        let t_req =
            GlobalExecutor::spawn(async move { s.send_to_handler(delegate_event(&k)).await });
        let probe = calls.clone();
        wait_until("T's first leg on the lane", || {
            probe.lock().unwrap().len() == 2
        })
        .await;

        gate.release();
        for r in [d_req, t_req] {
            tokio::time::timeout(Duration::from_secs(5), r)
                .await
                .expect("answered")
                .expect("join")
                .expect("answered");
        }
        put.await.expect("join").expect("PUT answered");
        handle.abort();

        let t_runs: Vec<Vec<&'static str>> = observations
            .lock()
            .unwrap()
            .iter()
            .filter(|o| o.delegate_key == t)
            .map(|o| o.inbound_kinds.clone())
            .collect();
        assert_eq!(
            t_runs,
            vec![
                vec!["ApplicationMessage"],
                Vec::new(),
                vec!["DelegateMessage"],
            ],
            "T's handed-off round-trip must finish (its first leg, then its \
             continuation) and THEN receive D's message, not lose it"
        );
    }

    /// A delegate run the LOOP starts (here a contract notification, a
    /// two-leg round-trip) is not interleaved with a lane run of the same
    /// delegate: a lane request arriving mid-round-trip is FORWARDED to the
    /// loop instead of run, because the notification path claims the
    /// delegate (`claim_delegate`). The round-trip is held BETWEEN its two
    /// `process()` calls, with the delegate runner's lock released, so only
    /// the gate can stop the lane.
    ///
    /// FALSIFY: in `handle_delegate_notification`, replace the
    /// `claim_delegate(..)` call with `None`; the lane runs the request
    /// between the notification's two legs instead of forwarding it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lane_request_does_not_run_inside_a_loop_notification_round_trip() {
        use crate::contract::delegate_lane::{DelegateRunner, LaneRequest, LoopForward};
        struct Collect(tokio::sync::mpsc::UnboundedSender<LaneRequest>);
        impl LoopForward for Collect {
            fn forward(&self, request: LaneRequest, _ticket: delegate_lane::LaneTicket) {
                self.0.send(request).expect("test receiver alive");
            }
        }
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        handler.runtime_mut().enable_delegate_lane();
        let key = delegate_key_n(0x66);
        let rt = handler.runtime_mut();
        rt.registered_params
            .lock()
            .unwrap()
            .insert(key.clone(), Some(Vec::new()));
        let observations = rt.delegate_observations.clone();
        let script = rt.delegate_script.clone();
        {
            let mut script = script.lock().unwrap();
            // Notification, first leg: an inter-delegate message, so the
            // round-trip continues with a second leg after the hop.
            script.push_back(vec![send_to(&delegate_key_n(0x67), &key)].into());
            // The hop's target (another delegate, so not an interleaving of
            // this one).
            script.push_back(Vec::new().into());
            // Notification, second leg.
            script.push_back(Vec::new().into());
            script.push_back(ScriptedRun {
                outbound: vec![app_out(b"lane")],
                writes_context: None,
            });
        }
        let pause = crate::contract::executor::mock_wasm_runtime::PauseAfterNextRun::default();
        *rt.delegate_pause_after.lock().unwrap() = Some(pause.clone());
        let runner: Arc<dyn DelegateRunner> = rt.delegate_lane.clone().expect("lane enabled");

        let gate = delegate_lane::DelegateGate::new();
        let (resume_tx, _resume_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(resume_tx);
        park.set_gate(gate.clone());
        let (intake_tx, intake_rx) = tokio::sync::mpsc::channel(8);
        let (forward_tx, mut forwarded) = tokio::sync::mpsc::unbounded_channel();
        let lane = GlobalExecutor::spawn(delegate_lane::run_lane(
            runner,
            gate,
            Arc::new(Collect(forward_tx)),
            intake_rx,
        ));

        let k = key.clone();
        let notification = GlobalExecutor::spawn(async move {
            let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
            handle_delegate_notification(
                &mut handler,
                notification_for(&k),
                &prompter,
                Some(&mut park),
            )
            .await;
        });
        let reached = pause.reached.clone();
        wait_until("the notification's first leg to finish", || {
            reached.load(std::sync::atomic::Ordering::SeqCst)
        })
        .await;

        let (responder, _answer) = tokio::sync::oneshot::channel();
        intake_tx
            .send(LaneRequest {
                id: 1,
                responder,
                req: DelegateRequest::ApplicationMessages {
                    key: key.clone(),
                    params: Parameters::from(Vec::new()),
                    inbound: vec![InboundDelegateMsg::ApplicationMessage(
                        freenet_stdlib::prelude::ApplicationMessage::new(b"go".to_vec()),
                    )],
                },
                origin_contract: None,
                connection_scope: crate::client_events::ConnectionScope::Local,
                user_context: None,
                priority: fair_queue::Priority::ClientLocal,
            })
            .await
            .expect("lane is up");
        let sent_on = tokio::time::timeout(Duration::from_secs(5), forwarded.recv())
            .await
            .expect("the lane must forward the request, not run it, mid-round-trip")
            .expect("forwarder open");
        assert_eq!(sent_on.id, 1);

        pause.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), notification)
            .await
            .expect("the notification run completes")
            .expect("join");
        let kinds: Vec<Vec<&'static str>> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.inbound_kinds.clone())
            .collect();
        assert_eq!(
            kinds,
            vec![
                vec!["ContractNotification"],
                vec!["DelegateMessage"],
                Vec::new()
            ],
            "nothing but the hop's target ran between (or after) the \
             notification's two legs on the lane"
        );
        lane.abort();
    }

    /// A request the lane FORWARDED releases its delegate once the loop has
    /// handled it: the next request for that delegate runs on the lane again,
    /// even while the loop is stuck in contract WASM.
    ///
    /// FALSIFY: make `LoopOwned::drop` not decrement the user's count; the
    /// delegate stays loop-owned, the second request is forwarded to the held
    /// loop and is not answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_forwarded_request_gives_its_delegate_back_to_the_lane() {
        let _guard = TEST_GUARD.lock().await;
        let blocking = make_contract(b"lane_release_blocking_contract");
        let hold = Arc::new(crate::contract::executor::mock_wasm_runtime::BlockingGate::default());
        let (mut handler, send) = build_handler(vec![(
            *blocking.key().id(),
            ValidateOverride::Block(hold.clone()),
        )])
        .await;
        let _release = ReleaseOnDrop(hold.clone());
        handler.runtime_mut().enable_delegate_lane();
        let script = handler.runtime_mut().delegate_script.clone();
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        let send = Arc::new(send);
        let key = delegate_key_n(0x68);
        // One loop round-trip first: `contract_handling` installs the lane
        // before its loop starts, so once the loop has answered anything,
        // later delegate requests go through the lane. Without this the first
        // request below can reach the loop directly (sent before the lane
        // existed), mark nothing, and the test passes for the wrong reason.
        put_local(
            &send,
            make_contract(b"lane_release_warmup"),
            WrappedState::new(b"w".to_vec()),
        )
        .await;
        // A request the lane never runs: forwarded to the loop.
        tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(ContractHandlerEvent::DelegateRequest {
                req: DelegateRequest::UnregisterDelegate(key.clone()),
                origin_contract: None,
                connection_scope: crate::client_events::ConnectionScope::Local,
                user_context: None,
                lane_ticket: Default::default(),
            }),
        )
        .await
        .expect("the loop answers the forwarded request")
        .expect("answered");

        // Now hold the loop in contract WASM.
        let s = send.clone();
        let put = GlobalExecutor::spawn(async move {
            s.send_to_handler(ContractHandlerEvent::PutQuery {
                key: blocking.key(),
                state: WrappedState::new(b"s".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(blocking),
                origin: crate::contract::PutOrigin::LocalClient,
            })
            .await
        });
        let probe = hold.clone();
        wait_until("the loop to be held in contract WASM", || probe.entered()).await;

        script.lock().unwrap().push_back(ScriptedRun {
            outbound: vec![app_out(b"lane")],
            writes_context: None,
        });
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event(&key)),
        )
        .await
        .expect("the delegate is free again: the lane must answer while the loop is held")
        .expect("answered");
        assert_eq!(app_payloads(&response), vec![b"lane".to_vec()]);
        hold.release();
        put.await.expect("join").expect("PUT answered");
        handle.abort();
    }

    /// A lane unit for `key` whose first `process()` call (made by the lane)
    /// returned `first_values`.
    fn unit_for(
        key: &DelegateKey,
        id: u64,
        first_values: Vec<OutboundDelegateMsg>,
    ) -> (
        delegate_lane::LaneUnit,
        tokio::sync::oneshot::Receiver<(handler::EventId, ContractHandlerEvent)>,
    ) {
        let (responder, rx) = tokio::sync::oneshot::channel();
        (
            delegate_lane::LaneUnit {
                key: key.clone(),
                id,
                responder,
                req: DelegateRequest::ApplicationMessages {
                    key: key.clone(),
                    params: Parameters::from(Vec::new()),
                    inbound: Vec::new(),
                },
                origin_contract: None,
                connection_scope: crate::client_events::ConnectionScope::Local,
                user_context: None,
                first_values,
                priority: fair_queue::Priority::ClientLocal,
            },
            rx,
        )
    }

    /// A waker that records, at the moment it is woken, whether `gate` still
    /// tracks `key`. A tokio oneshot wakes its receiver's waker synchronously
    /// inside `send`, so polling a client's answer future once with this
    /// waker captures the gate state AT the instant the client is answered.
    struct SnapshotOnWake {
        gate: Arc<delegate_lane::DelegateGate>,
        key: DelegateKey,
        tracked_at_wake: std::sync::Mutex<Option<bool>>,
    }

    impl std::task::Wake for SnapshotOnWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let mut at = self.tracked_at_wake.lock().unwrap();
            if at.is_none() {
                *at = Some(self.gate.is_tracking(&self.key));
            }
        }
    }

    impl SnapshotOnWake {
        fn new(gate: &Arc<delegate_lane::DelegateGate>, key: &DelegateKey) -> Arc<Self> {
            Arc::new(Self {
                gate: gate.clone(),
                key: key.clone(),
                tracked_at_wake: std::sync::Mutex::new(None),
            })
        }

        /// Poll `fut` once with this waker; it must be pending.
        fn register<F: std::future::Future + Unpin>(self: &Arc<Self>, fut: &mut F) {
            let waker = std::task::Waker::from(self.clone());
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(
                std::pin::Pin::new(fut).poll(&mut cx).is_pending(),
                "the client is not answered before the run"
            );
        }

        fn tracked_at_wake(&self) -> Option<bool> {
            *self.tracked_at_wake.lock().unwrap()
        }
    }

    /// The loop's `DelegateRequest` arm holds a forwarded request's
    /// loop-owned mark for the whole run, and releases it BEFORE the client
    /// is answered: so the client's next request finds the delegate free.
    ///
    /// The mark is a ticket from a test-owned gate, carried in the event as
    /// the lane's forwarder carries it. The mock's run hook samples the gate
    /// during the run; a waker on the client's answer samples it at the
    /// answer.
    ///
    /// FALSIFY: in the `DelegateRequest` arm of `handle_contract_event`, bind
    /// `lane_ticket: _` and pass `ticket: Default::default()` (the mark is
    /// gone during the run); or in `dispatch_delegate_request` move
    /// `release.release()` after `send_delegate_response` in the `Completed`
    /// arm (the mark is still held when the client is woken).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_loop_holds_a_forwarded_mark_for_the_run_and_releases_it_before_answering() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let key = delegate_key_n(0x6C);
        let gate = delegate_lane::DelegateGate::new();
        let during = Arc::new(std::sync::Mutex::new(Vec::new()));
        // The run waits (bounded) until the test has registered its waker on
        // the answer, so the loop cannot answer before the waker is in place.
        let registered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let rt = handler.runtime_mut();
            rt.delegate_script.lock().unwrap().push_back(ScriptedRun {
                outbound: vec![app_out(b"done")],
                writes_context: None,
            });
            let (g, d, r) = (gate.clone(), during.clone(), registered.clone());
            *rt.delegate_run_hook.lock().unwrap() = Some(Box::new(move |k: &DelegateKey| {
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while !r.load(std::sync::atomic::Ordering::SeqCst)
                    && std::time::Instant::now() < deadline
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                d.lock().unwrap().push(g.is_tracking(k));
            }));
        }
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        let ContractHandlerEvent::DelegateRequest {
            req,
            origin_contract,
            connection_scope,
            user_context,
            ..
        } = delegate_event(&key)
        else {
            panic!("delegate_event builds a DelegateRequest");
        };
        let mut answer = Box::pin(send.send_to_handler(ContractHandlerEvent::DelegateRequest {
            req,
            origin_contract,
            connection_scope,
            user_context,
            lane_ticket: gate.ticket_for_test(&key, None),
        }));
        let snap = SnapshotOnWake::new(&gate, &key);
        snap.register(&mut answer);
        registered.store(true, std::sync::atomic::Ordering::SeqCst);
        wait_until("the client to be answered", || {
            snap.tracked_at_wake().is_some()
        })
        .await;
        let response = tokio::time::timeout(Duration::from_secs(5), answer)
            .await
            .expect("answered")
            .expect("answer received");
        assert_eq!(app_payloads(&response), vec![b"done".to_vec()]);
        assert_eq!(
            *during.lock().unwrap(),
            vec![true],
            "the mark is held while the loop runs the forwarded request"
        );
        assert_eq!(
            snap.tracked_at_wake(),
            Some(false),
            "the mark is released before the client is answered"
        );
        handle.abort();
    }

    /// A lane continuation drained by the loop releases the claim it was
    /// taken with BEFORE its client is answered.
    ///
    /// FALSIFY: in `dispatch_delegate_request` move `release.release()` after
    /// `send_delegate_response` in the `Completed` arm; the claim is still
    /// held when the client is woken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_drained_continuation_releases_its_claim_before_answering() {
        let _guard = TEST_GUARD.lock().await;
        let key = delegate_key_n(0x6D);
        let (mut handler, mut park, gate, _observations, mut answers) =
            hop_harness(vec![(key.clone(), vec![app_out(b"done")])], 0).await;
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        let mut answer = answers.pop().expect("one client");
        let snap = SnapshotOnWake::new(&gate, &key);
        snap.register(&mut answer);
        let (claim, unit) = gate.take_next_unit().expect("the unit");
        run_lane_unit(&mut handler, &mut park, &prompter, unit, Some(claim)).await;
        assert_eq!(
            snap.tracked_at_wake(),
            Some(false),
            "the claim is released before the client is answered"
        );
        let (_, response) = answer.await.expect("answered");
        assert_eq!(app_payloads(&response), vec![b"done".to_vec()]);
    }

    /// A handler with a mock lane runner, a park context sharing a gate with
    /// it, and units left pending on that gate, without the loop: the test
    /// drives the loop's unit runs itself, so it can read the park context's
    /// counters afterwards.
    async fn hop_harness(
        units: Vec<(DelegateKey, Vec<OutboundDelegateMsg>)>,
        script_writes: usize,
    ) -> (
        MockWasmContractHandler,
        delegate_park::DelegateParkCtx,
        Arc<delegate_lane::DelegateGate>,
        crate::contract::executor::mock_wasm_runtime::DelegateObservations,
        Vec<tokio::sync::oneshot::Receiver<(handler::EventId, ContractHandlerEvent)>>,
    ) {
        let (mut handler, _send) = build_handler(vec![]).await;
        std::mem::forget(_send);
        handler.runtime_mut().enable_delegate_lane();
        let rt = handler.runtime_mut();
        let observations = rt.delegate_observations.clone();
        {
            let mut script = rt.delegate_script.lock().unwrap();
            for _ in 0..script_writes {
                script.push_back(ScriptedRun {
                    outbound: Vec::new(),
                    writes_context: Some(b"clobbered".to_vec()),
                });
            }
        }
        let gate = delegate_lane::DelegateGate::new();
        let (resume_tx, resume_rx) = tokio::sync::mpsc::unbounded_channel();
        std::mem::forget(resume_rx);
        let mut park = delegate_park::DelegateParkCtx::new(resume_tx);
        park.set_gate(gate.clone());
        let mut answers = Vec::new();
        for (i, (key, first)) in units.into_iter().enumerate() {
            let (unit, rx) = unit_for(&key, 1000 + i as u64, first);
            gate.hand_off_for_test(unit);
            answers.push(rx);
        }
        (handler, park, gate, observations, answers)
    }

    /// D's handed-off round-trip messages T, whose own round-trip is pending;
    /// T's round-trip (run first, nested in the hop) messages D back. D is
    /// suspended mid-round-trip in that hop, so T's message to D is DROPPED
    /// and counted, D is never entered in between, and D's continuation reads
    /// the context D's own first leg left.
    ///
    /// FALSIFY: remove the `is_mid_hop(&target_key)` check from the hop (D is
    /// entered with T's message and D's continuation reads "clobbered"); or
    /// do not register D with `enter_hop_unit` (same).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_nested_hop_back_into_its_suspended_caller_is_dropped_and_counted() {
        let _guard = TEST_GUARD.lock().await;
        let d = delegate_key_n(0x71);
        let t = delegate_key_n(0x72);
        let (mut handler, mut park, gate, observations, answers) = hop_harness(
            vec![
                (d.clone(), vec![send_to(&t, &d)]),
                (t.clone(), vec![send_to(&d, &t)]),
            ],
            8,
        )
        .await;
        // D's first leg (made by the lane) left this context.
        handler
            .runtime_mut()
            .delegate_contexts
            .lock()
            .unwrap()
            .insert((d.clone(), None), b"d1".to_vec());
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        let (_claim, unit) = gate.take_next_unit().expect("D's unit first");
        assert_eq!(unit.key, d);
        run_lane_unit(&mut handler, &mut park, &prompter, unit, None).await;
        drop(_claim);

        assert_eq!(
            park.dropped_hops(),
            1,
            "T's message to D is dropped and counted"
        );
        let d_runs: Vec<_> = observations
            .lock()
            .unwrap()
            .iter()
            .filter(|o| o.delegate_key == d)
            .map(|o| (o.inbound_kinds.clone(), o.observed_context.clone()))
            .collect();
        assert_eq!(
            d_runs,
            vec![(Vec::new(), Some(b"d1".to_vec()))],
            "D runs once, its continuation, reading its own first leg's context"
        );
        let t_kinds: Vec<_> = observations
            .lock()
            .unwrap()
            .iter()
            .filter(|o| o.delegate_key == t)
            .map(|o| o.inbound_kinds.clone())
            .collect();
        assert_eq!(
            t_kinds,
            vec![Vec::new(), vec!["DelegateMessage"]],
            "T's continuation runs first, then D's message is delivered"
        );
        assert!(
            gate.take_next_unit().is_none(),
            "T's unit was run by the hop"
        );
        for a in answers {
            assert!(a.await.is_ok(), "both clients answered");
        }
    }

    /// Nesting stops at ONE level: inside the hop's nested run of T's unit, a
    /// hop from T to X, which has its own pending unit, is dropped and counted
    /// rather than nesting again; X's unit stays pending for the loop.
    ///
    /// FALSIFY: take the `else` (claim and run the unit) branch even when
    /// `in_hop_unit()`; X's unit is run nested and the count is 0.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_second_level_hop_to_a_pending_unit_is_dropped_and_counted() {
        let _guard = TEST_GUARD.lock().await;
        let d = delegate_key_n(0x73);
        let t = delegate_key_n(0x74);
        let x = delegate_key_n(0x75);
        let (mut handler, mut park, gate, observations, _answers) = hop_harness(
            vec![
                (d.clone(), vec![send_to(&t, &d)]),
                (t.clone(), vec![send_to(&x, &t)]),
                (x.clone(), vec![app_out(b"x")]),
            ],
            8,
        )
        .await;
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        let (_claim, unit) = gate.take_next_unit().expect("D's unit first");
        assert_eq!(unit.key, d);
        run_lane_unit(&mut handler, &mut park, &prompter, unit, None).await;
        drop(_claim);

        assert_eq!(
            park.dropped_hops(),
            1,
            "T's message to X is dropped and counted"
        );
        assert!(
            !observations
                .lock()
                .unwrap()
                .iter()
                .any(|o| o.delegate_key == x),
            "X is not entered inside the nested run"
        );
        let (_c, left) = gate.take_next_unit().expect("X's unit is still pending");
        assert_eq!(left.key, x);
    }

    /// Lane units cannot starve fair-queue contract work: with many units
    /// pending, the loop runs at most `MAX_LANE_UNITS_PER_ITERATION` of them
    /// before the next fair-queue event.
    ///
    /// Shape: the loop is held in one contract's validate while
    /// `MAX_PENDING_UNITS` (16) delegates
    /// hand off a round-trip each; a second PUT (whose validate also blocks)
    /// is queued. When the first is released, the loop drains units, then
    /// pops the second PUT and blocks in its validate, so the number of units
    /// run by then is frozen and can be read.
    ///
    /// FALSIFY: drain `MAX_RESUME_DRAIN_BATCH` (16) units per iteration
    /// instead; 16 units have run when the second PUT starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fair_queue_work_runs_between_lane_units() {
        let _guard = TEST_GUARD.lock().await;
        let second = make_contract(b"lane_fairness_second_contract");
        let second_gate =
            Arc::new(crate::contract::executor::mock_wasm_runtime::BlockingGate::default());
        let mut handles = None;
        let sg = second_gate.clone();
        let second_id = *second.key().id();
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                let rt = h.runtime_mut();
                rt.validate_overrides
                    .insert(second_id, ValidateOverride::Block(sg));
                handles = Some((rt.delegate_script.clone(), rt.delegate_calls.clone()));
            },
            true,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        let _release2 = ReleaseOnDrop(second_gate.clone());
        let (script, calls) = handles.unwrap();
        let n = delegate_lane::MAX_PENDING_UNITS;
        let sink = delegate_key_n(0x6F);
        let keys: Vec<DelegateKey> = (0..n).map(|i| delegate_key_n(0x20 + i as u8)).collect();
        {
            let mut script = script.lock().unwrap();
            for k in &keys {
                script.push_back(vec![send_to(&sink, k)].into());
            }
        }
        // The second PUT goes into the loop's channel first; the loop is
        // held, so it waits there.
        let s = send.clone();
        let put2 = GlobalExecutor::spawn(async move {
            s.send_to_handler(ContractHandlerEvent::PutQuery {
                key: second.key(),
                state: WrappedState::new(b"s2".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(second),
                origin: crate::contract::PutOrigin::LocalClient,
            })
            .await
        });
        let mut requests = Vec::new();
        for k in keys {
            let s = send.clone();
            requests.push(GlobalExecutor::spawn(async move {
                s.send_to_handler(delegate_event(&k)).await
            }));
        }
        let probe = calls.clone();
        wait_until("every first leg to hand off", || {
            probe.lock().unwrap().len() == n
        })
        .await;
        // Margin for the second PUT's task, spawned before the 40 requests
        // whose lane runs were just observed, to have sent.
        tokio::time::sleep(Duration::from_millis(100)).await;

        gate.release();
        let probe = second_gate.clone();
        wait_until("the loop to reach the second PUT", || probe.entered()).await;
        // Each unit run is two `process()` calls: the hop to `sink`, then the
        // round-trip's continuation.
        let units_run = (calls.lock().unwrap().len() - n) / 2;
        assert!(
            units_run <= MAX_LANE_UNITS_PER_ITERATION,
            "{units_run} lane units ran before one fair-queue event; at most \
             {MAX_LANE_UNITS_PER_ITERATION} may"
        );
        second_gate.release();
        for r in requests {
            tokio::time::timeout(Duration::from_secs(10), r)
                .await
                .expect("every unit still completes")
                .expect("join")
                .expect("answered");
        }
        put.await.expect("join").expect("PUT answered");
        put2.await.expect("join").expect("second PUT answered");
        handle.abort();
    }

    /// THE #5544 REGRESSION TEST: unrelated contract work must keep draining
    /// while a delegate sits parked on a permission prompt.
    ///
    /// Before the fix, `prompter.prompt(...)` was awaited on the serial
    /// `contract_handling` loop, so a delegate awaiting a human froze every
    /// GET/PUT/UPDATE/subscribe on the node for up to `USER_INPUT_TIMEOUT`
    /// (60s). Asserting only that the delegate still works would NOT catch a
    /// regression to inline blocking — the delegate works either way. What
    /// distinguishes the two is whether anything ELSE can run meanwhile, so
    /// that is what this asserts, under a timeout far below 60s.
    #[tokio::test]
    async fn parked_delegate_prompt_does_not_block_the_loop() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let calls_probe = handler.runtime_mut().delegate_calls.clone();
        script.lock().unwrap().push_back(prompt_outbound().into());

        // A locally stored contract, so the GET below needs no network and its
        // only possible source of delay is the loop being blocked.
        let contract_c = make_contract(b"park_c_cached");
        let key_c = contract_c.key();

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        let put_c = put_local(
            send.as_ref(),
            contract_c,
            WrappedState::new(b"c_state".to_vec()),
        )
        .await;
        assert!(
            matches!(
                put_c,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "seed PUT for C must succeed, got {put_c}"
        );

        // Drive the delegate on a background task: it emits RequestUserInput,
        // parks, and stays parked until the gate opens.
        let send_d = send.clone();
        let key_d = test_delegate_key();
        let delegate_task: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(
                async move { send_d.send_to_handler(delegate_event(&key_d)).await },
            );

        // Let the loop pick up the delegate request and park it.
        let parked_calls = calls_probe.clone();
        wait_until("the delegate to be entered and park", || {
            parked_calls.lock().unwrap().len() == 1
        })
        .await;

        // The crux. Inline blocking makes this time out.
        let get_c = tokio::time::timeout(
            Duration::from_secs(2),
            send.send_to_handler(ContractHandlerEvent::GetQuery {
                instance_id: *key_c.id(),
                return_contract_code: false,
            }),
        )
        .await
        .expect(
            "a local-store GET must NOT block behind a delegate parked on a \
             user prompt (#5544)",
        )
        .expect("GET for C must respond");
        match get_c {
            ContractHandlerEvent::GetResponse { response, .. } => {
                let store = response.expect("GET for C must succeed");
                assert_eq!(
                    store.state.expect("C has state").as_ref(),
                    b"c_state",
                    "GET must return C's stored state"
                );
            }
            other => panic!("expected GetResponse for C, got {other}"),
        }

        // Release the human: the delegate resumes and its client is answered.
        gate.add_permits(1);
        let resp = tokio::time::timeout(Duration::from_secs(5), delegate_task)
            .await
            .expect("the parked delegate must resolve once the prompt is answered")
            .expect("delegate task join")
            .expect("delegate request must be answered");
        assert!(
            matches!(resp, ContractHandlerEvent::DelegateResponse(_)),
            "parked delegate must answer its original client exactly once, got {resp}"
        );

        handle.abort();
    }

    /// #5542. The mapping from a resolved network operation to the message the
    /// delegate actually receives, covering every outcome including the ones
    /// that cannot happen by construction.
    ///
    /// Pure and exhaustive on purpose: the off-loop task, the resume handler
    /// and the `ParkGuard`'s panic path all funnel through this one function,
    /// and the failure this pins is a failure arm quietly producing a SUCCESS
    /// shape — telling a delegate its subscription is live when the node cannot
    /// say that.
    #[test]
    #[allow(clippy::wildcard_enum_match_arm)]
    fn contract_op_response_msg_maps_every_outcome() {
        use delegate_park::{ContractOpKind, ContractOpOutcome};
        let id = ContractInstanceId::new([4u8; 32]);
        let ctx = DelegateContext::new(b"cont".to_vec());

        let found = contract_op_response_msg(
            ContractOpKind::Get,
            id,
            ctx.clone(),
            ContractOpOutcome::Fetched(Some(WrappedState::new(b"hello".to_vec()))),
        );
        match found {
            InboundDelegateMsg::GetContractResponse(r) => {
                assert_eq!(r.state.as_deref(), Some(&b"hello"[..]));
                assert_eq!(r.context.as_ref(), ctx.as_ref(), "context must round-trip");
            }
            other => panic!("a resolved GET must answer with GetContractResponse, got {other:?}"),
        }

        let get_failed = contract_op_response_msg(
            ContractOpKind::Get,
            id,
            ctx.clone(),
            ContractOpOutcome::Failed("boom".to_string()),
        );
        match get_failed {
            InboundDelegateMsg::GetContractResponse(r) => {
                assert!(r.state.is_none(), "a failed GET must not fabricate a state")
            }
            other => panic!("a failed GET must still answer the delegate, got {other:?}"),
        }

        let subscribed = contract_op_response_msg(
            ContractOpKind::Subscribe,
            id,
            ctx.clone(),
            ContractOpOutcome::Subscribed,
        );
        match subscribed {
            InboundDelegateMsg::SubscribeContractResponse(r) => {
                assert!(r.result.is_ok(), "a completed subscribe must report Ok")
            }
            other => panic!("expected SubscribeContractResponse, got {other:?}"),
        }

        let sub_failed = contract_op_response_msg(
            ContractOpKind::Subscribe,
            id,
            ctx,
            ContractOpOutcome::Failed("no hosting peers".to_string()),
        );
        match sub_failed {
            InboundDelegateMsg::SubscribeContractResponse(r) => {
                let err = r
                    .result
                    .expect_err("a failed subscribe MUST NOT be reported as success");
                assert!(
                    err.contains("no hosting peers"),
                    "the delegate must be told WHY, got {err:?}"
                );
            }
            other => panic!("expected SubscribeContractResponse, got {other:?}"),
        }
    }

    /// #5542. The subscription-registry hook is installed ONLY when the
    /// network subscription actually succeeded.
    ///
    /// This is the concrete form of the warning on the issue: that map is a
    /// local notification hook and nothing in `ring/` reads it, so a hook
    /// installed for a subscription that never got established gives a delegate
    /// that believes it is subscribed and then never hears anything — the
    /// silent-on-both-sides failure, one layer up.
    #[tokio::test]
    async fn the_notification_hook_is_installed_only_on_a_successful_subscribe() {
        use delegate_park::{
            ContractOpKind, ContractOpOutcome, PendingContractOp, ResolvedContractOp,
        };
        let dkey = DelegateKey::new(
            [21u8; 32],
            freenet_stdlib::prelude::CodeHash::new([21u8; 32]),
        );
        let ok_id = ContractInstanceId::new([22u8; 32]);
        let bad_id = ContractInstanceId::new([23u8; 32]);
        // Global registry: use ids unique to this test so it does not race the
        // rest of the suite.
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            &ok_id,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            &bad_id,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );

        let (mut handler, _send) = build_handler(vec![]).await;
        let _ = apply_resolved_contract_op(
            &mut handler,
            ResolvedContractOp {
                pending: PendingContractOp {
                    id: delegate_park::PendingContractOp::next_id(),
                    contract_id: ok_id,
                    kind: ContractOpKind::Subscribe,
                    context: DelegateContext::default(),
                },
                outcome: ContractOpOutcome::Subscribed,
            },
            &dkey,
            None,
        );
        let _ = apply_resolved_contract_op(
            &mut handler,
            ResolvedContractOp {
                pending: PendingContractOp {
                    id: delegate_park::PendingContractOp::next_id(),
                    contract_id: bad_id,
                    kind: ContractOpKind::Subscribe,
                    context: DelegateContext::default(),
                },
                outcome: ContractOpOutcome::Failed("network exhausted".to_string()),
            },
            &dkey,
            None,
        );

        assert!(
            already_subscribed(&ok_id, &dkey, None),
            "a successful subscribe must install the notification hook"
        );
        assert!(
            !already_subscribed(&bad_id, &dkey, None),
            "a FAILED subscribe must not install a hook: it would advertise a \
             delivery path that was never established"
        );
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            &ok_id,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            &bad_id,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    /// Build a real `OpManager` backed by a temp-dir `Config`, mirroring
    /// `client_events::tests::build_op_manager`. The returned guard bundle
    /// holds the channel endpoints open — drop it only when the test ends.
    /// Like [`build_op_manager`] but hands back the event-loop notification
    /// RECEIVER, so a test can assert on what the node actually emitted.
    ///
    /// That distinction matters for the ban gate: asserting the gate's source
    /// text proves only that a call exists. `broadcast_change_interests` emits
    /// `NodeEvent::BroadcastChangeInterests`, which `p2p_protoc` turns into an
    /// `InterestSync { ChangeInterests }` sent to every connected peer, so the
    /// event is the observable that corresponds to the wire effect.
    async fn build_op_manager_with_events(
        id: &str,
    ) -> (
        Arc<crate::node::OpManager>,
        tokio::sync::mpsc::Receiver<
            either::Either<crate::message::NetMessage, crate::message::NodeEvent>,
        >,
        Box<dyn std::any::Any>,
    ) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::dev_tool::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            crate::node::OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        let guards: Box<dyn std::any::Any> =
            Box::new((ch_channel, wait_for_event, result_router_rx, task_monitor));
        (op_manager, notification_rx.notifications_receiver, guards)
    }

    /// Whether a `BroadcastChangeInterests` was emitted, draining what is there.
    fn emitted_change_interests(
        rx: &mut tokio::sync::mpsc::Receiver<
            either::Either<crate::message::NetMessage, crate::message::NodeEvent>,
        >,
    ) -> bool {
        let mut seen = false;
        while let Ok(item) = rx.try_recv() {
            if matches!(
                item,
                either::Either::Right(crate::message::NodeEvent::BroadcastChangeInterests { .. })
            ) {
                seen = true;
            }
        }
        seen
    }

    async fn build_op_manager(id: &str) -> (Arc<crate::node::OpManager>, Box<dyn std::any::Any>) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::dev_tool::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");

        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();

        let op_manager = Arc::new(
            crate::node::OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);

        let guards: Box<dyn std::any::Any> = Box::new((
            notification_rx,
            ch_channel,
            wait_for_event,
            result_router_rx,
            task_monitor,
        ));
        (op_manager, guards)
    }

    /// #5542. The SUBSCRIBE arm's `already_subscribed` gate must be tested
    /// BEFORE the local-state branch, and this pins that ordering.
    ///
    /// The ordering is load-bearing and looks stylistic, which is the worst
    /// case in this class: the regression and the correct code are textually
    /// identical, so a reviewer sees a rearrangement rather than a defect.
    /// Before M4 the local branch took no refcount, so testing the gate second
    /// was harmless. M4 made that branch call `add_local_client`, and
    /// `add_local_client` is a per-contract refcount that is explicitly NOT
    /// idempotent — so with the arms in the other order a delegate
    /// re-subscribing to a contract this node HOLDS takes a fresh refcount on
    /// every repeat, which is the unbounded-demand failure the gate exists to
    /// prevent, arriving on the branch nobody was watching.
    ///
    /// Asserts the CONSEQUENCE rather than a counter: subscribe twice, release
    /// once through the ordinary `UnregisterDelegate` path, and require the
    /// interest to be gone. Two refcounts for one logical subscriber survive a
    /// single release, and nothing in the tree can ever discharge the excess —
    /// which is the harm, not the count.
    #[tokio::test]
    async fn re_subscribing_to_a_local_contract_takes_no_further_demand() {
        use freenet_stdlib::prelude::{ContractCode, Parameters, WrappedContract};

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d5542-resub").await;
        let (send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "d5542_resub")
                .await;

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0xD4u8; 32])),
            Parameters::from(vec![]),
        )));
        let key = contract.key();

        // The SAME contract, subscribed twice in one round trip.
        let script = handler.runtime_mut().delegate_script.clone();
        for _ in 0..2 {
            script.lock().unwrap().push_back(
                vec![OutboundDelegateMsg::SubscribeContractRequest(
                    freenet_stdlib::prelude::SubscribeContractRequest::new(*key.id()),
                )]
                .into(),
            );
        }
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            key.id(),
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            },
        ));
        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            put_local(&send, contract, WrappedState::new(vec![7u8; 8])),
        )
        .await
        .expect("PUT must not hang");
        assert!(
            matches!(resp, ContractHandlerEvent::PutResponse { .. }),
            "expected a PutResponse, got {resp}"
        );

        let dkey = test_delegate_key();
        let _ = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event(&dkey)),
        )
        .await
        .expect("the round trip must terminate");

        assert!(
            op_manager.interest_manager.has_local_interest(&key),
            "the first subscribe must have registered demand, or this test \
             proves nothing about the second"
        );

        // The ordinary removal path, exactly once.
        crate::wasm_runtime::delegate_interest::release_delegate(&dkey);

        assert!(
            !op_manager.interest_manager.has_local_interest(&key),
            "two subscribes to one local contract must hold ONE refcount, so a \
             single release discharges it. Interest still standing means the \
             repeat took a second refcount that nothing can ever give back — \
             `already_subscribed` is being tested AFTER the local branch"
        );

        handle.abort();
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            key.id(),
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    /// A subscription with no recorded origin (restored from before origins
    /// were persisted, or created by a tokenless run), repeated by an attested
    /// app's run, records nothing: the app does not become a recipient.
    ///
    /// FALSIFY by making `subscribe_for_app` record the app for an
    /// `AlreadySubscribed` outcome: the app is recorded.
    #[tokio::test]
    async fn a_repeat_subscribe_does_not_adopt_an_origin_less_subscription() {
        use crate::wasm_runtime::delegate_subscriptions as subs;
        let dkey = DelegateKey::new(
            [0x7E; 32],
            freenet_stdlib::prelude::CodeHash::new([0x7E; 32]),
        );
        let contract = ContractInstanceId::new([0x7F; 32]);
        let app = ContractInstanceId::new([0x80; 32]);
        subs::subscribe(contract, &dkey, subs::Durability::InMemoryOnly);
        assert!(subs::subscription_origins(&contract, &dkey).is_empty());

        subs::subscribe_for_app(contract, &dkey, Some(app), subs::Durability::InMemoryOnly);
        assert!(
            subs::subscription_origins(&contract, &dkey).is_empty(),
            "a repeat must not record the app"
        );
        // Control: the run that creates a subscription does record its app.
        subs::remove_delegate(&dkey, subs::Durability::InMemoryOnly);
        subs::subscribe_for_app(contract, &dkey, Some(app), subs::Durability::InMemoryOnly);
        assert_eq!(subs::subscription_origins(&contract, &dkey), vec![app]);
        subs::remove_delegate(&dkey, subs::Durability::InMemoryOnly);
    }

    /// A delegate run an app started that subscribes the delegate to a
    /// contract records that app as the subscription's origin, so the
    /// contract's notifications reach the app (`served_apps`). Drives the real
    /// SUBSCRIBE arm for a contract this node holds.
    ///
    /// FALSIFY by passing `None` instead of the run's app in the local-held
    /// subscribe arm: no origin is recorded. FALSIFY by making
    /// `subscribe_for_app` record for a repeat too: the second app is recorded.
    #[tokio::test]
    async fn a_delegate_subscription_records_the_app_the_run_acted_for() {
        use freenet_stdlib::prelude::{ContractCode, Parameters, WrappedContract};

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("sub-origin").await;
        let (send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "sub_origin")
                .await;

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0x5Bu8; 32])),
            Parameters::from(vec![]),
        )));
        let key = contract.key();
        let script = handler.runtime_mut().delegate_script.clone();
        script.lock().unwrap().push_back(
            vec![OutboundDelegateMsg::SubscribeContractRequest(
                freenet_stdlib::prelude::SubscribeContractRequest::new(*key.id()),
            )]
            .into(),
        );
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            key.id(),
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            },
        ));
        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            put_local(&send, contract, WrappedState::new(vec![7u8; 8])),
        )
        .await
        .expect("PUT must not hang");
        assert!(
            matches!(resp, ContractHandlerEvent::PutResponse { .. }),
            "expected a PutResponse, got {resp}"
        );

        let dkey = test_delegate_key();
        let app = ContractInstanceId::new([0x5C; 32]);
        let event = match delegate_event(&dkey) {
            ContractHandlerEvent::DelegateRequest {
                req,
                connection_scope,
                user_context,
                lane_ticket,
                ..
            } => ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract: Some(app),
                connection_scope,
                user_context,
                lane_ticket,
            },
            other => panic!("delegate_event built {other}"),
        };
        let _ = tokio::time::timeout(Duration::from_secs(10), send.send_to_handler(event))
            .await
            .expect("the round trip must terminate");

        assert!(
            crate::wasm_runtime::delegate_subscriptions::is_subscribed(key.id(), &dkey),
            "the subscribe must have reached the registry, or this measures nothing"
        );
        assert_eq!(
            crate::wasm_runtime::delegate_subscriptions::subscription_origins(key.id(), &dkey),
            vec![app],
            "the app the run acted for is the subscription's origin"
        );

        // A second app asking the delegate to subscribe again (the
        // subscription is already established) is not recorded.
        let app2 = ContractInstanceId::new([0x5D; 32]);
        script.lock().unwrap().push_back(
            vec![OutboundDelegateMsg::SubscribeContractRequest(
                freenet_stdlib::prelude::SubscribeContractRequest::new(*key.id()),
            )]
            .into(),
        );
        let event2 = match delegate_event(&dkey) {
            ContractHandlerEvent::DelegateRequest {
                req,
                connection_scope,
                user_context,
                lane_ticket,
                ..
            } => ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract: Some(app2),
                connection_scope,
                user_context,
                lane_ticket,
            },
            other => panic!("delegate_event built {other}"),
        };
        let _ = tokio::time::timeout(Duration::from_secs(10), send.send_to_handler(event2))
            .await
            .expect("the round trip must terminate");
        assert_eq!(
            crate::wasm_runtime::delegate_subscriptions::subscription_origins(key.id(), &dkey),
            vec![app],
            "a repeat subscribe from another app does not make it a recipient"
        );

        handle.abort();
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            key.id(),
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    /// #4669. A delegate's subscription is LOCAL DEMAND, exactly like a
    /// WebSocket client's: once a delegate subscribes to a contract this node
    /// holds, the contract is `contract_in_use` (so it ranks in the local tier
    /// of subscriber-primary eviction and the renewal loop keeps its lease),
    /// and the ordinary removal path gives that demand back.
    ///
    /// Drives the real SUBSCRIBE arm, not the helper, because the property is
    /// that the path a delegate actually takes registers the demand. On `main`
    /// before #4669 the delegate took an `InterestManager` refcount here but
    /// `contract_in_use` read only WebSocket clients and downstream peers, so
    /// the first assertion failed: a contract held only by a delegate was a
    /// zero-subscriber copy, the first eviction victim.
    #[tokio::test]
    async fn a_delegate_subscription_is_local_demand_like_a_client() {
        use freenet_stdlib::prelude::{ContractCode, Parameters, WrappedContract};

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d4669-demand").await;
        let (send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "d4669_demand")
                .await;

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0x46u8; 32])),
            Parameters::from(vec![]),
        )));
        let key = contract.key();

        let script = handler.runtime_mut().delegate_script.clone();
        script.lock().unwrap().push_back(
            vec![OutboundDelegateMsg::SubscribeContractRequest(
                freenet_stdlib::prelude::SubscribeContractRequest::new(*key.id()),
            )]
            .into(),
        );
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            key.id(),
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            },
        ));
        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            put_local(&send, contract, WrappedState::new(vec![7u8; 8])),
        )
        .await
        .expect("PUT must not hang");
        assert!(
            matches!(resp, ContractHandlerEvent::PutResponse { .. }),
            "expected a PutResponse, got {resp}"
        );
        assert!(
            !op_manager.ring.contract_in_use(&key),
            "a locally PUT contract with no subscriber must start NOT in use, or \
             the assertions below prove nothing about the delegate"
        );

        let dkey = test_delegate_key();
        let _ = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event(&dkey)),
        )
        .await
        .expect("the round trip must terminate");

        assert!(
            op_manager.interest_manager.has_local_interest(&key),
            "the subscribe must have reached the demand-registration branch"
        );
        assert!(
            op_manager.ring.contract_in_use(&key),
            "a delegate subscription must make the contract `contract_in_use`, \
             exactly as a WebSocket client subscription does (#4669)"
        );
        assert!(
            op_manager.ring.has_client_subscriptions(&key),
            "a delegate subscription must count as a LOCAL subscription, so the \
             contract ranks in the local tier of the eviction order"
        );

        // The ordinary removal path gives the demand back.
        crate::wasm_runtime::delegate_interest::release_delegate(&dkey);
        assert!(
            !op_manager.ring.contract_in_use(&key),
            "UnregisterDelegate's release must drop the delegate's local demand, \
             or the contract stays pinned in the local tier with nothing behind it"
        );
        assert!(!op_manager.interest_manager.has_local_interest(&key));

        handle.abort();
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            key.id(),
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    /// #4669. Every way a delegate subscription ends must drop its local
    /// demand, because every one of them discharges the hold that
    /// `record_delegate_demand` recorded: one delegate (`UnregisterDelegate`),
    /// one contract (contract removal, notification-channel-closed cleanup),
    /// one pair (the per-delegate cap's eviction), and this node's holds on a
    /// contract shed by subscriber-primary eviction. A repeat record for a held
    /// pair must add no demand, so one release still clears it.
    #[tokio::test]
    async fn every_delegate_release_path_drops_its_local_demand() {
        use crate::wasm_runtime::delegate_interest;
        use freenet_stdlib::prelude::CodeHash;

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d4669-release").await;
        let dkey = DelegateKey::new([0x47; 32], CodeHash::new([0x47; 32]));
        let other = DelegateKey::new([0x48; 32], CodeHash::new([0x48; 32]));
        let key = ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([0x49; 32]),
            CodeHash::new([0x49; 32]),
        );
        // Each live site takes the `InterestManager` refcount before
        // recording; mirror that so the release has something to give back.
        let take = |delegate: &DelegateKey| {
            op_manager.interest_manager.add_local_client(&key);
            record_delegate_demand(&op_manager, *key.id(), delegate, key)
        };
        let released = |what: &str| {
            assert!(
                !op_manager.ring.contract_in_use(&key),
                "{what} must drop the delegate's local demand"
            );
            assert!(
                !op_manager.interest_manager.has_local_interest(&key),
                "{what} must give back the interest refcount with it"
            );
        };

        assert!(take(&dkey));
        assert!(op_manager.ring.contract_in_use(&key));
        delegate_interest::release_delegate(&dkey);
        released("release_delegate (UnregisterDelegate)");

        assert!(take(&dkey));
        delegate_interest::release_contract(key.id());
        released("release_contract (contract removal / channel closed)");

        assert!(take(&dkey));
        delegate_interest::release_pair(key.id(), &dkey);
        released("release_pair (per-delegate cap eviction)");

        assert!(take(&dkey));
        assert!(take(&other));
        delegate_interest::release_contract_for_node(key.id(), op_manager.node_identity);
        released("release_contract_for_node (subscriber-primary eviction)");

        // A repeat for a pair this node already holds is refused and returns
        // both halves of the extra demand, so ONE release still clears it.
        assert!(take(&dkey));
        assert!(
            !take(&dkey),
            "a second record for a held pair must be refused"
        );
        delegate_interest::release_pair(key.id(), &dkey);
        released("a single release after a refused repeat");
    }

    /// #6745: `UnregisterDelegate` discharges every hold a delegate has in a
    /// row, which is a batch for hosting purposes. When it drops several
    /// hosted contracts into Tier 0 at once on a node at its Tier-0 bound, the
    /// manager must hold the count ceiling once (as client disconnect and lease
    /// expiry do, #6737) so the next sweep paces the shedding. Releasing the
    /// holds one at a time never raised the ceiling, and the sweep shed the
    /// whole excess in one step.
    #[tokio::test]
    async fn unregistering_a_delegate_holds_the_tier0_ceiling_for_the_batch() {
        use crate::wasm_runtime::delegate_interest;
        use freenet_stdlib::prelude::CodeHash;

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d6745-batch").await;
        let hosting = op_manager.ring.hosting_manager_for_test();
        let dkey = DelegateKey::new([0x67; 32], CodeHash::new([0x67; 32]));
        let key_of = |i: u8| {
            ContractKey::from_id_and_code(
                freenet_stdlib::prelude::ContractInstanceId::new([i; 32]),
                CodeHash::new([0x68; 32]),
            )
        };
        let target_cap = 4u64;
        let delegate_contracts = 10u8;

        // Take the delegate's demand BEFORE hosting, as a live subscribe does,
        // so each contract is hosted as subscribed (not Tier 0). Record through
        // a transient `Arc::new((*op_manager).clone())` wrapper and drop it
        // immediately so this also guards that the release closures downgrade
        // `interest_manager` and `ring` directly rather than `Weak<OpManager>`.
        op_manager
            .ring
            .configure_tier0_count_cap_for_test(u64::MAX, false);
        {
            let transient_op = Arc::new((*op_manager).clone());
            for i in 0..delegate_contracts {
                let key = key_of(0x80 + i);
                op_manager.interest_manager.add_local_client(&key);
                assert!(record_delegate_demand(&transient_op, *key.id(), &dkey, key));
                hosting.record_contract_access(
                    key,
                    1,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::ClientPut,
                );
            }
        }
        op_manager
            .ring
            .configure_tier0_count_cap_for_test(target_cap, false);
        assert_eq!(hosting.tier0_contract_count(), 0);
        assert_eq!(hosting.hosting_cache_stats().tier0_count_cap, target_cap);

        delegate_interest::release_delegate(&dkey);

        assert_eq!(
            hosting.tier0_contract_count(),
            u64::from(delegate_contracts),
            "every contract the delegate held must now be unsubscribed, or \
             this test proves nothing about the hold"
        );
        assert_eq!(
            hosting.hosting_cache_stats().tier0_count_cap,
            u64::from(delegate_contracts),
            "UnregisterDelegate must hold the Tier-0 ceiling at the current \
             count, so the sweep paces the excess down instead of shedding it \
             all at once (#6745)"
        );
        for i in 0..delegate_contracts {
            let key = key_of(0x80 + i);
            assert!(
                !op_manager.interest_manager.has_local_interest(&key),
                "the batch release must still give back every interest refcount"
            );
            assert!(!op_manager.ring.contract_in_use(&key));
        }
        // A sweep paces the excess down by one step rather than shedding to `target_cap`.
        hosting.sweep_expired_hosting();
        let after_sweep = hosting.tier0_contract_count();
        assert!(
            after_sweep > target_cap && after_sweep < u64::from(delegate_contracts),
            "sweep must pace excess down gradually (got {after_sweep}, target {target_cap})"
        );
    }

    /// #4669 + hosting invariant 3: when subscriber-primary eviction sheds a
    /// contract a delegate holds, the eviction consumer's
    /// `operations::sync_interest_for_evicted_in_use` must release THIS node's
    /// delegate holds, so the contract stops being in use and disk
    /// reclamation can proceed. Without it the contract would be shed from the
    /// cache yet stay `contract_in_use` with its reclamation re-queued every
    /// cycle: a pin. Another node's hold on the same pair (the in-process
    /// multi-node harness) must survive.
    #[tokio::test]
    async fn eviction_sync_releases_this_nodes_delegate_demand() {
        use crate::wasm_runtime::delegate_interest;
        use freenet_stdlib::prelude::CodeHash;

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d4669-evict").await;
        let dkey = DelegateKey::new([0x4A; 32], CodeHash::new([0x4A; 32]));
        let key = ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([0x4B; 32]),
            CodeHash::new([0x4B; 32]),
        );
        op_manager.interest_manager.add_local_client(&key);
        assert!(record_delegate_demand(&op_manager, *key.id(), &dkey, key));
        // Another in-process node holding the same pair.
        let other_node = op_manager.node_identity.wrapping_add(1_000_000);
        let other_released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = other_released.clone();
        delegate_interest::record(
            *key.id(),
            dkey.clone(),
            key,
            Arc::new(move |_k: &ContractKey| {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }),
            other_node,
        );
        assert!(op_manager.ring.contract_in_use(&key));

        // What `teardown_evicted_in_use_contract` reports for a contract held
        // only by one delegate on this node.
        let teardown = crate::ring::EvictedInUseTeardown {
            key,
            downstream_peers: Vec::new(),
            client_interest_count: 0,
            delegate_subscription_count: 1,
        };
        crate::operations::sync_interest_for_evicted_in_use(&op_manager, &teardown);

        assert!(
            !op_manager.ring.contract_in_use(&key),
            "the eviction consumer must release this node's delegate demand, or \
             the shed contract stays in use and is never reclaimed"
        );
        assert!(!op_manager.interest_manager.has_local_interest(&key));
        assert!(!delegate_interest::holds(
            key.id(),
            &dkey,
            op_manager.node_identity
        ));
        assert!(
            delegate_interest::holds(key.id(), &dkey, other_node)
                && !other_released.load(std::sync::atomic::Ordering::SeqCst),
            "another node's hold on the same pair must not be released by this \
             node's eviction"
        );
        delegate_interest::release_delegate(&dkey);
    }

    /// #5542 findings M4 and N2, together, because they are two halves of one
    /// branch and neither was covered.
    ///
    /// M4 made the local-state SUBSCRIBE branch register DEMAND, without which
    /// the copy is zero-subscriber and is the first eviction victim under
    /// hosting invariant 3 — the delegate's subscription dies silently. N2 is
    /// that M4's registration inherited no ban gate, on the PR that added one
    /// to the three sibling paths.
    ///
    /// The negative asserts the EMISSION does not happen, not that the gate's
    /// source text exists. `broadcast_change_interests` emits
    /// `BroadcastChangeInterests`, which `p2p_protoc` turns into an
    /// `InterestSync { ChangeInterests }` sent to every connected peer, who then
    /// record this node as interested and add it to their UPDATE fan-out. A
    /// source-text assertion cannot tell whether that reaches the wire.
    #[tokio::test]
    async fn a_banned_local_contract_registers_no_demand_and_advertises_nothing() {
        use freenet_stdlib::prelude::{ContractCode, Parameters, WrappedContract};

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, mut events, _guards) =
            build_op_manager_with_events("d5542-n2-local").await;
        let (send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(
            rcv_halve,
            Some(op_manager.clone()),
            "d5542_n2_local",
        )
        .await;

        // Two contracts this node will HOLD, one of them banned. The keys are
        // needed before the loop starts (to script the delegate), the PUTs need
        // the loop running (they go through the handler channel), so build the
        // contracts first and store them after the spawn.
        let contracts: Vec<ContractContainer> = [0xC1u8, 0xC2u8]
            .into_iter()
            .map(|seed| {
                ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                    Arc::new(ContractCode::from(vec![seed; 32])),
                    Parameters::from(vec![]),
                )))
            })
            .collect();
        let allowed_key = contracts[0].key();
        let banned_key = contracts[1].key();
        op_manager.ring.contract_ban_list.ban(
            *banned_key.id(),
            tokio::time::Instant::now() + Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );

        let script = handler.runtime_mut().delegate_script.clone();
        for key in [banned_key, allowed_key] {
            script.lock().unwrap().push_back(
                vec![OutboundDelegateMsg::SubscribeContractRequest(
                    freenet_stdlib::prelude::SubscribeContractRequest::new(*key.id()),
                )]
                .into(),
            );
            crate::wasm_runtime::delegate_subscriptions::remove_contract(
                key.id(),
                crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
            );
        }

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            },
        ));

        // Store both, so `lookup_key` resolves and `fetch_contract` returns
        // state — which is what puts the SUBSCRIBE arm on the LOCAL branch, the
        // branch this test is about.
        for (seed, contract) in [0xC1u8, 0xC2u8].into_iter().zip(contracts) {
            let resp = tokio::time::timeout(
                Duration::from_secs(10),
                put_local(&send, contract, WrappedState::new(vec![seed; 8])),
            )
            .await
            .expect("PUT must not hang");
            assert!(
                matches!(resp, ContractHandlerEvent::PutResponse { .. }),
                "expected a PutResponse, got {resp}"
            );
        }
        // The PUTs themselves emit interest changes; drain so the assertion
        // below is about the SUBSCRIBE and not about them.
        let _ = emitted_change_interests(&mut events);

        let dkey = test_delegate_key();
        let _ = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event(&dkey)),
        )
        .await
        .expect("the round trip must terminate");

        // The BANNED contract: no demand, and nothing advertised.
        assert!(
            !op_manager.interest_manager.has_local_interest(&banned_key),
            "a delegate must not register demand for a contract this node has \
             banned; `add_local_client` is the refcount subscriber-primary \
             eviction ranks on, so it pins the contract against the strongest \
             signal the node has that it wants it gone (#5542 N2)"
        );
        assert!(
            !already_subscribed(banned_key.id(), &dkey, None),
            "and it must not install a notification hook for it either"
        );

        // The ALLOWED contract: demand registered AND advertised, so the
        // negatives above are the ban and not a broken branch.
        assert!(
            op_manager.interest_manager.has_local_interest(&allowed_key),
            "an unbanned local contract MUST register demand, or the copy is \
             zero-subscriber and is evicted out from under the subscription \
             (#5542 M4)"
        );
        assert!(
            already_subscribed(allowed_key.id(), &dkey, None),
            "and it must install the notification hook"
        );
        assert!(
            emitted_change_interests(&mut events),
            "registering demand must advertise it — this is the emission that \
             becomes an InterestSync ChangeInterests on the wire, and if it \
             never fires the positive assertions above prove less than they look"
        );

        handle.abort();
        for key in [banned_key, allowed_key] {
            crate::wasm_runtime::delegate_subscriptions::remove_contract(
                key.id(),
                crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
            );
        }
    }

    /// #5542 finding B2. A delegate must not be able to originate a network
    /// operation for a contract this node has BANNED.
    ///
    /// `reject_if_contract_banned` runs at the top of every CLIENT originator
    /// entry point (`start_client_put` / `_get` / `_subscribe` / `_update`), so
    /// the egress half of the ban invariant held for everything that crossed
    /// one. The delegate GET and SUBSCRIBE arms call the internal drivers
    /// `start_sub_op_get` and `run_executor_subscribe` directly, crossing none
    /// of them, so they sat underneath the gate entirely.
    ///
    /// COVERAGE SHAPE, stated rather than implied: this proves the gate
    /// function against a real `ContractBanList` on a real `OpManager`, and the
    /// companion pin below proves both admission sites call it. Driving the two
    /// arms end-to-end would need the refusal to be distinguishable from an
    /// admitted-then-failed network op at the delegate boundary, and it is not:
    /// `GetContractResponse` has no error channel at all, and both outcomes
    /// reach the delegate as a `SubscribeContractResponse`. The UPDATE arm's
    /// equivalent IS covered behaviourally, in
    /// `operations::update::tests::a_banned_contract_gets_no_delegate_self_heal_fetch`,
    /// because its refusal is observable in `pending_contract_fetches`.
    #[tokio::test]
    async fn a_banned_contract_refuses_delegate_originated_network_ops() {
        let (op_manager, _guards) = build_op_manager("d5542-ban").await;
        let (_send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "d5542_ban")
                .await;

        let banned = ContractInstanceId::new([61u8; 32]);
        let allowed = ContractInstanceId::new([62u8; 32]);
        op_manager.ring.contract_ban_list.ban(
            banned,
            tokio::time::Instant::now() + Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );

        assert!(
            delegate_network_op_banned(&mut handler, &banned),
            "a banned contract must be refused a delegate-originated network op"
        );
        assert!(
            !delegate_network_op_banned(&mut handler, &allowed),
            "an unbanned contract must still be admitted, or the gate is refusing \
             everything and proves nothing"
        );
    }

    /// #5542 findings B2 and N2. Every delegate side effect that reaches the
    /// network or registers demand must sit behind the egress ban gate.
    ///
    /// Counts the SIDE EFFECTS rather than the gates, which is the correction
    /// N2 asked for. The previous version asserted an absolute number of gate
    /// calls, so it could not notice the thing that actually went wrong: M4
    /// added an `add_local_client` plus a `broadcast_change_interests` to a
    /// branch that previously emitted nothing, and inherited no gate. A pin on
    /// the gate count is blind to a new ungated side effect; a pin on the side
    /// effects is not.
    ///
    /// This is a count-based approximation and is stated as one — it cannot
    /// prove a given side effect is dominated by a given check. Its job is to
    /// stop a fourth site being added without anyone revisiting the gating, and
    /// the behavioural tests
    /// (`a_banned_contract_refuses_delegate_originated_network_ops`,
    /// `a_banned_local_contract_registers_no_demand_and_advertises_nothing`)
    /// are what prove the gates actually fire.
    #[test]
    fn every_delegate_interest_side_effect_sits_behind_the_ban_gate() {
        let code = super::tests::production_code();
        let flat = code.split_whitespace().collect::<Vec<_>>().join(" ");

        let registers_demand = flat.matches("interest_manager.add_local_client(").count();
        let starts_network_op = flat.matches("pending_contract_ops.push(").count();
        let side_effects = registers_demand + starts_network_op;
        assert_eq!(
            side_effects, 3,
            "expected exactly three delegate-originated interest side effects in \
             this file — the GET and SUBSCRIBE network admissions, and the \
             local-state SUBSCRIBE branch's demand registration. Found \
             {side_effects} ({registers_demand} demand registrations, \
             {starts_network_op} network admissions). A NEW one must be gated by \
             `delegate_network_op_banned` before it registers interest or \
             advertises it, and must then update this count deliberately rather \
             than by reflex — that is the whole point of it being pinned."
        );

        let gate_calls = flat.matches("delegate_network_op_banned(").count();
        assert!(
            gate_calls >= 2,
            "the GET arm and the SUBSCRIBE arm must each consult the gate; found \
             {gate_calls}. The SUBSCRIBE arm's single check covers both its \
             local and its network branch, so this is a floor rather than an \
             equality."
        );
    }

    /// #5542 finding B3/F2. A resolved SUBSCRIBE whose resume is dropped on
    /// epoch mismatch must give back the interest it already took.
    ///
    /// `run_executor_subscribe` calls `add_local_client` before it returns, so
    /// by the time the resume is built the refcount exists. If the park is gone
    /// — the `PARK_TTL` backstop ended it without consuming the off-loop task's
    /// guard, so that guard's resume still arrives —
    /// `handle_delegate_resume` returns early and `apply_resolved_contract_op`
    /// never runs, so `delegate_interest::record_batched` never runs either. Nothing
    /// could then discharge it: both release functions work from the hold map,
    /// which has no entry for that pair.
    ///
    /// Reachable by NODE LOAD alone. No delegate behaviour is required, and the
    /// delegate is the victim rather than the cause. The code at the early
    /// return already documents that the path is reachable, having retracted an
    /// earlier comment that claimed otherwise.
    #[tokio::test]
    async fn a_dropped_resume_gives_back_the_interest_its_subscribe_took() {
        use delegate_park::{
            ContractOpKind, ContractOpOutcome, PendingContractOp, ResolvedContractOp,
        };
        use freenet_stdlib::prelude::CodeHash;

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d5542-stale-resume").await;
        let (_send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(
            rcv_halve,
            Some(op_manager.clone()),
            "d5542_stale_resume",
        )
        .await;

        let dkey = DelegateKey::new([51u8; 32], CodeHash::new([51u8; 32]));
        let id = ContractInstanceId::new([52u8; 32]);
        let full_key = ContractKey::from_id_and_code(id, CodeHash::new([53u8; 32]));

        // What `run_executor_subscribe` did before the resume was built.
        assert!(
            op_manager.interest_manager.add_local_client(&full_key),
            "the refcount this test is about must actually have been taken"
        );

        // A park context with NOTHING parked, so `take_matching` rejects the
        // resume exactly as it does after the TTL backstop has ended the park.
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);

        let runs = handle_delegate_resume(
            &mut handler,
            &mut park,
            &Arc::new(GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            }),
            delegate_park::DelegateResume {
                delegate_key: dkey.clone(),
                epoch: 7,
                cause: delegate_park::ResumeCause::Completed,
                inbound: Vec::new(),
                upserts: Vec::new(),
                unresolved_upserts: Vec::new(),
                contract_ops: vec![ResolvedContractOp {
                    pending: PendingContractOp {
                        id: delegate_park::PendingContractOp::next_id(),
                        contract_id: id,
                        kind: ContractOpKind::Subscribe,
                        context: DelegateContext::default(),
                    },
                    outcome: ContractOpOutcome::Subscribed,
                }],
                unresolved_contract_ops: Vec::new(),
            },
        )
        .await;

        assert_eq!(
            runs, None,
            "this test is only meaningful while the resume is actually DROPPED; \
             a non-zero run count means it was absorbed and the early return \
             never ran"
        );
        assert!(
            !op_manager.interest_manager.has_local_interest(&full_key),
            "a dropped resume must give back the local interest its resolved \
             SUBSCRIBE already took; nothing else can ever discharge it, because \
             no hold was recorded (#5542 finding B3)"
        );
        assert!(
            !already_subscribed(&id, &dkey, None),
            "and it must NOT install a notification hook: the delegate may be \
             gone by now, and advertising a delivery path nothing will serve is \
             the failure this PR exists to prevent"
        );
    }

    /// #5542 finding B1/F1. The delegate network fan-out budget must span the
    /// WHOLE round trip, not one iteration of it.
    ///
    /// BEHAVIOURAL on purpose. The defect this pins is the lexical SCOPE of a
    /// binding, and the sibling source-scrape pin
    /// (`every_delegate_network_operation_is_charged_against_the_park_budget`)
    /// is structurally unable to see it: the gate text was right, the increment
    /// was right, and the counter was declared inside the `loop {`, so it reset
    /// on each of up to `MAX_CONTRACT_REQUEST_ITERATIONS` (100) iterations. The
    /// scrape stayed green through the exact defect it was written to prevent.
    /// A scrape can pin an API surface; it cannot pin a scope.
    ///
    /// The observable is `pending_contract_fetches`, which
    /// `try_self_heal_fetch_for_local_originator` inserts into once per contract
    /// it actually starts a fetch for. Every id here is distinct, so the map's
    /// size IS the number of fire-and-forget GETs this round trip launched.
    #[tokio::test]
    async fn the_self_heal_fanout_budget_spans_the_whole_round_trip() {
        use freenet_stdlib::prelude::{UpdateContractRequest, UpdateData};

        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d5542-fanout").await;
        // A connection is a precondition: without one the self-heal refuses
        // before the budget is ever consulted (finding 5B), and the test would
        // pass for the wrong reason.
        let keypair = crate::transport::TransportKeypair::new();
        op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.3),
            "127.0.0.1:46001".parse().unwrap(),
            keypair.public().clone(),
            false,
        );

        let (send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "d5542_fanout")
                .await;
        let script = handler.runtime_mut().delegate_script.clone();

        // Three iterations, each asking to UPDATE four DISTINCT contracts this
        // node has never seen. The store is empty, so every one takes the
        // `None =>` self-heal branch.
        const ITERATIONS: u8 = 3;
        const PER_ITERATION: u8 = 4;
        for i in 0..ITERATIONS {
            let msgs: Vec<OutboundDelegateMsg> = (0..PER_ITERATION)
                .map(|j| {
                    let mut id = [0u8; 32];
                    id[0] = 0xF0 + i;
                    id[1] = j;
                    OutboundDelegateMsg::UpdateContractRequest(UpdateContractRequest::new(
                        ContractInstanceId::new(id),
                        UpdateData::State(vec![1u8, 2, 3].into()),
                    ))
                })
                .collect();
            script.lock().unwrap().push_back(msgs.into());
        }

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            },
        ));
        let key = test_delegate_key();
        let _ = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event(&key)),
        )
        .await
        .expect("the round trip must terminate");

        let started = op_manager.pending_contract_fetches.len();
        handle.abort();
        assert!(
            started > 0,
            "the test is vacuous unless at least one self-heal fetch started; \
             got none, so the UPDATE arm never reached the network branch"
        );
        assert!(
            started <= delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK,
            "a single delegate round trip started {started} fire-and-forget \
             network GETs against a per-round-trip budget of {}; the budget \
             resets per ITERATION, so the real ceiling is that times \
             MAX_CONTRACT_REQUEST_ITERATIONS ({}) rather than the documented \
             node-wide 256 (#5542 finding B1)",
            delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK,
            MAX_CONTRACT_REQUEST_ITERATIONS,
        );
    }

    /// #5542 finding 5A. EVERY delegate-originated network operation started in
    /// one round trip is charged against `MAX_NETWORK_CONTRACT_OPS_PER_PARK` —
    /// including the UPDATE arm's self-heal fetch, which is fire-and-forget
    /// rather than parked and so does not appear in `pending_contract_ops`.
    ///
    /// This is what makes the PR's node-wide ceiling true. It declines to bound
    /// `start_sub_op_get` internally on the grounds that "each of its existing
    /// callers is bounded by itself"; the self-heal fetch was a new caller that
    /// was not, so one round trip emitting N `UpdateContractRequest`s for N
    /// distinct unseen instance ids fired N background GETs, each running to
    /// OPERATION_TTL, with a per-contract cooldown that does not bind across
    /// distinct ids.
    ///
    /// Source-scrape because the three gates sit inside one long `async fn` on
    /// the serial loop and reaching the UPDATE arm's network branch needs a live
    /// executor, a delegate script and a routable node. Anchored on the API
    /// surface (the constant and the counter), not on surrounding prose, and it
    /// asserts the counter is INCREMENTED as well as read — a budget whose
    /// counter never rises is vacuous, which is the failure this shape invites.
    #[test]
    fn every_delegate_network_operation_is_charged_against_the_park_budget() {
        let code = super::tests::production_code();
        let flat = code.split_whitespace().collect::<Vec<_>>().join(" ");

        let bounds = flat
            .matches("< delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK")
            .count();
        assert_eq!(
            bounds, 3,
            "expected exactly three per-round-trip fan-out gates (GET, UPDATE \
             self-heal, SUBSCRIBE); a fourth delegate-originated network \
             operation must join this budget rather than open a new one"
        );

        let charged = flat
            .matches(
                "pending_contract_ops.len() + self_heal_fetches_started \
                 < delegate_park::MAX_NETWORK_CONTRACT_OPS_PER_PARK",
            )
            .count();
        assert_eq!(
            charged, bounds,
            "every fan-out gate must count the fire-and-forget self-heal fetches \
             as well as the parked ops; a gate reading `pending_contract_ops.len()` \
             alone lets the UPDATE arm's fetches escape the ceiling"
        );

        assert!(
            flat.contains("if healing { self_heal_fetches_started += 1; }"),
            "the counter must be incremented when a self-heal fetch actually \
             starts, or the term above is permanently zero and the budget is \
             vacuous while looking present"
        );
    }

    /// #5542. The release obligation must be recorded for EVERY subscribe that
    /// took a refcount — including one whose contract body never landed.
    ///
    /// `finalize_originator_subscribe` calls `add_local_client` OUTSIDE its
    /// `if have_body` guard (`operations/subscribe.rs`), so a subscribe whose
    /// `fetch_contract_if_missing` timed out still takes the refcount and still
    /// returns `Ok(())`. On that path the executor's contract store holds no
    /// code blob for the instance, so `lookup_key` — which resolves through
    /// `ContractStore::code_hash_from_id` — returns `None`.
    ///
    /// Recording the obligation only when the full key resolves therefore left
    /// exactly the leak this mechanism exists to close, on the feature's PRIMARY
    /// path: a delegate subscribing to a contract this node has never seen,
    /// inside a 2 s fetch window. It was reported as a `warn!` and nothing else.
    #[tokio::test]
    async fn a_subscribe_whose_body_never_landed_still_records_its_release_obligation() {
        use delegate_park::{
            ContractOpKind, ContractOpOutcome, PendingContractOp, ResolvedContractOp,
        };
        use freenet_stdlib::prelude::CodeHash;

        let (op_manager, _guards) = build_op_manager("d5542-interest-hold").await;
        let (send_halve, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(
            rcv_halve,
            Some(op_manager.clone()),
            "d5542_interest_hold",
        )
        .await;
        let _send = send_halve;

        let dkey = DelegateKey::new([31u8; 32], CodeHash::new([31u8; 32]));
        let id = ContractInstanceId::new([32u8; 32]);
        // The key `add_local_client` was called with: the FULL key, carrying the
        // real code hash, because the subscribe op knew it.
        let full_key = ContractKey::from_id_and_code(id, CodeHash::new([33u8; 32]));
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            &id,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );

        // Stand in for what `run_executor_subscribe` did before returning Ok.
        assert!(
            op_manager.interest_manager.add_local_client(&full_key),
            "the refcount this test is about must actually have been taken"
        );
        // ...and the body did NOT land, so the code blob is absent.
        assert!(
            handler.executor().lookup_key(&id).is_none(),
            "this test is only meaningful while the full key is unresolvable"
        );

        let _ = apply_resolved_contract_op(
            &mut handler,
            ResolvedContractOp {
                pending: PendingContractOp {
                    id: delegate_park::PendingContractOp::next_id(),
                    contract_id: id,
                    kind: ContractOpKind::Subscribe,
                    context: DelegateContext::default(),
                },
                outcome: ContractOpOutcome::Subscribed,
            },
            &dkey,
            None,
        );

        // An ORDINARY removal path: unregistering the delegate.
        crate::wasm_runtime::delegate_interest::release_delegate(&dkey);

        assert!(
            !op_manager.interest_manager.has_local_interest(&full_key),
            "the local interest the subscribe took must be released when the \
             subscription is dropped, even though the contract body never \
             landed and the full `ContractKey` could not be resolved (#5542)"
        );
        crate::wasm_runtime::delegate_subscriptions::remove_contract(
            &id,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    /// #5542. A delegate SUBSCRIBE that cannot reach the network must still get
    /// a TERMINAL response, and the round-trip must complete.
    ///
    /// The executor here has no `OpManager` (`build_handler` passes `None`), so
    /// the request is refused rather than parked. Refusing is the correct
    /// behaviour — #5544's park-cap fallback to an inline wait is explicitly not
    /// inheritable by an operation that reaches the network — but a refusal that
    /// is DROPPED rather than answered leaves the delegate waiting forever for a
    /// `SubscribeContractResponse` nobody will send. That is what this pins.
    #[tokio::test]
    async fn a_delegate_subscribe_that_cannot_reach_the_network_is_still_answered() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();
        let unseen = ContractInstanceId::new([42u8; 32]);
        script.lock().unwrap().push_back(
            vec![OutboundDelegateMsg::SubscribeContractRequest(
                freenet_stdlib::prelude::SubscribeContractRequest::new(unseen),
            )]
            .into(),
        );

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter {
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
            },
        ));
        let key = test_delegate_key();
        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event(&key)),
        )
        .await
        .expect("the round-trip must terminate, not hang on an unanswered subscribe")
        .expect("handler responds");
        assert!(
            matches!(resp, ContractHandlerEvent::DelegateResponse(_)),
            "expected a DelegateResponse, got {resp}"
        );

        let saw_response = observations
            .lock()
            .unwrap()
            .iter()
            .any(|o| o.inbound_kinds.contains(&"SubscribeContractResponse"));
        assert!(
            saw_response,
            "the delegate must be fed a SubscribeContractResponse even when the \
             subscribe is refused; dropping it leaves the delegate waiting for a \
             response nobody will send"
        );
        handle.abort();
    }

    /// A delegate that prompts TWICE parks, resumes, and parks again. Its
    /// client must still be answered exactly once, at the end.
    ///
    /// This exercises the path where the parked client responder is carried
    /// FORWARD into the second continuation rather than being answered early
    /// or dropped. Getting it wrong gives either a client that hangs forever
    /// or one that receives a truncated first response — neither of which the
    /// single-prompt tests can see.
    #[tokio::test]
    async fn a_delegate_that_parks_twice_still_answers_its_client_once() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let calls = handler.runtime_mut().delegate_calls.clone();
        // Emit a payload BEFORE each prompt. Without a payload this test could
        // not see B3 — the bug where a second park silently discarded
        // everything the delegate had emitted before the first one — because
        // `accumulated` was empty in both parks and the only assertion was that
        // *some* DelegateResponse came back.
        script
            .lock()
            .unwrap()
            .push_back(payload_then_prompt(b"before-park-1").into());
        script
            .lock()
            .unwrap()
            .push_back(payload_then_prompt(b"before-park-2").into());

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        let send_d = send.clone();
        let key_d = test_delegate_key();
        let delegate_task: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(
                async move { send_d.send_to_handler(delegate_event(&key_d)).await },
            );

        // First park.
        let probe = calls.clone();
        wait_until("the first entry into the delegate", || {
            probe.lock().unwrap().len() == 1
        })
        .await;
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "first entry into the delegate"
        );
        assert!(!delegate_task.is_finished(), "must be parked on prompt 1");

        // Release prompt 1 -> resume -> the delegate prompts again -> re-park.
        gate.add_permits(1);
        let probe = calls.clone();
        wait_until("the resume to re-enter the delegate", || {
            probe.lock().unwrap().len() == 2
        })
        .await;
        assert_eq!(
            calls.lock().unwrap().len(),
            2,
            "the resume must have re-entered the delegate exactly once"
        );
        assert!(
            !delegate_task.is_finished(),
            "must be parked AGAIN on prompt 2; answering the client here would \
             truncate the round-trip"
        );

        // Release prompt 2: the delegate finishes and the ORIGINAL client
        // responder, carried across both parks, is answered.
        gate.add_permits(1);
        let resp = tokio::time::timeout(Duration::from_secs(5), delegate_task)
            .await
            .expect("a twice-parked delegate must still resolve")
            .expect("join")
            .expect("the original client must be answered after the second park");
        let ContractHandlerEvent::DelegateResponse(result) = resp else {
            panic!("expected one DelegateResponse covering the whole round-trip, got {resp}");
        };
        // `DelegateResponse` carries a `Result` since #5263; a successful
        // round-trip must not arrive as an execution failure.
        let msgs = result.expect("the round-trip completed, so it must be Ok");

        // THE B3 ASSERTION. Both pre-park payloads must survive to the single
        // final response. Before the fix, the resumed run's `accumulated` was
        // dropped on the `Parked` arm, so `before-park-1` vanished.
        let payloads: Vec<Vec<u8>> = msgs
            .iter()
            .filter_map(|m| match m {
                OutboundDelegateMsg::ApplicationMessage(am) => Some(am.payload.clone()),
                _ => None,
            })
            .collect();
        assert!(
            payloads.iter().any(|p| p == b"before-park-1"),
            "output emitted before the FIRST park must survive the second park \
             (#5544 B3); got {payloads:?}"
        );
        assert!(
            payloads.iter().any(|p| p == b"before-park-2"),
            "output emitted before the second park must survive; got {payloads:?}"
        );

        handle.abort();
    }

    /// B5: the request refused because the pending queue is full must surface a
    /// typed `DelegateResponse(Err(...))`, not a successful empty response or
    /// `NoEvHandlerResponse`.
    ///
    /// `DelegateResponse(Ok(Vec::new()))` is what a delegate that ran and said
    /// nothing returns, so answering a refusal with it reports success for work
    /// `process()` never performed. Answering with `DelegateResponse(Err(...))`
    /// surfaces an error to the client without dropping the responder into
    /// `ContractError::NoEvHandlerResponse`.
    ///
    /// FALSIFY by restoring `send_delegate_response(.., Ok(Vec::new()))` or
    /// `drop_waiting_response(id)` in `dispatch_delegate_request`'s `Rejected`
    /// arm: the over-cap request returns `Ok(DelegateResponse(Ok(_)))` or
    /// `Err(NoEvHandlerResponse)` and this fails.
    #[tokio::test]
    async fn a_request_refused_behind_a_full_pending_queue_errors_not_succeeds() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let calls_probe = handler.runtime_mut().delegate_calls.clone();
        script.lock().unwrap().push_back(prompt_outbound().into());

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        let key_d = test_delegate_key();

        // Park it.
        let send_0 = send.clone();
        let k0 = key_d.clone();
        let parked: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move { send_0.send_to_handler(delegate_event(&k0)).await });
        let probe = calls_probe.clone();
        wait_until("the delegate to park before its queue is filled", || {
            probe.lock().unwrap().len() == 1
        })
        .await;

        // Fill the pending queue to exactly its cap.
        let mut queued = Vec::new();
        for _ in 0..delegate_park::MAX_PENDING_PER_DELEGATE {
            let s = send.clone();
            let k = key_d.clone();
            queued.push(GlobalExecutor::spawn(async move {
                s.send_to_handler(delegate_event(&k)).await
            }));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // One more than the cap: must be REFUSED with a typed DelegateResponse(Err).
        let over = tokio::time::timeout(
            Duration::from_secs(2),
            send.send_to_handler(delegate_event(&key_d)),
        )
        .await
        .expect("a refused request must be answered promptly, not left hanging");
        match over {
            Ok(ContractHandlerEvent::DelegateResponse(Err(err))) => {
                assert!(
                    err.to_string().contains("parked pending queue full"),
                    "expected parked-queue refusal message, got: {err}"
                );
            }
            other => panic!(
                "over-cap request must surface a typed DelegateResponse(Err), not \
                 Ok(Vec::new()) or NoEvHandlerResponse (#5544 B5); got {other:?}"
            ),
        }

        gate.add_permits(1);
        let _ = tokio::time::timeout(Duration::from_secs(5), parked).await;
        handle.abort();
    }

    /// B6: the park backstop must be able to fire on an otherwise idle node.
    ///
    /// The sweep runs at the top of a loop iteration, and iterations only happen
    /// when something wakes the `select!`. Without a timer arm the backstop
    /// fires whenever unrelated traffic next arrives — on a quiet node, which is
    /// the normal state for a background peer and exactly the condition under
    /// which a prompt goes unanswered, effectively never.
    ///
    /// LIMITATION, stated rather than papered over: this asserts the DEADLINE
    /// computation and that the loop consults it, not an end-to-end sweep on an
    /// idle node.
    ///
    /// An earlier version of this comment went further and said the sweep was
    /// unreachable in production, because `PARK_WORK_BUDGET` (75s) is below
    /// `PARK_TTL` (90s) so "the `ParkGuard` always resumes the park first".
    /// **That was wrong, and it is the reasoning that hid #5554.** The budget
    /// bounds when the off-loop TASK finishes; it says nothing about when the
    /// loop DRAINS the resume the task produced. The drain is capped at
    /// `MAX_RESUME_DRAIN_BATCH` (16) while one `handle_delegate_resume` can cost
    /// 25 runs, so a resume can wait iterations while its park ages past the
    /// TTL — a park with a guard that has already fired, which is exactly the
    /// case the old sentence said could not exist. See
    /// `delegate_park::tests::the_backstop_leaves_a_park_whose_answer_is_already_in_hand`.
    #[test]
    fn park_sweep_deadline_is_armed_and_the_loop_waits_on_it() {
        // The loop must consult the deadline, not sweep only on other traffic.
        let src = contract_handling_body();
        let body = src.as_str();
        assert!(
            body.contains("park_ctx.next_sweep_deadline()"),
            "contract_handling must compute the park sweep deadline"
        );
        assert!(
            body.contains("tokio::time::sleep_until(deadline)"),
            "the idle select! must WAIT on the park sweep deadline, or the \
             backstop cannot fire without unrelated traffic (#5544 B6)"
        );
    }

    /// The text of `contract_handling`, comment-stripped and bounded to that
    /// function.
    ///
    /// Both halves are load-bearing, and both are shared with `mod tests` so
    /// there is one implementation rather than a second that drifts. Comment
    /// stripping is what stops a pin over this region being satisfied by a
    /// commented-out call — the defeat that was found in three sibling pins in
    /// this file; the region bound is what stops it being satisfied by a pin's
    /// own assertion literal further down (#5450).
    fn contract_handling_body() -> String {
        let code = super::tests::production_code();
        super::tests::fn_region(&code, "pub(crate) async fn contract_handling").to_string()
    }

    /// Asserts that, inside the block opened at `block_open` (a `{`), the
    /// block runs `start_stmt` (a `let NAME = ...;`), then `handler`, then
    /// `follow`, all as statements at the block's own top level, with nothing
    /// between the end of the handler's statement and `follow` that could skip
    /// it (no conditional, loop, or early exit). Also checks that the `follow`
    /// call uses NAME.
    fn assert_follows(
        body: &str,
        block_open: usize,
        start_stmt: &str,
        handler: &str,
        follow: &str,
    ) {
        let name = start_stmt
            .strip_prefix("let ")
            .and_then(|rest| rest.split(" = ").next())
            .expect("start_stmt is `let NAME = ...;`");
        let block = &body[block_open..super::tests::end_of_block(body, block_open)];
        let depth_at = |pos: usize| -> i64 {
            block[..pos]
                .chars()
                .map(|c| match c {
                    '{' => 1,
                    '}' => -1,
                    _ => 0,
                })
                .sum()
        };
        let top_level = |call: &str| -> usize {
            block
                .match_indices(call)
                .find(|(i, _)| {
                    // At the start of a statement, or bound by `let NAME = `.
                    let line_start = block[..*i].rfind('\n').map_or(0, |n| n + 1);
                    let prefix = block[line_start..*i].trim();
                    let bound = prefix
                        .strip_prefix("let ")
                        .and_then(|rest| rest.strip_suffix(" ="))
                        .is_some_and(|name| name.chars().all(|c| c.is_alphanumeric() || c == '_'));
                    (prefix.is_empty() || bound) && depth_at(*i) == 1
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| {
                    panic!("`{call}` is not a statement at the top level of its block")
                })
        };
        let started = top_level(start_stmt);
        let handled = top_level(handler);
        let followed = top_level(follow);
        assert!(
            started < handled && handled < followed,
            "`{start_stmt}` must come before `{handler}` and `{follow}` after it"
        );
        let handler_end = handled
            + block[handled..]
                .char_indices()
                .find(|(i, c)| *c == ';' && depth_at(handled + i) == 1)
                .map(|(i, _)| i + 1)
                .expect("the handler call ends in a statement");
        let between = &block[handler_end..followed];
        let words: Vec<&str> = between
            .split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .collect();
        for word in [
            "if", "else", "match", "return", "continue", "break", "loop", "while", "for",
        ] {
            assert!(
                !words.contains(&word),
                "`{word}` between `{handler}` and `{follow}` could skip it"
            );
        }
        assert!(!between.contains('?'), "an early exit before `{follow}`");
        let follow_call = &block[followed..];
        let follow_call = &follow_call[..follow_call.find(';').expect("a statement")];
        assert!(
            follow_call.contains(name),
            "`{follow}` must use `{name}`: {follow_call}"
        );
    }

    /// The loop charges the wall time of each fair-queue event, and of each
    /// resumed deferral, back to the fair queue. Without the charges every
    /// event costs zero and the queue falls back to per-event round-robin, and
    /// without the resume charge a resume's time counts toward no share.
    /// The scheduling itself is tested in `fair_queue::tests`; this pins that
    /// the loop feeds it.
    ///
    /// Each charge must be a statement at the top level of the block that ran
    /// the work, after the handler, with nothing between that could skip it.
    /// Every place the loop receives a deferred resume must run it through
    /// `run_charged_resume`, which is the only caller of
    /// `handle_deferred_resume`. After a popped event, the loop must record
    /// the tier for the deferrals that event created, so their resumes are
    /// charged in the tier the event came from. The region is
    /// comment-stripped, so a commented-out call fails too.
    ///
    /// Delegate notifications and park resumes run through
    /// `run_charged_delegate_notification` / `run_charged_delegate_resume`,
    /// the only callers of `handle_delegate_notification` /
    /// `handle_delegate_resume`, which charge the delegate's key.
    ///
    /// FALSIFY: delete or comment out any charge or the `record_tiers_since`
    /// call, move one above its handler, wrap it in `if false { ... }`, or
    /// call `handle_deferred_resume`, `handle_delegate_notification` or
    /// `handle_delegate_resume` directly from the loop or the TTL sweep.
    #[test]
    fn the_loop_charges_each_events_handling_time_to_the_fair_queue() {
        let code = super::tests::production_code();
        let body = contract_handling_body();

        let pop = "if let Some((id, event)) = fair_queue.pop() {";
        assert_eq!(
            body.matches(pop).count(),
            1,
            "contract_handling must pop the fair queue in exactly one place"
        );
        let pop_open = body.find(pop).expect("counted above") + pop.len() - 1;
        assert_follows(
            &body,
            pop_open,
            "let handling_started = tokio::time::Instant::now();",
            "handle_contract_event(",
            "fair_queue.charge_last_popped(",
        );
        assert_follows(
            &body,
            pop_open,
            "let first_new_deferral = deferral_ctx.next_deferral_id;",
            "handle_contract_event(",
            "deferral_ctx.record_tiers_since(",
        );

        // The one resume runner: takes the recorded tier, times the resume,
        // and charges it.
        assert_eq!(
            code.matches("handle_deferred_resume(").count(),
            1,
            "only run_charged_resume may run a deferred resume"
        );
        let runner = super::tests::fn_region(&code, "async fn run_charged_resume");
        assert!(runner.contains("handle_deferred_resume("));
        let runner_open = runner.find('{').expect("a body");
        assert_follows(
            runner,
            runner_open,
            "let resume_started = now();",
            "handle_deferred_resume(",
            "fair_queue.charge_resumed(",
        );
        assert_follows(
            runner,
            runner_open,
            "let recorded_tier = deferral_ctx.take_tier(resume.deferral_id);",
            "handle_deferred_resume(",
            "fair_queue.charge_resumed(",
        );

        // Every receive from the resume channel goes to the runner, with the
        // loop's clock and the loop's fair queue.
        let receives = body
            .match_indices("resume_rx.")
            .filter(|(i, _)| {
                !body[..*i]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_')
            })
            .count();
        let runs: Vec<&str> = body
            .match_indices("run_charged_resume(")
            .map(|(i, _)| {
                let call = &body[i..];
                &call[..call.find(".await").expect("the run is awaited")]
            })
            .collect();
        assert!(
            receives >= 2,
            "the resume drain and the idle select both receive resumes"
        );
        assert_eq!(
            runs.len(),
            receives,
            "every resume receive site must run the resume through run_charged_resume"
        );
        for call in runs {
            assert!(
                call.contains("&mut fair_queue") && call.contains("tokio::time::Instant::now"),
                "a resume must be charged to the loop's queue on the loop's clock: {call}"
            );
        }

        // Delegate notifications, park resumes and lane units: one runner
        // each, which charges the delegate's key, and every call to it on the
        // loop's clock. Notifications and park resumes have no other caller;
        // lane units also run nested inside other charged delegate work.
        for (runner_sig, handler, start, min_calls, sole_caller) in [
            (
                "async fn run_charged_delegate_notification",
                "handle_delegate_notification(",
                "let notification_started = now();",
                2,
                true,
            ),
            (
                "async fn run_charged_delegate_resume",
                "handle_delegate_resume(",
                "let resume_started = now();",
                3,
                true,
            ),
            (
                "async fn run_charged_lane_unit",
                "run_lane_unit(",
                "let unit_started = now();",
                1,
                false,
            ),
        ] {
            if sole_caller {
                assert_eq!(
                    code.matches(handler).count(),
                    1,
                    "only `{runner_sig}` may call `{handler}`"
                );
            }
            let runner = super::tests::fn_region(&code, runner_sig);
            assert!(runner.contains(handler), "`{runner_sig}` runs `{handler}`");
            let open = runner.find('{').expect("a body");
            assert_follows(runner, open, start, handler, "fair_queue.charge_delegate(");
            let name = runner_sig.trim_start_matches("async fn ");
            let calls: Vec<&str> = code
                .match_indices(&format!("{name}("))
                .map(|(i, _)| {
                    let call = &code[i..];
                    &call[..call.find(".await").expect("the run is awaited")]
                })
                .collect();
            assert!(
                calls.len() >= min_calls,
                "expected every on-loop site to call `{name}`, found {}",
                calls.len()
            );
            for call in calls {
                assert!(
                    call.contains("fair_queue") && call.contains("tokio::time::Instant::now"),
                    "delegate work must be charged to the loop's queue on the loop's clock: {call}"
                );
            }
        }

        // Every function that runs contract or delegate code on the loop,
        // found transitively from the executor calls that run it: the loop
        // body and the TTL sweep may call one only through a charging helper,
        // or as a path charged elsewhere (`handle_contract_event`, the popped
        // event, exactly once and inside the pop block) or exempt
        // (`run_lifecycle`, bounded by its own per-iteration limit).
        //
        // A call to a helper is `name(` or a turbofish `name::<`, preceded by
        // a word boundary that is not a `.` (so a helper named `get` would
        // not match every `.get(`), or by `self.`. A call to an executor
        // entry is `.name(` or `ContractExecutor::name(`. The scan stops at
        // the charging helpers: a function that calls one is charged by it,
        // so a wrapper around a `run_charged_*` call is not flagged. Not
        // seen: a call through a macro (`macro_rules!` bodies are attributed
        // to the preceding function), a `use ... as` alias or a function
        // pointer, a helper method called on a receiver other than `self`
        // (`ctx.helper(`), executor entries called as `Self::name(`,
        // `T::name(` or `<_ as ContractExecutor>::name(`, and executor calls
        // from files other than this one.
        let calls_in = |region: &str, name: &str| -> Vec<usize> {
            [format!("{name}("), format!("{name}::<")]
                .iter()
                .flat_map(|needle| {
                    region
                        .match_indices(needle.as_str())
                        .map(|(idx, _)| idx)
                        .collect::<Vec<_>>()
                })
                .filter(|&idx| {
                    let before = &region[..idx];
                    let at_boundary = !before
                        .chars()
                        .next_back()
                        .is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '.');
                    let self_call = before.ends_with("self.")
                        && !before[..before.len() - "self.".len()]
                            .chars()
                            .next_back()
                            .is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '.');
                    (at_boundary || self_call) && !before.ends_with("fn ")
                })
                .collect()
        };
        let executor_calls_in = |region: &str, name: &str| -> Vec<usize> {
            [format!(".{name}("), format!("ContractExecutor::{name}(")]
                .iter()
                .flat_map(|needle| {
                    region
                        .match_indices(needle.as_str())
                        .map(|(idx, _)| idx)
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        let executor_entries = [
            "upsert_contract_state",
            "upsert_contract_state_with_policy",
            "upsert_contract_state_deferrable",
            "upsert_contract_state_deferrable_with_policy",
            "summarize_contract_state",
            "get_contract_state_delta",
            "execute_delegate_request",
            "execute_delegate_hop",
        ];
        let charging_helpers = [
            "run_charged_resume",
            "run_charged_delegate_notification",
            "run_charged_delegate_resume",
            "run_charged_lane_unit",
        ];
        let mut runs_wasm: std::collections::BTreeSet<&str> = executor_entries
            .into_iter()
            .flat_map(|entry| {
                executor_calls_in(&code, entry)
                    .into_iter()
                    .map(|idx| super::tests::enclosing_fn(&code, idx))
                    .collect::<Vec<_>>()
            })
            .filter(|owner| !owner.is_empty())
            .collect();
        loop {
            let before = runs_wasm.len();
            for name in runs_wasm.clone() {
                if charging_helpers.contains(&name) {
                    continue;
                }
                for idx in calls_in(&code, name) {
                    let owner = super::tests::enclosing_fn(&code, idx);
                    if !owner.is_empty() && owner != name {
                        runs_wasm.insert(owner);
                    }
                }
            }
            if runs_wasm.len() == before {
                break;
            }
        }
        for expected in [
            "handle_delegate_with_contract_requests",
            "handle_delegate_notification",
            "handle_delegate_resume",
            "handle_deferred_resume",
            "run_lane_unit",
            "handle_contract_event",
            "contract_handling",
        ]
        .into_iter()
        .chain(charging_helpers)
        {
            assert!(
                runs_wasm.contains(expected),
                "the scan must find that `{expected}` runs contract or delegate code: \
                 {runs_wasm:?}"
            );
        }
        assert_eq!(
            calls_in(&body, "handle_contract_event").len(),
            1,
            "contract_handling must run handle_contract_event once, for the popped event"
        );
        let pop_block = &body[pop_open..super::tests::end_of_block(&body, pop_open)];
        assert_eq!(
            calls_in(pop_block, "handle_contract_event").len(),
            1,
            "handle_contract_event must run inside the pop block, where it is charged"
        );
        let allowed: Vec<&str> = charging_helpers
            .into_iter()
            .chain(["handle_contract_event", "run_lifecycle"])
            .collect();
        for (region_sig, region) in [
            ("pub(crate) async fn contract_handling", body.as_str()),
            (
                "async fn sweep_expired_parks",
                super::tests::fn_region(&code, "async fn sweep_expired_parks"),
            ),
        ] {
            for entry in executor_entries {
                assert!(
                    executor_calls_in(region, entry).is_empty(),
                    "`{region_sig}` calls `{entry}` directly, without a charging helper"
                );
            }
            for name in &runs_wasm {
                for _ in calls_in(region, name) {
                    assert!(
                        allowed.contains(name),
                        "`{region_sig}` calls `{name}`, which runs contract or delegate \
                         code, without a charging helper"
                    );
                }
            }
        }
    }

    /// #5554: the loop must not block in the `select!` while it is still
    /// holding delegate resumes.
    ///
    /// This is what is LEFT of a pin that used to claim more. Its earlier form
    /// also asserted that the channel drain textually preceded the sweep, and
    /// that assertion was worthless: an independent review found the fix still
    /// broken, because the loop AWAITS a batch of resumes between the two, and
    /// a `ParkGuard` firing during that await lands in the channel where the
    /// already-taken snapshot cannot see it. The drain did precede the sweep.
    /// The buggy code satisfied the pin exactly.
    ///
    /// **Position cannot express duration.** A source scrape can say what
    /// comes first; it cannot say that nothing suspends in between, which was
    /// the actual property. So the ordering is now enforced by the signature —
    /// `DelegateParkCtx::expired` and `should_force_resume` take the RECEIVER
    /// and re-read it themselves, so no caller can decide from a stale view —
    /// and it is checked behaviourally by
    /// `delegate_park::tests::a_resume_arriving_after_the_snapshot_still_stops_the_sweep`
    /// and its sibling for the per-victim loop. Those two tests are the guard;
    /// this one keeps only the claim a source scrape can actually make.
    ///
    /// The lesson generalises past this pin: five mutations against the earlier
    /// version were real and all correctly went red, and not one of them could
    /// have caught this, because the property was never asserted. A guard being
    /// falsifiable is not evidence that it guards the thing you care about.
    ///
    /// The ORDERING assertion below is not a relapse into the mistake above,
    /// and the difference is worth being explicit about. The claim that failed
    /// was "the drain and the sweep are not separated by a suspension", which
    /// is about duration and which source order cannot express. This one is
    /// "the guard appears before the deadline is computed", which is a
    /// statement about position and nothing else — no await, no timing, no
    /// runtime behaviour in between. Position is the right tool for exactly
    /// this shape and the wrong tool for the other; the lesson was never "never
    /// assert order".
    ///
    /// SCOPE, since the sweep now has a budget: this guard covers the DECLINED
    /// sweep only. A park deferred for budget leaves nothing in
    /// `delegate_resumes` and does reach the select with a past deadline — that
    /// is bounded by the budget being charged only for parks actually ended,
    /// not by this guard, and the loop comment says so at more length.
    ///
    /// FALSIFY by deleting the `continue` guard, commenting it out, or moving
    /// it below `park_ctx.next_sweep_deadline()`.
    #[test]
    fn the_loop_never_idles_while_holding_delegate_resumes() {
        let squashed: String = contract_handling_body()
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();

        let guard = "if!delegate_resumes.is_empty(){continue;}";
        let guard_at = squashed.find(guard).unwrap_or_else(|| {
            panic!(
                "the loop must not block in the select! while buffered resumes \
                 remain — each is holding a client responder, and possibly a \
                 human's answer, until it runs (#5554)"
            )
        });
        let deadline_at = squashed
            .find("letpark_deadline=park_ctx.next_sweep_deadline();")
            .expect("the loop must still compute the park sweep deadline");
        assert!(
            guard_at < deadline_at,
            "the buffered-resume guard must run BEFORE the sweep deadline is \
             armed. Since the sweep can now DECLINE a past-due park, \
             `next_sweep_deadline()` can stay in the past across an iteration, \
             and `sleep_until` on a past deadline returns immediately — a hot \
             wake loop. Declining implies the park's resume is in \
             `delegate_resumes`, so this guard is what keeps that unreachable \
             (#5554)"
        );
    }

    /// An empty continuation: enough to make a real park, and nothing more.
    /// `handle_delegate_resume` on one of these completes without re-entering
    /// the delegate (nothing to feed back), which is what keeps the sweep test
    /// below about the BUDGET rather than about the executor.
    fn park_continuation() -> delegate_park::Continuation {
        delegate_park::Continuation {
            iterations: 0,
            params: Parameters::from(Vec::new()),
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            trigger: RunTrigger::Client,
            accumulated: Vec::new(),
            inbound_so_far: Vec::new(),
            pending_replies: Vec::new(),
            responder: None,
            delivery: delegate_park::Delivery::Client,
            node_wide_duty: false,
            self_heal_fetches_started: 0,
            hops_attempted: 0,
            reply_bytes_accepted: 0,
            context: None,
        }
    }

    /// A park ended by the TTL sweep puts the parked run's context back, even
    /// though the force-resume has nothing to feed back and does not re-enter
    /// the delegate.
    ///
    /// FALSIFY: in `handle_delegate_resume`, move the context restore into the
    /// branch that re-runs the delegate: the force-resume here takes the other
    /// branch and the context is not put back.
    #[tokio::test]
    async fn a_force_resumed_park_puts_the_context_back() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let contexts = handler.runtime_mut().delegate_contexts.clone();
        let calls = handler.runtime_mut().delegate_calls.clone();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park_ctx = delegate_park::DelegateParkCtx::new(tx);
        let mut buffered = std::collections::VecDeque::new();
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);

        let key = DelegateKey::new(
            [0x6e; 32],
            freenet_stdlib::prelude::CodeHash::new([0x6e; 32]),
        );
        let user = UserSecretContext::from_token(b"force-resumed-park-user");
        let mut continuation = park_continuation();
        continuation.user_context = Some(user.clone());
        continuation.context = Some(b"left-when-the-run-parked".to_vec());
        assert!(matches!(
            park_ctx.park(
                key.clone(),
                continuation,
                delegate_park::ByteCount::default()
            ),
            delegate_park::ParkAdmission::Admitted { .. }
        ));

        let past_due =
            tokio::time::Instant::now() + delegate_park::PARK_TTL + Duration::from_secs(1);
        let spent = sweep_expired_parks(
            &mut handler,
            &mut park_ctx,
            &prompter,
            &mut fair_queue::FairEventQueue::new(),
            &mut rx,
            &mut buffered,
            past_due,
            MAX_RESUME_DRAIN_BATCH,
        )
        .await;
        assert_eq!(spent, 1, "the sweep must force-resume the one park");
        assert!(!park_ctx.is_parked(&key), "the park must have ended");
        assert!(
            calls.lock().unwrap().is_empty(),
            "with nothing to feed back the force-resume must not re-enter the \
             delegate, which is the branch this test is about"
        );
        assert_eq!(
            contexts
                .lock()
                .unwrap()
                .get(&(key.clone(), Some(*user.user_id())))
                .cloned(),
            Some(b"left-when-the-run-parked".to_vec()),
            "the parked run's context must be back in the cache under its user"
        );
    }

    /// THE BOUNDARY the sibling test cannot reach: a maximal-cost victim
    /// admitted on the budget's LAST unit.
    ///
    /// Both budgeted loops test the budget BEFORE a victim's cost is known —
    /// `while resume_budget > 0` and `if spent >= budget { break }` — so
    /// `MAX_RESUME_DRAIN_BATCH - 1` one-run victims walk the budget down to its
    /// final unit and the next victim is STILL admitted, at up to
    /// `1 + MAX_PENDING_PER_DELEGATE + MAX_PENDING_NOTIFICATION_CONTRACTS` = 25
    /// runs. The real per-loop bound is therefore `(budget - 1) + 25` = 40, and
    /// 80 across both BUDGETED loops (105 resume-driven runs counting the
    /// unbudgeted idle-select arm, see `contract_handling`) — not the
    /// `2 x MAX_RESUME_DRAIN_BATCH` = 32 the loop comment claimed until this
    /// test was written.
    ///
    /// The sibling test could not see it because every victim there costs
    /// exactly one run, so the budget is spent in units of one and never
    /// straddles the limit. This one gives the LAST victim a full pending queue
    /// and asserts the overshoot both ways: it must exceed the budget (or the
    /// cost is being checked before it is spent, and the documented bound is
    /// wrong in the other direction) and it must not exceed the derived
    /// ceiling.
    ///
    /// FALSIFY by moving the budget check after the cost is spent: the first
    /// assertion then goes red.
    #[tokio::test]
    async fn the_sweep_budget_admits_one_maximal_victim_past_the_limit() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park_ctx = delegate_park::DelegateParkCtx::new(tx);
        let mut buffered = std::collections::VecDeque::new();
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);

        // EXACTLY MAX_RESUME_DRAIN_BATCH victims, with the LAST one carrying a
        // queue so its force-resume costs more than a single run.
        //
        // The count is the whole fixture. `expired` returns victims in epoch
        // order and epochs are assigned in park order, so victim N is swept
        // Nth. With `budget + 1` victims the budget breaks at the 17th and the
        // costly one is never reached — the first version of this test did
        // exactly that and reported `spent == 16`, i.e. no overshoot, which
        // looks like the bound holding. The costly victim has to sit ON the
        // boundary: fifteen one-run victims take `spent` to 15, and the
        // sixteenth is admitted because `15 >= 16` is false.
        let victims = MAX_RESUME_DRAIN_BATCH;
        let mut keys = Vec::new();
        for i in 0..victims {
            let byte = u8::try_from(i).expect("fits");
            let key = DelegateKey::new(
                [byte; 32],
                freenet_stdlib::prelude::CodeHash::new([byte; 32]),
            );
            assert!(matches!(
                park_ctx.park(
                    key.clone(),
                    park_continuation(),
                    delegate_park::ByteCount::default()
                ),
                delegate_park::ParkAdmission::Admitted { .. }
            ));
            keys.push(key);
        }
        let costly = keys.last().expect("a last victim").clone();
        for i in 0..delegate_park::MAX_PENDING_PER_DELEGATE {
            let outcome = park_ctx.queue_pending(
                &costly,
                delegate_park::PendingRun::Client {
                    id: handler::EventId { id: i as u64 },
                    req: DelegateRequest::ApplicationMessages {
                        key: costly.clone(),
                        params: Parameters::from(Vec::new()),
                        inbound: Vec::new(),
                    },
                    origin_contract: None,
                    connection_scope: crate::client_events::ConnectionScope::Local,
                    user_context: None,
                },
            );
            assert!(
                matches!(outcome, delegate_park::QueueOutcome::Queued),
                "the queue behind the costly victim must actually fill, or this \
                 test measures a one-run victim like every other"
            );
        }

        let past_due =
            tokio::time::Instant::now() + delegate_park::PARK_TTL + Duration::from_secs(1);
        let spent = sweep_expired_parks(
            &mut handler,
            &mut park_ctx,
            &prompter,
            &mut fair_queue::FairEventQueue::new(),
            &mut rx,
            &mut buffered,
            past_due,
            MAX_RESUME_DRAIN_BATCH,
        )
        .await;

        // THE POINT: the budget is tested BEFORE a victim's cost is known, so
        // the last admitted victim can carry the whole queue past the limit.
        // The bound is real but it is `(budget - 1) + max_victim_cost`, not
        // `budget` — and the comment in `contract_handling` said the latter
        // until this test was written.
        assert!(
            spent > MAX_RESUME_DRAIN_BATCH,
            "a maximal victim admitted on the budget's last unit must be able to \
             overshoot it — if this holds at exactly the budget, the loop is \
             checking the cost BEFORE spending it and the documented bound is \
             wrong in the other direction. Spent {spent}"
        );
        let ceiling = (MAX_RESUME_DRAIN_BATCH - 1)
            + 1
            + delegate_park::MAX_PENDING_PER_DELEGATE
            + delegate_park::MAX_PENDING_NOTIFICATION_CONTRACTS;
        assert!(
            spent <= ceiling,
            "...but it must not exceed `(budget - 1) + 1 + \
             MAX_PENDING_PER_DELEGATE + MAX_PENDING_NOTIFICATION_CONTRACTS` = \
             {ceiling}, which is the real per-loop bound the loop comment now \
             states. Spent {spent}"
        );
    }

    /// The ORIGINAL sweep-budget test, which cannot see the boundary above:
    /// its victims cost exactly one run each, so the budget is consumed in
    /// units of one and never straddles the limit.
    /// M2: the TTL backstop must not perform an unbounded number of delegate
    /// runs in a single pass.
    ///
    /// `expired` can return up to `MAX_PARKED_DELEGATES` (64) victims and one
    /// force-resume costs up to `1 + MAX_PENDING_PER_DELEGATE +
    /// MAX_PENDING_NOTIFICATION_CONTRACTS` (25) delegate runs, so the sweep
    /// could execute 1600 WASM runs with no fair-queue interleaving and no
    /// yield — every GET/PUT/UPDATE/subscribe on the node waiting behind it.
    /// The triggering condition is 64 parked delegates whose off-loop tasks are
    /// wedged, i.e. precisely what the backstop exists for.
    ///
    /// `handle_delegate_resume` returns its run count so the caller can spend
    /// it, and the resume batch sixty lines above does; the sweep threw it away
    /// with `let _ =`.
    ///
    /// FALSIFY by removing the budget check from `sweep_expired_parks`: the
    /// first pass then clears every park and the second assertion goes red.
    /// The third and fourth assertions are what stop that from being fixable by
    /// simply sweeping FEWER parks — the deferred victims must still be swept,
    /// and `expired` recomputing every pass is what makes deferring free.
    ///
    /// LIMIT, and it is why the boundary test below exists: every victim here
    /// costs exactly ONE run, so the budget is consumed in units of one and
    /// never straddles its limit. That is what let the loop comment claim a
    /// per-iteration bound of `2 x MAX_RESUME_DRAIN_BATCH` for as long as it
    /// did — the case that disproves it cannot arise in this fixture.
    #[tokio::test]
    async fn the_ttl_sweep_is_bounded_and_leaves_the_rest_for_the_next_pass() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park_ctx = delegate_park::DelegateParkCtx::new(tx);
        let mut buffered = std::collections::VecDeque::new();
        let prompter = Arc::new(GatedPrompter {
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
        });

        // More victims than the budget, all past due at the same instant: the
        // backstop's own scenario, scaled down.
        let victims = MAX_RESUME_DRAIN_BATCH + 4;
        for i in 0..victims {
            let byte = u8::try_from(i).expect("victims fits in a byte");
            let key = DelegateKey::new(
                [byte; 32],
                freenet_stdlib::prelude::CodeHash::new([byte; 32]),
            );
            assert!(
                matches!(
                    park_ctx.park(
                        key,
                        park_continuation(),
                        delegate_park::ByteCount::default()
                    ),
                    delegate_park::ParkAdmission::Admitted { .. }
                ),
                "every park must be admitted, or this test is measuring the cap"
            );
        }
        assert_eq!(park_ctx.parked_count(), victims);

        // Instant::now() is a PARAMETER precisely so this needs no paused
        // clock: pausing would auto-advance to PARK_WORK_BUDGET and
        // USER_INPUT_TIMEOUT first, neither of which is what is under test.
        let past_due =
            tokio::time::Instant::now() + delegate_park::PARK_TTL + Duration::from_secs(1);

        let spent = sweep_expired_parks(
            &mut handler,
            &mut park_ctx,
            &prompter,
            &mut fair_queue::FairEventQueue::new(),
            &mut rx,
            &mut buffered,
            past_due,
            MAX_RESUME_DRAIN_BATCH,
        )
        .await;
        assert_eq!(
            spent, MAX_RESUME_DRAIN_BATCH,
            "one sweep must spend its budget and stop, not run every past-due \
             park it can find"
        );
        assert_eq!(
            park_ctx.parked_count(),
            victims - MAX_RESUME_DRAIN_BATCH,
            "the over-budget victims must still be PARKED. Without the budget \
             this pass force-resumes all {victims} of them — up to 25 delegate \
             runs each, on the serial loop, with the fair queue getting no turn"
        );

        // Deferred, not dropped: `expired` is recomputed every pass, so the
        // rest are swept on the next one. That is what makes capping the right
        // shape here rather than a yield.
        let spent = sweep_expired_parks(
            &mut handler,
            &mut park_ctx,
            &prompter,
            &mut fair_queue::FairEventQueue::new(),
            &mut rx,
            &mut buffered,
            past_due,
            MAX_RESUME_DRAIN_BATCH,
        )
        .await;
        assert_eq!(spent, victims - MAX_RESUME_DRAIN_BATCH);
        assert_eq!(
            park_ctx.parked_count(),
            0,
            "a deferred victim must be re-listed and swept, not skipped — the \
             backstop still has to un-wedge every wedged delegate"
        );
    }

    /// M3: a notification-driven run that PARKS must, on resume, fan its
    /// residual messages out to the registered apps — not to a client
    /// responder that does not exist.
    ///
    /// `Delivery::Apps` -> `Delivery::Client` at the notification park site
    /// survives the whole suite: with no client behind a notification, the
    /// `Client` arm finds `carried_responder == None` and the delegate's reply
    /// is silently dropped. Nothing observed the difference, because every
    /// existing test of this path either never parks or never looks at where
    /// the residual output went.
    ///
    /// So this parks through the notification path and then resumes, and the
    /// observation is the registered app receiving the message. The
    /// counterfactual is built in: the run must actually park first (asserted),
    /// or the resume path is never exercised and the delivery target is never
    /// chosen.
    ///
    /// FALSIFY by changing `delivery` at that site to `Delivery::Client`.
    #[tokio::test]
    async fn a_parked_notification_run_delivers_its_residual_output_to_apps() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        // First entry parks (it asks for user input); the resumed entry emits
        // the reply the app must receive.
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: vec![OutboundDelegateMsg::ApplicationMessage(
                freenet_stdlib::prelude::ApplicationMessage::new(b"for-the-app".to_vec()),
            )],
            writes_context: None,
        });

        let key = DelegateKey::new(
            [0x33; 32],
            freenet_stdlib::prelude::CodeHash::new([0x33; 32]),
        );
        let (app_tx, mut app_rx) = tokio::sync::mpsc::channel(4);
        assert!(
            delegate_app_registry::register_app(
                &key,
                crate::client_events::ClientId::next(),
                delegate_app_registry::AppIdentity::Local,
                app_tx,
            ),
            "the app registration must be accepted, or this measures nothing"
        );

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);

        handle_delegate_notification(
            &mut handler,
            executor::DelegateNotification {
                delegate_key: key.clone(),
                contract_id: ContractInstanceId::new([0x33; 32]),
                new_state: Arc::new(WrappedState::new(b"changed".to_vec())),
            },
            &prompter,
            Some(&mut park),
        )
        .await;
        assert!(
            park.is_parked(&key),
            "the notification-driven run must PARK, or the resume path this \
             test is about is never reached"
        );

        // The off-loop task answers the prompt and delivers its resume.
        let resume = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the off-loop task must deliver a resume")
            .expect("resume channel open");
        handle_delegate_resume(&mut handler, &mut park, &prompter, resume).await;

        let delivered = tokio::time::timeout(Duration::from_secs(5), app_rx.recv())
            .await
            .expect(
                "a resumed notification run must fan its residual messages out \
                 to registered apps; with Delivery::Client there is no \
                 responder behind a notification and the reply is dropped",
            )
            .expect("app channel open");
        match delivered.as_result() {
            Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse { key: k, values }) => {
                assert_eq!(*k, key);
                assert!(
                    values.iter().any(|v| matches!(
                        v,
                        OutboundDelegateMsg::ApplicationMessage(m)
                            if m.payload == b"for-the-app"
                    )),
                    "the app must receive the delegate's actual reply, got {values:?}"
                );
            }
            other => panic!("expected a DelegateResponse to the app, got {other:?}"),
        }
    }

    /// The fetch allowance REFUSES, and the refusal is visible.
    ///
    /// Two halves, and the second is the one that gets skipped. A bound that
    /// silently pushes a delegate back onto the serial loop is a behaviour
    /// change nobody can trace: the symptom is latency somewhere else, six
    /// months later, and nothing connects it to a related contract that grew
    /// past 2 MiB. This repo's own rule says a refusal that is not counted
    /// renders as a clean zero, so it is counted as well as logged.
    ///
    /// Note the allowance is well under `MAX_STATE_SIZE` (50 MiB) by design —
    /// see `upsert_fetch_allowance`. A legitimately large related contract
    /// degrades to the pre-#5544 inline path: slower, and its re-fetch runs
    /// under the inline 10 s timeout, so it can fail where the off-loop fetch
    /// succeeded (#5831).
    ///
    /// AMBIENT STATE, HANDLED RATHER THAN IGNORED. `REFUSED_OVERSIZED_FETCHES`
    /// is a process-global static and this binary runs tests in one process,
    /// so an exact `before + 1` would be a test that fails for a reason other
    /// than the thing it names the moment a second caller lands — the shared-
    /// process class recorded in `.claude/rules/bug-prevention-patterns.md`.
    /// `#[serial]` keeps other counter tests out of the window, and the
    /// increment is asserted as `>` rather than `== before + 1` so a concurrent
    /// production caller cannot turn a real pass into a spurious failure. The
    /// exact-equality half is kept where it is safe and load-bearing: the
    /// ACCEPTED case must not increment at all.
    ///
    /// FALSIFY by removing the size check from `within_fetch_allowance`: the
    /// oversized fetch is then accepted and both assertions go red.
    #[test]
    #[serial_test::serial(oversized_fetch_counter)]
    fn an_oversized_related_fetch_is_refused_and_counted() {
        let id = ContractInstanceId::new([1u8; 32]);
        let allowance = 1024usize;

        let before = refused_oversized_fetches();
        let within = within_fetch_allowance(
            Ok(vec![(id, WrappedState::new(vec![0u8; allowance]))]),
            &[id],
            delegate_park::ByteCount::new(allowance),
        );
        assert!(
            matches!(
                within,
                delegate_park::FetchDisposition::Resolved(Ok(ref v)) if v.len() == 1
            ),
            "a fetch inside its reserve must be RESOLVED with its states, or \
             this test would pass for the wrong reason"
        );
        // EXACT EQUALITY HERE, AND WHAT ACTUALLY MAKES IT SAFE. The rustdoc
        // above argues for `>` on the other half because
        // `REFUSED_OVERSIZED_FETCHES` is process-global and this binary runs
        // its tests in one process. That argument applies here too, and
        // `#[serial_test::serial(oversized_fetch_counter)]` does NOT answer it:
        // it excludes only tests in that one group, and the
        // `OFF_LOOP_FETCH_OVERRIDE` tests are serialised among themselves by a
        // different mechanism (their own `TEST_GUARD`), so they can run
        // alongside this one.
        //
        // What makes the equality safe is that none of them can increment this
        // counter: their stubs return small states and the floor allowance is
        // 512 KiB at an 8 MiB budget, so they never take the refusal branch.
        // That is a SIZE MARGIN, not serialisation, and saying so is the point
        // -- a reader who believes the serial attribute is doing the work will
        // add a test with a large stub and get an inexplicable flake here.
        assert_eq!(
            refused_oversized_fetches(),
            before,
            "an accepted fetch must not be counted as a refusal — without this \
             half a counter that always increments would pass. If this ever \
             fails intermittently, look for a NEW test whose off-loop stub \
             returns states over the fetch allowance, not for a bug here"
        );

        let over = within_fetch_allowance(
            Ok(vec![(id, WrappedState::new(vec![0u8; allowance + 1]))]),
            &[id],
            delegate_park::ByteCount::new(allowance),
        );
        assert!(
            matches!(over, delegate_park::FetchDisposition::RetryInline),
            "a fetch beyond its reserve must be sent back to the INLINE path, \
             not accepted and not failed. Accepting it makes the reservation a \
             decoration; failing it fails a write that would have succeeded had \
             the park been refused instead of admitted"
        );
        assert!(
            refused_oversized_fetches() > before,
            "the refusal must be COUNTED. It is a legitimate degradation — the \
             write is retried inline at the cost of a stall — which is exactly \
             why an operator needs to be able to see that it happened"
        );
    }

    /// M3, the SIBLING SITE: a QUEUED notification that parks on its own run
    /// must also fan its residual output out to apps.
    ///
    /// `run_queued_notification` builds its own `ParkingCtx` with its own
    /// `delivery`, and the test above cannot reach it: that one parks on the
    /// first notification, this one parks on a notification that was QUEUED
    /// behind an existing park and drained later. Flipping this site to
    /// `Delivery::Client` left the suite green with the other test in place —
    /// checked, not assumed. Every defect this workstream has found has had a
    /// sibling, and a test that covers one of two identical sites is how the
    /// second one survives.
    ///
    /// FALSIFY by changing `delivery` in `run_queued_notification`.
    #[tokio::test]
    async fn a_queued_notification_that_parks_also_delivers_to_apps() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        // 1: the resumed original run, which says nothing.
        // 2: the drained queued notification, which parks.
        // 3: that park's resume, whose reply the app must receive.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: None,
        });
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: vec![OutboundDelegateMsg::ApplicationMessage(
                freenet_stdlib::prelude::ApplicationMessage::new(b"from-the-queue".to_vec()),
            )],
            writes_context: None,
        });

        let key = DelegateKey::new(
            [0x34; 32],
            freenet_stdlib::prelude::CodeHash::new([0x34; 32]),
        );
        let (app_tx, mut app_rx) = tokio::sync::mpsc::channel(4);
        assert!(delegate_app_registry::register_app(
            &key,
            crate::client_events::ClientId::next(),
            delegate_app_registry::AppIdentity::Local,
            app_tx,
        ));

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx.clone());
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);

        // A park already in flight, so the notification below is QUEUED rather
        // than run — which is what routes it through `run_queued_notification`.
        let delegate_park::ParkAdmission::Admitted { epoch } = park.park(
            key.clone(),
            park_continuation(),
            delegate_park::ByteCount::default(),
        ) else {
            panic!("the initial park must be admitted");
        };

        handle_delegate_notification(
            &mut handler,
            executor::DelegateNotification {
                delegate_key: key.clone(),
                contract_id: ContractInstanceId::new([0x34; 32]),
                new_state: Arc::new(WrappedState::new(b"changed".to_vec())),
            },
            &prompter,
            Some(&mut park),
        )
        .await;

        // Resume the original park: it completes, then DRAINS the queued
        // notification, whose run parks again — at the site under test.
        handle_delegate_resume(
            &mut handler,
            &mut park,
            &prompter,
            delegate_park::DelegateResume {
                delegate_key: key.clone(),
                epoch,
                cause: delegate_park::ResumeCause::Completed,
                inbound: vec![InboundDelegateMsg::ApplicationMessage(
                    freenet_stdlib::prelude::ApplicationMessage::new(b"go".to_vec()),
                )],
                upserts: Vec::new(),
                unresolved_upserts: Vec::new(),
                contract_ops: Vec::new(),
                unresolved_contract_ops: Vec::new(),
            },
        )
        .await;
        assert!(
            park.is_parked(&key),
            "the drained notification's run must PARK, or the site this test is \
             about is never reached"
        );

        let resume = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the off-loop task must deliver a resume")
            .expect("resume channel open");
        handle_delegate_resume(&mut handler, &mut park, &prompter, resume).await;

        let delivered = tokio::time::timeout(Duration::from_secs(5), app_rx.recv())
            .await
            .expect(
                "a QUEUED notification whose run parked must still fan its \
                 residual messages out to apps on resume; with Delivery::Client \
                 there is no responder and the reply is dropped",
            )
            .expect("app channel open");
        match delivered.as_result() {
            Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse { values, .. }) => {
                assert!(
                    values.iter().any(|v| matches!(
                        v,
                        OutboundDelegateMsg::ApplicationMessage(m)
                            if m.payload == b"from-the-queue"
                    )),
                    "the app must receive the queued run's reply, got {values:?}"
                );
            }
            other => panic!("expected a DelegateResponse to the app, got {other:?}"),
        }
    }

    /// P4b: the notification path must actually RUN the delegate->apps
    /// registry sweep, not merely contain it.
    ///
    /// `sweep_closed` is that registry's ONLY garbage collection for delegates
    /// that are not being routed to, and the sibling source pin checks where
    /// the call SITS. Wrapping it in `if black_box(false) { .. }` with its
    /// position unchanged leaves that pin green while nothing is ever reaped,
    /// which a mutation campaign demonstrated. Position cannot express
    /// conditionality.
    ///
    /// So this drives the path and observes the consequence: a registration
    /// whose connection went away without a clean disconnect is gone
    /// afterwards. It is observed through `registration_count`, NOT
    /// `route_to_apps`: routing prunes a closed channel itself, so a zero from
    /// it would pass with the sweep deleted. The live-delivery assertion BEFORE
    /// the sweep stops the test passing vacuously.
    ///
    /// A second, LIVE registration sits beside it for the same span and must
    /// still deliver afterwards (#5920). An earlier version of this test kept
    /// its receiver alive and asserted the registration was reaped after a
    /// 30-minute TTL, which pinned the bug: an app that registered once and
    /// then only listened stopped receiving pushes while still connected.
    ///
    /// FALSIFY by making the sweep conditional, or deleting it (the dead
    /// registration survives), or by expiring registrations on age again (the
    /// live one is reaped).
    // `serial` as well as `TEST_GUARD`: the registry's own unit tests call
    // `sweep_closed` directly under `serial`, and a concurrent sweep from one of
    // them could reap `dead_key` and pass this test with the call deleted.
    // This narrows that window rather than closing it: other notification
    // tests (`capability_loop_tests`) sweep under neither lock. That can only
    // ever make this test pass spuriously under a mutation, never fail.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn the_notification_path_actually_runs_the_registry_sweep() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;

        // Delegate keys of their own, so a parallel test's registrations in
        // this process-global registry cannot be confused for these.
        let dead_key = DelegateKey::new(
            [0x5b; 32],
            freenet_stdlib::prelude::CodeHash::new([0x5b; 32]),
        );
        let live_key = DelegateKey::new(
            [0x5c; 32],
            freenet_stdlib::prelude::CodeHash::new([0x5c; 32]),
        );
        let (dead_tx, dead_rx) = tokio::sync::mpsc::channel(4);
        let (live_tx, mut live_rx) = tokio::sync::mpsc::channel(4);
        for (key, tx) in [(&dead_key, dead_tx), (&live_key, live_tx)] {
            assert!(
                delegate_app_registry::register_app(
                    key,
                    crate::client_events::ClientId::next(),
                    delegate_app_registry::AppIdentity::Local,
                    tx,
                ),
                "the registration must be accepted, or this test measures nothing"
            );
        }
        assert_eq!(
            delegate_app_registry::route_to_apps(
                &dead_key,
                Ok(freenet_stdlib::client_api::HostResponse::Ok)
            ),
            1,
            "COUNTERFACTUAL: the registration must be live before its connection \
             goes away, or a later zero would prove nothing"
        );

        // The connection ends without a clean disconnect event.
        drop(dead_rx);
        // Far past the 30-minute TTL this registry used to apply, with no
        // further request from the live app.
        tokio::time::advance(Duration::from_secs(24 * 60 * 60)).await;

        // Any notification drives the path; this one is for an unrelated
        // delegate, which is the point — the sweep is the registry's GC and
        // must not be conditional on what the notified delegate does.
        handle_delegate_notification(
            &mut handler,
            executor::DelegateNotification {
                delegate_key: test_delegate_key(),
                contract_id: ContractInstanceId::new([0x5b; 32]),
                new_state: Arc::new(WrappedState::new(b"changed".to_vec())),
            },
            &Arc::new(crate::contract::user_input::AutoApprovePrompter),
            None,
        )
        .await;

        assert_eq!(
            delegate_app_registry::registration_count(&dead_key),
            0,
            "the notification path must RUN the registry sweep, not merely \
             contain it: this registration's channel is closed and nothing else \
             reaps the delegate->apps registry for an unrouted delegate"
        );
        assert_eq!(
            delegate_app_registry::route_to_apps(
                &live_key,
                Ok(freenet_stdlib::client_api::HostResponse::Ok)
            ),
            1,
            "a connected app must survive the sweep however long it has been idle \
             (#5920)"
        );
        assert!(live_rx.try_recv().is_ok());
    }

    /// P5b: the executor answering a delegate request with a variant that is
    /// NOT a delegate response must reach the client as an ERROR.
    ///
    /// This is the prohibition #5263 established and #5544 re-expressed in the
    /// outcome enum, and until now it was held only by a source scrape — which
    /// a mutation campaign defeated with a helper-call indirection, leaving the
    /// arm reporting an internal invariant violation to the client as an empty
    /// success while the pin stayed green.
    ///
    /// Executing it needs a mock that can produce a wrong variant, which is
    /// what `delegate_wrong_variant` is for. Nothing else can: every other mock
    /// path returns `DelegateResponse` or `Err`, and "no fixture can drive it"
    /// is what justified pinning from source in the first place. That was a
    /// reason to extend the fixture, not a reason to accept a weaker guard.
    ///
    /// FALSIFY by changing the arm to yield `Completed`, or by routing it
    /// through a helper that does — the case the source pin cannot see.
    #[tokio::test]
    async fn an_unexpected_executor_response_reaches_the_client_as_an_error() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        handler
            .runtime_mut()
            .delegate_wrong_variant
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let send = Arc::new(send);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let key = test_delegate_key();
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event(&key)),
        )
        .await
        .expect("the delegate request must be answered, not dropped")
        .expect("delegate request must respond");

        match response {
            ContractHandlerEvent::DelegateResponse(result) => {
                assert!(
                    result.is_err(),
                    "the executor answered with a non-delegate variant — an \
                     internal invariant violation. The client must be able to \
                     tell that from `the delegate said nothing`, so it has to \
                     arrive as Err, not as an empty success (#5263)"
                );
            }
            other => panic!("expected DelegateResponse, got {other}"),
        }

        handle.abort();
    }

    /// B1: a contract notification arriving for a delegate that is currently
    /// parked must be QUEUED, not run.
    ///
    /// The notification path is a third door into a delegate, alongside the
    /// client request and the inter-delegate hop, and it is driven by a
    /// contract changing rather than by anything the delegate did. Running it
    /// mid-park re-enters `process()` and clobbers the parked continuation's
    /// context entry — the corruption the exclusion exists to prevent, reached
    /// through a door the exclusion originally did not guard.
    ///
    /// NOTE: this is about INTERLEAVING, not simultaneity. The notification
    /// path also runs on the serial loop, so the global
    /// one-`process()`-at-a-time property is untouched and does not help. A
    /// serially executed notification landing inside the park window corrupts
    /// just as thoroughly as a concurrent one would.
    ///
    /// FALSIFY by deleting the `is_parked` gate in `handle_delegate_notification`:
    /// `delegate_calls` then records the notification's run.
    #[tokio::test]
    async fn a_notification_for_a_parked_delegate_is_queued_not_run() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let calls = handler.runtime_mut().delegate_calls.clone();
        let script = handler.runtime_mut().delegate_script.clone();
        let contexts = handler.runtime_mut().delegate_contexts.clone();
        // Present so that, if the gate is missing, the delegate really does run
        // rather than erroring out for an unrelated reason — and writes a
        // DIFFERENT context, which is what makes the corruption visible.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: Some(b"clobbered-by-notification".to_vec()),
        });

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);
        let key = test_delegate_key();
        // What the parked round-trip left behind, as its pre-park `ctx.write()`
        // would have.
        contexts
            .lock()
            .unwrap()
            .insert((key.clone(), None), b"parked-continuation".to_vec());
        assert!(
            matches!(
                park.park(
                    key.clone(),
                    parked_continuation(),
                    delegate_park::ByteCount::default()
                ),
                delegate_park::ParkAdmission::Admitted { .. }
            ),
            "the delegate must start out parked"
        );

        handle_delegate_notification(
            &mut handler,
            executor::DelegateNotification {
                delegate_key: key.clone(),
                contract_id: ContractInstanceId::new([9u8; 32]),
                new_state: Arc::new(WrappedState::new(b"changed".to_vec())),
            },
            &std::sync::Arc::new(crate::contract::user_input::AutoApprovePrompter),
            Some(&mut park),
        )
        .await;

        assert_eq!(
            calls.lock().unwrap().len(),
            0,
            "a notification must NOT re-enter a parked delegate (#5544 B1)"
        );
        // The assertion that shows the CONSEQUENCE, not just the symptom
        // (#5544 S7): the parked continuation's context must be untouched. An
        // extra `process()` is only a problem because it clobbers this.
        assert_eq!(
            contexts
                .lock()
                .unwrap()
                .get(&(key.clone(), None))
                .map(Vec::as_slice),
            Some(b"parked-continuation".as_slice()),
            "the parked continuation's context must be intact; a notification \
             that ran would have overwritten it and the delegate would resume \
             on someone else's bytes (#5544 B1)"
        );
        let epoch = park.epoch_of(&key).expect("still parked");
        let (_continuation, pending) = park.take_matching(&key, epoch).expect("still parked");
        assert_eq!(
            pending.len(),
            1,
            "the notification must be queued, not lost"
        );
        assert!(
            matches!(pending[0], delegate_park::PendingRun::Notification { .. }),
            "queued as a notification so it resumes through the app-routing path"
        );
    }

    /// S1: the iteration cap must bound the whole ROUND-TRIP, not each leg.
    ///
    /// `iterations` used to be a call-frame local, so every park reset it. A
    /// delegate that emits `RequestUserInput` on every re-entry then loops
    /// park -> resume -> park without limit, holding its per-delegate exclusion
    /// open the entire time so every other request for it queues and is then
    /// refused. Before parking existed the same delegate stopped after
    /// `MAX_CONTRACT_REQUEST_ITERATIONS`.
    ///
    /// FALSIFY by dropping `iterations` from the `Continuation` (or seeding it
    /// as 0 in `handle_delegate_resume`): the run then consumes the whole
    /// script instead of stopping at the cap.
    #[tokio::test]
    async fn the_iteration_cap_bounds_the_round_trip_not_each_park() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let calls = handler.runtime_mut().delegate_calls.clone();

        // A delegate that prompts EVERY time it is entered. More entries than
        // the cap, so "ran out of script" cannot be mistaken for "hit the cap".
        let scripted = MAX_CONTRACT_REQUEST_ITERATIONS + 50;
        for _ in 0..scripted {
            script.lock().unwrap().push_back(prompt_outbound().into());
        }

        let send = Arc::new(send);
        // Answer every prompt immediately; the point here is the loop count,
        // not the wait.
        let gate = Arc::new(tokio::sync::Semaphore::new(scripted + 10));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            send.send_to_handler(delegate_event(&test_delegate_key())),
        )
        .await
        .expect("a delegate that prompts forever must still terminate (#5544 S1)");
        assert!(resp.is_ok(), "the client must be answered, got {resp:?}");

        let entered = calls.lock().unwrap().len();
        assert!(
            entered <= MAX_CONTRACT_REQUEST_ITERATIONS + 1,
            "the cap must bound the whole round-trip across parks: entered the \
             delegate {entered} times, cap is {MAX_CONTRACT_REQUEST_ITERATIONS} \
             (#5544 S1)"
        );

        handle.abort();
    }

    /// B2 via the context model: an inter-delegate message must not re-enter a
    /// parked TARGET delegate.
    ///
    /// Delegate A is driven by a client and emits `SendDelegateMessage` at B.
    /// B is parked on a prompt. Delivering the hop would run B's `process()`
    /// mid-round-trip and overwrite the context its parked continuation
    /// depends on.
    ///
    /// This is the test the mock could not express before S7. Modelling call
    /// counts alone showed only that an extra invocation happened; modelling
    /// the context store shows that the invocation CORRUPTED something, which
    /// is the reason the extra invocation matters.
    ///
    /// FALSIFY by deleting the `is_parked(&target_key)` gate on the hop: B's
    /// context becomes `clobbered-by-hop`.
    #[tokio::test]
    async fn an_inter_delegate_message_does_not_re_enter_a_parked_target() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let contexts = handler.runtime_mut().delegate_contexts.clone();
        let calls = handler.runtime_mut().delegate_calls.clone();

        let key_b = test_delegate_key();
        let key_a = DelegateKey::new([8u8; 32], freenet_stdlib::prelude::CodeHash::new([8u8; 32]));

        // Run 1 is B's: it parks on a prompt, having written its continuation.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: prompt_outbound(),
            writes_context: Some(b"b-parked-continuation".to_vec()),
        });
        // Run 2 is A's: it fires a message at B.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: vec![OutboundDelegateMsg::SendDelegateMessage(
                freenet_stdlib::prelude::DelegateMessage::new(
                    key_b.clone(),
                    key_a.clone(),
                    b"ping".to_vec(),
                ),
            )],
            writes_context: None,
        });
        // Run 3 would be B's, if the hop were wrongly delivered.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: Some(b"clobbered-by-hop".to_vec()),
        });

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        // Park B.
        let send_b = send.clone();
        let kb = key_b.clone();
        let parked: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move { send_b.send_to_handler(delegate_event(&kb)).await });
        // B's first leg has run once its call is logged. The loop is serial,
        // so A's request below is handled only after B has parked.
        let probe = calls.clone();
        wait_until("B's first leg to run", || probe.lock().unwrap().len() == 1).await;

        // Now drive A, which messages the parked B.
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            send.send_to_handler(delegate_event(&key_a)),
        )
        .await
        .expect("A's own request must complete; only the hop to B is dropped");

        // The park holds B's context while B waits, so the cache has no entry
        // for B. A run of B now would write one.
        assert_eq!(
            contexts
                .lock()
                .unwrap()
                .get(&(key_b.clone(), None))
                .map(Vec::as_slice),
            None,
            "an inter-delegate message must NOT re-enter a parked target; a run \
             of B wrote B's context while B was parked (#5544 B2)"
        );
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|k| **k == key_b)
                .count(),
            1,
            "B must have run only its first leg while parked"
        );

        gate.add_permits(1);
        let _ = tokio::time::timeout(Duration::from_secs(5), parked).await;
        handle.abort();
    }

    /// A contract notification for `key`, as the executor's fan-out builds it.
    fn notification_for(key: &DelegateKey) -> executor::DelegateNotification {
        executor::DelegateNotification {
            delegate_key: key.clone(),
            contract_id: ContractInstanceId::new([0x16; 32]),
            new_state: Arc::new(WrappedState::new(b"changed".to_vec())),
        }
    }

    /// #5616: a contract-notification run enters the delegate with the
    /// parameters it was REGISTERED with — on its first leg, on the leg that
    /// resumes after it parks, AND on a second notification that queued behind
    /// that park and drains after it — rather than empty ones.
    ///
    /// Empty params for a parameterized delegate are refused by the runtime
    /// (`Runtime::prepare_delegate_call`), so a run built with them would
    /// fail rather than run as the delegate it names. The resume leg rides `Continuation::params` and the
    /// queued run rides `PendingRun::Notification { req }`, both taken from
    /// the request built here, so both are asserted too.
    ///
    /// FALSIFY by restoring `params: Parameters::from(vec![])` in
    /// `handle_delegate_notification`: every observation becomes empty.
    #[tokio::test]
    async fn a_notification_run_gets_the_registered_params_on_every_leg_5616() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let rt = handler.runtime_mut();
        let observations = rt.delegate_observations.clone();
        let key = DelegateKey::new(
            [0x56; 32],
            freenet_stdlib::prelude::CodeHash::new([0x16; 32]),
        );
        rt.registered_params
            .lock()
            .unwrap()
            .insert(key.clone(), Some(b"room-7".to_vec()));
        // First leg parks on a prompt; the resumed leg finishes; then the
        // notification that queued behind the park drains and finishes.
        let script = rt.delegate_script.clone();
        script.lock().unwrap().push_back(prompt_outbound().into());
        script.lock().unwrap().push_back(Vec::new().into());
        script.lock().unwrap().push_back(Vec::new().into());

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);

        handle_delegate_notification(
            &mut handler,
            notification_for(&key),
            &prompter,
            Some(&mut park),
        )
        .await;
        assert!(park.is_parked(&key), "the first leg must park");
        handle_delegate_notification(
            &mut handler,
            notification_for(&key),
            &prompter,
            Some(&mut park),
        )
        .await;
        let resume = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the off-loop task must deliver a resume")
            .expect("resume channel open");
        handle_delegate_resume(&mut handler, &mut park, &prompter, resume).await;

        let seen = observations.lock().unwrap().clone();
        assert_eq!(seen.len(), 3, "three runs, got {seen:?}");
        assert_eq!(seen[0].inbound_kinds, vec!["ContractNotification"]);
        assert_eq!(seen[1].inbound_kinds, vec!["UserResponse"]);
        assert_eq!(seen[2].inbound_kinds, vec!["ContractNotification"]);
        for (leg, obs) in ["first", "resumed", "queued"].iter().zip(&seen) {
            assert_eq!(
                obs.params,
                b"room-7".to_vec(),
                "the {leg} leg of a notification run must get the delegate's \
                 registered params (#5616)"
            );
        }
    }

    /// #5616: a notification for a delegate whose parameters this node cannot
    /// establish is NOT run — rather than run with empty ones, which is a
    /// different delegate instance.
    ///
    /// FALSIFY by falling back to empty params on `Err`: the delegate is
    /// entered once with `[]`.
    #[tokio::test]
    async fn a_notification_is_not_run_without_provable_params_5616() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let rt = handler.runtime_mut();
        let observations = rt.delegate_observations.clone();
        let script = rt.delegate_script.clone();
        script.lock().unwrap().push_back(Vec::new().into());
        let key = DelegateKey::new(
            [0x57; 32],
            freenet_stdlib::prelude::CodeHash::new([0x16; 32]),
        );
        rt.registered_params
            .lock()
            .unwrap()
            .insert(key.clone(), None);

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut park = delegate_park::DelegateParkCtx::new(tx);
        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        handle_delegate_notification(
            &mut handler,
            notification_for(&key),
            &prompter,
            Some(&mut park),
        )
        .await;

        assert!(
            observations.lock().unwrap().is_empty(),
            "the delegate must not be entered without provable params (#5616)"
        );
        assert_eq!(
            script.lock().unwrap().len(),
            1,
            "no run consumed the script"
        );
    }

    /// #5616, second door: an inter-delegate message enters the TARGET with
    /// the target's own registered params, and is dropped when the node cannot
    /// establish them. It used to pass empty params, under a comment claiming
    /// params were not stored anywhere (they are, in the `.reg` record).
    ///
    /// FALSIFY by restoring `params: Parameters::from(Vec::new())` on the
    /// hop: B is entered with `[]`.
    #[tokio::test]
    async fn an_inter_delegate_message_runs_the_target_with_its_registered_params_5616() {
        for (target_params, expect_entered) in
            [(Some(b"target-params".to_vec()), true), (None, false)]
        {
            let _guard = TEST_GUARD.lock().await;
            let (mut handler, send) = build_handler(vec![]).await;
            let rt = handler.runtime_mut();
            let observations = rt.delegate_observations.clone();
            let key_a =
                DelegateKey::new([0x58; 32], freenet_stdlib::prelude::CodeHash::new([8; 32]));
            let key_b =
                DelegateKey::new([0x59; 32], freenet_stdlib::prelude::CodeHash::new([9; 32]));
            rt.registered_params
                .lock()
                .unwrap()
                .insert(key_b.clone(), target_params.clone());
            // A (client-driven) messages B; B's run, if delivered, is empty.
            let script = rt.delegate_script.clone();
            script.lock().unwrap().push_back(
                vec![OutboundDelegateMsg::SendDelegateMessage(
                    freenet_stdlib::prelude::DelegateMessage::new(
                        key_b.clone(),
                        key_a.clone(),
                        b"ping".to_vec(),
                    ),
                )]
                .into(),
            );
            script.lock().unwrap().push_back(Vec::new().into());

            let handle = GlobalExecutor::spawn(contract_handling(
                handler,
                crate::contract::user_input::AutoApprovePrompter,
            ));
            let resp = tokio::time::timeout(
                Duration::from_secs(5),
                send.send_to_handler(delegate_event(&key_a)),
            )
            .await
            .expect("A's request must complete");
            assert!(resp.is_ok(), "A's client must be answered, got {resp:?}");
            handle.abort();

            let entered_b: Vec<_> = observations
                .lock()
                .unwrap()
                .iter()
                .filter(|o| o.delegate_key == key_b)
                .cloned()
                .collect();
            if expect_entered {
                assert_eq!(entered_b.len(), 1, "the hop must reach B once");
                assert_eq!(
                    entered_b[0].params,
                    b"target-params".to_vec(),
                    "the hop must run B with B's registered params (#5616)"
                );
            } else {
                assert!(
                    entered_b.is_empty(),
                    "B must not be entered without provable params (#5616), got \
                     {entered_b:?}"
                );
            }
        }
    }

    /// A continuation standing in for a delegate parked on a prompt.
    fn parked_continuation() -> delegate_park::Continuation {
        delegate_park::Continuation {
            iterations: 0,
            self_heal_fetches_started: 0,
            hops_attempted: 0,
            reply_bytes_accepted: 0,
            params: Parameters::from(Vec::new()),
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            trigger: RunTrigger::Client,
            accumulated: Vec::new(),
            inbound_so_far: Vec::new(),
            pending_replies: Vec::new(),
            responder: None,
            delivery: delegate_park::Delivery::Client,
            node_wide_duty: false,
            context: None,
        }
    }

    /// A `ResolvedUpsert` for a PUT of `contract` whose off-loop fetch of
    /// `related` came back as `fetched`.
    fn resolved_put(
        contract: ContractContainer,
        related: ContractInstanceId,
        fetched: Result<Vec<(ContractInstanceId, WrappedState)>, ExecutorError>,
    ) -> delegate_park::ResolvedUpsert {
        delegate_park::ResolvedUpsert {
            pending: delegate_park::PendingUpsert {
                id: delegate_park::UpsertId::next(),
                key: contract.key(),
                update: Either::Left(WrappedState::new(b"a_state".to_vec())),
                related_contracts: RelatedContracts::default(),
                code: Some(contract),
                is_put: true,
                context: DelegateContext::default(),
                missing: vec![related],
            },
            fetched: delegate_park::FetchDisposition::Resolved(fetched),
        }
    }

    /// #6409. A delegate PUT that waited for related contracts is published like
    /// any other, on both ways it can finish, and until this node hosts the
    /// contract its own clients read the stored copy. An UPDATE is not a PUT.
    #[tokio::test]
    async fn a_deferred_delegate_put_is_published_and_an_update_is_not() {
        let (op_manager, _guards) = build_op_manager("d6409-deferred").await;
        let (_send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler = MockWasmContractHandler::new_test(
            rcv_halve,
            Some(op_manager.clone()),
            "d6409_deferred",
        )
        .await;
        let delegate = test_delegate_key();
        let related = ContractInstanceId::new([71u8; 32]);

        let resumed = make_contract(b"d6409_resumed");
        let key = resumed.key();
        assert!(!op_manager.has_local_interest_or_pending_put(&key));
        let msg = apply_resolved_upsert(
            &mut handler,
            &delegate,
            resolved_put(resumed, related, Ok(vec![])),
        )
        .await;
        assert!(
            matches!(&msg, InboundDelegateMsg::PutContractResponse(r) if r.result.is_ok()),
            "{msg:?}"
        );
        assert!(!op_manager.interest_manager.has_local_interest(&key));
        assert!(op_manager.has_local_interest_or_pending_put(&key));

        let inline = make_contract(b"d6409_inline");
        let key = inline.key();
        let pending = resolved_put(inline.clone(), related, Ok(vec![])).pending;
        run_deferred_upsert_inline(&mut handler, &delegate, pending).await;
        assert!(op_manager.delegate_puts.is_pending(key.id()));

        let updated = make_contract(b"d6409_updated");
        let key = updated.key();
        let mut update = resolved_put(updated, related, Ok(vec![]));
        update.pending.is_put = false;
        apply_resolved_upsert(&mut handler, &delegate, update).await;
        assert!(!op_manager.delegate_puts.is_pending(key.id()));
    }

    /// #6409. The ordinary delegate PUT, through the contract loop: it is stored
    /// and queued to be published. A debug build is refused before it is stored,
    /// as a client's is, because the PUT driver would never publish it.
    ///
    /// FALSIFY: answer the PUT without `publish_delegate_put`, or drop the
    /// `contains_debug_sections` check.
    #[tokio::test]
    async fn a_delegate_put_is_stored_and_queued_and_a_debug_build_is_refused() {
        let _guard = TEST_GUARD.lock().await;
        let (op_manager, _guards) = build_op_manager("d6409-loop").await;
        let (send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "d6409_loop")
                .await;
        let release = make_contract(b"d6409_release");
        // A module holding one empty custom section named `.debug_info`.
        let debug = make_contract(b"\0asm\x01\0\0\0\0\x0c\x0b.debug_info");
        assert!(contains_debug_sections(debug.data()), "fixture");
        let puts: Vec<_> = [&release, &debug]
            .map(|contract| {
                OutboundDelegateMsg::PutContractRequest(PutContractRequest::new(
                    contract.clone(),
                    WrappedState::new(b"state".to_vec()),
                    RelatedContracts::default(),
                ))
            })
            .into();
        let script = handler.runtime_mut().delegate_script.clone();
        script.lock().unwrap().push_back(puts.into());
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        send.send_to_handler(delegate_event(&test_delegate_key()))
            .await
            .expect("the delegate run answers");
        for (contract, accepted) in [(&release, true), (&debug, false)] {
            let id = *contract.key().id();
            assert_eq!(op_manager.delegate_puts.is_pending(&id), accepted);
            let stored = send
                .send_to_handler(ContractHandlerEvent::GetQuery {
                    instance_id: id,
                    return_contract_code: false,
                })
                .await
                .expect("GET answers");
            let ContractHandlerEvent::GetResponse {
                response: Ok(stored),
                ..
            } = stored
            else {
                panic!("unexpected answer {stored}");
            };
            assert_eq!(stored.state.is_some(), accepted);
        }
        handle.abort();
    }

    /// #6409. A delegate is told when its PUT will not be published: the
    /// contract is banned here, the upsert itself failed, or too many of the
    /// delegate's contracts are waiting already.
    #[tokio::test]
    async fn a_delegate_put_that_will_not_be_published_is_reported_as_failed() {
        let (op_manager, _guards) = build_op_manager("d6409-refused").await;
        let (_send, rcv_halve, _wait) = handler::contract_handler_channel();
        let mut handler =
            MockWasmContractHandler::new_test(rcv_halve, Some(op_manager.clone()), "d6409_refused")
                .await;
        let delegate = test_delegate_key();

        let banned = make_contract(b"d6409_banned").key();
        op_manager.ring.contract_ban_list.ban(
            *banned.id(),
            tokio::time::Instant::now() + Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );
        let err = publish_delegate_put(&mut handler, &delegate, banned, Ok(UpsertResult::NoChange))
            .expect_err("a banned contract must not be published");
        assert!(err.to_string().contains("not published"), "{err}");
        assert!(!op_manager.delegate_puts.is_pending(banned.id()));

        let failed = make_contract(b"d6409_failed").key();
        let upsert = Err(ExecutorError::missing_related(*failed.id()));
        assert!(publish_delegate_put(&mut handler, &delegate, failed, upsert).is_err());
        assert!(!op_manager.delegate_puts.is_pending(failed.id()));

        let _queued = op_manager.delegate_puts.fill_for_test(&delegate);
        let extra = make_contract(b"d6409_extra").key();
        let err = publish_delegate_put(&mut handler, &delegate, extra, Ok(UpsertResult::NoChange))
            .expect_err("the delegate's queue is full");
        assert!(err.to_string().contains("too many contracts"), "{err}");
    }

    /// The SUCCESS arm of `apply_resolved_upsert` — the happy path of one of
    /// the two stalls #5544 removes, and it had no coverage at all.
    ///
    /// Found by mutation, not by reading: replacing
    /// `Ok(UpsertOutcome::Completed(r)) => Ok(r)` with an unconditional `Err`
    /// survived a fully green 5465-test suite. The only test that reaches this
    /// function, `deferred_delegate_upsert_does_not_block_the_loop`, installs a
    /// stub that ALWAYS resolves to `Err(missing_related)`, so `fetched` is
    /// never `Ok` and the entire inject-and-rerun branch is unexecuted. That
    /// test is decisive about the deferral HAPPENING; it says nothing about the
    /// resume working.
    ///
    /// The regression that shipped undetected: a delegate PUT or UPDATE whose
    /// related contracts ARE fetched successfully off-loop is told its write
    /// failed — while the write lands. The delegate then sees an error for a
    /// state change that actually happened, which is worse than either
    /// outcome on its own.
    ///
    /// **Asserting that the state landed would NOT catch that**, which is why
    /// this asserts the delegate-visible response instead: the store happens
    /// inside `upsert_contract_state_deferrable`, BEFORE the arm that maps its
    /// outcome, so the mutated arm still writes. What this arm decides is what
    /// the DELEGATE is told.
    ///
    /// The same assertion also covers the other half of the branch: delete the
    /// `inject_related_state` loop and the re-run's validate asks for the
    /// related contract again, which the depth-1 cap converts to
    /// `MissingRelated` — so the response goes to `Err` and this fails too.
    ///
    /// FALSIFY: map `Completed` to `Err`, or delete the injection loop.
    #[tokio::test]
    async fn a_resolved_delegate_upsert_reports_success_to_the_delegate() {
        let _guard = TEST_GUARD.lock().await;

        let contract_a = make_contract(b"resolved_upsert_a");
        let key_a = contract_a.key();
        let contract_b = make_contract(b"resolved_upsert_b");
        let id_b = *contract_b.key().id();

        // A asks for B once; once B's state is injected it validates.
        let (mut handler, _send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        // The off-loop fetch is a sub-operation GET, which stores B before it
        // answers, and the resumed upsert reads B from the store.
        handler
            .executor()
            .upsert_contract_state(
                contract_b.key(),
                Either::Left(WrappedState::new(b"b_state".to_vec())),
                RelatedContracts::default(),
                Some(contract_b),
            )
            .await
            .expect("store B as the GET would");

        // The off-loop fetch SUCCEEDED — the case no other test constructs.
        let resolved = resolved_put(
            contract_a,
            id_b,
            Ok(vec![(id_b, WrappedState::new(b"b_state".to_vec()))]),
        );
        let msg = apply_resolved_upsert(&mut handler, &test_delegate_key(), resolved).await;

        let InboundDelegateMsg::PutContractResponse(response) = msg else {
            panic!("a resolved PUT must answer with PutContractResponse, got {msg:?}");
        };
        assert_eq!(
            response.contract_id,
            *key_a.id(),
            "the response must name the contract the delegate asked about"
        );
        assert_eq!(
            response.result,
            Ok(()),
            "a delegate whose related contracts WERE fetched must be told its \
             write succeeded; reporting failure for a write that landed leaves \
             the delegate acting on a state change it believes did not happen"
        );
    }

    /// The depth-1 cap in the same function: a resumed upsert that asks for a
    /// DIFFERENT, still-absent related contract is refused, not deferred a
    /// second time.
    ///
    /// Unexecuted for the same reason as the success arm — nothing reached
    /// `Ok(states)` — and it is the bound that stops a contract deferring
    /// indefinitely while holding its delegate's exclusion open (#5544 B4).
    /// Without it the park never ends and the loop is back to waiting on the
    /// network, which is the stall this whole change removes.
    ///
    /// It has to ask for a contract that is NOT present, and that is the whole
    /// difficulty. My first attempt used `AlwaysRequestRelated` for the SAME
    /// contract the fetch had just resolved, and it never reached this arm: the
    /// executor found the injected state, re-validated, and returned its own
    /// `Err` for "additional related contracts after first round" — so the
    /// function took the plain `Err(err) => Err(err)` arm and the test asserted
    /// a true fact about a different branch. Naming a contract that was never
    /// fetched is what makes `upsert_contract_state_deferrable` return
    /// `Ok(DeferRelated(..))`, which is the input this arm exists to handle.
    ///
    /// The contrast with the test above is what keeps both non-vacuous: same
    /// fixture, same successful fetch, and the only difference is whether the
    /// contract asks for something new.
    ///
    /// FALSIFY: map `DeferRelated` to `Ok(...)`, or defer a second time.
    #[tokio::test]
    async fn a_resumed_upsert_needing_a_further_contract_is_refused_not_deferred_twice() {
        let _guard = TEST_GUARD.lock().await;

        let contract_a = make_contract(b"resolved_upsert_greedy_a");
        let key_a = contract_a.key();
        let id_b = *make_contract(b"resolved_upsert_greedy_b").key().id();
        // Never fetched, never injected, never local.
        let id_c = *make_contract(b"resolved_upsert_greedy_c").key().id();

        // Whatever it is given, A asks for C — which nothing has resolved.
        let (mut handler, _send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::AlwaysRequestRelated(vec![id_c]),
        )])
        .await;

        let resolved = resolved_put(
            contract_a,
            id_b,
            Ok(vec![(id_b, WrappedState::new(b"b_state".to_vec()))]),
        );
        let msg = apply_resolved_upsert(&mut handler, &test_delegate_key(), resolved).await;

        let InboundDelegateMsg::PutContractResponse(response) = msg else {
            panic!("a resolved PUT must answer with PutContractResponse, got {msg:?}");
        };
        let err = response
            .result
            .expect_err("a second deferral must NOT be reported to the delegate as success");
        assert!(
            err.contains(&id_c.to_string()),
            "the refusal must name the contract that could not be resolved — C, \
             the one still missing, not B which was fetched — or the delegate \
             cannot tell which dependency failed; got {err}"
        );
    }

    /// The second half of #5544: a delegate PUT whose contract asks for a
    /// related contract this node lacks used to await a network GET INLINE, up
    /// to RELATED_FETCH_TIMEOUT (10s), on the same serial loop. Smaller than
    /// the prompt stall but reachable with no user involvement at all.
    ///
    /// Same falsification shape as the prompt test: with the deferral removed
    /// the local GET below times out.
    #[tokio::test]
    async fn deferred_delegate_upsert_does_not_block_the_loop() {
        let _guard = TEST_GUARD.lock().await;

        // Contract A requests related contract B, which is never local.
        let contract_a = make_contract(b"park_put_a");
        let key_a = contract_a.key();
        let id_b = *make_contract(b"park_put_b_missing").key().id();

        let (mut handler, send) = build_handler(vec![(
            *key_a.id(),
            ValidateOverride::RequestRelated(vec![id_b]),
        )])
        .await;

        let script = handler.runtime_mut().delegate_script.clone();
        script.lock().unwrap().push_back(
            vec![OutboundDelegateMsg::PutContractRequest(
                freenet_stdlib::prelude::PutContractRequest {
                    contract: contract_a.clone(),
                    state: WrappedState::new(b"a_state".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    context: DelegateContext::default(),
                    processed: false,
                },
            )]
            .into(),
        );

        // B's fetch hangs until released, standing in for a slow network GET.
        // The counter records that the OFF-LOOP path was the one taken.
        let gate = Arc::new(tokio::sync::Notify::new());
        let gate_for_stub = gate.clone();
        let off_loop_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_stub = off_loop_calls.clone();
        let _override =
            OverrideGuard::install(Arc::new(move |missing: Vec<ContractInstanceId>| {
                let gate = gate_for_stub.clone();
                calls_for_stub.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    gate.notified().await;
                    Err(ExecutorError::missing_related(missing[0]))
                })
            }));

        // A locally stored contract whose GET needs no network at all.
        let contract_c = make_contract(b"park_put_c_cached");
        let key_c = contract_c.key();

        let send = Arc::new(send);
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));

        let put_c = put_local(
            send.as_ref(),
            contract_c,
            WrappedState::new(b"c_state".to_vec()),
        )
        .await;
        assert!(
            matches!(
                put_c,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "seed PUT for C must succeed, got {put_c}"
        );

        let send_d = send.clone();
        let key_d = test_delegate_key();
        let delegate_task: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(
                async move { send_d.send_to_handler(delegate_event(&key_d)).await },
            );

        let probe = off_loop_calls.clone();
        wait_until("the off-loop related fetch to be started", || {
            probe.load(std::sync::atomic::Ordering::SeqCst) == 1
        })
        .await;

        // The two DECISIVE assertions. Remove the deferral (drop the
        // `DeferRelated if parking.is_some()` arm) and both fail: the upsert
        // then fetches inline and the delegate answers straight away.
        //
        // Note for reviewers on why these carry the weight rather than the
        // GET-promptness check below: this harness has no op_manager, so the
        // INLINE related fetch fails immediately instead of hanging. The GET
        // would therefore look prompt even with the deferral removed, which
        // makes it corroborating rather than decisive HERE. (In the prompt
        // test it is decisive — `prompter.prompt()` really does hang inline.)
        assert_eq!(
            off_loop_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the related fetch must have been routed OFF the loop, not awaited \
             inline in the upsert (#5544)"
        );
        assert!(
            !delegate_task.is_finished(),
            "the delegate must still be PARKED while its related fetch is in \
             flight; finishing already means the fetch was awaited inline"
        );

        let get_c = tokio::time::timeout(
            Duration::from_secs(2),
            send.send_to_handler(ContractHandlerEvent::GetQuery {
                instance_id: *key_c.id(),
                return_contract_code: false,
            }),
        )
        .await
        .expect(
            "a local-store GET must NOT block behind a delegate PUT whose \
             related-contract fetch is still in flight (#5544)",
        )
        .expect("GET for C must respond");
        match get_c {
            ContractHandlerEvent::GetResponse { response, .. } => {
                let store = response.expect("GET for C must succeed");
                assert_eq!(
                    store.state.expect("C has state").as_ref(),
                    b"c_state",
                    "GET must return C's stored state"
                );
            }
            other => panic!("expected GetResponse for C, got {other}"),
        }

        // Release the fetch: B is reported missing, so A's upsert fails and the
        // delegate is told so — the point is that it terminates and answers.
        gate.notify_one();
        let resp = tokio::time::timeout(Duration::from_secs(5), delegate_task)
            .await
            .expect("the parked delegate must resolve once its fetch completes")
            .expect("delegate task join")
            .expect("delegate request must be answered");
        assert!(
            matches!(resp, ContractHandlerEvent::DelegateResponse(_)),
            "a delegate parked on a related fetch must still answer its client, got {resp}"
        );

        handle.abort();
    }

    /// THE EXCLUSION TEST. Pins the invariant that makes parking sound.
    ///
    /// `DelegateContextCache` has one entry per delegate and hosted user, each
    /// last-write-wins, so it is only correct while at most one `process()` per delegate is in
    /// flight. Before #5544 the serial loop supplied that for free; parking
    /// removes it, so `DelegateParkCtx` has to supply it instead. If it did
    /// not, a second request would run `process()` and overwrite the parked
    /// continuation, and the delegate would resume reading someone else's
    /// bytes — silent state corruption, not a crash, which is why it needs a
    /// test rather than trust.
    ///
    /// NOTE FOR REVIEWERS: this test CANNOT fail on pre-#5544 `main`, because
    /// there the blocked loop prevents the interleave by construction. It is a
    /// pin against *this* change regressing: delete the `is_parked` check in
    /// `dispatch_delegate_request` and it fails, because the second request
    /// reaches the executor while the first is still parked. That is the
    /// falsification to run if you want to confirm it is not vacuous.
    #[tokio::test]
    async fn a_parked_delegate_is_not_re_entered_until_it_resumes() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let calls = handler.runtime_mut().delegate_calls.clone();
        // Only the FIRST invocation prompts; later ones return nothing, so the
        // round-trip terminates instead of parking forever.
        script.lock().unwrap().push_back(prompt_outbound().into());

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        let key_d = test_delegate_key();

        // Request 1 parks the delegate.
        let send_1 = send.clone();
        let k1 = key_d.clone();
        let first: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move { send_1.send_to_handler(delegate_event(&k1)).await });
        let probe = calls.clone();
        wait_until("the first request to enter the delegate and park", || {
            probe.lock().unwrap().len() == 1
        })
        .await;
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "the first request must have entered the delegate exactly once"
        );

        // Request 2 for the SAME delegate arrives while it is parked.
        let send_2 = send.clone();
        let k2 = key_d.clone();
        let second: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move { send_2.send_to_handler(delegate_event(&k2)).await });

        // A NEGATIVE assertion follows ("this must NOT have happened"), and a
        // non-event cannot be waited for — so this one stays a sleep by
        // necessity, not by laziness. It is sound because the positive
        // precondition (the first request having parked) was established with
        // `wait_until` above, so a slow machine delays this check rather than
        // invalidating it.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "a parked delegate must NOT be re-entered: the queued request would \
             overwrite the parked continuation's context (#5544)"
        );

        // Release the prompt: the parked run resumes, then the queued request
        // is drained — both reach the delegate, in order.
        gate.add_permits(1);
        let r1 = tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .expect("first delegate request must resolve")
            .expect("join")
            .expect("first must be answered");
        assert!(matches!(r1, ContractHandlerEvent::DelegateResponse(_)));
        let r2 = tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("the queued request must be drained once the park ends")
            .expect("join")
            .expect("second must be answered");
        assert!(
            matches!(r2, ContractHandlerEvent::DelegateResponse(_)),
            "a request queued behind a park must still be answered, never dropped"
        );
        assert!(
            calls.lock().unwrap().len() >= 3,
            "expected the resume plus the drained request to enter the delegate, \
             got {} entries",
            calls.lock().unwrap().len()
        );

        handle.abort();
    }

    /// A park, its resume and a request queued behind it each use the context
    /// of their own hosted user. There is one context per delegate and hosted
    /// user, so user A's resumed run reads the bytes A's first leg wrote, and
    /// user B's request, queued behind A's park and drained after it, reads
    /// and writes B's own entry.
    ///
    /// FALSIFY: (a) in `handle_delegate_resume`, pass `None` instead of the
    /// continuation's `user_context.as_ref()` to
    /// `handle_delegate_with_contract_requests`: the resumed run reads the
    /// no-user entry and the first observation assertion fails. (b) where a
    /// queued `PendingRun::Client` drains, pass `None` instead of its
    /// `user_context`: B's run writes the no-user entry and the final-state
    /// assertion fails. Mutation (b) failing is also the evidence that B
    /// really was queued behind the park rather than run after it. (c) at the
    /// park site, take the context with `None` instead of the run's user: A's
    /// context stays in the cache, the cache drop removes it, and A's resumed
    /// run reads no context.
    #[tokio::test]
    async fn park_resume_and_the_pending_queue_keep_each_hosted_users_context() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let contexts = handler.runtime_mut().delegate_contexts.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();

        let key = test_delegate_key();
        // Counted per delegate; this module's tests share the key but run one at
        // a time under `TEST_GUARD`, so start this test's count from zero.
        super::delegate_park::QUEUED_CLIENT_RUNS.remove(&key);
        let a = UserSecretContext::from_token(b"park-queue-context-user-a");
        let b = UserSecretContext::from_token(b"park-queue-context-user-b");
        let (uid_a, uid_b) = (*a.user_id(), *b.user_id());

        // Run 1: A's first leg writes its context and parks on a prompt.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: prompt_outbound(),
            writes_context: Some(b"a-before-park".to_vec()),
        });
        // Run 2: A's resumed leg.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: Some(b"a-after-resume".to_vec()),
        });
        // Run 3: B's request, drained from the queue after A completes.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: Some(b"b-drained".to_vec()),
        });

        let event_for = |user: &UserSecretContext| match delegate_event(&key) {
            ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract,
                connection_scope,
                ..
            } => ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract,
                connection_scope,
                user_context: Some(user.clone()),
                lane_ticket: Default::default(),
            },
            other => panic!("delegate_event built {other}"),
        };
        let (event_a, event_b) = (event_for(&a), event_for(&b));

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        // A parks.
        let send_a = send.clone();
        let first: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move { send_a.send_to_handler(event_a).await });
        // A's first leg has run once it is observed. The loop is serial, so
        // B's request below is handled only after A has parked.
        let probe = observations.clone();
        wait_until("A's first leg to run", || probe.lock().unwrap().len() == 1).await;

        // B arrives while A is parked and is queued behind the park. Wait for
        // the queueing itself, so B is known to drain from the queue and not
        // to run directly after A.
        let send_b = send.clone();
        let second: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(async move { send_b.send_to_handler(event_b).await });
        let queued_key = key.clone();
        wait_until("B to be queued behind A's park", || {
            super::delegate_park::QUEUED_CLIENT_RUNS
                .get(&queued_key)
                .is_some_and(|n| *n == 1)
        })
        .await;
        assert_eq!(
            observations.lock().unwrap().len(),
            1,
            "B must not run while A is parked"
        );
        // The cache drops everything it holds while A is parked, as eviction
        // under pressure may. A's context is held by A's park under A's user,
        // so A's resumed run still reads it.
        contexts.lock().unwrap().clear();

        gate.add_permits(1);
        for (label, task) in [("A", first), ("B", second)] {
            let resp = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap_or_else(|_| panic!("{label}'s request must resolve"))
                .expect("join")
                .unwrap_or_else(|e| panic!("{label} must be answered: {e}"));
            assert!(
                matches!(resp, ContractHandlerEvent::DelegateResponse(Ok(_))),
                "{label} must get a successful delegate response, got {resp}"
            );
        }

        let seen: Vec<(Vec<&'static str>, Option<Vec<u8>>)> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| (o.inbound_kinds.clone(), o.observed_context.clone()))
            .collect();
        assert_eq!(
            seen,
            vec![
                (vec!["ApplicationMessage"], None),
                (vec!["UserResponse"], Some(b"a-before-park".to_vec())),
                (vec!["ApplicationMessage"], None),
            ],
            "A's resumed run must read A's context, and B's drained run B's own \
             (empty) context"
        );
        let stored: Vec<_> = contexts
            .lock()
            .unwrap()
            .iter()
            .map(|((k, user), bytes)| (k.clone(), *user, bytes.clone()))
            .collect();
        let expected_a = (key.clone(), Some(uid_a), b"a-after-resume".to_vec());
        let expected_b = (key.clone(), Some(uid_b), b"b-drained".to_vec());
        assert!(
            stored.len() == 2 && stored.contains(&expected_a) && stored.contains(&expected_b),
            "each run must write its own user's entry and nothing else; got {} \
             entries, A's present: {}, B's present: {}, no-user entry present: {}",
            stored.len(),
            stored.contains(&expected_a),
            stored.contains(&expected_b),
            stored.iter().any(|(_, user, _)| user.is_none()),
        );

        handle.abort();
    }

    /// A run parked on a prompt resumes with the context it wrote before it
    /// parked, whatever the context cache drops while the prompt is open.
    ///
    /// The cache is shared by every delegate and user and drops its oldest
    /// entries when it is over budget, and a parked run's entry is older than
    /// anything written while the user reads the prompt. So the park holds the
    /// parked run's context itself and puts it back when the run resumes.
    ///
    /// The modelled store has no budget, so the cache dropping every entry
    /// stands in for budget eviction; for the parked run's entry the effect is
    /// the same. Another delegate's run writes a context while the prompt is
    /// open, and waiting for it to finish also shows the park has completed
    /// (the loop is serial).
    ///
    /// FALSIFY: (a) in `handle_delegate_resume`, do not restore the
    /// continuation's context: the resumed run reads no context. (b) at the
    /// park site, leave the context in the cache instead of moving it into the
    /// continuation: the cache drop removes it and the resumed run reads no
    /// context.
    #[tokio::test]
    async fn a_parked_run_resumes_with_its_context_after_the_cache_drops_it() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let contexts = handler.runtime_mut().delegate_contexts.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();

        let parked_key = test_delegate_key();
        let other_key = DelegateKey::new(
            [0x3c; 32],
            freenet_stdlib::prelude::CodeHash::new([0x3c; 32]),
        );

        // Run 1: the parked run's first leg writes its context and prompts.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: prompt_outbound(),
            writes_context: Some(b"written-before-the-prompt".to_vec()),
        });
        // Run 2: another delegate's run while the prompt is open.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: Some(b"another-delegates-context".to_vec()),
        });
        // Run 3: the resumed leg.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: None,
        });

        let send = Arc::new(send);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            GatedPrompter { gate: gate.clone() },
        ));

        let send_parked = send.clone();
        let kp = parked_key.clone();
        let parked: tokio::task::JoinHandle<Result<ContractHandlerEvent, ContractError>> =
            GlobalExecutor::spawn(
                async move { send_parked.send_to_handler(delegate_event(&kp)).await },
            );
        let probe = observations.clone();
        wait_until("the first leg to run", || probe.lock().unwrap().len() == 1).await;

        let other = tokio::time::timeout(
            Duration::from_secs(5),
            send.send_to_handler(delegate_event(&other_key)),
        )
        .await
        .expect("the other delegate's request must complete while the prompt is open")
        .expect("the other delegate's request must be answered");
        assert!(
            matches!(other, ContractHandlerEvent::DelegateResponse(Ok(_))),
            "the other delegate's run must succeed, got {other}"
        );

        // The cache drops everything it holds, as eviction under pressure may.
        contexts.lock().unwrap().clear();

        gate.add_permits(1);
        let resp = tokio::time::timeout(Duration::from_secs(5), parked)
            .await
            .expect("the parked request must resolve")
            .expect("join")
            .expect("the parked request must be answered");
        assert!(
            matches!(resp, ContractHandlerEvent::DelegateResponse(Ok(_))),
            "the parked request must get a successful delegate response, got {resp}"
        );

        let seen: Vec<(Vec<&'static str>, Option<Vec<u8>>)> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| (o.inbound_kinds.clone(), o.observed_context.clone()))
            .collect();
        assert_eq!(
            seen,
            vec![
                (vec!["ApplicationMessage"], None),
                (vec!["ApplicationMessage"], None),
                (
                    vec!["UserResponse"],
                    Some(b"written-before-the-prompt".to_vec())
                ),
            ],
            "the resumed leg must read the context its first leg wrote"
        );

        handle.abort();
    }

    /// An inter-delegate hop runs its target under the hosted user who
    /// originated the request: that user's secrets and that user's context.
    /// The target's context is stored under `(target, Some(user))`, nothing is
    /// written to the no-user entry, and the target's run is given the user's
    /// secrets.
    ///
    /// FALSIFY: in `handle_delegate_with_contract_requests`, pass `None`
    /// instead of `user_context` to `execute_delegate_hop`: the target's
    /// context lands under `(target, None)`, it runs with no user's secrets,
    /// and all three assertions fail.
    #[tokio::test]
    async fn a_hop_runs_its_target_with_the_originating_users_context() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let contexts = handler.runtime_mut().delegate_contexts.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();

        let key_a = DelegateKey::new(
            [0x4a; 32],
            freenet_stdlib::prelude::CodeHash::new([0x4a; 32]),
        );
        let key_b = DelegateKey::new(
            [0x4b; 32],
            freenet_stdlib::prelude::CodeHash::new([0x4b; 32]),
        );
        let user = UserSecretContext::from_token(b"hop-keeps-originating-user-context");
        let uid = *user.user_id();

        // Run 1 is A's: it messages B.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: vec![OutboundDelegateMsg::SendDelegateMessage(
                freenet_stdlib::prelude::DelegateMessage::new(
                    key_b.clone(),
                    key_a.clone(),
                    b"hop".to_vec(),
                ),
            )],
            writes_context: None,
        });
        // Run 2 is B's, delivered by the hop: it writes its context.
        script.lock().unwrap().push_back(ScriptedRun {
            outbound: Vec::new(),
            writes_context: Some(b"b-hop-context".to_vec()),
        });

        let event = match delegate_event(&key_a) {
            ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract,
                connection_scope,
                ..
            } => ContractHandlerEvent::DelegateRequest {
                req,
                origin_contract,
                connection_scope,
                user_context: Some(user),
                lane_ticket: Default::default(),
            },
            other => panic!("delegate_event built {other}"),
        };

        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        let resp = tokio::time::timeout(Duration::from_secs(5), send.send_to_handler(event))
            .await
            .expect("A's request must resolve")
            .expect("A's request must be answered");
        assert!(
            matches!(resp, ContractHandlerEvent::DelegateResponse(Ok(_))),
            "A must get a successful delegate response, got {resp}"
        );

        let stored = contexts.lock().unwrap();
        assert_eq!(
            stored.get(&(key_b.clone(), Some(uid))).map(Vec::as_slice),
            Some(b"b-hop-context".as_slice()),
            "the hop must run B with the originating user's context"
        );
        assert!(
            !stored.contains_key(&(key_b.clone(), None)),
            "the hop must not write B's no-user context"
        );
        drop(stored);
        let secret_users: Vec<(DelegateKey, Option<crate::wasm_runtime::UserId>)> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| (o.delegate_key.clone(), o.secret_user))
            .collect();
        assert!(
            secret_users.iter().any(|(k, _)| *k == key_b),
            "the hop must have run B, or this measures nothing: {secret_users:?}"
        );
        assert!(
            secret_users.iter().all(|(_, user)| *user == Some(uid)),
            "every run, the hop to B included, must be under the originating \
             user's secrets: {secret_users:?}"
        );
        handle.abort();
    }

    // ---------------------------------------------------------------------
    // On a hosted node every delegate run belongs to a user, and the node
    // runs no delegate on its own: no contract notifications.
    // ---------------------------------------------------------------------

    /// Payload of the single `ApplicationMessage` an app channel received.
    fn app_payload(msg: crate::client_events::HostResult) -> Vec<u8> {
        match msg {
            Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse { values, .. }) => {
                match values.as_slice() {
                    [OutboundDelegateMsg::ApplicationMessage(m)] => m.payload.clone(),
                    other => panic!("expected one ApplicationMessage, got {other:?}"),
                }
            }
            other => panic!("expected a DelegateResponse, got {other:?}"),
        }
    }

    /// Everything an app channel has received so far, as payloads.
    fn drain_payloads(
        rx: &mut tokio::sync::mpsc::Receiver<crate::client_events::HostNotification>,
    ) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            out.push(app_payload(msg.into_result()));
        }
        out
    }

    /// A scripted delegate run that emits one `ApplicationMessage`.
    fn emits(payload: &[u8]) -> ScriptedRun {
        ScriptedRun {
            outbound: vec![OutboundDelegateMsg::ApplicationMessage(
                freenet_stdlib::prelude::ApplicationMessage::new(payload.to_vec()),
            )],
            writes_context: None,
        }
    }

    fn hosted_notification(key: &DelegateKey, contract: u8) -> executor::DelegateNotification {
        executor::DelegateNotification {
            delegate_key: key.clone(),
            contract_id: ContractInstanceId::new([contract; 32]),
            new_state: Arc::new(WrappedState::new(vec![contract])),
        }
    }

    /// One app registration with the delegate; returns its client id and the
    /// receiving end of its channel.
    fn register(
        key: &DelegateKey,
        identity: delegate_app_registry::AppIdentity,
        user: Option<&UserSecretContext>,
    ) -> (
        crate::client_events::ClientId,
        tokio::sync::mpsc::Receiver<crate::client_events::HostNotification>,
    ) {
        let client = crate::client_events::ClientId::next();
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        assert!(
            delegate_app_registry::register_app_for_user(
                key,
                client,
                identity,
                user.map(|u| *u.user_id()),
                None,
                tx,
            ),
            "the registration must be accepted, or this measures nothing"
        );
        (client, rx)
    }

    /// One local registration made by a connection attested as `app`.
    fn register_as_app(
        key: &DelegateKey,
        app: ContractInstanceId,
    ) -> (
        crate::client_events::ClientId,
        tokio::sync::mpsc::Receiver<crate::client_events::HostNotification>,
    ) {
        let client = crate::client_events::ClientId::next();
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        assert!(
            delegate_app_registry::register_app_for_user(
                key,
                client,
                delegate_app_registry::AppIdentity::Local,
                None,
                Some(app),
                tx,
            ),
            "the registration must be accepted, or this measures nothing"
        );
        (client, rx)
    }

    /// A contract notification's output reaches the app the delegate
    /// subscribed for, and a tokenless local client, and NOT another app that
    /// merely registered the same delegate. Before the served-app filter every
    /// local registration received it, so any local app could read another
    /// app's delegate output by registering its (public) delegate key.
    ///
    /// FALSIFY by making `Recipients::includes` ignore `served` (or by
    /// recording no subscription origin in `apply_resolved_contract_op` /
    /// the local-held subscribe arm): the other app receives the output, or
    /// the owner does not.
    #[tokio::test]
    async fn a_notification_reaches_only_the_app_the_delegate_subscribed_for() {
        use crate::wasm_runtime::delegate_subscriptions as subs;
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        script.lock().unwrap().push_back(emits(b"owner-output"));

        let key = DelegateKey::new(
            [0x6B; 32],
            freenet_stdlib::prelude::CodeHash::new([0x6B; 32]),
        );
        let contract = ContractInstanceId::new([0x6B; 32]);
        let owner = ContractInstanceId::new([0xA1; 32]);
        let other = ContractInstanceId::new([0xB2; 32]);
        subs::subscribe_for_app(contract, &key, Some(owner), subs::Durability::InMemoryOnly);

        let (c_owner, mut owner_rx) = register_as_app(&key, owner);
        let (c_other, mut other_rx) = register_as_app(&key, other);
        let (c_admin, mut admin_rx) =
            register(&key, delegate_app_registry::AppIdentity::Local, None);

        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        handle_delegate_notification(
            &mut handler,
            hosted_notification(&key, 0x6B),
            &prompter,
            None,
        )
        .await;

        assert_eq!(
            drain_payloads(&mut owner_rx),
            vec![b"owner-output".to_vec()]
        );
        assert_eq!(
            drain_payloads(&mut admin_rx),
            vec![b"owner-output".to_vec()]
        );
        assert!(
            drain_payloads(&mut other_rx).is_empty(),
            "an app the delegate did not subscribe for must not receive its output"
        );
        for c in [c_owner, c_other, c_admin] {
            delegate_app_registry::remove_client(c);
        }
        subs::remove_delegate(&key, subs::Durability::InMemoryOnly);
    }

    /// A child delegate (created by a delegate of app `parent`) serves
    /// `parent` for every node-started run, and runs with `parent`'s origin,
    /// even with no subscription origin recorded.
    ///
    /// FALSIFY by dropping `inherited_origins_of` from `served_apps`: the
    /// parent app receives nothing.
    #[tokio::test]
    async fn a_notification_of_a_child_delegate_reaches_its_parent_app_only() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();
        script.lock().unwrap().push_back(emits(b"child-output"));

        let key = DelegateKey::new(
            [0x6C; 32],
            freenet_stdlib::prelude::CodeHash::new([0x6C; 32]),
        );
        let parent = ContractInstanceId::new([0xC1; 32]);
        let other = ContractInstanceId::new([0xC2; 32]);
        handler
            .runtime_mut()
            .inherited_origins
            .insert(key.clone(), vec![parent]);

        let (c_parent, mut parent_rx) = register_as_app(&key, parent);
        let (c_other, mut other_rx) = register_as_app(&key, other);

        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        handle_delegate_notification(
            &mut handler,
            hosted_notification(&key, 0x6C),
            &prompter,
            None,
        )
        .await;

        assert_eq!(
            drain_payloads(&mut parent_rx),
            vec![b"child-output".to_vec()]
        );
        assert!(drain_payloads(&mut other_rx).is_empty());
        let origins: Vec<_> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.origin.clone())
            .collect();
        assert_eq!(
            origins,
            vec![Some(freenet_stdlib::prelude::MessageOrigin::WebApp(parent))],
            "a node-started run of a child delegate runs under its parent app"
        );
        delegate_app_registry::remove_client(c_parent);
        delegate_app_registry::remove_client(c_other);
    }

    /// On a node that is not hosted a notification runs once, with no user,
    /// and its output reaches every local registration, as it always has. A
    /// non-local registration still receives nothing.
    ///
    /// FALSIFY by taking the hosted per-user path on every node: no
    /// registration has a user, so nothing runs and both local apps miss the
    /// output.
    #[tokio::test]
    async fn on_a_node_that_is_not_hosted_a_notification_runs_once_and_reaches_every_local_app() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        let script = handler.runtime_mut().delegate_script.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();
        script
            .lock()
            .unwrap()
            .push_back(emits(b"for-every-local-app"));

        let key = DelegateKey::new(
            [0x63; 32],
            freenet_stdlib::prelude::CodeHash::new([0x63; 32]),
        );
        use delegate_app_registry::AppIdentity::{Local, Remote};
        let (c1, mut rx1) = register(&key, Local, None);
        let (c2, mut rx2) = register(&key, Local, None);
        let (c3, mut remote_rx) = register(&key, Remote, None);

        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        handle_delegate_notification(
            &mut handler,
            hosted_notification(&key, 0x63),
            &prompter,
            None,
        )
        .await;

        let runs: Vec<Option<crate::wasm_runtime::UserId>> = observations
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.secret_user)
            .collect();
        assert_eq!(runs, vec![None], "one run, with no user");
        assert_eq!(
            drain_payloads(&mut rx1),
            vec![b"for-every-local-app".to_vec()]
        );
        assert_eq!(
            drain_payloads(&mut rx2),
            vec![b"for-every-local-app".to_vec()]
        );
        assert!(drain_payloads(&mut remote_rx).is_empty());
        for c in [c1, c2, c3] {
            delegate_app_registry::remove_client(c);
        }
    }

    /// On a hosted node a run's output with no user to route to is delivered
    /// to nobody, rather than to every local app. Every notification run on a
    /// hosted node has a user, so this is the fail-closed answer for a run
    /// that somehow has none (a lifecycle run, which a hosted node does not
    /// start today, is the one node-started run without a user).
    ///
    /// FALSIFY by routing a hosted run with no user to every local
    /// registration: the user's registration receives the message.
    #[tokio::test]
    async fn on_a_hosted_node_output_of_a_run_with_no_user_reaches_nobody() {
        let _guard = TEST_GUARD.lock().await;
        let key = DelegateKey::new(
            [0x65; 32],
            freenet_stdlib::prelude::CodeHash::new([0x65; 32]),
        );
        let a = UserSecretContext::from_token(b"hosted-no-user-route-a");
        let (c_a, mut a_rx) = register(&key, delegate_app_registry::AppIdentity::Local, Some(&a));
        let (c_none, mut none_rx) = register(&key, delegate_app_registry::AppIdentity::Local, None);
        let outbound = || {
            vec![OutboundDelegateMsg::ApplicationMessage(
                freenet_stdlib::prelude::ApplicationMessage::new(b"no-user".to_vec()),
            )]
        };

        route_notification_outbound(&key, true, None, &[], outbound());
        assert!(
            drain_payloads(&mut a_rx).is_empty(),
            "a hosted user must not receive it"
        );
        assert!(
            drain_payloads(&mut none_rx).is_empty(),
            "nor a user-less registration"
        );

        // Control: the same output with the user's context reaches that user.
        route_notification_outbound(&key, true, Some(&a), &[], outbound());
        assert_eq!(drain_payloads(&mut a_rx), vec![b"no-user".to_vec()]);
        assert!(drain_payloads(&mut none_rx).is_empty());

        delegate_app_registry::remove_client(c_a);
        delegate_app_registry::remove_client(c_none);
    }

    /// On a hosted node the node runs no delegate on its own, so a contract
    /// notification runs nothing and delivers nothing, however many users are
    /// registered with the delegate.
    ///
    /// Drives `handle_delegate_notification` directly, the entry the
    /// subscription pipeline calls for each subscribed delegate on a contract
    /// change.
    ///
    /// FALSIFY by removing the hosted check from `handle_delegate_notification`:
    /// the delegate runs.
    #[tokio::test]
    async fn on_a_hosted_node_a_contract_notification_runs_no_delegate() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        handler.executor().set_hosted_mode_for_test(true);
        let script = handler.runtime_mut().delegate_script.clone();
        let observations = handler.runtime_mut().delegate_observations.clone();
        script.lock().unwrap().push_back(emits(b"must-not-run"));
        script.lock().unwrap().push_back(emits(b"must-not-run"));

        let key = DelegateKey::new(
            [0x67; 32],
            freenet_stdlib::prelude::CodeHash::new([0x67; 32]),
        );
        use delegate_app_registry::AppIdentity::Local;
        let a = UserSecretContext::from_token(b"hosted-no-notification-user-a");
        let b = UserSecretContext::from_token(b"hosted-no-notification-user-b");
        let (c_a, mut a_rx) = register(&key, Local, Some(&a));
        let (c_b, mut b_rx) = register(&key, Local, Some(&b));

        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        handle_delegate_notification(
            &mut handler,
            hosted_notification(&key, 0x67),
            &prompter,
            None,
        )
        .await;

        assert!(
            observations.lock().unwrap().is_empty(),
            "a hosted node must not run a delegate for a contract notification"
        );
        assert!(drain_payloads(&mut a_rx).is_empty());
        assert!(drain_payloads(&mut b_rx).is_empty());
        delegate_app_registry::remove_client(c_a);
        delegate_app_registry::remove_client(c_b);
    }

    /// A notification for a parked delegate is queued behind the park on a
    /// node that is not hosted, and not queued at all on a hosted node, which
    /// runs no delegate on its own.
    ///
    /// FALSIFY by removing the hosted check from `handle_delegate_notification`:
    /// the hosted node queues it.
    #[tokio::test]
    async fn on_a_hosted_node_a_notification_for_a_parked_delegate_is_not_queued() {
        let _guard = TEST_GUARD.lock().await;
        for hosted in [true, false] {
            let (mut handler, _send) = build_handler(vec![]).await;
            handler.executor().set_hosted_mode_for_test(hosted);
            let key = DelegateKey::new(
                [0x68; 32],
                freenet_stdlib::prelude::CodeHash::new([0x68; 32]),
            );
            let user = UserSecretContext::from_token(b"hosted-parked-notification-user");
            let (client, _rx) =
                register(&key, delegate_app_registry::AppIdentity::Local, Some(&user));

            let (tx, _resumes) = tokio::sync::mpsc::unbounded_channel();
            let mut park = delegate_park::DelegateParkCtx::new(tx);
            assert!(matches!(
                park.park(
                    key.clone(),
                    parked_continuation(),
                    delegate_park::ByteCount::default()
                ),
                delegate_park::ParkAdmission::Admitted { .. }
            ));
            let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
            handle_delegate_notification(
                &mut handler,
                hosted_notification(&key, 0x68),
                &prompter,
                Some(&mut park),
            )
            .await;

            let epoch = park.epoch_of(&key).expect("still parked");
            let (_cont, pending) = park.take_matching(&key, epoch).expect("park present");
            assert_eq!(
                pending.len(),
                usize::from(!hosted),
                "hosted={hosted}: a hosted node queues nothing; a node that is not \
                 hosted queues the notification behind the park"
            );
            delegate_app_registry::remove_client(client);
        }
    }

    /// The closed-registration sweep at the top of the notification path runs
    /// on a hosted node too, before it returns without running the delegate:
    /// the sweep reaps registrations for every delegate, not only the one
    /// notified.
    ///
    /// FALSIFY by moving `sweep_closed()` below the hosted early return in
    /// `handle_delegate_notification`: the closed registration survives.
    #[tokio::test]
    #[serial_test::serial]
    async fn on_a_hosted_node_the_notification_path_still_sweeps_closed_registrations() {
        let _guard = TEST_GUARD.lock().await;
        let (mut handler, _send) = build_handler(vec![]).await;
        handler.executor().set_hosted_mode_for_test(true);
        let notified = DelegateKey::new(
            [0x69; 32],
            freenet_stdlib::prelude::CodeHash::new([0x69; 32]),
        );
        let other = DelegateKey::new(
            [0x6A; 32],
            freenet_stdlib::prelude::CodeHash::new([0x6A; 32]),
        );
        let user = UserSecretContext::from_token(b"hosted-sweep-user");
        let (client, rx) = register(
            &other,
            delegate_app_registry::AppIdentity::Local,
            Some(&user),
        );
        drop(rx);
        assert_eq!(delegate_app_registry::registration_count(&other), 1);

        let prompter = Arc::new(crate::contract::user_input::AutoApprovePrompter);
        handle_delegate_notification(
            &mut handler,
            hosted_notification(&notified, 0x69),
            &prompter,
            None,
        )
        .await;

        assert_eq!(
            delegate_app_registry::registration_count(&other),
            0,
            "the sweep must reap another delegate's closed registration on a hosted node"
        );
        delegate_app_registry::remove_client(client);
    }

    // ── ANT-2026-K0YQ8CG4: admission before the fair queue ─────────────────

    type PendingSend = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ContractHandlerEvent, ContractError>> + Send>,
    >;

    /// A PUT of a fresh contract whose validate records its state bytes in
    /// `seen`, so the order the loop EXECUTES PUTs in can be read back.
    fn recorded_put(
        handler: &mut MockWasmContractHandler,
        seen: &Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        tag: &str,
    ) -> ContractHandlerEvent {
        let contract = make_contract(format!("k0yq8cg4_{tag}").as_bytes());
        handler
            .runtime_mut()
            .validate_overrides
            .insert(*contract.key().id(), ValidateOverride::Record(seen.clone()));
        ContractHandlerEvent::PutQuery {
            key: contract.key(),
            state: WrappedState::new(tag.as_bytes().to_vec()),
            related_contracts: RelatedContracts::default(),
            contract: Some(contract),
            origin: crate::contract::PutOrigin::LocalClient,
        }
    }

    fn is_queue_full_put(res: &Result<ContractHandlerEvent, ContractError>) -> bool {
        matches!(
            res,
            Ok(ContractHandlerEvent::PutResponse { new_value: Err(err), .. })
                if err.is_contract_queue_full()
        )
    }

    /// Poll each send once, in order, so every event is offered to the handler
    /// in exactly this order before the test goes on. Returns the sends that
    /// are still waiting and the results of those already answered.
    async fn offer_in_order(
        sends: Vec<PendingSend>,
    ) -> (
        Vec<PendingSend>,
        Vec<Result<ContractHandlerEvent, ContractError>>,
    ) {
        let mut waiting = Vec::new();
        let mut answered = Vec::new();
        for mut send in sends {
            match futures::poll!(send.as_mut()) {
                std::task::Poll::Ready(res) => answered.push(res),
                std::task::Poll::Pending => waiting.push(send),
            }
        }
        (waiting, answered)
    }

    const RELAY_BURST: usize = 2_000;

    /// THE REGRESSION TEST for ANT-2026-K0YQ8CG4: a local client's request
    /// sent after many relay requests runs as soon as the loop is free, not
    /// behind them.
    ///
    /// The loop is held inside one contract execution. While it is held, 2,000 relay PUTs are offered, then one
    /// `ClientLocal` PUT. Every PUT records its state when the loop executes
    /// it, so the order is read back exactly, with no timing involved. Before
    /// the fix every event shared one FIFO channel and the loop moved only
    /// 256 of them into the fair queue per execution, so a relay PUT ran
    /// first and the client's waited 2000 / 256 executions.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_client_request_sent_after_a_relay_burst_runs_next() {
        let _guard = TEST_GUARD.lock().await;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut relay_events = Vec::new();
        let mut client_event = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                for i in 0..RELAY_BURST {
                    relay_events.push(recorded_put(h, &seen, &format!("relay_{i}")));
                }
                client_event = Some(recorded_put(h, &seen, "client"));
            },
            false,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());

        let relay_sends: Vec<PendingSend> = relay_events
            .into_iter()
            .map(|ev| {
                let send = send.clone();
                Box::pin(async move { send.send_to_handler(ev).await }) as PendingSend
            })
            .collect();
        let (relay_waiting, _refused) = offer_in_order(relay_sends).await;
        let client_send: PendingSend = {
            let send = send.clone();
            let ev = client_event.take().unwrap();
            Box::pin(async move {
                send.send_to_handler_prioritized(ev, fair_queue::Priority::ClientLocal)
                    .await
            })
        };
        let (mut client_waiting, client_answered) = offer_in_order(vec![client_send]).await;
        assert!(
            client_answered.is_empty(),
            "the client's PUT must be admitted, not refused, while the loop is held"
        );
        assert!(
            seen.lock().unwrap().is_empty(),
            "nothing may have executed while the loop is held"
        );

        gate.release();
        let relays = GlobalExecutor::spawn(futures::future::join_all(relay_waiting));
        let client = tokio::time::timeout(Duration::from_secs(30), client_waiting.remove(0))
            .await
            .expect("the client's PUT is answered")
            .expect("answered");
        assert!(
            matches!(
                client,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "the client's PUT must succeed, got {client}"
        );
        let first = seen.lock().unwrap().first().cloned();
        assert_eq!(
            first.as_deref(),
            Some(b"client".as_slice()),
            "the client's PUT must be the first event executed once the loop is free"
        );
        let _ = tokio::time::timeout(Duration::from_secs(60), relays).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), put).await;
        handle.abort();
    }

    /// The relay overflow is refused AT ONCE, by the sender, while the loop is
    /// still held: exactly what does not fit in the relay channel is answered
    /// with the typed `ContractQueueFull` error every relay caller already
    /// handles. Before the fix nothing was refused until the loop reached it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn relay_overflow_is_refused_at_once_with_contract_queue_full() {
        let _guard = TEST_GUARD.lock().await;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut relay_events = Vec::new();
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                for i in 0..RELAY_BURST {
                    relay_events.push(recorded_put(h, &seen, &format!("relay_{i}")));
                }
            },
            false,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());

        let relay_sends: Vec<PendingSend> = relay_events
            .into_iter()
            .map(|ev| {
                let send = send.clone();
                Box::pin(async move { send.send_to_handler(ev).await }) as PendingSend
            })
            .collect();
        let (waiting, refused) = offer_in_order(relay_sends).await;
        assert_eq!(
            refused.len(),
            RELAY_BURST - handler::RELAY_CHANNEL_CAPACITY,
            "exactly the events beyond the relay channel's capacity are refused"
        );
        assert!(
            refused.iter().all(is_queue_full_put),
            "every refusal must carry the typed ContractQueueFull error"
        );
        assert_eq!(waiting.len(), handler::RELAY_CHANNEL_CAPACITY);

        gate.release();
        let _ =
            tokio::time::timeout(Duration::from_secs(60), futures::future::join_all(waiting)).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), put).await;
        handle.abort();
    }

    /// `EvictContract` travels on the control lane, so an eviction sent while
    /// the relay lane is full still runs. Sent after a
    /// relay PUT of the same contract, it reaches the fair queue first (the
    /// control lane is drained first), so it runs before that PUT, and the
    /// PUT's state survives it.
    ///
    /// The mock executor keeps state on eviction, so this checks the ORDER
    /// (read back from the contract's record) and that the eviction was not
    /// refused, not the real executor's `expected_generation` guard.
    ///
    /// FALSIFY: route `EvictContract` by its priority in `Lane::of` (it is
    /// refused by the full relay lane and never runs), or drain the relay
    /// lane before the control lane (the PUT runs first).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_eviction_overtakes_a_queued_relay_put_and_the_state_survives() {
        let _guard = TEST_GUARD.lock().await;
        let filler_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let target_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut fillers = Vec::new();
        let mut target = None;
        let (send, gate, put, handle) = loop_held_in_contract_wasm(
            |h| {
                target = Some(recorded_put(h, &target_seen, "evict_target"));
                for i in 0..handler::RELAY_CHANNEL_CAPACITY {
                    fillers.push(recorded_put(h, &filler_seen, &format!("evict_filler_{i}")));
                }
            },
            false,
        )
        .await;
        let _release = ReleaseOnDrop(gate.clone());
        let target = target.take().unwrap();
        let ContractHandlerEvent::PutQuery { key, .. } = &target else {
            unreachable!()
        };
        let key = *key;

        // The target's relay PUT first, then enough relay PUTs to fill the
        // lane, so a relay-lane eviction would be refused.
        let mut sends: Vec<PendingSend> = vec![{
            let send = send.clone();
            Box::pin(async move { send.send_to_handler(target).await })
        }];
        sends.extend(fillers.into_iter().map(|ev| {
            let send = send.clone();
            Box::pin(async move { send.send_to_handler(ev).await }) as PendingSend
        }));
        let (mut waiting, refused) = offer_in_order(sends).await;
        assert_eq!(refused.len(), 1, "the relay lane is full");
        send.send_to_handler_fire_and_forget_prioritized(
            ContractHandlerEvent::EvictContract {
                key,
                expected_generation: 0,
            },
            fair_queue::Priority::NetworkRelay,
        )
        .expect("a full relay lane does not refuse an eviction");

        gate.release();
        let target_put = tokio::time::timeout(Duration::from_secs(30), waiting.remove(0))
            .await
            .expect("the target's PUT is answered")
            .expect("answered");
        assert!(
            matches!(
                target_put,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "the target's PUT succeeds, got {target_put}"
        );
        assert_eq!(
            *target_seen.lock().unwrap(),
            vec![b"evicted".to_vec(), b"evict_target".to_vec()],
            "the eviction runs, and before the PUT queued ahead of it"
        );
        let read = send
            .send_to_handler_prioritized(
                ContractHandlerEvent::GetQuery {
                    instance_id: *key.id(),
                    return_contract_code: false,
                },
                fair_queue::Priority::ClientLocal,
            )
            .await
            .expect("answered");
        let ContractHandlerEvent::GetResponse {
            response: Ok(store),
            ..
        } = read
        else {
            panic!("expected a stored state, got {read}");
        };
        assert_eq!(
            store.state.expect("the state survives").as_ref(),
            b"evict_target"
        );
        let _ =
            tokio::time::timeout(Duration::from_secs(60), futures::future::join_all(waiting)).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), put).await;
        handle.abort();
    }

    /// A `ClientDisconnect` the loop takes in its idle select is handled
    /// inline, like one taken by the drain: the client's delegate-notification
    /// registrations are removed. Before, that arm put it in the fair queue,
    /// whose handler did not remove them (and which could refuse it).
    ///
    /// FALSIFY: call `push_with_background_eviction` instead of
    /// `admit_to_fair_queue` in the idle select's arm.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_client_disconnect_taken_by_the_idle_select_is_handled_inline() {
        let _guard = TEST_GUARD.lock().await;
        let (handler, send) = build_handler(vec![]).await;
        let handle = GlobalExecutor::spawn(contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        // One round trip, then a pause, so the loop is waiting in its idle
        // select when the disconnect arrives.
        let _ = send
            .send_to_handler(ContractHandlerEvent::GetQuery {
                instance_id: ContractInstanceId::new([0x71; 32]),
                return_contract_code: false,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let delegate = DelegateKey::new(
            [0x72; 32],
            freenet_stdlib::prelude::CodeHash::new([0x72; 32]),
        );
        let (client, _rx) = register(&delegate, delegate_app_registry::AppIdentity::Local, None);
        assert_eq!(delegate_app_registry::registration_count(&delegate), 1);
        send.send_to_handler_fire_and_forget(ContractHandlerEvent::ClientDisconnect {
            client_id: client,
        })
        .expect("sent");
        wait_until("the disconnect removes the client's registration", || {
            delegate_app_registry::registration_count(&delegate) == 0
        })
        .await;
        delegate_app_registry::remove_client(client);
        handle.abort();
    }
}
