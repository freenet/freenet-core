//! Task-per-transaction GET drivers.
//!
//! Each entry point — client-initiated, relay, sub-op, targeted
//! sub-op — owns routing state in task locals. No `GetOp` is pushed
//! into `OpManager.ops.get`.
//!
//! # Client-initiated flow
//!
//! 1. Loop calling [`OpCtx::send_and_await`] with a fresh
//!    `Transaction` per attempt (single-use-per-tx constraint).
//! 2. Terminal `Response{Found}`: store the returned state into the
//!    local executor via `PutQuery`, run hosting / access-tracking /
//!    announce side effects, publish
//!    `HostResponse::ContractResponse::GetResponse`. The reply
//!    bypass intercepts before `process_message` would run on the
//!    originator, so the driver is the only place these side effects
//!    happen.
//! 3. Terminal `ResponseStreaming`: deliver the final payload via a
//!    store re-query using the contract key from the envelope.
//! 4. Terminal Request-echo: the pre-send local-cache shortcut in
//!    `client_events.rs` already returned the state; the driver
//!    resolves the `ContractKey` for telemetry and client delivery.
//! 5. `Response{NotFound}`: advance to next peer.
//! 6. Timeout / wire-error: advance or exhaust.
//!
//! # Connection-drop latency
//!
//! Disconnect detection is event-driven: when a peer disconnects,
//! `Ring::prune_connection` enumerates `LiveTransactionTracker` orphans
//! and `P2pBridge::handle_orphaned_transactions` emits
//! `NodeEvent::TransactionCompleted` for each, which closes the
//! parked driver's `pending_op_results` waiter. Wake latency is
//! sub-millisecond (#4154). `OPERATION_TTL` (60 s) remains the upper
//! bound for cases where the downstream peer never formally
//! disconnects — silent stalls, slow-loris, partition-without-prune.

use std::net::SocketAddr;
use std::sync::Arc;

use freenet_stdlib::client_api::{ContractResponse, ErrorKind, HostResponse};
use freenet_stdlib::prelude::*;

use crate::client_events::HostResult;
use crate::config::{GlobalExecutor, OPERATION_TTL};
use crate::contract::{ContractHandlerEvent, StoreResponse};
use crate::message::{NetMessage, NetMessageV1, Transaction};
use crate::node::NetworkBridge;
use crate::node::OpManager;
#[rustfmt::skip]
use crate::operations::op_ctx::{
    AdvanceOutcome, AttemptOutcome, RetryDriver, RetryLoopOutcome, drive_retry_loop,
    reply_key_matches_request,
};
use crate::operations::OpError;
use crate::operations::VisitedPeers;
use crate::operations::bootstrap::bootstrap_gateway_target;
use crate::operations::route_attempt::{
    AttemptFailure, AttemptOrigin, LabelMode, RouteAttemptRecorder, is_existence_proof,
    report_originator_route_outcome,
};
use crate::ring::{Location, PeerKeyLocation};
use crate::router::dataset::RouteSource;
use crate::router::{RouteEvent, RouteOutcome};
use crate::tracing::{GetTerminalOutcome, StreamAbortCause};
use crate::transport::StreamId;
use crate::transport::peer_connection::streaming::StreamError;
use crate::util::time_source::TimeSource;

use super::{GetCodeHashStreamingPayload, GetMsg, GetMsgResult, GetStreamingPayload};
use crate::operations::orphan_streams::{OrphanStreamError, STREAM_CLAIM_TIMEOUT};
use crate::operations::put::reconstruct_and_verify_container;

/// Wait budget for a relay GET forwarded with `htl == 0`: the downstream peer
/// does not forward further, so this covers one link round trip, local store
/// lookup, response serialization, and any single-hop code-hash resolution
/// (#5829).
const GET_RELAY_TERMINAL_BUDGET: std::time::Duration = std::time::Duration::from_secs(12);

/// Extra wait granted per remaining hop of a relayed GET, and the margin by
/// which each relay's downstream wait undercuts its upstream's wait (#5829).
/// At default `max_hops_to_live = 10` (`forwarded_htl = 0..=9`), hop budgets
/// span 12 s ..= 57 s (5 s margin per hop, 3 s below the originator's 60 s
/// `OPERATION_TTL`), leaving 42-57 s on typical 2-4 hop cold transfers while
/// ensuring any silent hop times out and bubbles `NotFound` upstream before
/// its upstream's own timeout fires.
const GET_RELAY_PER_HOP_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// Minimum margin below `OPERATION_TTL` that every relay hop must preserve so
/// even the top relay hop times out before the originator (#5829).
const GET_RELAY_ORIGINATOR_MARGIN: std::time::Duration = std::time::Duration::from_secs(3);

/// Minimum margin a relay must preserve above its downstream hop's own
/// `relay_get_round_trip_timeout` when forwarding `new_htl >= 1` (#5829).
/// Strictly smaller than `GET_RELAY_PER_HOP_BUDGET` (5 s) so normal local
/// lookup latency (< 3 s) never drops `new_htl` on ordinary forwards, while
/// any local dwell or earlier retry that eats into the per-hop margin clamps
/// `new_htl` so the downstream relay still finishes before our `relay_deadline`.
const GET_RELAY_HOP_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

/// Minimum remaining relay budget required to dispatch a downstream forward or
/// terminal consult (#5829). Strictly below `GET_RELAY_TERMINAL_BUDGET` (12 s)
/// so an `htl == 1` relay still forwards cleanly after nonzero wall-clock local
/// `GetQuery` dwell (and can still consult on a fast `NotFound`), while a severe
/// stall that leaves `< 5 s` skips forwarding instead of sending a doomed
/// request or blaming a healthy neighbor.
const GET_RELAY_MIN_FORWARD_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// Single-hop timeout for `GetMsg::FetchCode` -> `CodeResponse` /
/// `CodeResponseStreaming` header + first-fragment claim (#5829). `FetchCode`
/// targets a single neighbor that just answered a GET with a code hash, so
/// waiting a full 60 s `OPERATION_TTL` stalls the relay and triggers an
/// upstream timeout cascade.
const FETCH_CODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a GET relay that forwards `GetMsg::Request` carrying `forwarded_htl`
/// waits for the downstream response and any relay-side resolution (#5829).
///
/// Mirrors `put::op_ctx_task::probe_round_trip_timeout` (#5839):
/// - Strictly decreasing along the forward path up to the `OPERATION_TTL` cap:
///   a relay receiving `htl` forwards `new_htl = htl - 1` and budgets
///   `T(new_htl)`, which is [`GET_RELAY_PER_HOP_BUDGET`] (5 s) shorter than
///   its upstream's `T(htl)`.
/// - Clamped to `max_hops_to_live.saturating_sub(1)` and capped at
///   `OPERATION_TTL.saturating_sub(GET_RELAY_ORIGINATOR_MARGIN)` (57 s) so a
///   wire-supplied HTL or custom high `max_hops_to_live` can never stretch a
///   relay wait past the originator's `OPERATION_TTL` (60 s).
fn relay_get_round_trip_timeout(
    forwarded_htl: usize,
    max_hops_to_live: usize,
) -> std::time::Duration {
    let max_forwarded_htl = max_hops_to_live.saturating_sub(1);
    let hops = u32::try_from(forwarded_htl.min(max_forwarded_htl)).unwrap_or(u32::MAX);
    let max_relay_budget = OPERATION_TTL.saturating_sub(GET_RELAY_ORIGINATOR_MARGIN);
    GET_RELAY_TERMINAL_BUDGET
        .saturating_add(GET_RELAY_PER_HOP_BUDGET.saturating_mul(hops))
        .min(max_relay_budget)
}

/// Largest `new_htl` a relay with `remaining` budget can safely forward so
/// the downstream hop's `relay_get_round_trip_timeout(new_htl - 1, _)` stays
/// at least [`GET_RELAY_HOP_MARGIN`] (2 s) below `remaining` (#5829).
///
/// - When `remaining < GET_RELAY_TERMINAL_BUDGET + GET_RELAY_HOP_MARGIN` (14 s),
///   returns `0` so the downstream hop checks locally instead of starting a 12 s
///   forward that could outlive our remaining deadline.
/// - Otherwise returns `1 + (remaining - 14 s) / 5 s`, which preserves normal
///   single-step HTL decrements whenever local dwell is `< 3 s`, and trims
///   `new_htl` when local dwell or an earlier retry consumed the per-hop margin.
fn max_affordable_forward_htl(remaining: std::time::Duration) -> usize {
    let min_for_forwarding_child = GET_RELAY_TERMINAL_BUDGET.saturating_add(GET_RELAY_HOP_MARGIN);
    match remaining.checked_sub(min_for_forwarding_child) {
        None => 0,
        Some(extra) => 1 + (extra.as_secs() / GET_RELAY_PER_HOP_BUDGET.as_secs()) as usize,
    }
}

/// Test-only counter that increments every time `start_client_get` is
/// called. Used by integration tests to verify that a GET actually
/// routed through the driver rather than being satisfied
/// by the `client_events.rs` local-cache shortcut.
#[cfg(any(test, feature = "testing"))]
pub static DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Test-only counter that increments every time `start_relay_get` is
/// called. Used by integration tests to verify that relay dispatch
/// actually routed a fresh inbound Request through the driver
/// driver (and not through the legacy `handle_op_request` path that
/// continues to serve originator loop-back, GC-spawned retries, and
/// `start_targeted_op` UPDATE-triggered auto-fetches).
#[cfg(any(test, feature = "testing"))]
pub static RELAY_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Number of relay-GET driver tasks currently executing. Incremented
/// on spawn, decremented on completion (both success and error paths).
/// Surfaced via the periodic `memory_stats` dump so we can correlate
/// RSS growth with spawn/complete rate and rule in/out a spawn storm
/// vs. per-task memory bloat as the cause of phase-5 OOMs.
pub static RELAY_INFLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Lifetime count of relay-GET driver spawns. Paired with
/// `RELAY_COMPLETED_TOTAL` so the `memory_stats` dump can show whether
/// spawn rate exceeds completion rate (drivers stuck in retry loops)
/// vs. balanced (per-task bloat is the culprit).
pub static RELAY_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Lifetime count of relay-GET driver completions. See
/// `RELAY_SPAWNED_TOTAL`.
pub static RELAY_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Lifetime count of relay-GET spawns rejected by the dedup gate
/// because a driver for the same `incoming_tx` was already active on
/// this node. Surfaced via `memory_stats` so we can confirm the gate
/// fires under fault-loss retry retransmissions.
pub static RELAY_DEDUP_REJECTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Test-only counter that increments every time the relay GET driver
/// commits to forking + piping a streaming response to a REMOTE upstream
/// (the `Terminal::Streaming` forward branch). Incremented after the
/// loopback safety-net check and a successful `claim_or_wait`, before the
/// header send. NOT incremented on the loopback branch or the
/// `AlreadyClaimed` dedup branch. Used by `streaming_e2e` to prove a GET
/// genuinely relayed through a streaming hop rather than falling back to
/// store-and-forward. Mirrors `RELAY_PUT_STREAMING_DRIVER_CALL_COUNT`.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_GET_STREAMING_FORWARD_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Start a client-initiated GET, returning as soon as the task has been
/// spawned (mirrors legacy `request_get` timing).
///
/// The caller must have already registered a result waiter for
/// `client_tx` via `op_manager.ch_outbound.waiting_for_transaction_result`.
/// This function does NOT touch the waiter; it only drives the
/// ring/network side and publishes the terminal result to
/// `result_router_tx` keyed by `client_tx`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_client_get(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    // The client the GET serves. If it is an HTTP gateway fetch, the driver's
    // stream-progress reports go to that fetch's progress cell
    // (`util::get_progress`), so the gateway's wait follows its own GET (#6639).
    client_id: crate::client_events::ClientId,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
    subscribe: bool,
    blocking_subscribe: bool,
) -> Result<Transaction, OpError> {
    // Phase 7 egress self-block (#4300): refuse to originate a GET for
    // a contract this node has banned, BEFORE spawning the driver.
    // Mirrors the receive-side `GetMsg::Request` drop in node.rs (PR
    // #4299). The client gets a typed `ContractBanned` error.
    crate::operations::reject_if_contract_banned(&op_manager, &instance_id)?;

    // Test-only: count driver invocations so integration tests can
    // assert the driver was actually called (as opposed to
    // `client_events.rs`'s local-cache shortcut satisfying the GET).
    // Removed under #[cfg(not(any(test, feature = "testing")))].
    #[cfg(any(test, feature = "testing"))]
    DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    tracing::debug!(
        tx = %client_tx,
        contract = %instance_id,
        "get: spawning client-initiated task"
    );

    // Fire-and-forget spawn; same rationale as PUT 3a's `start_client_put`.
    // Failures are published to the client via `result_router_tx`, not
    // via this function's return value. Not registered with
    // `BackgroundTaskMonitor`: per-transaction task that terminates via
    // happy path, exhaustion, timeout, or infra error.
    //
    // Atomic admission gate + counter bump (closes the drain race
    // window). See `OpManager::admit_client_op` for the race
    // analysis. The guard is held for the lifetime of the spawned
    // driver; see `ClientOpGuard` rustdoc for the broader
    // shutdown-drain contract.
    let inflight_guard = match op_manager.admit_client_op() {
        Some(g) => g,
        None => return Err(OpError::NodeShuttingDown),
    };
    let node_key = crate::util::get_progress::NodeKey::of(&op_manager);
    GlobalExecutor::spawn(async move {
        let _inflight_guard = inflight_guard;
        // Lets the streaming phases extend this op's shutdown-drain
        // deadline as they make progress (#5838, `note_client_op_progress`).
        let drain = _inflight_guard.drain_handle();
        crate::util::get_progress::with_progress_scope(
            node_key,
            client_id,
            crate::node::with_client_op_drain(
                drain,
                run_client_get(
                    op_manager,
                    client_tx,
                    instance_id,
                    return_contract_code,
                    subscribe,
                    blocking_subscribe,
                ),
            ),
        )
        .await;
    });

    Ok(client_tx)
}

async fn run_client_get(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
    subscribe: bool,
    blocking_subscribe: bool,
) {
    // RAII guard: clears the ops.get entry that the originator
    // loopback pushes via legacy process_message::GetMsg::Request
    // (#4066; full rationale in .claude/rules/operations.md).
    let _completion_guard = ClientGetCompletionGuard {
        op_manager: op_manager.clone(),
        client_tx,
    };

    let outcome = drive_client_get(
        op_manager.clone(),
        client_tx,
        instance_id,
        return_contract_code,
        subscribe,
        blocking_subscribe,
    )
    .await;
    deliver_outcome(&op_manager, client_tx, outcome);
}

/// RAII guard that calls `op_manager.completed(client_tx)` on drop,
/// covering every exit path including panics. Documented at the
/// guard installation site in `run_client_get`.
struct ClientGetCompletionGuard {
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
}

impl Drop for ClientGetCompletionGuard {
    fn drop(&mut self) {
        self.op_manager.completed(self.client_tx);
    }
}

/// GET driver has exactly two outcomes, matching PUT 3a.
#[derive(Debug)]
enum DriverOutcome {
    /// The driver produced a `HostResult` that must be published via
    /// `result_router_tx`.
    Publish(HostResult),
    /// A genuine infrastructure failure escaped the driver loop.
    InfrastructureError(OpError),
}

/// Map a GET that reached a terminal reply to its client-visible outcome.
///
/// `host_ok` is whether state was actually delivered to the client. A
/// terminal header that then failed local assembly / store re-query (e.g.
/// streaming assembly exhausting its retry budget, #4345) delivered
/// nothing, so it is reported as `TimeoutExhausted` — the `streamed` flag
/// on the emitted event distinguishes a streaming-delivery exhaustion from
/// a routing timeout.
fn done_terminal_outcome(host_ok: bool) -> GetTerminalOutcome {
    if host_ok {
        GetTerminalOutcome::Success
    } else {
        GetTerminalOutcome::TimeoutExhausted
    }
}

/// Map a GET whose retry loop exhausted (no terminal reply reached) to its
/// client-visible outcome: a definitive NotFound from at least one
/// reachable peer is `NotFound`; otherwise the budget was burned by
/// timeouts / unroutable attempts (`TimeoutExhausted`).
fn exhausted_terminal_outcome(saw_not_found: bool) -> GetTerminalOutcome {
    if saw_not_found {
        GetTerminalOutcome::NotFound
    } else {
        GetTerminalOutcome::TimeoutExhausted
    }
}

/// Emit the authoritative client-visible GET terminal telemetry event
/// (exactly one per client GET op, one per sub-op GET) via the same
/// `register_events` path the driver already uses for `RouteEvent`.
///
/// `is_sub_op` is passed EXPLICITLY by the caller rather than derived from
/// `tx.is_sub_operation()`: the sub-op GET drivers construct their tx via
/// `Transaction::new` (not `new_child_of`), so `is_sub_operation()` alone
/// under-reports them. Callers OR-in `tx.is_sub_operation()` so a client tx
/// that is itself a child is still flagged.
#[allow(clippy::too_many_arguments)]
async fn emit_get_terminal_event(
    op_manager: &OpManager,
    tx: Transaction,
    instance_id: ContractInstanceId,
    key: Option<ContractKey>,
    outcome: GetTerminalOutcome,
    streamed: bool,
    is_sub_op: bool,
    attempts: usize,
    hop_count: Option<usize>,
    fragments_received: Option<u32>,
    total_fragments: Option<u32>,
    stream_abort_cause: Option<StreamAbortCause>,
    exhaustion_reason: Option<crate::tracing::GetExhaustionReason>,
) {
    if let Some(log_event) = crate::tracing::NetEventLog::get_terminal(
        &tx,
        &op_manager.ring,
        instance_id,
        key,
        outcome,
        streamed,
        is_sub_op,
        attempts,
        hop_count,
        fragments_received,
        total_fragments,
        stream_abort_cause,
        exhaustion_reason,
    ) {
        op_manager
            .ring
            .register_events(either::Either::Left(log_event))
            .await;
    }
}

/// Emit a `ClientTerminal` event for a client GET satisfied from a LOCAL
/// copy (the pre-join cache return, or a serve-DURING / subscribed
/// local-cache hit in `client_events.rs`) without routing through the
/// network — those paths never call [`start_client_get`], so the driver's
/// terminal event never fires for them.
///
/// `attempts = 0` is the convention marking a local hit: this path sends no
/// request at all. It is NOT the network-vs-local split — `attempts >= 1`
/// also covers a loopback `LocalCompletion`, which bumps `requests_sent`
/// without a network round-trip, so `summarize_client_get_outcomes` splits on
/// `hop_count` instead (#4852 P2, #5248). Emitting here keeps the
/// client-visible findability metric covering ALL client GET successes —
/// gateways serve many local hits, which would otherwise bias the number
/// toward network misses.
pub(crate) async fn emit_local_get_terminal_event(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    key: ContractKey,
) {
    emit_get_terminal_event(
        op_manager,
        Transaction::new::<GetMsg>(),
        instance_id,
        Some(key),
        GetTerminalOutcome::Success,
        false, // not streamed
        false, // a real client GET, not a sub-op
        0,     // local hit: no network request was sent
        None,  // no hop count for a local hit
        None,  // no stream: fragment/abort fields are streaming-only
        None,
        None,
        None, // no exhaustion reason: this path never entered the retry loop
    )
    .await;
}

async fn drive_client_get(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
    subscribe: bool,
    blocking_subscribe: bool,
) -> DriverOutcome {
    match drive_client_get_inner(
        &op_manager,
        client_tx,
        instance_id,
        return_contract_code,
        subscribe,
        blocking_subscribe,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(err) => DriverOutcome::InfrastructureError(err),
    }
}

async fn drive_client_get_inner(
    op_manager: &Arc<OpManager>,
    client_tx: Transaction,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
    subscribe: bool,
    blocking_subscribe: bool,
) -> Result<DriverOutcome, OpError> {
    // Anchor monotonic local start time on `client_tx` before any attempt mints
    // a per-attempt wire tx so `GetEvent::ClientTerminal.elapsed_ms` always
    // reflects the full client operation duration (#6514).
    op_manager.ring.record_tx_start(client_tx);
    let htl = op_manager.ring.max_hops_to_live;

    // Pre-select initial target for the driver's retry state. Actual
    // routing is done by `process_message` on the loop-back; this is
    // just so `advance_to_next_peer` has a starting "tried" set.
    //
    // At the client-API boundary we only have an instance_id — the
    // full ContractKey (which includes the code hash) isn't known
    // until a terminal reply with `GetMsgResult::Found` arrives.
    // `k_closest_potentially_hosting` accepts either.
    let mut tried: Vec<std::net::SocketAddr> = Vec::new();
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        tried.push(own_addr);
    }
    let initial_target = op_manager
        .ring
        .k_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            &instance_id,
            tried.as_slice(),
            1,
        )
        .into_iter()
        .next();
    let current_target = match initial_target {
        Some(peer) => {
            if let Some(addr) = peer.socket_addr() {
                tried.push(addr);
            }
            peer
        }
        // Bootstrap fallback (#4361): with an empty ring, attribute the
        // attempt to a configured gateway — the loopback relay's own
        // fallback forwards there, so the gateway IS the real first hop.
        // `own_location()` (below) remains only for the genuinely
        // isolated case (no ring, no gateways).
        None => match bootstrap_gateway_target(op_manager, |addr| tried.contains(&addr)) {
            Some((gw, addr)) => {
                tracing::info!(
                    %instance_id,
                    gateway = %addr,
                    "GET client: ring empty — initial target falls back to configured gateway"
                );
                tried.push(addr);
                gw
            }
            None => op_manager.ring.connection_manager.own_location(),
        },
    };

    let mut driver = GetRetryDriver {
        op_manager,
        instance_id,
        htl,
        tried,
        retries: 0,
        current_target,
        attempt_visited: VisitedPeers::new(&client_tx),
        request_sent_at: None,
        response_received_at: None,
        saw_not_found: false,
        requests_sent: 0,
        exhaustion_reason: None,
        recorder: RouteAttemptRecorder::new(
            op_manager.ring.clone(),
            instance_id,
            crate::node::network_status::OpType::Get,
            AttemptOrigin::Originator,
        ),
        terminal_hop: None,
        not_found_hops: Vec::new(),
        last_reply_wrong_key: false,
        asked_hops: Vec::new(),
        guesses_exhausted: false,
        first_hop_pin: None,
        pinned_only: false,
        first_hops: Default::default(),
    };

    let (loop_result, streaming_assembly) = drive_get_with_assembly_retry(
        op_manager,
        client_tx,
        "get",
        &mut driver,
        /* emit_route_failure_on_retry */ true,
        crate::ring::HostingCause::ClientGet,
        crate::ring::DemandOrigin::ClientGet,
    )
    .await;

    // `op_manager.completed(client_tx)` runs from the
    // `ClientGetCompletionGuard` in `run_client_get` AFTER this fn
    // returns (and the side-effect block below has run). Do not add
    // explicit `completed()` calls in the arms here — doing so would
    // race the originator-side side effects (`cache_contract_locally`,
    // `maybe_subscribe_child`): `completed()` also drops the tx from the
    // request router and the live-transaction tracker.

    match loop_result {
        RetryLoopOutcome::Done(terminal) => {
            // Mirror the originator-side side effects that the legacy
            // `process_message` Response{Found} branch does
            // (`get.rs:2218–2450`): PutQuery the fetched state into
            // the local executor so re-GETs / local-cache checks / the
            // hosting LRU see it, announce hosting, and record the
            // access. Without this, a client-initiated GET succeeds
            // on the wire but the requesting node never stores the
            // contract — which broke `test_get_routing_coverage_low_htl`
            // and `test_auto_fetch_from_update_sender` on CI when the
            // bypass was first introduced.
            //
            // The bypass at `node.rs::handle_pure_network_message_v1`
            // intercepts the terminal reply BEFORE `process_message`
            // runs on the originator, so the driver is the only
            // place these side effects can happen.
            // Payload accounting for the router's `transfer_rate_estimator`
            // (router.rs:443) and `response_start_time_estimator`
            // (router.rs:405). Set on the InlineFound/Streaming success
            // paths; `Terminal::LocalCompletion` is the loopback
            // Request-echo with no network round-trip — both stay zero
            // AND we explicitly null the captured per-attempt timing
            // below (see `timed_outcome`) to avoid poisoning the
            // response-time model with sub-millisecond loopback latency
            // samples attributed to `driver.current_target`.
            let mut payload_size: usize = 0;
            let mut transfer_duration: std::time::Duration = std::time::Duration::ZERO;

            let reply_key = match &terminal {
                Terminal::InlineFound {
                    key,
                    state,
                    contract,
                    hop_count: _,
                } => {
                    // InlineFound delivers state + optional contract in
                    // the same envelope as the Response header, so the
                    // payload transfer time is effectively zero — the
                    // bytes arrived alongside the response. The router
                    // deliberately skips `transfer_rate_estimator`
                    // observations with `transfer_time.is_zero()`
                    // (router.rs:443) so InlineFound feeds response-time
                    // only; the legacy `GetStats` shape did the same
                    // thing for the same reason (no measurable transfer
                    // phase for an envelope-bundled payload).
                    payload_size =
                        state.size() + contract.as_ref().map(|c| c.data().len()).unwrap_or(0);
                    let state_stored = cache_contract_locally(
                        op_manager,
                        &instance_id,
                        *key,
                        state.clone(),
                        contract.clone(),
                        true, // client driver: this node initiated the GET
                        crate::ring::HostingCause::ClientGet,
                        false,
                        crate::ring::DemandOrigin::ClientGet,
                    )
                    .await;
                    driver.note_stored_state(key, state_stored.accepted_remote);
                    *key
                }
                Terminal::Streaming {
                    key, total_size, ..
                } => {
                    // `total_size` is the wire-authoritative payload byte
                    // count from the `ResponseStreaming` header. Using it
                    // here (rather than re-querying the local store after
                    // `cache_contract_locally`) prevents a TOCTOU race
                    // where a concurrent UPDATE for the same contract
                    // would mis-attribute a different payload's size to
                    // this GET's transfer-rate observation, and side-steps
                    // a separate "store evicted before re-query"
                    // failure mode (the LRU has finite capacity).
                    payload_size = *total_size as usize;
                    // Stream assembly (with per-candidate retry, #4345)
                    // already ran inside `drive_get_with_assembly_retry`
                    // — consume its timing here. `None` means every
                    // assembly attempt failed: leave `transfer_duration`
                    // at ZERO so the router skips the rate sample at
                    // router.rs:443 (the response-time observation still
                    // goes through because a header DID arrive).
                    if let Some(duration) = streaming_assembly.transfer_duration {
                        transfer_duration = duration;
                    }
                    *key
                }
                Terminal::LocalCompletion => {
                    // Request-echo: the pre-send local-cache shortcut
                    // in `client_events.rs` already returned a cached
                    // state directly, so reaching here means
                    // `request_get`'s fallback cached it. The store
                    // already has the bytes; just resolve the key.
                    match lookup_stored_key(op_manager, &instance_id).await {
                        Some(k) => k,
                        None => synthetic_key(&instance_id),
                    }
                }
                Terminal::InlineCodeHash { key, .. } | Terminal::StreamingCodeHash { key, .. } => {
                    // `drive_get_with_assembly_retry` resolves code-hash
                    // terminals into `InlineFound` or `Streaming` before
                    // returning.
                    *key
                }
            };

            let host_result = build_host_response(
                op_manager,
                &instance_id,
                return_contract_code,
                streaming_assembly.error.as_deref(),
            )
            .await;

            // GET-auto-subscribe REMOVED (piece E, demand-driven hosting).
            // A successful GET with subscribe=false previously installed a
            // durable subscription here (AUTO_SUBSCRIBE_ON_GET). That is the
            // "GET-auto-subscribe" anti-pattern: it manufactures ongoing demand
            // no client requested and pins an advertised, self-renewing copy
            // regardless of real interest. Under the demand-driven model the GET
            // still hosts on the return path via `cache_contract_locally` above
            // (bounded + evicted by piece A's demand gauge — the whole
            // distinction from relay-caching), and a client that wants ongoing
            // freshness sets `subscribe=true`, handled by `maybe_subscribe_child`
            // below. do NOT re-add auto-subscribe here — see hosting-invariants
            // (invariants 1 & 2, anti-patterns table).

            // Emit routing event + telemetry — `report_result` (which
            // normally does both) doesn't run because the bypass
            // intercepted the Response. Without this, the router's
            // prediction model never receives GET success feedback.
            //
            // Prefer the timed `Success` variant so the router's
            // `response_start_time_estimator` and
            // `transfer_rate_estimator` receive observations. Fall back
            // to `SuccessUntimed` only when the reply was a loopback
            // Request-echo (`Terminal::LocalCompletion`) — there is no
            // wire round-trip to measure, so the captured per-attempt
            // timing reflects pure in-process latency and would poison
            // the response-time model with sub-millisecond samples
            // attributed to the selected target peer. The other paths
            // (InlineFound + Streaming) do measure real wire round-trip
            // time. Without timed Success on those paths the dashboard's
            // Response Time and Transfer Rate charts stay permanently
            // empty because those estimators are fed exclusively from
            // `RouteOutcome::Success`. The success flag tracks the
            // actual client-visible outcome (`host_result.is_ok()`), not
            // the wire-level reply — if the store re-query returned
            // nothing the client sees `OperationError` and telemetry
            // must agree.
            let contract_location = Location::from(&reply_key);
            let timed_outcome = if matches!(terminal, Terminal::LocalCompletion) {
                None
            } else {
                match (driver.request_sent_at, driver.response_received_at) {
                    (Some(sent), Some(received)) if received >= sent => {
                        Some(RouteOutcome::Success {
                            time_to_response_start: received.duration_since(sent),
                            payload_size,
                            payload_transfer_time: transfer_duration,
                        })
                    }
                    (Some(sent), Some(received)) => {
                        // `tokio::time::Instant` is monotonic, so this
                        // arm should be unreachable on real hardware.
                        // Logging instead of silently masking guards
                        // against a clock-source regression slipping in
                        // unnoticed.
                        tracing::warn!(
                            tx = %client_tx,
                            sent_at_elapsed_secs = sent.elapsed().as_secs_f64(),
                            received_at_elapsed_secs = received.elapsed().as_secs_f64(),
                            "get: received < sent on winning attempt; \
                             falling back to SuccessUntimed"
                        );
                        None
                    }
                    _ => None,
                }
            };
            let route_event = RouteEvent {
                peer: driver.current_target.clone(),
                contract_location,
                outcome: if host_result.is_ok() {
                    timed_outcome.unwrap_or(RouteOutcome::SuccessUntimed)
                } else {
                    RouteOutcome::Failure
                },
                op_type: Some(crate::node::network_status::OpType::Get),
            };
            // Router label (#5657): a delivered success is credited to the hop
            // the winning attempt was actually forwarded to, and ONLY when one
            // was recorded: a reply produced locally (a local completion, a
            // loopback relay serving its own copy) contacted no peer. A failed
            // delivery gets no router label here: a stream that never arrived
            // was labelled against its hop by `drive_get_with_assembly_retry`,
            // and a local store failure after an inline Found is not
            // the peer's doing.
            let hop_credit = match driver.recorder.mode() {
                LabelMode::Current if host_result.is_ok() => {
                    driver.terminal_hop.clone().map(|hop| RouteEvent {
                        peer: hop,
                        ..route_event.clone()
                    })
                }
                LabelMode::Current | LabelMode::Legacy => None,
            };
            // Telemetry, peer_health and topology get the pre-#5657 event
            // unchanged, against `current_target`, in both modes (and the
            // router too under the legacy switch).
            report_originator_route_outcome(
                op_manager,
                &client_tx,
                route_event,
                driver.recorder.mode(),
            )
            .await;
            if let Some(event) = hop_credit {
                op_manager
                    .ring
                    .record_route_event_router_only(event, RouteSource::Originator);
            }
            crate::node::network_status::record_op_result(
                crate::node::network_status::OpType::Get,
                host_result.is_ok(),
            );

            // Authoritative client-visible terminal event (issue: streaming
            // GETs emit no `get_success`). Captures streaming (> 64 KB)
            // successes the inline `register.rs` path misses because they
            // arrive as `ResponseStreaming`. `streamed` is true only for the
            // streaming terminal; `hop_count` is carried only by InlineFound.
            let streamed = matches!(terminal, Terminal::Streaming { .. });
            let hop_count = match &terminal {
                Terminal::InlineFound { hop_count, .. } => Some(*hop_count),
                Terminal::Streaming { .. }
                | Terminal::LocalCompletion
                | Terminal::InlineCodeHash { .. }
                | Terminal::StreamingCodeHash { .. } => None,
            };
            let outcome = done_terminal_outcome(host_result.is_ok());
            let is_sub_op = client_tx.is_sub_operation();
            let attempts = driver.requests_sent;
            // Streamed-transfer failure-isolation fields (Group B). Populated by
            // the assembly wrapper on both the streaming success and failure
            // paths; `None` on non-streaming terminals. `abort_cause` is `Some`
            // only when a streaming assembly actually failed.
            let stream_fragments_received = streaming_assembly.fragments_received;
            let stream_total_fragments = streaming_assembly.total_fragments;
            let stream_abort_cause = streaming_assembly.abort_cause;

            // For a BLOCKING subscribe hand-off the client result is not
            // delivered until `maybe_subscribe_child`'s inline await
            // completes, so emit the terminal event AFTER it — otherwise
            // `elapsed_ms` would exclude the subscribe wait the client
            // actually experiences, and a cancellation during that wait would
            // record a success for a response never delivered. The
            // non-blocking / no-subscribe hand-off returns immediately
            // (fire-and-forget spawn or no-op), so its emit stays BEFORE the
            // hand-off, unchanged. Exactly one of the two guarded emits runs.
            let blocking_hand_off = subscribe && blocking_subscribe;
            if !blocking_hand_off {
                emit_get_terminal_event(
                    op_manager,
                    client_tx,
                    instance_id,
                    Some(reply_key),
                    outcome,
                    streamed,
                    is_sub_op,
                    attempts,
                    hop_count,
                    stream_fragments_received,
                    stream_total_fragments,
                    stream_abort_cause,
                    None, // a terminal reply was received: not an exhaustion
                )
                .await;
            }

            // Explicit-subscribe hand-off. Mirrors PUT 3a's
            // `maybe_subscribe_child` — subscribe is never handled in
            // the terminal-result construction to avoid double-subscribe
            // (commit 494a3c69). This only runs when the client set
            // `subscribe=true`; it is now the ONLY subscribe path on GET
            // (piece E removed the AUTO_SUBSCRIBE_ON_GET fallback above —
            // a subscribe=false GET hosts under the demand gauge but does
            // not subscribe).
            maybe_subscribe_child(
                op_manager,
                client_tx,
                reply_key,
                subscribe,
                blocking_subscribe,
            )
            .await;

            if blocking_hand_off {
                emit_get_terminal_event(
                    op_manager,
                    client_tx,
                    instance_id,
                    Some(reply_key),
                    outcome,
                    streamed,
                    is_sub_op,
                    attempts,
                    hop_count,
                    stream_fragments_received,
                    stream_total_fragments,
                    stream_abort_cause,
                    None, // a terminal reply was received: not an exhaustion
                )
                .await;
            }

            Ok(DriverOutcome::Publish(host_result))
        }
        RetryLoopOutcome::Exhausted(cause) => {
            // Exhaustion after retry loop means every peer either responded
            // NotFound or the operation could not be forwarded at all
            // (e.g., isolated gateway with zero ring connections). Surface
            // as `ContractResponse::NotFound` so client integrations
            // (`fdev`, `apps/freenet-ping`, integration tests) can
            // distinguish "contract genuinely absent" from "operation
            // failed". Log the cause — silently discarding it made the
            // empty-ring bootstrap failure invisible (#4361).
            tracing::info!(
                tx = %client_tx,
                %instance_id,
                ring_connections = op_manager.ring.connection_manager.connection_count(),
                %cause,
                "GET client: retry loop exhausted — returning NotFound to client"
            );
            // Which peers were asked is DEBUG-only elsewhere; one rate-limited
            // INFO line makes a repeated fast NotFound diagnosable on a release
            // build. Sub-op GETs are not client-visible failures: skip them.
            if !client_tx.is_sub_operation() {
                super::first_hops_log::report_notfound_first_hops(
                    &super::first_hops_log::FirstHopsContext {
                        tx: client_tx,
                        instance_id,
                        own_loc: op_manager.ring.connection_manager.own_location().location(),
                        cause: &cause,
                    },
                    &driver.first_hops,
                );
            }
            // Terminal event for the previously-silent exhaustion path
            // (only a `tracing::info!` fired before). `not_found` vs
            // `timeout_exhausted` is distinguished by whether any reachable
            // peer answered NotFound (`driver.saw_not_found`).
            emit_get_terminal_event(
                op_manager,
                client_tx,
                instance_id,
                None,
                exhausted_terminal_outcome(driver.saw_not_found),
                false,
                client_tx.is_sub_operation(),
                driver.requests_sent,
                None,
                None, // no streaming header ever seen on the exhausted path
                None,
                None,
                driver.exhaustion_reason,
            )
            .await;
            // Dashboard op_stats GET counter (issue #4828). Exhaustion
            // delivered no state to the client, so it is a FAILED GET —
            // record it explicitly as such. Before #4828 this arm recorded
            // nothing, so a GET dead-end (the dominant production
            // `not_found` mode) incremented NEITHER `gets.0` nor `gets.1`
            // and the ops card showed an idle-looking node while every GET
            // failed.
            //
            // This must stay an explicit `false` rather than moving to a
            // `deliver_outcome` funnel the way PUT/UPDATE do: the arm
            // publishes `Ok(HostResponse::…NotFound)` so that clients can
            // distinguish "contract genuinely absent" from "operation
            // failed", which means a `matches!(Publish(Ok(_)))` classifier
            // would score a dead-end as a SUCCESS.
            crate::node::network_status::record_op_result(
                crate::node::network_status::OpType::Get,
                false,
            );
            Ok(DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
                freenet_stdlib::client_api::ContractResponse::NotFound { instance_id },
            ))))
        }
        RetryLoopOutcome::Unexpected => Err(OpError::UnexpectedOpState),
        RetryLoopOutcome::InfraError(err) => Err(err),
    }
}

// --- Retry-driver state and classification ---

/// A GET's retry fallback (`GetRetryDriver::advance`, once the driver's own
/// guesses have run out) re-asks a peer that has not answered NotFound only
/// while it has had fewer attempts than this, and excludes it from the first
/// hop once it has had this many (#5660). Two: a peer that failed once, which
/// may be a holder that has since recovered, gets a second chance, and a peer
/// that keeps stalling does not absorb the rest of the retry budget.
const FALLBACK_MAX_ASKS_PER_PEER: usize = 2;

struct GetRetryDriver<'a> {
    op_manager: &'a OpManager,
    instance_id: ContractInstanceId,
    htl: usize,
    tried: Vec<std::net::SocketAddr>,
    retries: usize,
    current_target: PeerKeyLocation,
    attempt_visited: VisitedPeers,
    /// Wall-clock at the start of the most recent `build_request` call.
    /// Paired with `response_received_at` (captured in `classify`) to
    /// feed `time_to_response_start` into the router's isotonic
    /// regression. The winning attempt's values are used. `tokio::time::Instant`
    /// is auto-paused in test builds with `start_paused(true)`, so
    /// simulation tests see virtual elapsed time rather than wall-clock —
    /// matches the rest of `crates/core/`'s timing primitives.
    request_sent_at: Option<tokio::time::Instant>,
    /// Wall-clock when `classify` last returned a `Terminal` outcome.
    /// Reset to `None` until a terminal arrives; non-terminal classify
    /// outcomes (Retry / Unexpected) leave it untouched and the next
    /// `build_request` overwrites `request_sent_at`.
    response_received_at: Option<tokio::time::Instant>,
    /// Set once any attempt classified a reply as a definitive
    /// `GetMsg::Response{NotFound}`. Used by the terminal-telemetry event
    /// to distinguish a genuine `not_found` (a reachable peer answered
    /// NotFound) from a `timeout_exhausted` (the budget was burned by
    /// timeouts / unroutable attempts) when the retry loop exhausts —
    /// the `RetryLoopOutcome::Exhausted` string does not carry that
    /// structural distinction.
    saw_not_found: bool,
    /// Count of GET requests actually SENT for this client op, incremented
    /// once per `build_request`. This is the `attempts` reported by the
    /// terminal-telemetry event — NOT `retries`, which `advance_to_next_peer`
    /// increments BEFORE its candidate lookup and so overcounts by one on
    /// exhaustion (a one-candidate/isolated search that sent a single
    /// request would otherwise report 2).
    requests_sent: usize,
    /// Set by `advance()` when `advance_to_next_peer` returns an
    /// exhaustion reason (#5252) — `None` until the retry loop actually
    /// exhausts, at which point it discriminates "ran out of retries"
    /// (`RetryBudget`) from "ran out of peers to ask"
    /// (`NoRoutingCandidates`) from "the ring handed back a peer with no
    /// wire address" (`AddresslessCandidate`, a local ring defect) for the
    /// terminal-telemetry event. This is the enumerated replacement for a
    /// `debug!` log line that never ran in a release build and was never
    /// wired to reach the telemetry collector.
    exhaustion_reason: Option<crate::tracing::GetExhaustionReason>,
    /// Labels every non-success attempt for the router (#5657). A client GET
    /// gets a live recorder; a sub-op GET gets
    /// [`RouteAttemptRecorder::disabled`] because sub-op GETs do not feed the
    /// router. Dropped with the driver, which settles any still-ambiguous
    /// `NotFound` attempts.
    recorder: RouteAttemptRecorder,
    /// The peer the most recent `Terminal` attempt was actually forwarded to,
    /// as recorded by the originator-loopback relay. `None` when the reply was
    /// produced locally. The only peer a terminal router label may credit or
    /// blame, and the address a streamed reply is claimed from.
    /// `current_target` is this driver's own guess, used for the claim only
    /// when no hop was recorded.
    terminal_hop: Option<PeerKeyLocation>,
    /// Every peer an attempt of this GET was actually forwarded to that
    /// answered `NotFound`. Handed to the loopback relay as first-hop
    /// exclusions (see `first_hop_exclusions`), so a retry starts from a
    /// different peer.
    not_found_hops: Vec<SocketAddr>,
    /// The last classified reply named a different contract than the one
    /// asked for; `retry_failure_label` consumes it. That hop is already in
    /// `not_found_hops` through `on_not_found_hop`, so retries skip it.
    last_reply_wrong_key: bool,
    /// Every peer an attempt of this GET was actually forwarded to, whatever
    /// the outcome, with the number of attempts forwarded to it. `advance`
    /// falls back on these when its own `tried` guesses run out. An attempt
    /// counts even when the relay's local dispatch to the hop had not returned
    /// by the deadline: such a hop is not blamed (#5657), but the count bounds
    /// how long the fallback keeps retrying, not what the peer did. A local
    /// infra retry (a callback dropped on this node) does not count.
    asked_hops: Vec<(SocketAddr, usize)>,
    /// Set by `advance` once its own guesses have run out, and never cleared.
    /// From then on `advance` chooses every attempt's first hop itself (see
    /// `fallback_target`), a peer that connects later included, and a hop
    /// given `FALLBACK_MAX_ASKS_PER_PEER` attempts is a first-hop exclusion
    /// too (see `first_hop_exclusions`).
    guesses_exhausted: bool,
    /// The first hop `advance` chose for the next attempt once the guesses ran
    /// out, handed to the loopback relay through `AttemptHopRegistry`.
    /// Cleared by every `advance`, so it applies to the attempt it was chosen
    /// for, and to that attempt's local infra retries.
    first_hop_pin: Option<SocketAddr>,
    /// Ask only the pinned first hop: `advance` exhausts instead of routing
    /// onward. For a fetch from one specific holder, where routing toward the
    /// key is known to find nothing (#5846, stranded-holder recovery).
    pinned_only: bool,
    /// Where each attempt of this GET was forwarded and how it ended, for the
    /// one rate-limited INFO line emitted when the search ends NotFound.
    first_hops: super::first_hops_log::FirstHopsLog,
}

/// Terminal value for the GET driver.
///
/// Carries the bytes needed to (a) store the contract in the local
/// executor via `PutQuery` — matching the side effect that the legacy
/// `process_message` Response{Found} branch performs at
/// `get.rs:2329` — and (b) build the client-facing
/// `HostResponse::GetResponse`.
#[derive(Debug)]
enum Terminal {
    /// Inline Response{Found}: state and optional contract arrived in
    /// the reply envelope; driver stores them locally via PutQuery.
    InlineFound {
        key: ContractKey,
        state: WrappedState,
        contract: Option<ContractContainer>,
        /// Forward-path hop count from the originating Request to the
        /// storer, as carried on the wire Response. Preserved across the
        /// relay bubble-up chain (relays do NOT increment on the return
        /// path). Used by tracing to populate `GetSuccess.hop_count`.
        hop_count: usize,
    },
    /// ResponseStreaming: the envelope references a stream_id whose
    /// bytes arrive separately via the orphan stream registry. The
    /// driver claims the stream, awaits assembly, and caches the
    /// assembled state + contract locally — mirroring what the
    /// legacy `process_message` streaming branch does at
    /// `get.rs:2721-3196`. `total_size` carries the wire-authoritative
    /// payload byte count from the streaming header so the driver
    /// doesn't have to re-query the store post-assembly (which would
    /// race a concurrent UPDATE for the same contract).
    Streaming {
        key: ContractKey,
        stream_id: StreamId,
        includes_contract: bool,
        total_size: u64,
    },
    /// Request-echo from `forward_pending_op_result_if_completed` —
    /// state was already in the local store (via the pre-send
    /// local-cache shortcut), so no new PutQuery is needed. The
    /// driver just resolves the key from the store.
    LocalCompletion,
    /// Inline code-hash-first GET response (#5707): state + params arrived
    /// inline without WASM bytes. Resolved locally via `ContractStore` or via
    /// a single-hop `GetMsg::FetchCode` before caching/forwarding.
    InlineCodeHash {
        key: ContractKey,
        state: WrappedState,
        params: Parameters<'static>,
        hop_count: usize,
    },
    /// Streaming code-hash-first GET response (#5707): state + params exceed
    /// `streaming_threshold` and arrive as `GetCodeHashStreamingPayload` without
    /// WASM bytes.
    StreamingCodeHash {
        key: ContractKey,
        stream_id: StreamId,
        total_size: u64,
        hop_count: usize,
    },
}

/// Classify a reply into a driver outcome. Extracted from the
/// `RetryDriver::classify` impl so it's reachable from unit tests.
///
/// `requested` is the contract the request was for. A `Found` or streaming
/// reply carrying any other key is a failed attempt (`Retry`), so the caller
/// advances to the next candidate and nothing is cached, forwarded or
/// credited under the reply's key. The second element is true when the
/// `Retry` is because of that key mismatch, so the client driver, sub-op
/// driver and relay label the attempt without comparing the key again.
fn classify_checked(
    requested: &ContractInstanceId,
    reply: NetMessage,
) -> (AttemptOutcome<Terminal>, bool) {
    match reply {
        NetMessage::V1(NetMessageV1::Get(
            GetMsg::Response {
                result: GetMsgResult::Found { key, .. },
                ..
            }
            | GetMsg::ResponseStreaming { key, .. }
            | GetMsg::ResponseCodeHash { key, .. }
            | GetMsg::ResponseCodeHashStreaming { key, .. },
        )) if !reply_key_matches_request(requested, &key) => {
            tracing::warn!(
                requested = %requested,
                reply_key = %key,
                "get: reply key differs from the requested key; treating as a failed attempt"
            );
            (AttemptOutcome::Retry, true)
        }
        other => (classify_matching_key(other), false),
    }
}

fn classify_matching_key(reply: NetMessage) -> AttemptOutcome<Terminal> {
    match reply {
        NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            result:
                GetMsgResult::Found {
                    key,
                    value:
                        StoreResponse {
                            state: Some(state),
                            contract,
                        },
                },
            hop_count,
            ..
        })) => AttemptOutcome::Terminal(Terminal::InlineFound {
            key,
            state,
            contract,
            hop_count,
        }),
        NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            result: GetMsgResult::Found { value, .. },
            ..
        })) => {
            tracing::warn!(?value, "get: Response{{Found}} arrived without state");
            AttemptOutcome::Unexpected
        }
        NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            result: GetMsgResult::NotFound,
            ..
        })) => AttemptOutcome::Retry,
        NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseStreaming {
            key,
            stream_id,
            includes_contract,
            total_size,
            ..
        })) => AttemptOutcome::Terminal(Terminal::Streaming {
            key,
            stream_id,
            includes_contract,
            total_size,
        }),
        NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHash {
            key,
            state,
            params,
            hop_count,
            ..
        })) => AttemptOutcome::Terminal(Terminal::InlineCodeHash {
            key,
            state,
            params,
            hop_count,
        }),
        NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHashStreaming {
            key,
            stream_id,
            total_size,
            hop_count,
            ..
        })) => AttemptOutcome::Terminal(Terminal::StreamingCodeHash {
            key,
            stream_id,
            total_size,
            hop_count,
        }),
        NetMessage::V1(NetMessageV1::Get(GetMsg::Request { .. })) => {
            AttemptOutcome::Terminal(Terminal::LocalCompletion)
        }
        // Explicit non-terminal `GetMsg` variants. These should never
        // reach the driver — the bypass at
        // `node.rs::handle_pure_network_message_v1` gates forwarding
        // on terminal variants only — so their arrival here
        // indicates a bug in the bypass gate.
        NetMessage::V1(NetMessageV1::Get(
            GetMsg::ForwardingAck { .. }
            | GetMsg::ResponseStreamingAck { .. }
            | GetMsg::FetchCode { .. }
            | GetMsg::CodeResponse { .. }
            | GetMsg::CodeResponseStreaming { .. },
        )) => AttemptOutcome::Unexpected,
        // Non-GET NetMessage variants (or any future `GetMsg` variant
        // added without updating this match) fall through to
        // Unexpected. If a new GetMsg variant is added, this arm must
        // be audited — this driver has explicit handling for every
        // variant above, and the bypass filter in node.rs must be
        // extended in lockstep.
        _ => AttemptOutcome::Unexpected,
    }
}

impl GetRetryDriver<'_> {
    /// Existence proof for this operation's routing labels (#5657): this
    /// node stored the terminal's state (`state_stored`), it came from a
    /// remote peer this operation contacted (a recorded hop), and it is for
    /// the requested contract.
    fn note_stored_state(&mut self, key: &ContractKey, state_stored: bool) {
        if state_stored
            && self.terminal_hop.is_some()
            && is_existence_proof(&self.instance_id, key, None)
        {
            self.recorder.contract_exists();
        }
    }
}

impl RetryDriver for GetRetryDriver<'_> {
    type Terminal = Terminal;

    fn new_attempt_tx(&mut self) -> Transaction {
        let tx = Transaction::new::<GetMsg>();
        self.attempt_visited = VisitedPeers::new(&tx);
        // Bootstrap fallback failover (#4361): the wire target for a
        // client GET is re-picked per attempt by the originator-loopback
        // relay, whose selection state is fresh each attempt. Without
        // carrying the client's tried set into the new attempt's visited
        // bloom, every retry would re-select the same first configured
        // gateway — the client-side advance's "next gateway" pick would
        // never reach the wire and multi-gateway failover would be
        // bookkeeping only. Carry `tried` minus the current target (which
        // IS this attempt's intended destination) so the relay's fallback
        // skips gateways that already failed and converges on the same
        // gateway the client driver selected. (Router labels use the hop the
        // loopback relay actually recorded, not `current_target`; see
        // `AttemptHopRegistry`.)
        //
        // The carried bloom travels the attempt's entire forward path, so
        // a failed gateway is excluded at every hop of that attempt, not
        // only at the loopback relay — bounded (empty-ring originators,
        // <= MAX_RETRIES attempts) and re-keyed each retry.
        //
        // Gated on the empty-ring case so normal-path retry routing
        // semantics are unchanged. The gate re-reads `connection_count()`
        // and can race ring promotion between attempts; both directions
        // degrade to a single wasted or spuriously-failed attempt (never
        // a loop or hang) — see the #4364 review for the trace.
        if self.op_manager.ring.connection_manager.connection_count() == 0 {
            carry_tried_into_visited(
                &mut self.attempt_visited,
                &self.tried,
                self.current_target.socket_addr(),
            );
        }
        // Retry diversity (#5660) deliberately does NOT use this bloom: it
        // travels the whole forward path, and a peer excluded here would be
        // unroutable at every hop. See `first_hop_exclusions`.
        tx
    }

    fn build_request(&mut self, attempt_tx: Transaction) -> NetMessage {
        // Capture send time per attempt. The winning attempt's timestamp
        // is read after the retry loop returns to compute
        // `time_to_response_start` for routing-prediction telemetry.
        self.request_sent_at = Some(tokio::time::Instant::now());
        // Count actual requests sent (once per attempt) for the terminal
        // event's `attempts` field — the accurate "requests sent" measure.
        self.requests_sent += 1;
        NetMessage::from(GetMsg::Request {
            id: attempt_tx,
            instance_id: self.instance_id,
            fetch_contract: true,
            htl: self.htl,
            visited: self.attempt_visited.clone(),
            subscribe: false,
        })
    }

    fn classify(&mut self, reply: NetMessage) -> AttemptOutcome<Terminal> {
        let (outcome, wrong_key) = classify_checked(&self.instance_id, reply);
        self.last_reply_wrong_key = wrong_key;
        if matches!(outcome, AttemptOutcome::Terminal(_)) {
            // Only capture on Terminal so non-terminal Retry/Unexpected
            // outcomes leave the field as None until a terminal arrives.
            self.response_received_at = Some(tokio::time::Instant::now());
        }
        // GET's sources of `AttemptOutcome::Retry` are a
        // `GetMsg::Response{NotFound}` and a reply for a different key (see
        // the free `classify` fn; a mismatched key is treated like a peer
        // that could not serve the request). Record it so the
        // terminal-telemetry event can report `not_found` vs
        // `timeout_exhausted` on exhaustion. If a future non-NotFound Retry
        // source is added to `classify`, this must be narrowed accordingly.
        if matches!(outcome, AttemptOutcome::Retry) {
            self.saw_not_found = true;
        }
        outcome
    }

    fn advance(&mut self) -> AdvanceOutcome {
        // A pin is chosen for one attempt: the one this call sets up.
        self.first_hop_pin = None;
        if self.pinned_only {
            // A pinned-only GET's budget is its one target, so its give-up is
            // reported as the retry budget being spent.
            self.exhaustion_reason = Some(crate::tracing::GetExhaustionReason::RetryBudget);
            return AdvanceOutcome::Exhausted;
        }
        let reason = match advance_to_next_peer(
            self.op_manager,
            &self.instance_id,
            &mut self.tried,
            &mut self.retries,
        ) {
            Ok((next_target, _next_addr)) if !self.guesses_exhausted => {
                self.current_target = next_target;
                return AdvanceOutcome::Next;
            }
            // After the guesses ran out an `Ok` is not taken as a plain guess.
            // Usually it is a peer that connected since: a never-asked peer
            // like any other, so `fallback_target` decides whether it gets
            // this attempt. On a ring that has emptied it is a configured
            // bootstrap gateway instead; `fallback_target` then finds no ring
            // candidate and the GET exhausts without trying it, spending this
            // retry. That needs the whole ring to disconnect after the guesses
            // ran out, a point where `main` had already given up.
            Ok(_) => crate::tracing::GetExhaustionReason::NoRoutingCandidates,
            Err(reason) => reason,
        };
        // `tried` holds this driver's own guesses, not the hops the loopback
        // relay actually asked, and after a timeout the two diverge: the relay
        // may re-ask the stalled peer while the guess moves on. So the guesses
        // can run out while a ring peer was never asked, or while a peer that
        // failed once could still answer. Guesses run out only once every ring
        // peer was guessed, which within the retry budget means a ring of three
        // peers or fewer. Rather than give up, spend the retry
        // `advance_to_next_peer` already counted on one of those peers, chosen
        // here and pinned rather than left to the relay's ranking.
        if matches!(
            reason,
            crate::tracing::GetExhaustionReason::NoRoutingCandidates
        ) {
            self.guesses_exhausted = true;
            if let Some((peer, addr)) = self.fallback_target() {
                self.current_target = peer;
                self.first_hop_pin = Some(addr);
                return AdvanceOutcome::Next;
            }
        }
        self.exhaustion_reason = Some(reason);
        AdvanceOutcome::Exhausted
    }

    fn attempt_recorder(&mut self) -> Option<&mut RouteAttemptRecorder> {
        Some(&mut self.recorder)
    }

    fn on_terminal_hop(&mut self, hop: Option<PeerKeyLocation>) {
        self.terminal_hop = hop;
    }

    fn on_not_found_hop(&mut self, hop: Option<&PeerKeyLocation>) {
        self.first_hops.mark_not_found();
        if let Some(addr) = hop.and_then(|h| h.socket_addr()) {
            if !self.not_found_hops.contains(&addr) {
                self.not_found_hops.push(addr);
            }
        }
    }

    fn retry_failure_label(&mut self) -> AttemptFailure {
        if std::mem::take(&mut self.last_reply_wrong_key) {
            AttemptFailure::WrongReply
        } else {
            AttemptFailure::NotFound
        }
    }

    fn on_attempt_hop(&mut self, hop: Option<&PeerKeyLocation>) {
        self.first_hops.record_attempt(hop);
        if let Some(addr) = hop.and_then(|h| h.socket_addr()) {
            match self.asked_hops.iter_mut().find(|(asked, _)| *asked == addr) {
                Some((_, asks)) => *asks += 1,
                None => self.asked_hops.push((addr, 1)),
            }
        }
    }

    // Retry diversity (#5660). The loopback relay picks each attempt's first
    // hop itself, so without this every retry re-picked the same best
    // candidate after it answered NotFound. Every NotFound hop is excluded,
    // `current_target` included: on a non-empty ring the client's pick never
    // reaches the wire, so exempting it would only let the relay re-ask a
    // peer that already answered NotFound. Timed-out hops are not excluded
    // until the driver's guesses have run out. From then on `advance` pins
    // each attempt's first hop, and a hop given `FALLBACK_MAX_ASKS_PER_PEER`
    // attempts is excluded too, so that if the pinned peer is no longer a
    // candidate when the relay picks, the relay's own pick still avoids a peer
    // that already had its attempts. Exclusions only ever apply to the
    // loopback relay's first-hop pick, and it ignores them if they cover every
    // candidate.
    fn first_hop_exclusions(&self) -> Vec<SocketAddr> {
        let mut exclusions = self.not_found_hops.clone();
        if self.guesses_exhausted {
            for (addr, asks) in &self.asked_hops {
                if *asks >= FALLBACK_MAX_ASKS_PER_PEER && !exclusions.contains(addr) {
                    exclusions.push(*addr);
                }
            }
        }
        exclusions
    }

    fn first_hop_pin(&self) -> Option<SocketAddr> {
        self.first_hop_pin
    }
}

impl GetRetryDriver<'_> {
    /// The peer the next attempt goes to once this driver's own guesses have
    /// run out (#5660), pinned for the loopback relay so the router's ranking
    /// cannot reorder it. Left to the router, a holder that timed out once
    /// could lose the attempt to a never-asked peer: below 50 routing events
    /// the router ranks every peer without history ahead of any peer with
    /// some, and a timeout label gives the holder history at once.
    ///
    /// The rule: every connected peer that failed once without answering
    /// NotFound (it timed out, or its connection dropped) gets its second
    /// attempt before any never-asked peer is tried, earliest-asked first,
    /// because that peer has had the longest to recover. Only then does a
    /// never-asked peer get an attempt. What that does and does not give:
    ///
    /// - a single holder that stalled once and has since recovered is re-asked
    ///   whenever no other peer that failed once was asked before it, whatever
    ///   the router's ranking;
    /// - with two peers that each failed once and one attempt left, the one
    ///   asked first gets it, even when the other is the holder (a known
    ///   limit, pinned by
    ///   `a_holder_loses_the_last_attempt_to_an_earlier_asked_once_failed_peer_known_limit`);
    /// - with two such peers and two attempts left, a never-asked peer, even
    ///   one that connected after the guesses ran out, goes unasked.
    ///
    /// With one attempt left and two candidates every rule loses some case,
    /// and none of these is a GET `main` completes: `main` gives up where this
    /// fallback starts.
    ///
    /// A peer that has had `FALLBACK_MAX_ASKS_PER_PEER` attempts is not chosen
    /// again, which bounds how long a node whose only ring peer stalls keeps
    /// retrying. A peer whose streamed reply then failed to assemble has had
    /// one attempt and did not answer NotFound, so a stream-assembly retry past
    /// this point can be pinned straight back to it (diversifying the #4345
    /// assembly retry is out of scope here). Either way the peer must pass
    /// `first_hop_candidate`, the check the relay makes before honouring the
    /// pin.
    fn fallback_target(&self) -> Option<(PeerKeyLocation, SocketAddr)> {
        let second_chance = self
            .asked_hops
            .iter()
            .filter(|(addr, asks)| {
                *asks < FALLBACK_MAX_ASKS_PER_PEER && !self.not_found_hops.contains(addr)
            })
            .find_map(|(addr, _)| {
                first_hop_candidate(self.op_manager, &self.instance_id, *addr)
                    .map(|peer| (peer, *addr))
            });
        second_chance.or_else(|| {
            let mut asked: Vec<SocketAddr> =
                self.asked_hops.iter().map(|(addr, _)| *addr).collect();
            asked.extend(self.op_manager.ring.connection_manager.get_own_addr());
            self.op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &self.instance_id,
                    asked.as_slice(),
                    1,
                )
                .into_iter()
                .next()
                .and_then(|peer| peer.socket_addr().map(|addr| (peer, addr)))
        })
    }
}

// --- Assembly-retry wrapper (#4345) ---

/// Outcome metadata for the streaming-assembly step of a GET.
#[derive(Default)]
struct AssemblyOutcome {
    /// Wall-clock duration of the successful claim + assemble +
    /// deserialize + local cache write, fed to the router's
    /// transfer-rate estimator. `None` when the terminal was not
    /// `Streaming` or when every assembly attempt failed. The
    /// composite measurement matches what the legacy
    /// `GetStats::record_transfer_end` captured at `get.rs:1542`.
    transfer_duration: Option<std::time::Duration>,
    /// Last assembly failure cause when assembly never succeeded.
    /// Threaded into the synthesized client error so the failure is
    /// diagnosable instead of the generic store-lookup message.
    error: Option<String>,
    /// Fragments received / expected on the last streaming attempt (success or
    /// failure), read from the stream handle and threaded into the terminal
    /// telemetry event so WHERE a large fetch died is legible. `None` when the
    /// terminal was not `Streaming`, or on the claim-timeout path (no handle).
    fragments_received: Option<u32>,
    total_fragments: Option<u32>,
    /// Classified cause of a streaming assembly failure; `None` on success.
    abort_cause: Option<StreamAbortCause>,
}

/// Fragment progress from a streaming GET assembly attempt (#4345 telemetry),
/// threaded into the terminal event on the SUCCESS path.
#[derive(Default, Clone, Copy, Debug)]
struct StreamProgress {
    fragments_received: Option<u32>,
    total_fragments: Option<u32>,
    /// This node stored the assembled state (`cache_contract_locally`'s
    /// result).
    state_stored: bool,
}

/// Structured streaming-assembly failure (#4345 telemetry). `message` is the
/// human-readable cause kept for the existing client-error synthesis
/// (`synthesized_get_error_cause`); `cause` + fragment counts feed the terminal
/// telemetry event so analysts can see WHERE a large fetch died.
#[derive(Debug)]
struct AssemblyFailure {
    message: String,
    cause: StreamAbortCause,
    /// Whether the failure is attributed to the peer the stream was claimed
    /// from; see [`stream_failure_is_peer_caused`].
    peer_caused: bool,
    fragments_received: Option<u32>,
    total_fragments: Option<u32>,
}

impl AssemblyFailure {
    /// `failure` as an [`AssemblyFailure`]: its terminal-event cause, and
    /// whether the hop is labelled for it.
    fn from_failure(
        failure: &StreamFailure,
        fragments_received: Option<u32>,
        total_fragments: Option<u32>,
    ) -> Self {
        let (message, cause) = match failure {
            StreamFailure::Claim(e) => (
                format!("claim_or_wait: {e}"),
                match e {
                    OrphanStreamError::Disconnected | OrphanStreamError::Refused => {
                        StreamAbortCause::Cancelled
                    }
                    OrphanStreamError::Timeout
                    | OrphanStreamError::WaiterCancelled
                    | OrphanStreamError::AlreadyClaimed => StreamAbortCause::ClaimTimeout,
                },
            ),
            StreamFailure::Assembly(e) => (
                format!("stream assembly: {e}"),
                match e {
                    StreamError::InactivityTimeout => StreamAbortCause::InactivityTimeout,
                    StreamError::Cancelled | StreamError::NotFound => StreamAbortCause::Cancelled,
                    StreamError::InvalidFragment { .. } => StreamAbortCause::PayloadInvalid,
                },
            ),
        };
        Self {
            message,
            cause,
            peer_caused: stream_failure_is_peer_caused(failure),
            fragments_received,
            total_fragments,
        }
    }
}

/// A failed stream claim or stream assembly.
#[derive(Clone, Debug)]
pub(crate) enum StreamFailure {
    Claim(OrphanStreamError),
    Assembly(StreamError),
}

/// Whether a failed stream claim or assembly is attributed to the peer the
/// stream was claimed from (#5657): the one classification the GET client
/// (claim and assembly), the GET relay's claim arm and the assembly test hook
/// share. The relay's failures after a successful claim (assembling for the
/// loopback delivery or for its own copy) label nothing, as before #5657.
///
/// Every assembly failure is attributed, as before #5657. A stream is
/// cancelled when the connection it arrives on closes, from either side, or
/// when the idle-stream sweep reclaims it, and a cancellation does not record
/// which, so it cannot be told apart from the sender going away. A claim that
/// timed out is attributed too. A claim waiter dropped on this node, and a
/// claim another task already owns, are not.
pub(crate) fn stream_failure_is_peer_caused(failure: &StreamFailure) -> bool {
    match failure {
        StreamFailure::Claim(
            OrphanStreamError::Timeout
            | OrphanStreamError::Refused
            | OrphanStreamError::Disconnected,
        ) => true,
        StreamFailure::Claim(
            OrphanStreamError::WaiterCancelled | OrphanStreamError::AlreadyClaimed,
        ) => false,
        StreamFailure::Assembly(
            StreamError::Cancelled
            | StreamError::NotFound
            | StreamError::InactivityTimeout
            | StreamError::InvalidFragment { .. },
        ) => true,
    }
}

/// Originator post-loop step for `Terminal::InlineCodeHash` and
/// `Terminal::StreamingCodeHash` (#5707).
enum CodeHashOriginatorStep {
    Done(RetryLoopOutcome<Terminal>),
    Retry,
}

/// Code-hash-first GET terminal passed to [`resolve_originator_code_hash`] so
/// the helper handles only the two code-hash variants without `unreachable!()`.
enum CodeHashTerminal {
    Inline {
        key: ContractKey,
        state: WrappedState,
        params: Parameters<'static>,
        hop_count: usize,
    },
    Streaming {
        key: ContractKey,
        stream_id: StreamId,
        total_size: u64,
    },
}

/// Resolve a code-hash-first GET terminal (`InlineCodeHash` or
/// `StreamingCodeHash`) on the originator path, preserving the exact #4345
/// retry-advance, peer-penalization, and `failed_header` invariants.
#[allow(clippy::too_many_arguments)]
async fn resolve_originator_code_hash(
    op_manager: &OpManager,
    driver: &mut GetRetryDriver<'_>,
    assembly: &mut AssemblyOutcome,
    failed_header: &mut Option<(ContractKey, StreamId, bool, u64)>,
    attempt_tx: &mut Transaction,
    emit_route_failure_on_retry: bool,
    cause: crate::ring::HostingCause,
    demand_origin: crate::ring::DemandOrigin,
    terminal: CodeHashTerminal,
) -> CodeHashOriginatorStep {
    let (key, fallback_stream_id, fallback_total_size) = match &terminal {
        CodeHashTerminal::Inline { key, state, .. } => {
            (*key, StreamId::next(), state.size() as u64)
        }
        CodeHashTerminal::Streaming {
            key,
            stream_id,
            total_size,
        } => (*key, *stream_id, *total_size),
    };

    let claim_from = driver
        .terminal_hop
        .as_ref()
        .and_then(|hop| hop.socket_addr())
        .or_else(|| driver.current_target.socket_addr());
    let Some(peer_addr) = claim_from else {
        tracing::warn!(
            %key,
            "get: no socket address for the responder; cannot resolve code-hash response"
        );
        *assembly = AssemblyOutcome {
            error: Some(
                "selected target has no socket address; cannot resolve code-hash response"
                    .to_string(),
            ),
            ..Default::default()
        };
        return CodeHashOriginatorStep::Done(RetryLoopOutcome::Done(Terminal::Streaming {
            key,
            stream_id: fallback_stream_id,
            includes_contract: true,
            total_size: fallback_total_size,
        }));
    };

    let lookup_priority = if matches!(cause, crate::ring::HostingCause::ClientGet) {
        crate::contract::Priority::ClientLocal
    } else {
        crate::contract::Priority::NetworkRelay
    };
    let stream_start = tokio::time::Instant::now();
    let resolved: Result<RetryLoopOutcome<Terminal>, AssemblyFailure> = match terminal {
        CodeHashTerminal::Inline {
            key,
            state,
            params,
            hop_count,
        } => resolve_code_hash_contract(op_manager, peer_addr, key, params, lookup_priority)
            .await
            .map(|contract| {
                *assembly = AssemblyOutcome::default();
                RetryLoopOutcome::Done(Terminal::InlineFound {
                    key,
                    state,
                    contract: Some(contract),
                    hop_count,
                })
            }),
        CodeHashTerminal::Streaming {
            key,
            stream_id,
            total_size,
        } => {
            async {
                let (payload, mut progress) = assemble_code_hash_stream_payload(
                    op_manager,
                    peer_addr,
                    stream_id,
                    key,
                    &driver.instance_id,
                )
                .await?;
                let contract = resolve_code_hash_contract(
                    op_manager,
                    peer_addr,
                    key,
                    payload.params,
                    lookup_priority,
                )
                .await?;
                let is_client_requester = matches!(cause, crate::ring::HostingCause::ClientGet);
                let cached = cache_contract_locally(
                    op_manager,
                    &driver.instance_id,
                    key,
                    payload.state,
                    Some(contract),
                    is_client_requester,
                    cause,
                    false,
                    demand_origin,
                )
                .await;
                progress.state_stored = cached.accepted_remote;
                driver.note_stored_state(&key, progress.state_stored);
                assembly.transfer_duration = Some(stream_start.elapsed());
                assembly.error = None;
                assembly.fragments_received = progress.fragments_received;
                assembly.total_fragments = progress.total_fragments;
                assembly.abort_cause = None;
                Ok(RetryLoopOutcome::Done(Terminal::Streaming {
                    key,
                    stream_id,
                    includes_contract: true,
                    total_size,
                }))
            }
            .await
        }
    };

    match resolved {
        Ok(done) => CodeHashOriginatorStep::Done(done),
        Err(e) => {
            // Capture the failing candidate and hop BEFORE `driver.advance()`
            // replaces `current_target` (#5657 / #4345).
            let failed_target = driver.current_target.clone();
            let failed_hop = driver
                .terminal_hop
                .clone()
                .filter(|hop| hop.socket_addr() == Some(peer_addr));
            driver.recorder.record_attempt(
                failed_hop.as_ref(),
                AttemptFailure::SendFailure,
                e.peer_caused,
            );
            assembly.fragments_received = e.fragments_received;
            assembly.total_fragments = e.total_fragments;
            assembly.abort_cause = Some(e.cause);
            match driver.advance() {
                AdvanceOutcome::Next => {
                    tracing::warn!(
                        %key,
                        error = %e.message,
                        retries = driver.retries,
                        "get: code-hash resolution failed; retrying the GET (#5707)"
                    );
                    if emit_route_failure_on_retry {
                        emit_get_route_failure(
                            op_manager,
                            *attempt_tx,
                            &failed_target,
                            &key,
                            driver.recorder.mode(),
                        )
                        .await;
                    }
                    #[cfg(any(test, feature = "testing"))]
                    {
                        assembly_fault_injection::ASSEMBLY_RETRY_COUNT
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        op_manager
                            .ring
                            .relay_code_hash_streams
                            .get_assembly_retries
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    assembly.error = Some(e.message);
                    *failed_header = Some((key, fallback_stream_id, true, fallback_total_size));
                    *attempt_tx = driver.new_attempt_tx();
                    CodeHashOriginatorStep::Retry
                }
                AdvanceOutcome::Exhausted => {
                    tracing::warn!(
                        %key,
                        error = %e.message,
                        "get: code-hash resolution failed and retry budget exhausted; state will not be cached locally"
                    );
                    assembly.error = Some(e.message);
                    CodeHashOriginatorStep::Done(RetryLoopOutcome::Done(Terminal::Streaming {
                        key,
                        stream_id: fallback_stream_id,
                        includes_contract: true,
                        total_size: fallback_total_size,
                    }))
                }
            }
        }
    }
}

/// Drive the shared GET retry loop, treating stream-assembly failure
/// as a retryable attempt failure (#4345).
///
/// The shared loop classifies the `ResponseStreaming` *header* as
/// terminal (`op_ctx.rs` pins the Terminal arm to return
/// synchronously), so stream assembly necessarily runs after the loop
/// returns. Before this wrapper existed, an assembly failure —
/// fragments lost on a lossy path, the sender aborting on cwnd-wait
/// timeout, a relay's pipe dying after the header was forwarded —
/// burned the whole GET: the driver logged a WARN, fell through to
/// the store re-query, and synthesized a client error with the
/// `MAX_RETRIES` budget untouched. One transport hiccup failed the op
/// even though other candidates could serve it. The relay driver
/// already treats header-without-stream as a retryable routing
/// failure (`drive_relay_get_inner`'s claim-failure `continue`); this
/// gives the originator the same semantics.
///
/// On assembly failure the wrapper advances the driver to the next
/// candidate (consuming the shared retry budget) and re-enters the
/// loop with a fresh attempt transaction — reusing the previous tx
/// would collide with the relay dedup gates (`active_relay_get_txs`)
/// while the failed attempt's relay chain is still draining.
///
/// Once a streaming header has been seen, exhaustion can never surface
/// as `Exhausted` (which callers map to a false `NotFound` for a
/// contract that provably exists). Both exhaustion shapes are covered:
/// the assembly-time `advance()` exhaustion keeps the original
/// `Done(Streaming)` outcome, and a wire exhaustion on a re-entered
/// loop (every remaining candidate NotFound / timeout) is converted
/// back to the remembered `Done(Streaming)` header. Either way the
/// client sees an operation error carrying the assembly cause.
async fn drive_get_with_assembly_retry(
    op_manager: &OpManager,
    first_tx: Transaction,
    op_label: &str,
    driver: &mut GetRetryDriver<'_>,
    emit_route_failure_on_retry: bool,
    // Hosting attribution for the streamed store this wrapper performs. Both the
    // client driver and the sub-op driver use this wrapper, so the caller names
    // itself. It also decides the store's `is_client_requester`: only
    // `ClientGet` marks local client access (#5846).
    cause: crate::ring::HostingCause,
    demand_origin: crate::ring::DemandOrigin,
) -> (RetryLoopOutcome<Terminal>, AssemblyOutcome) {
    let mut attempt_tx = first_tx;
    let mut assembly = AssemblyOutcome::default();
    // Streaming-header fields remembered across an assembly-failure
    // retry. A header proves the contract exists, so if the re-entered
    // loop then exhausts on the wire (every remaining candidate
    // NotFound / timeout), the exhaustion must NOT surface as a false
    // `NotFound` to the client — convert it back to the remembered
    // `Done(Streaming)` so the caller synthesizes an operation error
    // carrying the assembly cause. Pre-#4345 this state was
    // unreachable (assembly failure never re-entered the loop).
    let mut failed_header: Option<(ContractKey, StreamId, bool, u64)> = None;

    let outcome = loop {
        let result = drive_retry_loop(op_manager, attempt_tx, op_label, driver).await;

        let (key, stream_id, includes_contract, total_size) = match result {
            RetryLoopOutcome::Done(Terminal::Streaming {
                key,
                stream_id,
                includes_contract,
                total_size,
            }) => (key, stream_id, includes_contract, total_size),
            RetryLoopOutcome::Done(Terminal::InlineCodeHash {
                key,
                state,
                params,
                hop_count,
            }) => match resolve_originator_code_hash(
                op_manager,
                driver,
                &mut assembly,
                &mut failed_header,
                &mut attempt_tx,
                emit_route_failure_on_retry,
                cause,
                demand_origin,
                CodeHashTerminal::Inline {
                    key,
                    state,
                    params,
                    hop_count,
                },
            )
            .await
            {
                CodeHashOriginatorStep::Done(done) => break done,
                CodeHashOriginatorStep::Retry => continue,
            },
            RetryLoopOutcome::Done(Terminal::StreamingCodeHash {
                key,
                stream_id,
                total_size,
                ..
            }) => match resolve_originator_code_hash(
                op_manager,
                driver,
                &mut assembly,
                &mut failed_header,
                &mut attempt_tx,
                emit_route_failure_on_retry,
                cause,
                demand_origin,
                CodeHashTerminal::Streaming {
                    key,
                    stream_id,
                    total_size,
                },
            )
            .await
            {
                CodeHashOriginatorStep::Done(done) => break done,
                CodeHashOriginatorStep::Retry => continue,
            },
            other @ RetryLoopOutcome::Done(
                Terminal::InlineFound { .. } | Terminal::LocalCompletion,
            ) => {
                // A non-streaming terminal delivered the state inline,
                // so any earlier assembly failure is moot — clear the
                // remembered error or an unrelated store-lookup miss
                // (eviction race) would be mislabeled as an assembly
                // failure by the caller's error synthesis. A prior failed
                // streaming attempt may ALSO have set `fragments_received` /
                // `total_fragments` / `abort_cause`; leaving them set would make
                // the caller emit a `streamed=false` terminal event carrying
                // another attempt's fragment counts + abort cause. Reset the
                // whole outcome so no stale stream field survives.
                assembly = AssemblyOutcome::default();
                break other;
            }
            RetryLoopOutcome::Exhausted(cause) => {
                if let Some((key, stream_id, includes_contract, total_size)) = failed_header {
                    let prior = assembly.error.take().unwrap_or_default();
                    assembly.error = Some(format!(
                        "{prior}; retries after assembly failure exhausted: {cause}"
                    ));
                    // The remembered header's `response_received_at`
                    // belongs to the FIRST attempt, while
                    // `request_sent_at` was overwritten by the last
                    // (exhausted) attempt — the pair is incoherent, and
                    // leaving it set makes the caller's received<sent
                    // guard fire its "clock-source regression" WARN on
                    // every conversion. Clear both so the caller's
                    // timed-outcome capture falls through to None.
                    driver.request_sent_at = None;
                    driver.response_received_at = None;
                    break RetryLoopOutcome::Done(Terminal::Streaming {
                        key,
                        stream_id,
                        includes_contract,
                        total_size,
                    });
                }
                break RetryLoopOutcome::Exhausted(cause);
            }
            other @ (RetryLoopOutcome::Unexpected | RetryLoopOutcome::InfraError(_)) => {
                break other;
            }
        };
        let result = RetryLoopOutcome::Done(Terminal::Streaming {
            key,
            stream_id,
            includes_contract,
            total_size,
        });

        // Claim from the hop this attempt was actually forwarded to: relays
        // pipe the stream hop-by-hop, so the fragments arrive from that
        // adjacent peer. `current_target` is only this driver's guess, and
        // with retry diversity the loopback relay's pick often differs from
        // it, so a claim there would wait on a stream that is registered
        // under another address and fail the assembly. Delivery behaviour,
        // independent of the labelling kill switch. `current_target` is used
        // only when no hop was recorded.
        let claim_from = driver
            .terminal_hop
            .as_ref()
            .and_then(|hop| hop.socket_addr())
            .or_else(|| driver.current_target.socket_addr());
        let Some(peer_addr) = claim_from else {
            tracing::warn!(
                %key,
                %stream_id,
                "get: no socket address for the responder; \
                 cannot claim the response stream"
            );
            assembly = AssemblyOutcome {
                error: Some(
                    "selected target has no socket address; \
                     cannot claim the response stream"
                        .to_string(),
                ),
                ..Default::default()
            };
            break RetryLoopOutcome::Done(Terminal::Streaming {
                key,
                stream_id,
                includes_contract,
                total_size,
            });
        };

        let stream_start = tokio::time::Instant::now();
        match assemble_and_cache_stream(
            op_manager,
            peer_addr,
            stream_id,
            key,
            &driver.instance_id,
            includes_contract,
            cause,
            demand_origin,
        )
        .await
        {
            Ok(progress) => {
                driver.note_stored_state(&key, progress.state_stored);
                assembly.transfer_duration = Some(stream_start.elapsed());
                assembly.error = None;
                assembly.fragments_received = progress.fragments_received;
                assembly.total_fragments = progress.total_fragments;
                assembly.abort_cause = None;
                break RetryLoopOutcome::Done(Terminal::Streaming {
                    key,
                    stream_id,
                    includes_contract,
                    total_size,
                });
            }
            Err(e) => {
                // Penalize the candidate whose header never became a valid
                // stream; capture it BEFORE advance() replaces `current_target`.
                let failed_target = driver.current_target.clone();
                let failed_hop = driver
                    .terminal_hop
                    .clone()
                    .filter(|hop| hop.socket_addr() == Some(peer_addr));
                driver.recorder.record_attempt(
                    failed_hop.as_ref(),
                    AttemptFailure::SendFailure,
                    e.peer_caused,
                );
                assembly.fragments_received = e.fragments_received;
                assembly.total_fragments = e.total_fragments;
                assembly.abort_cause = Some(e.cause);
                match driver.advance() {
                    AdvanceOutcome::Next => {
                        tracing::warn!(
                            %key,
                            %stream_id,
                            error = %e.message,
                            retries = driver.retries,
                            "get: stream assembly failed; \
                             retrying the GET (#4345)"
                        );
                        if emit_route_failure_on_retry {
                            emit_get_route_failure(
                                op_manager,
                                attempt_tx,
                                &failed_target,
                                &key,
                                driver.recorder.mode(),
                            )
                            .await;
                        }
                        #[cfg(any(test, feature = "testing"))]
                        {
                            assembly_fault_injection::ASSEMBLY_RETRY_COUNT
                                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            op_manager
                                .ring
                                .relay_code_hash_streams
                                .get_assembly_retries
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        assembly.error = Some(e.message);
                        failed_header = Some((key, stream_id, includes_contract, total_size));
                        attempt_tx = driver.new_attempt_tx();
                        continue;
                    }
                    AdvanceOutcome::Exhausted => {
                        tracing::warn!(
                            %key,
                            %stream_id,
                            error = %e.message,
                            "get: stream assembly failed and retry budget \
                             exhausted — state will not be cached locally"
                        );
                        assembly.error = Some(e.message);
                        break result;
                    }
                }
            }
        }
    };

    (outcome, assembly)
}

/// The routing-failure observation for a candidate whose streaming header
/// never became a completed stream, against `current_target`, exactly as
/// before #5657 for telemetry, peer_health and topology. The router gets it
/// only under [`LabelMode::Legacy`]; see [`report_originator_route_outcome`].
async fn emit_get_route_failure(
    op_manager: &OpManager,
    tx: Transaction,
    peer: &PeerKeyLocation,
    key: &ContractKey,
    mode: LabelMode,
) {
    let route_event = RouteEvent {
        peer: peer.clone(),
        contract_location: Location::from(key),
        outcome: RouteOutcome::Failure,
        op_type: Some(crate::node::network_status::OpType::Get),
    };
    report_originator_route_outcome(op_manager, &tx, route_event, mode).await;
}

/// Test-only fault injection for `assemble_and_cache_stream` (#4345).
///
/// Keyed by `ContractKey` so concurrently-running tests in the same
/// process cannot consume each other's injection budget. A test arms
/// `n` failures for its own (unique) contract key; the first `n`
/// assembly attempts for that key fail with a synthetic error,
/// exercising the driver's assembly-retry path deterministically.
#[cfg(any(test, feature = "testing"))]
pub mod assembly_fault_injection {
    use freenet_stdlib::prelude::ContractKey;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Mutex, OnceLock};

    /// Lifetime count of assembly-failure retries actually taken by
    /// GET drivers (incremented when the driver advances to the next
    /// candidate after an assembly failure). Tests snapshot
    /// before/after to prove the retry path genuinely fired.
    pub static ASSEMBLY_RETRY_COUNT: AtomicUsize = AtomicUsize::new(0);

    type Budget = (usize, super::StreamFailure);

    fn budgets() -> &'static Mutex<HashMap<ContractKey, Budget>> {
        static BUDGETS: OnceLock<Mutex<HashMap<ContractKey, Budget>>> = OnceLock::new();
        BUDGETS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Arm `n` injected assembly failures for `key`, as claim timeouts.
    pub fn inject_failures(key: ContractKey, n: usize) {
        inject_stream_failures(
            key,
            n,
            super::StreamFailure::Claim(
                crate::operations::orphan_streams::OrphanStreamError::Timeout,
            ),
        );
    }

    /// Arm `n` injected `failure`s for `key`. They are classified exactly
    /// like real ones (`stream_failure_is_peer_caused`).
    pub(crate) fn inject_stream_failures(
        key: ContractKey,
        n: usize,
        failure: super::StreamFailure,
    ) {
        budgets()
            .lock()
            .expect("poisoned")
            .insert(key, (n, failure));
    }

    /// Consume one injected failure for `key`, if armed.
    pub(crate) fn consume(key: &ContractKey) -> Option<super::StreamFailure> {
        let mut map = budgets().lock().expect("poisoned");
        match map.get_mut(key) {
            Some((n, failure)) if *n > 0 => {
                let failure = failure.clone();
                *n -= 1;
                if *n == 0 {
                    map.remove(key);
                }
                Some(failure)
            }
            _ => None,
        }
    }
}

// --- Host-response construction ---

/// Query the local contract store for `(state, contract)` and package
/// a client-facing `HostResponse::ContractResponse::GetResponse`.
///
/// If the local store doesn't have the state (which should not happen
/// on the happy path — `process_message` stores before the terminal
/// reply fires), synthesize an operation error matching the shape
/// `to_host_result` produces on NotFound.
///
/// `assembly_error` carries the last stream-assembly failure cause when
/// the streaming path exhausted its retry budget without ever caching
/// the state (#4345). It makes the synthesized client error diagnostic
/// — "stream assembly failed: …" — instead of the generic store-lookup
/// message that conflates assembly failures with eviction races.
async fn build_host_response(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    return_contract_code: bool,
    assembly_error: Option<&str>,
) -> HostResult {
    let lookup = op_manager
        .notify_contract_handler(ContractHandlerEvent::GetQuery {
            instance_id: *instance_id,
            return_contract_code,
        })
        .await;

    match lookup {
        Ok(ContractHandlerEvent::GetResponse {
            key: Some(resolved_key),
            response:
                Ok(StoreResponse {
                    state: Some(state),
                    contract,
                }),
        }) => {
            // Strip contract code if client didn't ask for it. The
            // node always pulls WASM for local caching/validation,
            // but the client-facing payload obeys their flag.
            let client_contract = if return_contract_code { contract } else { None };
            Ok(HostResponse::ContractResponse(
                ContractResponse::GetResponse {
                    key: resolved_key,
                    contract: client_contract,
                    state,
                },
            ))
        }
        _ => {
            let cause = synthesized_get_error_cause(instance_id, assembly_error);
            tracing::warn!(
                contract = %instance_id,
                %cause,
                "get: terminal reply classified success but local \
                 store lookup returned no state; synthesizing client error"
            );
            Err(ErrorKind::OperationError {
                cause: cause.into(),
            }
            .into())
        }
    }
}

/// Fallback `ContractKey` for telemetry when we have neither a
/// remote-reply key nor a store-resolved key. Zero code-hash is the
/// documented sentinel — routing telemetry only needs a `Location`
/// derived from the instance_id, which is preserved here.
fn synthetic_key(instance_id: &ContractInstanceId) -> ContractKey {
    ContractKey::from_id_and_code(*instance_id, CodeHash::new([0u8; 32]))
}

/// What `cache_contract_locally` established. Two facts that must not be
/// merged into one boolean: whether this node accepted STATE FROM THE REPLY
/// (the only thing that says anything about a remote peer), and whether this
/// node has a copy it can serve (which may be an older local copy).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct CacheOutcome {
    /// The reply's state matched the stored copy or the executor accepted it.
    /// Only this may feed a routing existence proof.
    accepted_remote: bool,
    /// Current-or-older state is held locally after the call: the reply was
    /// accepted, or an already hosted copy answered the read. Gates what needs
    /// state on this node, such as registering a downstream subscriber.
    local_copy: bool,
}

/// Count a GET reply that names a different contract than the one requested.
/// The peer sets the rate, so log the 1st, 2nd, 4th, 8th, ... occurrence only.
fn note_reply_not_for_request() {
    static SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seen = SEEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if seen.is_power_of_two() {
        tracing::warn!(
            seen,
            "get: reply does not match the requested contract; not hosting it \
             (logged at doubling counts)"
        );
    }
}

/// Store the fetched contract state in the local executor and run
/// the originator-side hosting side effects. Mirrors the legacy
/// `process_message` Response{Found} branch at `get.rs:2218-2450`.
///
/// Returns a [`CacheOutcome`]. `local_copy` is `true` when this node holds the contract's current state after the
/// call (`state_matches || put_persisted`, or an already hosted copy answered
/// the read), and `false` for a reply that names another contract — D-CACHE-RET (step 10 §1a). Relay
/// callers gate downstream-subscriber registration on this so a peer registers
/// demand only after it actually holds state; registering after state makes the
/// phantom (`contract_in_use && !contract_state_present`) unrepresentable.
///
/// 1. **Idempotency short-circuit (issue #2018)** — re-query the
///    local store first. If the existing bytes match the incoming
///    state, skip `PutQuery` entirely so contracts that enforce
///    identical-state rejection in `update_state()` aren't invoked
///    redundantly.
/// 2. **Hosting refresh** — `record_get_access` and interest-manager
///    eviction cleanup run when the state is held after this call
///    (state-matches short-circuit or an accepted write), and also for a
///    contract this node ALREADY hosts when the executor rejected the
///    incoming state: the read is real demand, charged at the held copy's
///    size. A contract not already hosted is not hosted off a rejected reply.
///    A reply naming another contract, or code that does not match its
///    key, is dropped before anything else.
/// 3. **`mark_local_client_access` gated on `is_client_requester`** —
///    the sticky flag that moves the contract into the
///    `contracts_needing_renewal()` set (see `ring/hosting.rs:889`) must
///    only fire when THIS node is the client-originating requester.
///    Relay peers that merely cache a forwarded Found MUST NOT set it,
///    or they permanently pay subscription-renewal cost for contracts
///    no client on this node ever asked for. Legacy mirror:
///    `get.rs:2260-2262, :2353-2355, :3056-3058`
///    all gate the call on `is_original_requester =
///    upstream_addr.is_none()`.
/// 4. **Newly-hosted announcement** — runs through
///    `operations::complete_host_formation` when this access newly hosts
///    the contract with its state held locally, whether persisted now or
///    already on disk with its code, and it is still hosted (`forms_host`,
///    #5780). NOT gated on
///    `is_client_requester`; legacy announces on any first-time relay
///    cache too (`get.rs:2278, 2370`).
///
/// `cause` names WHY this store may begin hosting (client GET, relay transit,
/// or a sub-op fetch). Here it is telemetry only, threaded from the call site
/// because only the call site knows which driver it is (the streamed path
/// derives `is_client_requester` from it; see `assemble_and_cache_stream`).
// NAMING LANDMINE: "cache"/"store" here means HOSTING, not a lesser cache tier. A
// peer stores a contract because a GET routed through it, and a routed GET is a
// demand signal, so the peer HOSTS the contract (WASM+state, kept fresh in the
// update mesh) until LRU eviction. There is no cache tier. Slated to be renamed
// hosting-* AFTER 0.2.94. See .claude/rules/hosting-invariants.md + epic #4642.
#[allow(clippy::too_many_arguments)]
async fn cache_contract_locally(
    op_manager: &OpManager,
    requested: &ContractInstanceId,
    key: ContractKey,
    state: WrappedState,
    contract: Option<ContractContainer>,
    is_client_requester: bool,
    cause: crate::ring::HostingCause,
    for_subscription: bool,
    demand_origin: crate::ring::DemandOrigin,
) -> CacheOutcome {
    // EXPERIMENT-ONLY (findability_probe): suppress RELAY-path GET-return caching
    // so the seeded copy cannot self-scatter along successful GET return paths
    // (the confound that invalidated an earlier lone-holder run). The client
    // requester's own final store (is_client_requester=true) is KEPT so find-rate
    // stays measurable — it lands at the requester (a GET origin, never on another
    // requester's key-ward path) so it cannot confound routing. NOT for ship.
    #[cfg(any(test, feature = "testing"))]
    if !is_client_requester && crate::operations::findability_probe::scatter_disabled() {
        // Experiment suppressed the relay-path store, so no state was cached
        // here — report not-present so a caller gating registration on the
        // return value does not register a downstream against uncached state.
        return CacheOutcome::default();
    }
    // A reply for some other contract, or one whose code does not belong to
    // the key it names, is not this GET's answer: nothing about it reaches the
    // hosting cache. The code hash is compared as well as the instance id,
    // because key equality ignores the hash.
    if key.id() != requested
        || contract.as_ref().is_some_and(|code| {
            let derived = code.key();
            derived.id() != key.id() || derived.code_hash() != key.code_hash()
        })
    {
        note_reply_not_for_request();
        return CacheOutcome::default();
    }
    let reply_state_size = state.size() as u64;

    // (1) Idempotency short-circuit: re-query the local store FIRST.
    // Comparing bytes against the incoming state avoids re-invoking
    // `update_state()` in contracts that reject identical updates
    // (regression guard for issue #2018 / PR #2018).
    let local_state = op_manager
        .notify_contract_handler(ContractHandlerEvent::GetQuery {
            instance_id: *key.id(),
            return_contract_code: false,
        })
        .await;
    let state_matches = matches!(
        &local_state,
        Ok(ContractHandlerEvent::GetResponse {
            response: Ok(StoreResponse {
                state: Some(local),
                ..
            }),
            ..
        }) if local.as_ref() == state.as_ref(),
    );

    let admission_policy = if is_client_requester
        || for_subscription
        || matches!(cause, crate::ring::HostingCause::SubOpGet)
        || op_manager.ring.contract_in_use(&key)
    {
        crate::ring::AdmissionPolicy::Unconditional
    } else {
        crate::ring::AdmissionPolicy::Offer
    };

    // For passive transit-GET offers, decline before running PutQuery when the
    // hosting cache cannot admit without displacing subscribed incumbents
    // (#4735, #6636). Avoids wasted WASM validation and disk writes; the
    // upstream requester was already served. Gate on `contract.is_some()` so a
    // code-less reply (which cannot be cached anyway, #2306) does not inflate
    // `offer_declined_total`.
    if admission_policy == crate::ring::AdmissionPolicy::Offer
        && !state_matches
        && contract.is_some()
        && !op_manager.ring.is_hosting_contract(&key)
        && !op_manager.ring.would_admit_offer(&key, reply_state_size)
    {
        op_manager.ring.record_offer_declined();
        tracing::debug!(
            %key,
            size_bytes = reply_state_size,
            "get: declining passive transit-GET hosting offer (insufficient unsubscribed headroom)"
        );
        return CacheOutcome::default();
    }

    // (2) Decide whether PutQuery must run. If local state already
    // matches or we lack the contract code (issue #2306), skip the
    // PutQuery; step (3) decides what hosting side effects still run.
    let pre_write_gen = op_manager.ring.state_generation(&key);
    let (put_persisted, put_state_changed) = if state_matches {
        tracing::debug!(
            %key,
            "get: local state matches, skipping redundant PutQuery"
        );
        (false, false)
    } else if let Some(contract_code) = contract {
        match op_manager
            .notify_contract_handler(ContractHandlerEvent::PutQuery {
                key,
                state,
                related_contracts: RelatedContracts::default(),
                contract: Some(contract_code),
                origin: crate::contract::PutOrigin::GetCacheWrite,
            })
            .await
        {
            Ok(ContractHandlerEvent::PutResponse {
                new_value: Ok(_),
                state_changed,
            }) => (true, state_changed),
            Ok(ContractHandlerEvent::PutResponse {
                new_value: Err(err),
                ..
            }) => {
                tracing::warn!(
                    %key,
                    %err,
                    "get: PutQuery rejected by executor"
                );
                (false, false)
            }
            Ok(other) => {
                tracing::warn!(
                    %key,
                    ?other,
                    "get: PutQuery returned unexpected event"
                );
                (false, false)
            }
            Err(err) => {
                tracing::warn!(
                    %key,
                    %err,
                    "get: PutQuery failed"
                );
                (false, false)
            }
        }
    } else {
        // No contract code + state differs — we can't cache (issue #2306).
        // Nothing is held, so the hosting side effects below are skipped too.
        tracing::debug!(
            %key,
            "get: skipping local cache — contract code missing"
        );
        (false, false)
    };

    // (3) A contract this node does not hold only starts hosting if the reply
    // was accepted (it already matched, or the executor took it). A reply the
    // executor rejected, or one we cannot store for lack of contract code, does
    // not make a new hosted contract. A contract this node already hosts keeps
    // its read-recency refresh either way: the read is real demand, and the
    // size charged is that of the copy held, not of the rejected reply.
    let accepted = state_matches || put_persisted;
    // The key the store holds the contract under, when the store has it. The
    // executor verified it, unlike a key named by a code-less reply.
    let stored_key = match &local_state {
        Ok(ContractHandlerEvent::GetResponse {
            key: Some(stored_key),
            ..
        }) => Some(*stored_key),
        _ => None,
    };
    let held_size = match &local_state {
        Ok(ContractHandlerEvent::GetResponse {
            response: Ok(StoreResponse {
                state: Some(local), ..
            }),
            ..
        }) => Some(local.size() as u64),
        _ => None,
    };
    let held = match (stored_key, held_size) {
        (Some(stored_key), Some(size))
            if !accepted && op_manager.ring.is_hosting_contract(&stored_key) =>
        {
            Some((stored_key, size))
        }
        _ => None,
    };
    if !accepted && held.is_none() {
        return CacheOutcome::default();
    }
    let (key, state_size) = match (held, stored_key) {
        (Some((stored_key, stored_size)), _) => (stored_key, stored_size),
        // Identical bytes already in the store: host under the stored key, not
        // the one a code-less reply names.
        (None, Some(stored_key)) if state_matches => (stored_key, reply_state_size),
        _ => (key, reply_state_size),
    };
    let admit = crate::operations::admit_hosted_contract(
        op_manager,
        key,
        state_size,
        crate::ring::AccessType::Get,
        cause,
        demand_origin,
        admission_policy,
        is_client_requester,
        put_persisted,
        state_matches,
        matches!(cause, crate::ring::HostingCause::TransitGet),
    )
    .await;
    if !admit.admitted {
        // Concurrent race after `would_admit_offer`: only reclaim when this
        // PutQuery actually mutated state (`put_state_changed`), targeting
        // `pre_write_gen + 1`. If `state_changed` was false, `state_generation`
        // did not advance, so reclaiming `pre_write_gen + 1` could delete a
        // concurrent writer's fresh state.
        if put_persisted && put_state_changed {
            let expected_gen = pre_write_gen.saturating_add(1);
            crate::operations::reclaim_evicted_contract(op_manager, key, expected_gen);
        }
        return CacheOutcome {
            accepted_remote: accepted,
            local_copy: false,
        };
    }

    // D-CACHE-RET: current state is held locally iff it already matched, we
    // just persisted it, or an already hosted copy answered the read. Relay
    // callers gate register_downstream_subscriber on this (register-after-state,
    // step 10 §1a).
    CacheOutcome {
        accepted_remote: accepted,
        local_copy: accepted || held.is_some(),
    }
}

/// Await `phase`, calling `on_tick` at once and then once a second while
/// it is still pending. Used to keep a client GET's shutdown-drain
/// deadline (#5838) just ahead of a stream phase for exactly as long as
/// the phase is alive.
async fn await_with_ticks<T>(
    phase: impl std::future::Future<Output = T>,
    mut on_tick: impl FnMut(),
) -> T {
    tokio::pin!(phase);
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            result = &mut phase => return result,
            _ = tick.tick() => on_tick(),
        }
    }
}

/// Drain window refreshed each second while a stream phase is pending
/// (one tick of spacing plus slack; `note_client_op_progress` adds its
/// own throttle slack), so the deadline lapses within about 3 s of the
/// phase ending.
const PENDING_PHASE_DRAIN_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

/// Await a GET stream `claim`, keeping a client GET's shutdown drain
/// waiting for it only while the claim is still waiting (#5838). The
/// claim's own bound is `STREAM_CLAIM_TIMEOUT`; once it resolves, the
/// extension lapses within [`PENDING_PHASE_DRAIN_WINDOW`], so a stream
/// that then stalls is not held for. A no-op on the sub-op path, which
/// has no client-op scope.
async fn claim_noting_progress<T>(claim: impl std::future::Future<Output = T>) -> T {
    await_with_ticks(claim, || {
        crate::node::note_client_op_progress(PENDING_PHASE_DRAIN_WINDOW)
    })
    .await
}

/// Await a stream's `assembly`, noting client-op progress (#5838) when it
/// starts and whenever `received_fragments` has grown since the last
/// check (once a second), with the stream's own stall window
/// (`fragment_gap`, `StreamHandle::fragment_gap_limit`: 5 s on the UDP
/// transport, the source path's gap on a QUIC path) plus the check
/// spacing, and with the tail window when assembly succeeds. The
/// shutdown drain then keeps waiting for a client GET whose body is
/// streaming in, and stops soon after the stream stalls. A no-op on the
/// sub-op path, which has no client-op scope.
async fn assemble_noting_progress<T, E>(
    assembly: impl std::future::Future<Output = Result<T, E>>,
    received_fragments: impl Fn() -> usize,
    fragment_gap: std::time::Duration,
) -> Result<T, E> {
    // The stream's own stall rule, plus the one-second spacing of the
    // checks below.
    let fragment_window = fragment_gap + std::time::Duration::from_secs(1);
    let mut seen: Option<usize> = None;
    let result = await_with_ticks(assembly, || {
        let received = received_fragments();
        if seen.is_none_or(|seen| received > seen) {
            seen = Some(received);
            crate::node::note_client_op_progress(fragment_window);
        }
    })
    .await;
    if result.is_ok() {
        crate::node::note_client_op_phase_end();
    }
    result
}

/// Claim an orphan stream, await assembly, deserialize the payload,
/// and cache the contract state locally.
///
/// Mirrors the originator-side streaming branch of the legacy
/// `process_message` at `get.rs:2721-3196`. The driver is the only
/// place this can run for driver GETs because the bypass at
/// `node.rs::handle_pure_network_message_v1` forwards the
/// `ResponseStreaming` envelope to the driver before
/// `handle_op_request` — `process_message` never executes on the
/// originator for driver ops (`load_or_init` would return
/// `OpNotPresent`).
///
/// `peer_addr` is the sender's transport address — we use
/// `driver.current_target.socket_addr()`. Multi-hop streamed GET IS now
/// supported: relays fork+pipe the stream and re-key it with a fresh
/// outbound `stream_id` per hop (#4307), so the originator always claims
/// the stream keyed by its `current_target` (the immediate next hop),
/// regardless of how many relays the response traversed. See #3883.
#[allow(clippy::too_many_arguments)]
async fn assemble_and_cache_stream(
    op_manager: &OpManager,
    peer_addr: std::net::SocketAddr,
    stream_id: StreamId,
    expected_key: ContractKey,
    // The instance id this GET asked for. `expected_key` comes from the
    // replying peer's header, so it cannot be the reference for what was
    // requested.
    requested: &ContractInstanceId,
    includes_contract: bool,
    // Hosting attribution for the store below; see `cache_contract_locally`.
    cause: crate::ring::HostingCause,
    demand_origin: crate::ring::DemandOrigin,
) -> Result<StreamProgress, AssemblyFailure> {
    if expected_key.id() != requested {
        note_reply_not_for_request();
        return Err(AssemblyFailure {
            message: format!(
                "stream header is for {expected_key}, which is not the requested contract {requested}"
            ),
            cause: StreamAbortCause::PayloadInvalid,
            peer_caused: true,
            fragments_received: None,
            total_fragments: None,
        });
    }

    // Test-only deterministic fault injection (#4345). Returning before
    // the claim mirrors the production claim-timeout failure (the inbound
    // stream is left orphaned for GC), so the retry path is exercised
    // end-to-end. The armed failure (a claim timeout unless a test chose
    // another) goes through the same classification as a real one.
    #[cfg(any(test, feature = "testing"))]
    if let Some(failure) = assembly_fault_injection::consume(&expected_key) {
        let injected = AssemblyFailure::from_failure(&failure, None, None);
        return Err(AssemblyFailure {
            message: format!(
                "injected stream assembly failure (assembly_fault_injection test hook): {}",
                injected.message
            ),
            ..injected
        });
    }

    let handle = match claim_noting_progress(op_manager.orphan_stream_registry().claim_or_wait(
        peer_addr,
        stream_id,
        STREAM_CLAIM_TIMEOUT,
    ))
    .await
    {
        Ok(h) => h,
        Err(OrphanStreamError::AlreadyClaimed) => {
            tracing::debug!(
                %peer_addr,
                %stream_id,
                "stream already claimed (dedup)"
            );
            return Ok(StreamProgress::default());
        }
        Err(e) => {
            // Only record claim-timeout when the claim actually timed out
            // (matching the relay/code-fetch claim sites); fast-fail Refused
            // and Disconnected aborts are not claim timeouts.
            if matches!(e, OrphanStreamError::Timeout) {
                crate::node::network_status::record_stream_recv_abort_claim_timeout();
            }
            return Err(AssemblyFailure::from_failure(
                &StreamFailure::Claim(e),
                None,
                None,
            ));
        }
    };

    // Publish fragment growth so the HTTP gateway can keep a web-contract
    // request waiting while this stream is still arriving (#6639).
    let progress = crate::util::get_progress::AssemblyProgress::for_current_scope();
    let bytes = match assemble_noting_progress(
        handle.assemble(),
        || {
            let received = handle.received_fragments();
            if let Some(progress) = &progress {
                progress.observe(received);
            }
            received
        },
        handle.fragment_gap_limit(),
    )
    .await
    {
        Ok(b) => b,
        Err(e) => {
            // Read fragment counts BEFORE building the error (the WHERE
            // signal). The inactivity / cancelled AGGREGATE counters are
            // recorded by the transport `StreamHandle::assemble` site itself
            // (which also covers relay receive paths), so they are NOT
            // re-recorded here — only the per-op terminal-event cause is
            // classified from the `StreamError` variant.
            let fragments_received = Some(handle.received_fragments() as u32);
            let total_fragments = Some(handle.total_fragments() as u32);
            handle.cancel();
            return Err(AssemblyFailure::from_failure(
                &StreamFailure::Assembly(e),
                fragments_received,
                total_fragments,
            ));
        }
    };

    // Assembly succeeded: every expected fragment is present.
    let fragments_received = Some(handle.received_fragments() as u32);
    let total_fragments = Some(handle.total_fragments() as u32);

    let payload: GetStreamingPayload = match bincode::deserialize(&bytes) {
        Ok(p) => p,
        Err(e) => {
            crate::node::network_status::record_stream_recv_abort_deserialize(
                fragments_received,
                total_fragments,
            );
            return Err(AssemblyFailure {
                message: format!("deserialize: {e}"),
                cause: StreamAbortCause::Deserialize,
                peer_caused: true,
                fragments_received,
                total_fragments,
            });
        }
    };

    if payload.key != expected_key {
        crate::node::network_status::record_stream_recv_abort_deserialize(
            fragments_received,
            total_fragments,
        );
        return Err(AssemblyFailure {
            message: format!(
                "stream key mismatch: expected {expected_key}, got {}",
                payload.key
            ),
            cause: StreamAbortCause::PayloadInvalid,
            peer_caused: true,
            fragments_received,
            total_fragments,
        });
    }

    let Some(state) = payload.value.state else {
        crate::node::network_status::record_stream_recv_abort_deserialize(
            fragments_received,
            total_fragments,
        );
        return Err(AssemblyFailure {
            message: "stream payload has no state".into(),
            cause: StreamAbortCause::PayloadInvalid,
            peer_caused: true,
            fragments_received,
            total_fragments,
        });
    };

    let contract = if includes_contract {
        payload.value.contract
    } else {
        None
    };

    // This helper runs on the originator side. The relay driver also claims
    // streams now (the `Terminal::Streaming` arm, #4307), but it uses its own
    // inline assemble+cache with `local_client_access = false`. The originator
    // is the client requester for a client GET, so the sticky
    // `local_client_access` flag applies there; a sub-op GET (auto-fetch, a
    // subscribe's body fetch, the stranded-holder recovery) has no client, and
    // marking it would make every large fetch look like local demand: renewed
    // and kept from cost eviction for no one (#5846). Its inline path already
    // passes `false`.
    let is_client_requester = matches!(cause, crate::ring::HostingCause::ClientGet);
    let state_stored = cache_contract_locally(
        op_manager,
        requested,
        payload.key,
        state,
        contract,
        is_client_requester,
        cause,
        false,
        demand_origin,
    )
    .await;
    Ok(StreamProgress {
        fragments_received,
        total_fragments,
        state_stored: state_stored.accepted_remote,
    })
}

/// Re-query the local store for the contract key, used on the
/// LocalCompletion path where the Request echo carries only an
/// instance_id.
async fn lookup_stored_key(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
) -> Option<ContractKey> {
    let lookup = op_manager
        .notify_contract_handler(ContractHandlerEvent::GetQuery {
            instance_id: *instance_id,
            return_contract_code: false,
        })
        .await;

    match lookup {
        Ok(ContractHandlerEvent::GetResponse {
            key: Some(key),
            response: Ok(_),
        }) => Some(key),
        _ => None,
    }
}

// --- Peer advance ---

/// Maximum routing rounds before giving up. Matches PUT's
/// `MAX_PEER_ADVANCEMENTS_NON_STREAMING = 3` and SUBSCRIBE's driver.
/// `advance_to_next_peer` calls `k_closest_potentially_hosting(..., 1)` and
/// takes only `.next()`, discarding any further candidates the ring
/// returned — so breadth is bounded by `MAX_RETRIES`, NOT by fan-out per
/// call. 3 rounds plus the initial attempt covers at most 4 distinct peers
/// (previously documented here as "9–15 distinct peers", which assumed each
/// round fanned out to several peers; see #5252). GET kept the legacy
/// `MAX_RETRIES` name because (a) GETs are never streaming today
/// (no large-payload class on the wire), so the streaming/non-
/// streaming split PUT needed doesn't apply, and (b) renaming would
/// touch unrelated code paths.
const MAX_RETRIES: usize = 3;

/// Maximum advertised hosts a relay forwards to, once its single greedy
/// routing hop is exhausted, before giving up (hosting redesign piece C,
/// invariant 5). Bounded small so the terminal consult adds at most a couple
/// of extra forwards per relay on the NotFound return path — see the consult
/// site in `drive_relay_get_inner` for why this does not re-introduce the
/// per-hop fan-out amplification (local-lookup-gated, advertised-only,
/// bubble-up halts at the first Found).
const MAX_TERMINAL_CONSULT_HOSTS: usize = 2;

/// Carry the client driver's tried set into a fresh attempt's visited
/// bloom, excluding the attempt's intended destination (#4361 / #4364
/// review H1). Split out so unit tests can pin the exclusion behavior
/// without constructing an `OpManager`:
///
/// - dropping the carry entirely resurrects the "failover never reaches
///   the wire" bug (the per-attempt loopback relay re-picks the first
///   configured gateway forever);
/// - dropping the current-target exclusion makes single-gateway retries
///   exhaust instantly (the relay would skip the client's own pick).
fn carry_tried_into_visited(
    visited: &mut VisitedPeers,
    tried: &[SocketAddr],
    current_target_addr: Option<SocketAddr>,
) {
    for addr in tried {
        if Some(*addr) != current_target_addr {
            visited.mark_visited(*addr);
        }
    }
}

/// Advance to the next routing candidate, or report why the search
/// stopped. The `Err` side is the enumerated replacement for #5252's
/// dark `debug!` line, and it distinguishes THREE causes, which a caller
/// threads into the terminal-telemetry event via `GetRetryDriver::advance`:
///
/// - [`GetExhaustionReason::RetryBudget`] — `MAX_RETRIES` spent; candidates
///   may well still exist.
/// - [`GetExhaustionReason::NoRoutingCandidates`] — budget left, but neither
///   the ring nor the bootstrap-gateway fallback produced a candidate. A
///   topology signal.
/// - [`GetExhaustionReason::AddresslessCandidate`] — the ring produced a
///   candidate with no socket address, unusable as a wire target. A local
///   ring defect, NOT a topology problem. **No production path can produce
///   this today** — every write to `connections_by_location` stores a known
///   addr — so it is defence-in-depth against a future regression rather
///   than a live signal. Kept separate because the two would need different
///   investigations if the invariant broke (see the enum's docs).
///
/// [`GetExhaustionReason::RetryBudget`]: crate::tracing::GetExhaustionReason::RetryBudget
/// [`GetExhaustionReason::NoRoutingCandidates`]: crate::tracing::GetExhaustionReason::NoRoutingCandidates
/// [`GetExhaustionReason::AddresslessCandidate`]: crate::tracing::GetExhaustionReason::AddresslessCandidate
fn advance_to_next_peer(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    tried: &mut Vec<std::net::SocketAddr>,
    retries: &mut usize,
) -> Result<(PeerKeyLocation, std::net::SocketAddr), crate::tracing::GetExhaustionReason> {
    if *retries >= MAX_RETRIES {
        return Err(crate::tracing::GetExhaustionReason::RetryBudget);
    }
    *retries += 1;

    let peer = match op_manager
        .ring
        .k_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            instance_id,
            tried.as_slice(),
            1,
        )
        .into_iter()
        .next()
    {
        Some(peer) => peer,
        None => {
            // Bootstrap fallback (#4361): empty ring → route via a
            // configured gateway instead of silently exhausting.
            return match bootstrap_gateway_target(op_manager, |addr| tried.contains(&addr)) {
                Some((gw, addr)) => {
                    tracing::info!(
                        %instance_id,
                        gateway = %addr,
                        "GET advance: ring empty — falling back to configured gateway"
                    );
                    tried.push(addr);
                    Ok((gw, addr))
                }
                None => {
                    tracing::debug!(
                        %instance_id,
                        tried = tried.len(),
                        retries = *retries,
                        "GET advance: no routing candidates — exhausted"
                    );
                    Err(crate::tracing::GetExhaustionReason::NoRoutingCandidates)
                }
            };
        }
    };
    let Some(addr) = peer.socket_addr() else {
        // UNREACHABLE TODAY — defence-in-depth, not an observed condition.
        // `k_closest_potentially_hosting` does admit addressless candidates
        // past its addr-keyed filters, but it can only ever be handed
        // `PeerAddr::Known` entries: every production write to
        // `ConnectionManager::connections_by_location` (`add_connection`)
        // stores an addr, `prune_connection` only
        // removes, and the getter returns a clone so no caller can mutate an
        // entry back to `Unknown`. Expect a flat zero on this reason; do NOT
        // treat its absence as a measured ring-health signal.
        //
        // Kept, and kept distinct from `NoRoutingCandidates`, so that if a
        // future `add_connection` sibling ever admits an addressless peer
        // this surfaces as its own class (a local ring defect in a non-empty
        // candidate set) rather than being miscounted as a topology
        // dead-end, which would send an analyst hunting for missing peers
        // when the peers are present but malformed.
        tracing::warn!(
            %instance_id,
            peer = ?peer,
            "GET advance: selected routing candidate has no socket address — treating as exhausted"
        );
        return Err(crate::tracing::GetExhaustionReason::AddresslessCandidate);
    };
    tried.push(addr);
    Ok((peer, addr))
}

// --- Subscribe child ---

/// Start a post-GET subscription if requested. Mirrors
/// `put::op_ctx_task::maybe_subscribe_child` verbatim.
///
/// For `blocking_subscribe = true`, awaits the subscribe driver inline.
/// For `blocking_subscribe = false`, spawns a fire-and-forget task.
pub(crate) async fn maybe_subscribe_child(
    op_manager: &Arc<OpManager>,
    client_tx: Transaction,
    key: ContractKey,
    subscribe: bool,
    blocking_subscribe: bool,
) {
    if !subscribe {
        return;
    }

    use crate::operations::subscribe;

    let child_tx = Transaction::new_child_of::<subscribe::SubscribeMsg>(&client_tx);

    // No SubOperationTracker registration needed: the silent-absorb
    // guards at `p2p_protoc.rs`, `node.rs`, and `subscribe.rs` use the
    // structural `Transaction::is_sub_operation()` check (parent field
    // set by `new_child_of`), not the tracker DashMap.

    if blocking_subscribe {
        subscribe::run_client_subscribe(op_manager.clone(), *key.id(), child_tx).await;
    } else {
        GlobalExecutor::spawn(subscribe::run_client_subscribe(
            op_manager.clone(),
            *key.id(),
            child_tx,
        ));
    }
}

// --- Outcome delivery ---

fn deliver_outcome(op_manager: &OpManager, client_tx: Transaction, outcome: DriverOutcome) {
    match outcome {
        DriverOutcome::Publish(result) => {
            op_manager.send_client_result(client_tx, result);
        }
        DriverOutcome::InfrastructureError(err) => {
            tracing::warn!(
                tx = %client_tx,
                error = %err,
                "get: infrastructure error; publishing synthesized client error"
            );
            // Dashboard op_stats GET counter (issue #4828). An
            // infrastructure error (the `Unexpected` / `InfraError`
            // terminal outcomes, mapped to `InfrastructureError` in
            // `drive_client_get`) publishes a synthesized client error
            // below, so it is a terminal client-visible FAILED GET and
            // must increment `op_stats.gets.1`. Before #4828 this path
            // recorded nothing — the same silent-counter-rot bug class the
            // rest of this PR fixes, left open for the one GET failure arm
            // that does not surface through `Done`/`Exhausted`.
            //
            // This is the ONLY site that observes these outcomes: the
            // `Unexpected`/`InfraError` arms return `Err` from
            // `drive_client_get_inner`, which `drive_client_get` maps to
            // `InfrastructureError` and delivers to the client here. The
            // `Done` and `Exhausted` arms record in the driver and return
            // `Publish`, so they never reach this arm — no double count.
            crate::node::network_status::record_op_result(
                crate::node::network_status::OpType::Get,
                false,
            );
            let synthesized: HostResult = Err(ErrorKind::OperationError {
                cause: format!("GET failed: {err}").into(),
            }
            .into());
            op_manager.send_client_result(client_tx, synthesized);
        }
    }
}

// ── Sub-operation GET driver ────────────────────────────────────
//
// Entry point for node-internal GETs that have no client (executor's
// `local_state_or_from_network` and subscribe's `fetch_contract_if_missing`).
// Reuses the `GetRetryDriver` retry loop but skips auto-subscribe,
// explicit-subscribe hand-off, telemetry route-event emission, and
// result-router publication. The terminal `(GetResult)` (or error) is
// delivered through a oneshot receiver returned to the caller — fire-and-
// forget callers drop the receiver, awaiting callers (executor) await it.

/// Outcome of a sub-op GET task. `Found` carries the wire-level reply
/// payload assembled into a `GetResult`; `NotFound` indicates retry
/// exhaustion or driver classification miss; `Infra` carries an
/// infrastructure failure (channel closed, OpCtx bug, etc.).
#[derive(Debug)]
pub(crate) enum SubOpGetOutcome {
    Found(crate::operations::get::GetResult),
    NotFound(String),
    Infra(OpError),
}

/// Spawn a sub-operation GET. Returns the transaction id and a
/// oneshot receiver carrying the [`SubOpGetOutcome`]. Callers that
/// just want the side effect of caching the contract locally (e.g.,
/// `subscribe::fetch_contract_if_missing`) may drop the receiver
/// immediately. Callers that need the resolved `GetResult` (e.g.,
/// `executor::local_state_or_from_network`) await the receiver.
pub(crate) fn start_sub_op_get(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
) -> (Transaction, tokio::sync::oneshot::Receiver<SubOpGetOutcome>) {
    let op_manager = Arc::new(op_manager.clone());

    let tx = Transaction::new::<GetMsg>();
    let (out_tx, out_rx) = tokio::sync::oneshot::channel();

    tracing::debug!(
        %tx,
        contract = %instance_id,
        "get: spawning sub-op task"
    );

    GlobalExecutor::spawn(run_sub_op_get(
        op_manager,
        tx,
        instance_id,
        return_contract_code,
        None,
        Some(out_tx),
        crate::ring::DemandOrigin::RepairSubOp,
    ));

    (tx, out_rx)
}

/// Spawn a delegate-initiated sub-operation GET (#6636).
///
/// Distinct from internal repair/auto-fetch sub-op GETs so the hosting demand
/// estimator counts delegate reads as local client demand rather than repair
/// traffic.
pub(crate) fn start_delegate_sub_op_get(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
) -> (Transaction, tokio::sync::oneshot::Receiver<SubOpGetOutcome>) {
    let op_manager = Arc::new(op_manager.clone());

    let tx = Transaction::new::<GetMsg>();
    let (out_tx, out_rx) = tokio::sync::oneshot::channel();

    tracing::debug!(
        %tx,
        contract = %instance_id,
        "get: spawning delegate sub-op task"
    );

    GlobalExecutor::spawn(run_sub_op_get(
        op_manager,
        tx,
        instance_id,
        return_contract_code,
        None,
        Some(out_tx),
        crate::ring::DemandOrigin::DelegateGet,
    ));

    (tx, out_rx)
}

/// Spawn a sub-operation GET that targets a specific peer for its
/// first hop (the legacy `start_targeted_op` migration site for
/// UPDATE's auto-fetch). Fire-and-forget — the outcome is logged and
/// the caller relies on the side effect (contract cached locally).
///
/// Used by `OpManager::try_auto_fetch_contract` when an UPDATE
/// broadcast fails because the recipient lacks the contract's
/// parameters: the directed target is the UPDATE sender, who is
/// known to host the contract. Also used by `subscribe::fetch_contract_if_missing`
/// with a directed holder (a relay subscribe fetching from the peer that
/// answered `Subscribed`). The target is pinned as the first attempt's first
/// hop (#5846; before that the loopback relay ranked its own first hop and the
/// target was never asked). If the directed peer responds
/// `NotFound`, the retry loop falls back to `k_closest_potentially_hosting`
/// just like a regular sub-op GET.
pub(crate) fn start_targeted_sub_op_get(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    target: PeerKeyLocation,
) -> Transaction {
    let op_manager = Arc::new(op_manager.clone());

    let tx = Transaction::new::<GetMsg>();

    tracing::debug!(
        %tx,
        contract = %instance_id,
        ?target,
        "get: spawning targeted sub-op task (UPDATE auto-fetch)"
    );

    GlobalExecutor::spawn(run_sub_op_get(
        op_manager,
        tx,
        instance_id,
        true, // auto-fetch always wants the contract code
        Some(target),
        None,
        crate::ring::DemandOrigin::RepairSubOp,
    ));

    tx
}

/// Spawn a sub-operation GET that asks `target` and NO other peer, returning
/// the outcome. For a fetch from one specific holder where routing toward the
/// key is already known to find nothing: the stranded-holder recovery
/// (#5846), which pulls state back from the subscribe's requester. A routed
/// fallback there would only send futile GETs into the empty key region.
///
/// The whole fetch, streaming included, is cancelled at `deadline`.
/// `on_done(found)` runs when the fetch ends, before the outcome is sent and
/// before `keep_alive` (the caller's fetch slot) is dropped, so whatever it
/// records is in place before the slot can be reused; the slot is never freed
/// while its fetch still runs.
///
/// "Nobody else" holds for this node's retry loop. Two narrow exceptions: if
/// `target` stops being a routing candidate before the attempt (disconnects,
/// turns transient) our loopback relay sends the one attempt to its own best
/// candidate instead; and if `target` has no copy it serves, its relay forwards
/// once more (plus up to `MAX_TERMINAL_CONSULT_HOSTS` advertised hosts), since
/// the request carries HTL 2, the smallest that lets `target` check its own
/// store, and those hops answer on HTL 0 without checking theirs.
pub(crate) fn start_pinned_sub_op_get<G: Send + 'static>(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    target: PeerKeyLocation,
    deadline: std::time::Duration,
    on_done: impl FnOnce(bool) + Send + 'static,
    keep_alive: G,
) -> (Transaction, tokio::sync::oneshot::Receiver<SubOpGetOutcome>) {
    let op_manager = Arc::new(op_manager.clone());
    let tx = Transaction::new::<GetMsg>();
    let (out_tx, out_rx) = tokio::sync::oneshot::channel();
    GlobalExecutor::spawn(async move {
        let _keep_alive = keep_alive;
        let _completion_guard = SubOpGetCompletionGuard {
            op_manager: op_manager.clone(),
            tx,
        };
        let outcome = match tokio::time::timeout(
            deadline,
            drive_sub_op_get(
                &op_manager,
                tx,
                instance_id,
                true,
                Some(target),
                true,
                crate::ring::DemandOrigin::RepairSubOp,
            ),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_elapsed) => SubOpGetOutcome::NotFound(PINNED_FETCH_DEADLINE_CAUSE.to_string()),
        };
        on_done(matches!(outcome, SubOpGetOutcome::Found(_)));
        // Receiver drop is acceptable: the caller may have given up.
        #[allow(clippy::let_underscore_must_use)]
        let _ = out_tx.send(outcome);
    });
    (tx, out_rx)
}

async fn run_sub_op_get(
    op_manager: Arc<OpManager>,
    tx: Transaction,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
    initial_target: Option<PeerKeyLocation>,
    out_tx: Option<tokio::sync::oneshot::Sender<SubOpGetOutcome>>,
    demand_origin: crate::ring::DemandOrigin,
) {
    // RAII guard: same loopback-cleanup as ClientGetCompletionGuard (#4066).
    let _completion_guard = SubOpGetCompletionGuard {
        op_manager: op_manager.clone(),
        tx,
    };

    let outcome = drive_sub_op_get(
        &op_manager,
        tx,
        instance_id,
        return_contract_code,
        initial_target,
        false,
        demand_origin,
    )
    .await;

    if let Some(out_tx) = out_tx {
        // Receiver drop is acceptable — fire-and-forget callers expect this.
        #[allow(clippy::let_underscore_must_use)]
        let _ = out_tx.send(outcome);
    } else {
        // Fire-and-forget targeted auto-fetch. Log the outcome so operators
        // can correlate UPDATE auto-fetch attempts to success/failure.
        match outcome {
            SubOpGetOutcome::Found(_) => tracing::info!(
                %tx,
                contract = %instance_id,
                "get (driver targeted sub-op): UPDATE auto-fetch succeeded"
            ),
            SubOpGetOutcome::NotFound(cause) => tracing::warn!(
                %tx,
                contract = %instance_id,
                cause,
                "get (driver targeted sub-op): UPDATE auto-fetch did not find state"
            ),
            SubOpGetOutcome::Infra(err) => tracing::warn!(
                %tx,
                contract = %instance_id,
                error = %err,
                "get (driver targeted sub-op): UPDATE auto-fetch hit infra error"
            ),
        }
    }
}

/// RAII guard counterpart to `ClientGetCompletionGuard` for sub-op
/// GET drivers.
struct SubOpGetCompletionGuard {
    op_manager: Arc<OpManager>,
    tx: Transaction,
}

impl Drop for SubOpGetCompletionGuard {
    fn drop(&mut self) {
        self.op_manager.completed(self.tx);
    }
}

/// The `NotFound` cause a pinned fetch reports when its deadline cancelled it,
/// so a caller can tell a cut-off fetch from a target that had nothing.
pub(crate) const PINNED_FETCH_DEADLINE_CAUSE: &str = "pinned fetch exceeded its deadline";

/// HTL of a pinned-only sub-op GET; see `sub_op_driver`.
const PINNED_ONLY_HTL: usize = 2;

/// The retry driver for a sub-op GET. `initial_target`, when given, is pinned
/// as the first attempt's first hop; otherwise the first hop is the ring's
/// closest candidate, as for any GET. With `pinned_only` the GET asks that
/// target and nobody else.
fn sub_op_driver<'a>(
    op_manager: &'a Arc<OpManager>,
    tx: Transaction,
    instance_id: ContractInstanceId,
    initial_target: Option<PeerKeyLocation>,
    pinned_only: bool,
) -> GetRetryDriver<'a> {
    // A pinned-only fetch needs only the target to look at its own store: the
    // attempt goes loopback relay (2) -> target (1), and a target with nothing
    // to serve forwards to a hop that answers on HTL 0 instead of walking on.
    let htl = if pinned_only {
        PINNED_ONLY_HTL
    } else {
        op_manager.ring.max_hops_to_live
    };

    let mut tried: Vec<std::net::SocketAddr> = Vec::new();
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        tried.push(own_addr);
    }
    // A caller-named target must be PINNED as the first attempt's first hop.
    // The attempt is sent to our own loopback relay, which otherwise picks the
    // first hop by ring ranking and never consults `current_target`, so a
    // "targeted" GET went greedily toward the key (#5846: a stranded-holder
    // recovery fetching from the requester was routed away from it). The pin
    // covers the first attempt only; `advance` clears it, so a target that
    // answers NotFound falls back to ordinary routing as documented on
    // `start_targeted_sub_op_get`.
    let first_hop_pin = initial_target.as_ref().and_then(|peer| peer.socket_addr());
    let initial_target = initial_target.or_else(|| {
        op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                tried.as_slice(),
                1,
            )
            .into_iter()
            .next()
    });
    let current_target = match initial_target {
        Some(peer) => {
            if let Some(addr) = peer.socket_addr() {
                tried.push(addr);
            }
            peer
        }
        // Bootstrap fallback (#4361) — same rationale as the client
        // driver's initial pick: sub-op GETs (auto-fetch, related-contract
        // fetches) hit the same empty-ring blind spot during bootstrap.
        None => match bootstrap_gateway_target(op_manager, |addr| tried.contains(&addr)) {
            Some((gw, addr)) => {
                tracing::info!(
                    %instance_id,
                    gateway = %addr,
                    "GET sub-op: ring empty — initial target falls back to configured gateway"
                );
                tried.push(addr);
                gw
            }
            None => op_manager.ring.connection_manager.own_location(),
        },
    };

    GetRetryDriver {
        op_manager,
        instance_id,
        htl,
        tried,
        retries: 0,
        current_target,
        attempt_visited: VisitedPeers::new(&tx),
        request_sent_at: None,
        response_received_at: None,
        saw_not_found: false,
        requests_sent: 0,
        exhaustion_reason: None,
        // Sub-op GETs do not feed the router (see the terminal arms below).
        recorder: RouteAttemptRecorder::disabled(
            instance_id,
            crate::node::network_status::OpType::Get,
        ),
        terminal_hop: None,
        not_found_hops: Vec::new(),
        last_reply_wrong_key: false,
        asked_hops: Vec::new(),
        guesses_exhausted: false,
        first_hop_pin,
        pinned_only,
        first_hops: Default::default(),
    }
}

async fn drive_sub_op_get(
    op_manager: &Arc<OpManager>,
    tx: Transaction,
    instance_id: ContractInstanceId,
    return_contract_code: bool,
    initial_target: Option<PeerKeyLocation>,
    pinned_only: bool,
    demand_origin: crate::ring::DemandOrigin,
) -> SubOpGetOutcome {
    // Anchor monotonic local start time on `tx` before per-attempt wire txs are
    // minted so sub-op `GetEvent::ClientTerminal.elapsed_ms` is accurate (#6514).
    op_manager.ring.record_tx_start(tx);
    let mut driver = sub_op_driver(op_manager, tx, instance_id, initial_target, pinned_only);

    let (loop_result, streaming_assembly) = drive_get_with_assembly_retry(
        op_manager,
        tx,
        "get-subop",
        &mut driver,
        // Sub-op GETs don't feed the router (no RouteEvent is emitted
        // on the sub-op path), so skip the per-retry failure events.
        /* emit_route_failure_on_retry */
        false,
        crate::ring::HostingCause::SubOpGet,
        demand_origin,
    )
    .await;

    // `op_manager.completed(tx)` runs from the
    // `SubOpGetCompletionGuard` in `run_sub_op_get` AFTER this fn
    // returns. See the matching comment in `drive_client_get_inner`.

    match loop_result {
        RetryLoopOutcome::Done(terminal) => {
            match &terminal {
                Terminal::InlineFound {
                    key,
                    state,
                    contract,
                    hop_count: _,
                } => {
                    cache_contract_locally(
                        op_manager,
                        &instance_id,
                        *key,
                        state.clone(),
                        contract.clone(),
                        false, // sub-op: not a client-originating GET
                        crate::ring::HostingCause::SubOpGet,
                        false,
                        demand_origin,
                    )
                    .await;
                }
                // Stream assembly (with per-candidate retry, #4345)
                // already ran inside `drive_get_with_assembly_retry`;
                // on persistent failure the store re-query below
                // returns NotFound with the assembly cause attached.
                Terminal::Streaming { .. } => {}
                Terminal::LocalCompletion => {}
                Terminal::InlineCodeHash { .. } | Terminal::StreamingCodeHash { .. } => {}
            }

            // Capture telemetry fields from the terminal before the store
            // re-query consumes ownership below.
            let terminal_key = match &terminal {
                Terminal::InlineFound { key, .. }
                | Terminal::Streaming { key, .. }
                | Terminal::InlineCodeHash { key, .. }
                | Terminal::StreamingCodeHash { key, .. } => Some(*key),
                Terminal::LocalCompletion => None,
            };
            let streamed = matches!(terminal, Terminal::Streaming { .. });
            let hop_count = match &terminal {
                Terminal::InlineFound { hop_count, .. } => Some(*hop_count),
                Terminal::Streaming { .. }
                | Terminal::LocalCompletion
                | Terminal::InlineCodeHash { .. }
                | Terminal::StreamingCodeHash { .. } => None,
            };

            // Resolve a GetResult by re-querying the local store. Mirrors
            // `build_host_response` but returns the raw `GetResult` shape
            // instead of a HostResponse.
            let lookup = op_manager
                .notify_contract_handler(ContractHandlerEvent::GetQuery {
                    instance_id,
                    return_contract_code,
                })
                .await;
            let result = match lookup {
                Ok(ContractHandlerEvent::GetResponse {
                    key: Some(_),
                    response:
                        Ok(StoreResponse {
                            state: Some(state),
                            contract,
                        }),
                }) => {
                    let client_contract = if return_contract_code { contract } else { None };
                    SubOpGetOutcome::Found(crate::operations::get::GetResult::new(
                        state,
                        client_contract,
                    ))
                }
                _ => SubOpGetOutcome::NotFound(sub_op_not_found_cause(
                    &instance_id,
                    streaming_assembly.error.as_deref(),
                )),
            };
            // Sub-op GET terminal event: `is_sub_op = true` so analysts can
            // exclude repair / renewal / related fetches from
            // client-findability metrics.
            emit_get_terminal_event(
                op_manager,
                tx,
                instance_id,
                terminal_key,
                done_terminal_outcome(matches!(result, SubOpGetOutcome::Found(_))),
                streamed,
                true,
                driver.requests_sent,
                hop_count,
                streaming_assembly.fragments_received,
                streaming_assembly.total_fragments,
                streaming_assembly.abort_cause,
                None, // a terminal reply was received: not an exhaustion
            )
            .await;
            result
        }
        RetryLoopOutcome::Exhausted(cause) => {
            emit_get_terminal_event(
                op_manager,
                tx,
                instance_id,
                None,
                exhausted_terminal_outcome(driver.saw_not_found),
                false,
                true,
                driver.requests_sent,
                None,
                None, // no streaming header ever seen on the exhausted path
                None,
                None,
                driver.exhaustion_reason,
            )
            .await;
            SubOpGetOutcome::NotFound(cause)
        }
        RetryLoopOutcome::Unexpected => SubOpGetOutcome::Infra(OpError::UnexpectedOpState),
        RetryLoopOutcome::InfraError(err) => SubOpGetOutcome::Infra(err),
    }
}

/// Cause string for a client GET whose terminal reply was classified
/// success but whose state never reached the local store. Carries the
/// assembly failure cause when the streaming path exhausted its retry
/// budget (#4345); otherwise the generic store-lookup message (covers
/// eviction races and executor rejections). Pure helper so both arms
/// are unit-testable without a real `OpManager`.
fn synthesized_get_error_cause(
    instance_id: &ContractInstanceId,
    assembly_error: Option<&str>,
) -> String {
    match assembly_error {
        Some(e) => format!(
            "GET response stream assembly failed for {instance_id} \
             after exhausting retries: {e}"
        ),
        None => format!("GET succeeded on wire but local store lookup failed for {instance_id}"),
    }
}

/// Sub-op variant of [`synthesized_get_error_cause`]: the store-miss
/// cause with the assembly failure appended when one occurred (#4345).
fn sub_op_not_found_cause(
    instance_id: &ContractInstanceId,
    assembly_error: Option<&str>,
) -> String {
    match assembly_error {
        Some(e) => format!("{}: {e}", missing_state_cause(instance_id)),
        None => missing_state_cause(instance_id),
    }
}

/// Cause string for a sub-op GET that succeeded on the wire but
/// produced no state in the local store on re-query. Extracted as a
/// pure helper so the message format is unit-testable without a
/// real `OpManager`.
fn missing_state_cause(instance_id: &ContractInstanceId) -> String {
    format!(
        "sub-op GET wire-level success but local store lookup returned no state for {instance_id}"
    )
}

// ── Relay GET driver (#3883) ────────────────────────────────────
//
// `start_relay_get` is the entry point for the relay (non-originator) GET
// driver.  It is called from `node.rs` dispatch (commit 2) when
// an incoming `GetMsg::Request` arrives with `source_addr.is_some()` — i.e.
// from a real remote peer rather than the originator's own loop-back.
//
// The driver owns all routing / forwarding / retry state in task locals.
// No `GetOp` is stored in `OpManager.ops.get` for any relay hop this driver
// handles.  Responses are bubbled back upstream via `OpCtx::send_to_and_await`
// targeting the downstream peer, and the reply (Found / NotFound) is forwarded
// to `upstream_addr` via a fire-and-forget `conn_manager.send`.
//
// ResponseStreaming relay forwarding (chunk pipe-through) IS now implemented
// in the `Terminal::Streaming` arm of `drive_relay_get_inner` (fork + pipe;
// issue #4307). Still out of scope for the driver:
//   - GC-spawned retries.
//   - start_targeted_op (UPDATE-triggered auto-fetch).

/// Start a relay (non-originator) GET driver.
///
/// Called from `node.rs` dispatch when an incoming `GetMsg::Request`
/// arrives from a remote peer (`source_addr.is_some()`).  The driver
/// owns routing/forwarding/retry state in its task locals — no `GetOp`
/// is stored in `OpManager.ops.get` for this transaction.
///
/// Originator loop-back (`source_addr.is_none()`) is mapped by `node.rs`
/// dispatch to `upstream_addr = own_addr` and driven by this same driver
/// (the legacy `process_message` path is deleted); the loopback edge is
/// handled by the safety-net branches that cache locally instead of
/// piping/replying to self.
///
/// # Scope (#3883)
///
/// Migrated:
/// - `GetMsg::Request` relay arm: HTL check, local-cache lookup (with
///   interest gate), forward-or-respond decision.
/// - `GetMsg::Response{NotFound}` retry to next alternative peer.
/// - `GetMsg::Response{Found}` bubble-up to upstream.
/// - `GetMsg::ResponseStreaming` relay forwarding (fork + pipe, #4307).
/// - `ForwardingAck` send-before-forward.
///
/// NOT migrated (stays on legacy path):
/// - GC-spawned retries.
/// - `start_targeted_op` (UPDATE-triggered auto-fetch).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_get<CB>(
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    visited: VisitedPeers,
    fetch_contract: bool,
    subscribe: bool,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    // Test-only: count relay driver invocations so regression tests can
    // assert the dispatch gate in node.rs actually routed a fresh inbound
    // Request through the driver rather than the legacy
    // `handle_op_request` fallthrough (phase-3b loopback, GC retries,
    // `start_targeted_op`).
    #[cfg(any(test, feature = "testing"))]
    RELAY_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    // Dedup gate: a relay driver for this incoming_tx is already live on
    // this node. The duplicate inbound Request is a retransmission, GC
    // retry, or routing bloom false-positive — don't spawn a second
    // driver. Returning Ok drops the Request silently (matches legacy
    // semantics where a duplicate Request hitting an in-flight op
    // returned `OpNotAvailable::Running` and was dropped by the caller).
    if !op_manager.active_relay_get_txs.insert(incoming_tx) {
        RELAY_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            %instance_id,
            %upstream_addr,
            phase = "relay_dedup_reject",
            "GET relay: duplicate Request for in-flight tx, dropping"
        );
        return Ok(());
    }

    // Routing/hosting attribution (Group C): count this as a genuine relayed
    // GET (past the dedup gate — a deduped duplicate is not a relay). Exclude
    // the originator-loopback case (`originator_loopback == true` from
    // `source_addr.is_none()` in `node.rs`), so counting it would not inflate
    // `relayed_gets_total` with the node's own originations.
    if !originator_loopback {
        crate::node::network_status::record_relayed_get();
    }

    // Bound the relay drivers one source may have in flight, and the node's
    // total (ANT-2026-K0YQ8CG4). Held for the driver's lifetime. The node's
    // own client GET (originator loopback) is not counted. Taken after the
    // dedup gate, so a duplicate takes no slot.
    let driver_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_driver_admission
            .try_admit_logged(upstream_addr, "get")
        {
            Ok(permit) => Some(permit),
            Err(_refusal) => {
                op_manager.active_relay_get_txs.remove(&incoming_tx);
                crate::operations::relay_admission::record_overload_not_found();
                // One NotFound per refused request, so the requester moves on
                // to its next peer now instead of waiting out its attempt.
                let hop_count = op_manager
                    .ring
                    .max_hops_to_live
                    .saturating_sub(htl.min(op_manager.ring.max_hops_to_live));
                relay_send_not_found(
                    &op_manager,
                    incoming_tx,
                    instance_id,
                    upstream_addr,
                    false,
                    hop_count,
                )
                .await;
                // Release the reply's `pending_op_results` slot now, as
                // `run_relay_get` does at driver exit (see the yield there).
                tokio::task::yield_now().await;
                op_manager.release_pending_op_slot(incoming_tx).await;
                return Ok(());
            }
        }
    };

    tracing::debug!(
        tx = %incoming_tx,
        %instance_id,
        htl,
        %upstream_addr,
        phase = "relay_start",
        "GET relay: spawning driver"
    );

    GlobalExecutor::spawn(run_relay_get(
        driver_permit,
        op_manager,
        conn_manager,
        incoming_tx,
        instance_id,
        htl,
        upstream_addr,
        originator_loopback,
        visited,
        fetch_contract,
        subscribe,
    ));
    Ok(())
}

/// RAII guard that decrements `RELAY_INFLIGHT`, bumps
/// `RELAY_COMPLETED_TOTAL`, and removes the driver's `incoming_tx`
/// from the per-node dedup set on drop. Using a guard (vs. matching
/// every exit path) keeps the counters and dedup set correct under
/// panics and early returns.
struct RelayInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
}

impl Drop for RelayInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_get_txs
            .remove(&self.incoming_tx);
        RELAY_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_relay_get<CB>(
    // Held until the driver exits (ANT-2026-K0YQ8CG4).
    _driver_permit: Option<crate::operations::relay_admission::RelayDriverPermit>,
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    visited: VisitedPeers,
    fetch_contract: bool,
    subscribe: bool,
) where
    CB: NetworkBridge + Clone + Send + 'static,
{
    RELAY_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let _guard = RelayInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
    };

    let drive_result = drive_relay_get(
        &op_manager,
        &conn_manager,
        incoming_tx,
        instance_id,
        htl,
        upstream_addr,
        originator_loopback,
        visited,
        fetch_contract,
        subscribe,
    )
    .await;

    if let Err(err) = &drive_result {
        tracing::warn!(
            tx = %incoming_tx,
            %instance_id,
            error = %err,
            phase = "relay_infra_error",
            "GET relay: infrastructure error in driver"
        );
    }

    // Release the per-tx `pending_op_results` slot at driver exit.
    // `relay_send_found` / `relay_send_not_found` / the send_to_and_await
    // in the retry loop all leave `pending_op_results[incoming_tx]`
    // populated with an is_closed sender that would only be reclaimed
    // by the 60s periodic sweep; sending `TransactionCompleted` now
    // removes the entry immediately so `test_pending_op_results_bounded`
    // stays under its leak ceiling.
    //
    // Originator-loopback exception: when this driver runs for a locally
    // originated request (`originator_loopback == true`), the
    // `pending_op_results` callback for `incoming_tx` is the
    // originator's `send_and_await` waiter, not one this driver
    // installed. Releasing it here would emit `TransactionCompleted`
    // and remove the originator's callback BEFORE the loopback
    // `GetMsg::Response` arrives at the bypass, racing the
    // originator's wait. The originator's own driver completion
    // path (via `ClientGetCompletionGuard` ->
    // `release_pending_op_slot`) cleans up the slot.
    //
    // Yield first so any in-flight `send_fire_and_forget` has time to
    // run through the event loop's `handle_op_execution` and actually
    // INSERT into `pending_op_results`. `release_pending_op_slot` uses
    // the higher-priority notification channel, so without the yield
    // the TransactionCompleted arrives before the insert and the
    // cleanup is a no-op (per the caveat in `OpCtx::send_fire_and_forget`
    // docs).
    tokio::task::yield_now().await;
    if !originator_loopback {
        op_manager.release_pending_op_slot(incoming_tx).await;
    }
}

// NAMING LANDMINE: "relay" is a fossil of the hollow-relay firefight (#3763).
// Forwarding a GET does NOT make a peer a hollow relay; a routed GET is demand, so
// the peer HOSTS the contract (routing and hosting co-occur; there is no
// forward-without-hosting for GET/PUT). The only true hollow relay was the
// standalone SUBSCRIBE hop, being retired (subscribe folds into GET/PUT). Slated for
// removal/rename by piece D (chain peers become real hosts). Do not name new code
// "relay". See .claude/rules/hosting-invariants.md terminology + epic #4642.
#[allow(clippy::too_many_arguments)]
async fn drive_relay_get<CB>(
    op_manager: &Arc<OpManager>,
    conn_manager: &CB,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    visited: VisitedPeers,
    fetch_contract: bool,
    subscribe: bool,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    match drive_relay_get_inner(
        op_manager,
        conn_manager,
        incoming_tx,
        instance_id,
        htl,
        upstream_addr,
        originator_loopback,
        visited,
        fetch_contract,
        subscribe,
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(err) => {
            tracing::warn!(
                tx = %incoming_tx,
                %instance_id,
                error = %err,
                phase = "relay_inner_error",
                "GET relay: inner driver returned error; sending NotFound upstream"
            );
            // On infrastructure error, send NotFound upstream so the upstream
            // doesn't time out waiting for us.
            let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
            relay_send_not_found(
                op_manager,
                incoming_tx,
                instance_id,
                upstream_addr,
                originator_loopback,
                hop_count,
            )
            .await;
            Err(err)
        }
    }
}

/// Local fallback tuple: key, state, optional contract code.
type LocalFallback = (ContractKey, WrappedState, Option<ContractContainer>);

/// Relay-side local cache lookup with interest gate.
///
/// Mirrors `GetMsg::Request` match arm at `get.rs:1369-1433`.
///
/// Returns `Ok((local_value, local_fallback))`:
/// - `local_value`: Some if we should serve immediately (active interest or
///   originator).  None if we should forward.
/// - `local_fallback`: Some if we have stale local state with no active
///   interest — used as a fallback if all downstream peers return NotFound.
///
/// `Err(HandlerOverloaded)` when the contract handler refused the query for
/// overload (ANT-2026-K0YQ8CG4). That says nothing about whether this node
/// holds the contract, and the caller must not forward in that case: a
/// forward would pass the overload on to the next hop, and from there along
/// the whole path.
///
/// `originator_loopback`: the GET is this node's own client's. Its query goes
/// on the client lane (`Priority::ClientLocal`), so a full relay lane cannot
/// turn the node's own read of a contract it holds into a network lookup.
async fn check_local_with_interest_gate(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    fetch_contract: bool,
    originator_loopback: bool,
) -> Result<(Option<LocalFallback>, Option<LocalFallback>), HandlerOverloaded> {
    let query = ContractHandlerEvent::GetQuery {
        instance_id: *instance_id,
        return_contract_code: fetch_contract,
    };
    let get_result = if originator_loopback {
        op_manager
            .notify_contract_handler_prioritized(query, crate::contract::Priority::ClientLocal)
            .await
    } else {
        op_manager.notify_contract_handler_relay(query).await
    };
    if local_get_was_refused(&get_result) {
        return Err(HandlerOverloaded);
    }

    let raw_local = match get_result {
        Ok(ContractHandlerEvent::GetResponse {
            key: Some(key),
            response:
                Ok(StoreResponse {
                    state: Some(state),
                    contract,
                }),
        }) => {
            if fetch_contract && contract.is_none() {
                // State available but contract code missing — cannot serve,
                // must forward to get WASM from the network.
                None
            } else {
                Some((key, state, contract))
            }
        }
        _ => None,
    };

    Ok(match raw_local {
        None => (None, None),
        Some((key, state, contract)) => {
            // Interest gate (mirrors get.rs:1408-1433):
            // Relay peers actively hosting serve immediately.
            // Peers with only stale LRU cache (no active interest) defer to
            // the network but keep the local value as fallback.
            if !op_manager.interest_manager.has_local_interest(&key) {
                // Stale cache only — defer to network, keep as fallback, but
                // only while this node still hosts the contract or has it in use (the
                // same rule as `Ring::may_merge_relayed_update`: such a copy
                // still receives updates). An evicted
                // copy awaiting reclamation is not in the update mesh and no
                // longer receives updates, so its bytes are frozen: serving
                // them would answer a read from a stale copy (hosting
                // invariant 1).
                tracing::debug!(
                    %instance_id,
                    "GET relay: stale cache (no local interest), will forward"
                );
                if op_manager.ring.may_merge_relayed_update(&key) {
                    (None, Some((key, state, contract)))
                } else {
                    (None, None)
                }
            } else {
                // Actively hosting with interest — serve immediately.
                (Some((key, state, contract)), None)
            }
        }
    })
}

/// The contract handler refused a relay GET's local query for overload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HandlerOverloaded;

/// Whether the handler answered a local GET query with the typed
/// `ContractQueueFull` refusal (a full admission lane or a full fair queue).
fn local_get_was_refused(
    result: &Result<ContractHandlerEvent, crate::contract::ContractError>,
) -> bool {
    matches!(
        result,
        Ok(ContractHandlerEvent::GetResponse {
            response: Err(err),
            ..
        }) if err.is_contract_queue_full()
    )
}

/// A skip list that admits exactly one peer, so
/// `k_closest_potentially_hosting` returns that peer when it passes that
/// function's per-peer filters. The transient filter applies. Readiness is
/// NOT enforced: with every other peer skipped, the function's "no ready peer,
/// use a not-ready one" fallback returns the admitted peer even when it has
/// not advertised readiness.
#[derive(Clone, Copy)]
struct AdmitOnly(SocketAddr);

impl crate::util::Contains<SocketAddr> for AdmitOnly {
    fn has_element(&self, addr: SocketAddr) -> bool {
        addr != self.0
    }
}

/// `addr`'s peer, if it is a first-hop routing candidate for `instance_id`
/// right now (#5660): connected and not transient. Readiness is not enforced
/// (see `AdmitOnly`). That is looser than the relay's own ranking only for a
/// peer that has not advertised readiness while other peers have, and that
/// window is bounded by `ConnectionManager::is_peer_ready` itself rather than
/// by readiness being one-way — a connected peer does go back to not ready
/// when it sends `ReadyState { ready: false }`, which `node.rs` routes to
/// `mark_peer_not_ready`. `is_peer_ready` is unconditionally true when
/// `min_ready_connections == 0`, and otherwise becomes true once the
/// connection is older than `OPTIMISTIC_READY_TIMEOUT` (60s), whatever the
/// peer last advertised. The retry fallback uses this function to choose a
/// peer the loopback relay will accept, and the relay to decide whether to
/// honour a pinned first hop, so the two cannot disagree about which peers
/// qualify.
///
/// It goes through `k_closest_potentially_hosting`, so with 50 or more routing
/// events the router records a one-peer window, with that peer at rank 0, in
/// its selection-rank diagnostics (`SelectionRankStats`) on every call: once
/// per candidate the fallback probes, and once more at the relay's re-check.
/// That is a diagnostic side effect only, not a route event, and it happens
/// only after the guesses run out, on rings of three peers or fewer. The
/// probe passes `DecisionLog::Unlogged`, so it writes no routing-dataset
/// decision line; the relay records a pinned hop as a bypass instead. Probing a peer that has not advertised readiness also emits
/// that function's `warn!` about falling back to not-yet-ready peers, which
/// reads as a ring-wide shortage and is not one here: every other peer was
/// removed by `AdmitOnly`, not by the readiness filter. A direct
/// connection-exists and not-transient check would avoid both; this way the
/// driver and the relay share one filter.
///
/// It can also return `None` for every `addr` at once: an addressless ring
/// entry bypasses the skip list and the other per-peer filters, so with `k`
/// of 1 one ranking above the admitted peer takes the single slot and the
/// `socket_addr` filter below discards it. That would disable the fallback
/// and the relay's pin honouring together, and no production path writes an
/// addressless entry today (see `advance_to_next_peer`'s
/// `AddresslessCandidate`).
fn first_hop_candidate(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    addr: SocketAddr,
) -> Option<PeerKeyLocation> {
    op_manager
        .ring
        .k_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            instance_id,
            AdmitOnly(addr),
            1,
        )
        .into_iter()
        .next()
        .filter(|peer| peer.socket_addr() == Some(addr))
}

/// Select the next downstream peer for relay forwarding.
///
/// Uses `new_visited` (bloom filter) as the primary skip list for
/// `k_closest_potentially_hosting` — this already encodes the upstream's
/// skip list plus this peer and the upstream address.  `tried` is used
/// for retry-count tracking and to ensure we don't revisit peers we've
/// explicitly attempted in this driver invocation.
///
/// Returns None when exhausted (`retries >= MAX_RELAY_RETRIES`).
fn relay_advance_to_next_peer(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    tried: &mut Vec<SocketAddr>,
    retries: &mut usize,
    new_visited: &VisitedPeers,
    first_hop_exclusions: &[SocketAddr],
    first_hop_pin: Option<SocketAddr>,
) -> Option<(PeerKeyLocation, SocketAddr)> {
    // Legacy relay does NOT retry alternative peers at each hop — it
    // forwards once and bubbles back whatever downstream returned. The
    // phase-5 migration introduced a 3-peer retry loop here
    // that compounded fan-out to 3^HTL per origination under virtual
    // time (ci-fault-loss run 24602255580 showed 16.9M spawns in 95s
    // with single-use tx reuse still in place). Cap at 1 to match
    // legacy semantics exactly. If downstream fails, we bubble
    // NotFound to upstream and let the originator's client driver
    // handle cross-peer retries (which IS legitimate in
    // `drive_client_get_inner`'s retry loop).
    const MAX_RELAY_RETRIES: usize = 1;
    if *retries >= MAX_RELAY_RETRIES {
        return None;
    }
    *retries += 1;

    // Use new_visited as the skip list so upstream's visited set and our own
    // marks are both respected. On the originator's own loopback,
    // `first_hop_exclusions` (#5660) is skipped too, in a local copy that is
    // never forwarded. If it leaves no candidate it is ignored: re-asking a
    // peer that answered NotFound once beats failing the attempt locally.
    // A pinned first hop (#5660), the peer the retry loop chose itself once
    // its guesses ran out, goes before both, but only while it is still a
    // routing candidate here and not in the bloom.
    let closest = |skip: VisitedPeers| {
        op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Joinable(
                    crate::node::network_status::OpType::Get,
                ),
                instance_id,
                skip,
                1,
            )
            .into_iter()
            .next()
    };
    // `fallback_target` never pins a peer it also excludes.
    debug_assert!(
        !first_hop_pin.is_some_and(|pin| first_hop_exclusions.contains(&pin)),
        "a pinned first hop must not also be a first-hop exclusion"
    );
    // The bloom check is defence only, and it covers the ring-emptied race
    // rather than being made redundant by it: `new_attempt_tx` re-reads
    // `connection_count()`, so the ring can empty after `advance` pinned a
    // peer and the attempt then carries `tried` into its bloom. Even then the
    // carry skips the attempt's current target, which after a pin is set is
    // the pinned peer itself, so only a bloom false positive can drop a pin
    // here.
    let pinned = first_hop_pin
        .filter(|pin| !new_visited.probably_visited(*pin))
        .and_then(|pin| first_hop_candidate(op_manager, instance_id, pin));
    let excluding = || {
        if first_hop_exclusions.is_empty() {
            None
        } else {
            let mut skip = new_visited.clone();
            for addr in first_hop_exclusions {
                skip.mark_visited(*addr);
            }
            closest(skip)
        }
    };
    // A pinned hop was chosen by the retry driver, not by ring selection: its
    // `first_hop_candidate` probe is not a routing decision, so the routing
    // dataset gets a bypass line instead (see `router::dataset`).
    if let Some(peer) = &pinned {
        crate::router::dataset::record_bypass(
            crate::node::network_status::OpType::Get,
            crate::ring::Location::from(instance_id),
            peer,
            crate::router::dataset::UncapturedReason::PinnedFirstHop,
        );
    }
    let peer = match pinned
        .or_else(excluding)
        .or_else(|| closest(new_visited.clone()))
    {
        Some(peer) => peer,
        None => {
            // Bootstrap fallback (#4361): empty ring → forward via a
            // configured gateway instead of silently exhausting. Respects
            // both the request's visited bloom (cross-hop loop prevention —
            // a gateway the request already traversed is never re-picked)
            // and `tried` (exact local exclusion). Stays within
            // MAX_RELAY_RETRIES, so the 3^HTL fan-out guard above is
            // unaffected.
            return match bootstrap_gateway_target(op_manager, |addr| {
                tried.contains(&addr) || new_visited.probably_visited(addr)
            }) {
                Some((gw, addr)) => {
                    tracing::info!(
                        %instance_id,
                        gateway = %addr,
                        "GET relay advance: ring empty — forwarding to configured gateway"
                    );
                    crate::router::dataset::record_bypass(
                        crate::node::network_status::OpType::Get,
                        crate::ring::Location::from(instance_id),
                        &gw,
                        crate::router::dataset::UncapturedReason::BootstrapGateway,
                    );
                    tried.push(addr);
                    Some((gw, addr))
                }
                None => {
                    tracing::debug!(
                        %instance_id,
                        "GET relay advance: no routing candidates — exhausted"
                    );
                    None
                }
            };
        }
    };
    let Some(addr) = peer.socket_addr() else {
        // Rare but possible — see the matching guard in
        // `advance_to_next_peer` for why addressless candidates can leak
        // out of `k_closest_potentially_hosting`.
        tracing::warn!(
            %instance_id,
            peer = ?peer,
            "GET relay advance: selected routing candidate has no socket address — treating as exhausted"
        );
        return None;
    };
    // Double-check against tried (exact exclusion, no bloom false positives).
    if tried.contains(&addr) {
        tracing::debug!(
            %instance_id,
            peer = %addr,
            "GET relay advance: candidate already tried — exhausted"
        );
        return None;
    }
    tried.push(addr);
    Some((peer, addr))
}

/// Build and send a `GetMsg::Response{NotFound}` to `upstream_addr`.
///
/// `hop_count` is the forward-path hop count to embed in the Response. For
/// a relay that's producing the NotFound itself (HTL exhaustion or downstream
/// exhaustion), this is `max_htl - incoming_htl`. For an originator-side
/// originator-loopback NotFound from `start_client_get` after exhaustion,
/// pass 0 (no remote hops traversed).
async fn relay_send_not_found(
    op_manager: &OpManager,
    tx: Transaction,
    instance_id: ContractInstanceId,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    hop_count: usize,
) {
    let msg = NetMessage::from(GetMsg::Response {
        id: tx,
        instance_id,
        result: GetMsgResult::NotFound,
        hop_count,
    });
    let mut ctx = op_manager.op_ctx(tx);
    // Originator-loopback: when this driver runs for a locally originated
    // request (`originator_loopback == true`), routing the wire-bound
    // `send_fire_and_forget(own_addr, ...)` would attempt a
    // self-connection (no peer entry exists for own_addr). Use
    // `send_local_loopback` to route as `InboundMessage` instead, so
    // the bypass at `handle_pure_network_message_v1` can forward the
    // terminal Response to the originator's `pending_op_results`
    // waiter. Mirrors `relay_put_send_response`'s loopback branch.
    let send_result = if originator_loopback {
        ctx.send_local_loopback(msg).await
    } else {
        ctx.send_fire_and_forget(upstream_addr, msg).await
    };
    if let Err(err) = send_result {
        tracing::warn!(
            tx = %tx,
            %instance_id,
            %upstream_addr,
            error = %err,
            "GET relay: failed to send NotFound upstream"
        );
    }
}

/// Extract the underlying WASM code `Arc` and owned `Parameters` from a V1
/// `ContractContainer` (#5707).
fn extract_code_and_params(
    contract: &ContractContainer,
) -> Option<(Arc<ContractCode<'static>>, Parameters<'static>)> {
    match contract {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(v1)) => {
            Some((v1.code().clone(), v1.params().clone()))
        }
        // `ContractContainer` / `ContractWasmAPIVersion` are `#[non_exhaustive]`
        // in `freenet-stdlib`; future container versions fall back to legacy send.
        ContractContainer::Wasm(_) | _ => None,
    }
}

/// Pull verified raw WASM bytes for `code_hash` from a single hop via
/// `GetMsg::FetchCode` -> `CodeResponse` / `CodeResponseStreaming` (#5707),
/// bounded by an optional outer `relay_deadline` (#5829). Shares a single
/// `FETCH_CODE_TIMEOUT` budget (clamped by `relay_deadline`) across the
/// `FetchCode` reply wait and any `CodeResponseStreaming` first-fragment claim.
/// On the relay path (`relay_deadline.is_some()`), stream assembly is also
/// bounded by `relay_deadline` so a slow-loris code stream cannot overrun the
/// hop budget.
///
/// `publish`, when given, receives the reply as soon as it arrives: inline
/// code once its hash is checked, or the code stream once its length is
/// checked, before it is assembled (#6606). A relay uses this for the code of
/// a body it piped, so its `FetchCode` responder can serve the upstream from
/// the same transfer.
async fn fetch_remote_code_publishing(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    code_hash: CodeHash,
    relay_deadline: Option<tokio::time::Instant>,
    publish: Option<&crate::operations::get::piped_code::PipedCodeSlot>,
) -> Result<Arc<ContractCode<'static>>, AssemblyFailure> {
    let result = fetch_remote_code_publishing_inner(
        op_manager,
        peer_addr,
        code_hash,
        relay_deadline,
        publish,
    )
    .await;
    if result.is_err() {
        if let Some(slot) = publish {
            // A published code stream that failed to assemble or to match the
            // hash must not be handed to a later `FetchCode`: its fork would
            // carry a cancelled or wrong stream behind a success header.
            slot.publish(crate::operations::get::piped_code::PipedCode::Unavailable);
        }
    }
    result
}

async fn fetch_remote_code_publishing_inner(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    code_hash: CodeHash,
    relay_deadline: Option<tokio::time::Instant>,
    publish: Option<&crate::operations::get::piped_code::PipedCodeSlot>,
) -> Result<Arc<ContractCode<'static>>, AssemblyFailure> {
    let now = op_manager.ring.time_source.now();
    let fetch_deadline = now + FETCH_CODE_TIMEOUT;
    let header_and_claim_deadline =
        relay_deadline.map_or(fetch_deadline, |d| fetch_deadline.min(d));
    let capped_by_relay = relay_deadline.is_some_and(|d| d < fetch_deadline);

    let reply_timeout = header_and_claim_deadline.saturating_duration_since(now);
    if reply_timeout.is_zero() {
        return Err(AssemblyFailure {
            message: format!(
                "FetchCode({code_hash}) to {peer_addr} skipped: relay budget exhausted"
            ),
            cause: StreamAbortCause::ClaimTimeout,
            peer_caused: false,
            fragments_received: None,
            total_fragments: None,
        });
    }

    let code_tx = Transaction::new::<GetMsg>();
    let mut ctx = op_manager.op_ctx(code_tx);
    let req = NetMessage::from(GetMsg::FetchCode {
        id: code_tx,
        code_hash,
    });
    let reply = tokio::time::timeout(reply_timeout, ctx.send_to_and_await(peer_addr, req)).await;
    op_manager.release_pending_op_slot(code_tx).await;

    let reply = match reply {
        Ok(Ok(msg)) => msg,
        Ok(Err(err)) => {
            // Only a disconnect of the contacted peer blames that peer; local
            // callback drops (`NotificationError`) or disconnects of some other
            // peer blame nobody (operations.md).
            let peer_caused =
                matches!(&err, OpError::PeerDisconnected { peer } if *peer == peer_addr);
            return Err(AssemblyFailure {
                message: format!("FetchCode({code_hash}) to {peer_addr} failed: {err}"),
                cause: StreamAbortCause::ClaimTimeout,
                peer_caused,
                fragments_received: None,
                total_fragments: None,
            });
        }
        Err(_elapsed) => {
            return Err(AssemblyFailure {
                message: format!("FetchCode({code_hash}) to {peer_addr} timed out"),
                cause: StreamAbortCause::ClaimTimeout,
                peer_caused: !capped_by_relay,
                fragments_received: None,
                total_fragments: None,
            });
        }
    };

    let raw_bytes = match reply {
        NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
            code_hash: reply_hash,
            code: Some(bytes),
            ..
        })) => {
            if reply_hash != code_hash {
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponse hash mismatch: expected {code_hash}, got {reply_hash}"
                    ),
                    cause: StreamAbortCause::PayloadInvalid,
                    peer_caused: true,
                    fragments_received: None,
                    total_fragments: None,
                });
            }
            if bytes.len() > crate::wasm_runtime::MAX_MODULE_BYTES {
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponse size {} exceeds MAX_MODULE_BYTES ({}) from {peer_addr}",
                        bytes.len(),
                        crate::wasm_runtime::MAX_MODULE_BYTES
                    ),
                    cause: StreamAbortCause::PayloadInvalid,
                    peer_caused: true,
                    fragments_received: None,
                    total_fragments: None,
                });
            }
            bytes
        }
        NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
            code_hash: reply_hash,
            code: None,
            ..
        })) => {
            return Err(AssemblyFailure {
                message: format!("peer {peer_addr} does not hold code {reply_hash}"),
                cause: StreamAbortCause::PayloadInvalid,
                peer_caused: true,
                fragments_received: None,
                total_fragments: None,
            });
        }
        NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponseStreaming {
            code_hash: reply_hash,
            stream_id,
            total_size,
            ..
        })) => {
            if reply_hash != code_hash {
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponseStreaming hash mismatch: expected {code_hash}, got {reply_hash}"
                    ),
                    cause: StreamAbortCause::PayloadInvalid,
                    peer_caused: true,
                    fragments_received: None,
                    total_fragments: None,
                });
            }
            // Enforce MAX_MODULE_BYTES BEFORE claiming or assembling the stream
            // so a malicious peer cannot force a 158 MiB stream allocation.
            if total_size > crate::wasm_runtime::MAX_MODULE_BYTES as u64 {
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponseStreaming total_size {total_size} exceeds MAX_MODULE_BYTES ({}) from {peer_addr}",
                        crate::wasm_runtime::MAX_MODULE_BYTES
                    ),
                    cause: StreamAbortCause::PayloadInvalid,
                    peer_caused: true,
                    fragments_received: None,
                    total_fragments: None,
                });
            }
            let claim_timeout = header_and_claim_deadline
                .saturating_duration_since(op_manager.ring.time_source.now());
            if claim_timeout.is_zero() {
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponseStreaming({code_hash}) claim from {peer_addr} skipped: timeout budget exhausted"
                    ),
                    cause: StreamAbortCause::ClaimTimeout,
                    peer_caused: !capped_by_relay,
                    fragments_received: None,
                    total_fragments: None,
                });
            }
            let handle =
                match claim_noting_progress(op_manager.orphan_stream_registry().claim_or_wait(
                    peer_addr,
                    stream_id,
                    claim_timeout,
                ))
                .await
                {
                    Ok(h) => h,
                    Err(e) => {
                        let is_timeout = matches!(e, OrphanStreamError::Timeout);
                        let mut failure =
                            AssemblyFailure::from_failure(&StreamFailure::Claim(e), None, None);
                        if capped_by_relay && is_timeout {
                            failure.peer_caused = false;
                        }
                        return Err(failure);
                    }
                };
            // Verify transport-level stream length BEFORE awaiting assembly so a
            // peer cannot advertise a small `total_size` in the control header
            // while streaming up to MAX_STREAM_SIZE (~158 MiB) on `stream_id`.
            let handle_bytes = handle.total_bytes();
            if handle_bytes > crate::wasm_runtime::MAX_MODULE_BYTES as u64
                || handle_bytes != total_size
            {
                handle.cancel();
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponseStreaming stream length {handle_bytes} mismatches advertised {total_size} or exceeds MAX_MODULE_BYTES ({}) from {peer_addr}",
                        crate::wasm_runtime::MAX_MODULE_BYTES
                    ),
                    cause: StreamAbortCause::PayloadInvalid,
                    peer_caused: true,
                    fragments_received: None,
                    total_fragments: None,
                });
            }
            if let Some(slot) = publish {
                slot.publish(crate::operations::get::piped_code::PipedCode::Stream {
                    stream: handle.clone(),
                    total_size,
                });
            }
            // The WASM download of a cold GET is part of the gateway's wait.
            let progress = crate::util::get_progress::AssemblyProgress::for_current_scope();
            let assemble_fut = assemble_noting_progress(
                handle.assemble(),
                || {
                    let received = handle.received_fragments();
                    if let Some(progress) = &progress {
                        progress.observe(received);
                    }
                    received
                },
                handle.fragment_gap_limit(),
            );
            let assembled_result = if let Some(deadline) = relay_deadline {
                let remaining =
                    deadline.saturating_duration_since(op_manager.ring.time_source.now());
                match tokio::time::timeout(remaining, assemble_fut).await {
                    Ok(res) => res,
                    Err(_elapsed) => {
                        handle.cancel();
                        return Err(AssemblyFailure {
                            message: format!(
                                "CodeResponseStreaming({code_hash}) assembly from {peer_addr} exceeded relay deadline"
                            ),
                            cause: StreamAbortCause::Cancelled,
                            peer_caused: false,
                            fragments_received: Some(handle.received_fragments() as u32),
                            total_fragments: Some(handle.total_fragments() as u32),
                        });
                    }
                }
            } else {
                assemble_fut.await
            };
            let assembled = match assembled_result {
                Ok(b) => b,
                Err(e) => {
                    let fragments_received = Some(handle.received_fragments() as u32);
                    let total_fragments = Some(handle.total_fragments() as u32);
                    handle.cancel();
                    return Err(AssemblyFailure::from_failure(
                        &StreamFailure::Assembly(e),
                        fragments_received,
                        total_fragments,
                    ));
                }
            };
            if assembled.len() > crate::wasm_runtime::MAX_MODULE_BYTES
                || assembled.len() as u64 != total_size
            {
                return Err(AssemblyFailure {
                    message: format!(
                        "CodeResponseStreaming assembled {} bytes (advertised {total_size}, max {}) from {peer_addr}",
                        assembled.len(),
                        crate::wasm_runtime::MAX_MODULE_BYTES
                    ),
                    cause: StreamAbortCause::PayloadInvalid,
                    peer_caused: true,
                    fragments_received: Some(handle.received_fragments() as u32),
                    total_fragments: Some(handle.total_fragments() as u32),
                });
            }
            assembled.to_vec()
        }
        other => {
            return Err(AssemblyFailure {
                message: format!("unexpected reply to FetchCode({code_hash}): {other}"),
                cause: StreamAbortCause::PayloadInvalid,
                peer_caused: false,
                fragments_received: None,
                total_fragments: None,
            });
        }
    };

    let actual_hash = CodeHash::from_code(&raw_bytes);
    if actual_hash != code_hash {
        return Err(AssemblyFailure {
            message: format!(
                "fetched WASM bytes hash {actual_hash} != expected {code_hash} from {peer_addr}"
            ),
            cause: StreamAbortCause::PayloadInvalid,
            peer_caused: true,
            fragments_received: None,
            total_fragments: None,
        });
    }
    let code = Arc::new(ContractCode::from(raw_bytes));
    if let Some(slot) = publish {
        // A stream already published stays published: its waiters have
        // forked it. An inline reply is published here.
        slot.publish_if_pending(crate::operations::get::piped_code::PipedCode::Inline(
            code.clone(),
        ));
    }
    Ok(code)
}

/// Resolve and cryptographically verify a `ContractContainer` from `(key, params)`
/// using local code first, falling back to a single-hop `GetMsg::FetchCode` pull
/// from `peer_addr` on a cache/disk miss (#5707).
async fn resolve_code_hash_contract(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    key: ContractKey,
    params: Parameters<'static>,
    priority: crate::contract::Priority,
) -> Result<ContractContainer, AssemblyFailure> {
    resolve_code_hash_contract_with_deadline(op_manager, peer_addr, key, params, priority, None)
        .await
}

/// [`resolve_code_hash_contract`] bounded by an optional outer `relay_deadline`
/// (#5829).
async fn resolve_code_hash_contract_with_deadline(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    key: ContractKey,
    params: Parameters<'static>,
    priority: crate::contract::Priority,
    relay_deadline: Option<tokio::time::Instant>,
) -> Result<ContractContainer, AssemblyFailure> {
    // Reject forged `(key, params)` immediately before any disk read or remote
    // `FetchCode` round-trip.
    if !crate::operations::put::verify_key_matches_params(&key, &params) {
        return Err(params_mismatch_failure(&key));
    }
    let code = obtain_code_with_deadline(
        op_manager,
        peer_addr,
        *key.code_hash(),
        priority,
        relay_deadline,
        None,
    )
    .await?;
    verify_and_cache_code_hash_contract(op_manager, &key, params, code)
}

fn params_mismatch_failure(key: &ContractKey) -> AssemblyFailure {
    AssemblyFailure {
        message: format!("code-hash GET params do not derive expected instance id for {key}"),
        cause: StreamAbortCause::PayloadInvalid,
        peer_caused: true,
        fragments_received: None,
        total_fragments: None,
    }
}

/// The WASM for `code_hash`: local code first, else one `FetchCode` pull from
/// `peer_addr` (#5707). The flag is true when the code was fetched. Fetched
/// code is NOT cached here: the caller caches it once it is known to belong
/// to a verified contract, so a forged header cannot make this node hold
/// code of the peer's choosing. `publish`, when given, receives the code or
/// the code stream as soon as it is known ([`fetch_remote_code_publishing`]).
async fn obtain_code_with_deadline(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    code_hash: CodeHash,
    priority: crate::contract::Priority,
    relay_deadline: Option<tokio::time::Instant>,
    publish: Option<&crate::operations::get::piped_code::PipedCodeSlot>,
) -> Result<(Arc<ContractCode<'static>>, bool), AssemblyFailure> {
    if let crate::node::LocalCodeLookup::Hit(local_code) =
        op_manager.lookup_local_code(code_hash, priority).await
    {
        if let Some(slot) = publish {
            slot.publish(crate::operations::get::piped_code::PipedCode::Inline(
                local_code.clone(),
            ));
        }
        return Ok((local_code, false));
    }
    let fetched =
        fetch_remote_code_publishing(op_manager, peer_addr, code_hash, relay_deadline, publish)
            .await?;
    Ok((fetched, true))
}

/// [`verify_code_hash_contract`], then caching code that was fetched for it.
fn verify_and_cache_code_hash_contract(
    op_manager: &OpManager,
    key: &ContractKey,
    params: Parameters<'static>,
    (code, fetched): (Arc<ContractCode<'static>>, bool),
) -> Result<ContractContainer, AssemblyFailure> {
    let contract = verify_code_hash_contract(key, params, code.clone())?;
    if fetched {
        op_manager.cache_recent_code(code);
    }
    Ok(contract)
}

/// Rebuild the container from `(key, params, code)` and verify it derives `key`.
fn verify_code_hash_contract(
    key: &ContractKey,
    params: Parameters<'static>,
    code: Arc<ContractCode<'static>>,
) -> Result<ContractContainer, AssemblyFailure> {
    reconstruct_and_verify_container(key, params, code).map_err(|reason| AssemblyFailure {
        message: format!("code-hash GET verification failed for {key}: {reason}"),
        cause: StreamAbortCause::PayloadInvalid,
        peer_caused: true,
        fragments_received: None,
        total_fragments: None,
    })
}

/// Claim and assemble a `GetMsg::ResponseCodeHashStreaming` payload (#5707).
async fn assemble_code_hash_stream_payload(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    stream_id: StreamId,
    expected_key: ContractKey,
    requested: &ContractInstanceId,
) -> Result<(GetCodeHashStreamingPayload, StreamProgress), AssemblyFailure> {
    assemble_code_hash_stream_payload_with_deadline(
        op_manager,
        peer_addr,
        stream_id,
        expected_key,
        requested,
        None,
    )
    .await
}

/// [`assemble_code_hash_stream_payload`] bounded by an optional outer
/// `relay_deadline` (#5829) so a missing or trickling code-hash state stream
/// on a relay cannot overrun the hop budget.
async fn assemble_code_hash_stream_payload_with_deadline(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    stream_id: StreamId,
    expected_key: ContractKey,
    requested: &ContractInstanceId,
    relay_deadline: Option<tokio::time::Instant>,
) -> Result<(GetCodeHashStreamingPayload, StreamProgress), AssemblyFailure> {
    if expected_key.id() != requested {
        note_reply_not_for_request();
        return Err(AssemblyFailure {
            message: format!(
                "code-hash stream header is for {expected_key}, not requested {requested}"
            ),
            cause: StreamAbortCause::PayloadInvalid,
            peer_caused: true,
            fragments_received: None,
            total_fragments: None,
        });
    }
    let claim_timeout = match relay_deadline {
        Some(deadline) => deadline
            .saturating_duration_since(op_manager.ring.time_source.now())
            .min(STREAM_CLAIM_TIMEOUT),
        None => STREAM_CLAIM_TIMEOUT,
    };
    if claim_timeout.is_zero() {
        return Err(AssemblyFailure {
            message: format!(
                "code-hash stream {stream_id} claim from {peer_addr} skipped: relay budget exhausted"
            ),
            cause: StreamAbortCause::ClaimTimeout,
            peer_caused: false,
            fragments_received: None,
            total_fragments: None,
        });
    }
    let handle = match claim_noting_progress(op_manager.orphan_stream_registry().claim_or_wait(
        peer_addr,
        stream_id,
        claim_timeout,
    ))
    .await
    {
        Ok(h) => h,
        Err(e) => {
            let is_timeout = matches!(e, OrphanStreamError::Timeout);
            if is_timeout {
                crate::node::network_status::record_stream_recv_abort_claim_timeout();
            }
            let mut failure = AssemblyFailure::from_failure(&StreamFailure::Claim(e), None, None);
            if relay_deadline.is_some()
                && claim_timeout < GET_RELAY_MIN_FORWARD_BUDGET
                && is_timeout
            {
                failure.peer_caused = false;
            }
            return Err(failure);
        }
    };
    // Publish fragment growth for a client GET's HTTP waiter (#6639); a no-op
    // on relay tasks, which serve no client.
    let progress = crate::util::get_progress::AssemblyProgress::for_current_scope();
    let assemble_fut = assemble_noting_progress(
        handle.assemble(),
        || {
            let received = handle.received_fragments();
            if let Some(progress) = &progress {
                progress.observe(received);
            }
            received
        },
        handle.fragment_gap_limit(),
    );
    let assembled_result = if let Some(deadline) = relay_deadline {
        let remaining = deadline.saturating_duration_since(op_manager.ring.time_source.now());
        match tokio::time::timeout(remaining, assemble_fut).await {
            Ok(res) => res,
            Err(_elapsed) => {
                handle.cancel();
                return Err(AssemblyFailure {
                    message: format!(
                        "code-hash stream {stream_id} assembly from {peer_addr} exceeded relay deadline"
                    ),
                    cause: StreamAbortCause::Cancelled,
                    peer_caused: false,
                    fragments_received: Some(handle.received_fragments() as u32),
                    total_fragments: Some(handle.total_fragments() as u32),
                });
            }
        }
    } else {
        assemble_fut.await
    };
    let bytes = match assembled_result {
        Ok(b) => b,
        Err(e) => {
            let fragments_received = Some(handle.received_fragments() as u32);
            let total_fragments = Some(handle.total_fragments() as u32);
            handle.cancel();
            return Err(AssemblyFailure::from_failure(
                &StreamFailure::Assembly(e),
                fragments_received,
                total_fragments,
            ));
        }
    };
    let fragments_received = Some(handle.received_fragments() as u32);
    let total_fragments = Some(handle.total_fragments() as u32);
    let payload: GetCodeHashStreamingPayload = match bincode::deserialize(&bytes) {
        Ok(p) => p,
        Err(e) => {
            crate::node::network_status::record_stream_recv_abort_deserialize(
                fragments_received,
                total_fragments,
            );
            return Err(AssemblyFailure {
                message: format!("deserialize GetCodeHashStreamingPayload: {e}"),
                cause: StreamAbortCause::Deserialize,
                peer_caused: true,
                fragments_received,
                total_fragments,
            });
        }
    };
    if payload.key.id() != expected_key.id()
        || payload.key.code_hash() != expected_key.code_hash()
        || payload.key.id() != requested
    {
        crate::node::network_status::record_stream_recv_abort_deserialize(
            fragments_received,
            total_fragments,
        );
        return Err(AssemblyFailure {
            message: format!(
                "code-hash stream key mismatch: expected {expected_key}, got {}",
                payload.key
            ),
            cause: StreamAbortCause::PayloadInvalid,
            peer_caused: true,
            fragments_received,
            total_fragments,
        });
    }
    Ok((
        payload,
        StreamProgress {
            fragments_received,
            total_fragments,
            state_stored: false,
        },
    ))
}

/// Send a code-hash-first GET Found response (`ResponseCodeHash` or
/// `ResponseCodeHashStreaming`) to a remote peer at or above
/// `CODE_HASH_FIRST_MIN_VERSION` (#5707).
#[allow(clippy::too_many_arguments)]
async fn relay_send_found_code_hash<CB>(
    op_manager: &OpManager,
    conn_manager: &CB,
    ctx: &mut crate::operations::op_ctx::OpCtx,
    tx: Transaction,
    instance_id: ContractInstanceId,
    upstream_addr: SocketAddr,
    key: ContractKey,
    state: WrappedState,
    code: Arc<ContractCode<'static>>,
    params: Parameters<'static>,
    hop_count: usize,
    stream_kind: crate::node::OutboundStreamKind,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    // Populate `contract_code_cache` BEFORE sending upstream so an immediate
    // single-hop `GetMsg::FetchCode` from `upstream_addr` hits O(1) without
    // racing `cache_contract_locally` or eviction.
    op_manager.cache_recent_code(code);

    let payload = GetCodeHashStreamingPayload { key, state, params };
    let payload_len = match bincode::serialized_size(&payload) {
        Ok(len) => len,
        Err(e) => {
            return Err(OpError::NotificationChannelError(format!(
                "Failed to size GET code-hash relay payload: {e}"
            )));
        }
    };

    if crate::operations::should_use_streaming(op_manager.streaming_threshold, payload_len as usize)
    {
        if let Err(refusal) = op_manager.outbound_payload_budget.precheck(
            upstream_addr,
            key,
            crate::node::outbound_budget::SharedPayloadKind::CodeHashStateAndParams,
            payload_len,
        ) {
            tracing::debug!(
                tx = %tx,
                contract = %key,
                target = %upstream_addr,
                total_size = payload_len,
                reason = %refusal,
                "GET relay (code-hash): response refused by outbound payload budget"
            );
            return Err(OpError::NotificationChannelError(format!(
                "GET code-hash response of {payload_len} bytes for {key} to {upstream_addr} refused: {refusal}"
            )));
        }
        let state_hash: [u8; 32] = blake3::hash(payload.state.as_ref()).into();
        let shared_key = crate::node::outbound_budget::SharedPayloadKey {
            contract: key,
            state_hash,
            kind: crate::node::outbound_budget::SharedPayloadKind::CodeHashStateAndParams,
        };
        let payload_bytes = match op_manager.outbound_payload_budget.try_reserve_shared(
            upstream_addr,
            shared_key,
            payload_len,
            || bincode::serialize(&payload),
        ) {
            Ok(bytes) => bytes,
            Err(err) => {
                return Err(OpError::NotificationChannelError(format!(
                    "GET code-hash response budget/serialize error for {key}: {err:?}"
                )));
            }
        };
        let sid = StreamId::next();
        let header = NetMessage::from(GetMsg::ResponseCodeHashStreaming {
            id: tx,
            instance_id,
            stream_id: sid,
            key,
            total_size: payload_bytes.len() as u64,
            hop_count,
        });
        let embedded = bincode::serialize(&header).ok().map(bytes::Bytes::from);
        ctx.send_fire_and_forget(upstream_addr, header)
            .await
            .map_err(|_| OpError::NotificationError)?;
        // Once the `ResponseCodeHashStreaming` header has been sent, do NOT
        // propagate a `send_stream` failure as `Err` (which would cause
        // `drive_relay_get` to emit a contradictory `Response{NotFound}` to the
        // same upstream); log and return `Ok(())` so upstream's stream claim
        // times out cleanly (parity with `pipe_stream`).
        if let Err(e) = conn_manager
            .send_stream(upstream_addr, sid, payload_bytes, embedded, stream_kind)
            .await
        {
            tracing::warn!(
                tx = %tx,
                contract = %key,
                %upstream_addr,
                %sid,
                error = %e,
                "GET relay (code-hash): send_stream failed AFTER ResponseCodeHashStreaming header went upstream"
            );
        }
        Ok(())
    } else {
        let msg = NetMessage::from(GetMsg::ResponseCodeHash {
            id: tx,
            instance_id,
            key: payload.key,
            state: payload.state,
            params: payload.params,
            hop_count,
        });
        ctx.send_fire_and_forget(upstream_addr, msg)
            .await
            .map_err(|_| OpError::NotificationError)
    }
}

/// RAII guard removing `incoming_tx` from `active_relay_get_txs` when a
/// `FetchCode` responder finishes or panics (#5707).
struct CodeFetchDedupGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
}

impl Drop for CodeFetchDedupGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_get_txs
            .remove(&self.incoming_tx);
    }
}

/// How long the `FetchCode` responder waits for this relay's own code fetch
/// to receive a reply when it piped the requester a code-hash body and holds
/// no code (#6606). Below `FETCH_CODE_TIMEOUT`, the requester's wait for the
/// reply header, so a reply sent at the end of it can still be claimed.
const PIPED_CODE_WAIT: std::time::Duration = std::time::Duration::from_secs(8);
// The requester's whole `FetchCode` reply wait is `FETCH_CODE_TIMEOUT`; the
// responder must answer inside it, with room for the reply to travel.
const _: () = assert!(PIPED_CODE_WAIT.as_millis() < FETCH_CODE_TIMEOUT.as_millis());

/// Send `requester` a `CodeResponseStreaming` header and pipe it a fork of
/// the code stream this relay's own code fetch is receiving (#6606). The fork
/// replays the stream from its start, so this works whether the transfer has
/// just begun or is nearly done. The requester verifies the bytes against the
/// code hash, as for any code stream.
#[allow(clippy::too_many_arguments)]
async fn serve_piped_code_stream<CB>(
    op_manager: &OpManager,
    conn_manager: &CB,
    ctx: &mut crate::operations::op_ctx::OpCtx,
    incoming_tx: Transaction,
    code_hash: CodeHash,
    requester: SocketAddr,
    stream: &crate::transport::IncomingStream,
    total_size: u64,
) where
    CB: NetworkBridge + Clone + Send + 'static,
{
    let sid = StreamId::next();
    let header = NetMessage::from(GetMsg::CodeResponseStreaming {
        id: incoming_tx,
        code_hash,
        stream_id: sid,
        total_size,
    });
    let embedded = bincode::serialize(&header).ok().map(bytes::Bytes::from);
    if let Err(err) = ctx.send_fire_and_forget(requester, header).await {
        tracing::debug!(
            tx = %incoming_tx,
            %code_hash,
            target = %requester,
            error = %err,
            "FetchCode responder: failed to send piped CodeResponseStreaming header"
        );
        return;
    }
    if let Err(err) = conn_manager
        .pipe_stream(
            requester,
            sid,
            stream.fork(),
            embedded,
            crate::node::OutboundStreamKind::GetRelay,
        )
        .await
    {
        tracing::debug!(
            tx = %incoming_tx,
            %code_hash,
            target = %requester,
            error = %err,
            "FetchCode responder: pipe of this relay's code stream failed"
        );
        return;
    }
    #[cfg(any(test, feature = "testing"))]
    op_manager
        .ring
        .relay_code_hash_streams
        .code_served_stream
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(not(any(test, feature = "testing")))]
    let _ = op_manager;
}

/// Handle a single-hop inbound `GetMsg::FetchCode` request (#5707), bounded by
/// `active_relay_get_txs` deduplication and `relay_driver_admission`. Replies
/// with inline `CodeResponse` (or `None` if absent) or `CodeResponseStreaming`
/// + raw WASM stream when the blob exceeds `streaming_threshold`.
pub(crate) async fn start_code_fetch_responder<CB>(
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    code_hash: CodeHash,
    upstream_addr: SocketAddr,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    if !op_manager.active_relay_get_txs.insert(incoming_tx) {
        RELAY_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(());
    }

    let permit = match op_manager
        .relay_driver_admission
        .try_admit_logged(upstream_addr, "get_fetch_code")
    {
        Ok(permit) => permit,
        Err(_refusal) => {
            op_manager.active_relay_get_txs.remove(&incoming_tx);
            let mut ctx = op_manager.op_ctx(incoming_tx);
            let msg = NetMessage::from(GetMsg::CodeResponse {
                id: incoming_tx,
                code_hash,
                code: None,
            });
            if let Err(err) = ctx.send_fire_and_forget(upstream_addr, msg).await {
                tracing::debug!(
                    tx = %incoming_tx,
                    %code_hash,
                    target = %upstream_addr,
                    error = %err,
                    "FetchCode responder: failed to send overload None reply"
                );
            }
            // Note: fire-and-forget never installed a `pending_op_results`
            // entry, so never call `release_pending_op_slot(incoming_tx)`.
            return Ok(());
        }
    };

    let dedup_guard = CodeFetchDedupGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
    };

    GlobalExecutor::spawn(async move {
        let _dedup_guard = dedup_guard;
        let _permit = permit;
        let mut ctx = op_manager.op_ctx(incoming_tx);
        let code = match op_manager
            .lookup_local_code(code_hash, crate::contract::Priority::NetworkRelay)
            .await
        {
            crate::node::LocalCodeLookup::Hit(c) => Some(c),
            crate::node::LocalCodeLookup::Miss => {
                // This node may have piped the requester a code-hash body
                // without holding its code (#6606): answer from its own
                // fetch of that code, never by fetching on the requester's
                // behalf.
                use crate::operations::get::piped_code::PipedCode;
                match op_manager
                    .piped_code
                    .wait_for_code(code_hash, upstream_addr, PIPED_CODE_WAIT)
                    .await
                {
                    Some(PipedCode::Inline(code)) => {
                        #[cfg(any(test, feature = "testing"))]
                        op_manager
                            .ring
                            .relay_code_hash_streams
                            .code_served_inline
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        Some(code)
                    }
                    Some(PipedCode::Stream { stream, total_size }) => {
                        serve_piped_code_stream(
                            &op_manager,
                            &conn_manager,
                            &mut ctx,
                            incoming_tx,
                            code_hash,
                            upstream_addr,
                            &stream,
                            total_size,
                        )
                        .await;
                        return;
                    }
                    Some(PipedCode::Pending | PipedCode::Unavailable) | None => None,
                }
            }
            crate::node::LocalCodeLookup::Overloaded => None,
        };
        match code {
            None => {
                let msg = NetMessage::from(GetMsg::CodeResponse {
                    id: incoming_tx,
                    code_hash,
                    code: None,
                });
                if let Err(err) = ctx.send_fire_and_forget(upstream_addr, msg).await {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %code_hash,
                        target = %upstream_addr,
                        error = %err,
                        "FetchCode responder: failed to send None reply"
                    );
                }
            }
            Some(code) => {
                let raw_len = code.data().len();
                if crate::operations::should_use_streaming(op_manager.streaming_threshold, raw_len)
                {
                    let synthetic_key = ContractKey::from_id_and_code(
                        ContractInstanceId::new(*code_hash),
                        code_hash,
                    );
                    let raw_len_u64 = raw_len as u64;
                    if op_manager
                        .outbound_payload_budget
                        .precheck(
                            upstream_addr,
                            synthetic_key,
                            crate::node::outbound_budget::SharedPayloadKind::CodeResponse,
                            raw_len_u64,
                        )
                        .is_err()
                    {
                        let msg = NetMessage::from(GetMsg::CodeResponse {
                            id: incoming_tx,
                            code_hash,
                            code: None,
                        });
                        if let Err(err) = ctx.send_fire_and_forget(upstream_addr, msg).await {
                            tracing::debug!(
                                tx = %incoming_tx,
                                %code_hash,
                                target = %upstream_addr,
                                error = %err,
                                "FetchCode responder: failed to send budget-refused None reply"
                            );
                        }
                    } else {
                        let state_hash: [u8; 32] = *code_hash;
                        let shared_key = crate::node::outbound_budget::SharedPayloadKey {
                            contract: synthetic_key,
                            state_hash,
                            kind: crate::node::outbound_budget::SharedPayloadKind::CodeResponse,
                        };
                        match op_manager.outbound_payload_budget.try_reserve_shared(
                            upstream_addr,
                            shared_key,
                            raw_len_u64,
                            || Ok::<Vec<u8>, std::convert::Infallible>(code.data().to_vec()),
                        ) {
                            Ok(payload_bytes) => {
                                let sid = StreamId::next();
                                let header = NetMessage::from(GetMsg::CodeResponseStreaming {
                                    id: incoming_tx,
                                    code_hash,
                                    stream_id: sid,
                                    total_size: payload_bytes.len() as u64,
                                });
                                let embedded =
                                    bincode::serialize(&header).ok().map(bytes::Bytes::from);
                                if ctx
                                    .send_fire_and_forget(upstream_addr, header)
                                    .await
                                    .is_ok()
                                {
                                    if let Err(err) = conn_manager
                                        .send_stream(
                                            upstream_addr,
                                            sid,
                                            payload_bytes,
                                            embedded,
                                            crate::node::OutboundStreamKind::GetServe,
                                        )
                                        .await
                                    {
                                        tracing::debug!(
                                            tx = %incoming_tx,
                                            %code_hash,
                                            target = %upstream_addr,
                                            error = %err,
                                            "FetchCode responder: send_stream failed"
                                        );
                                    }
                                }
                            }
                            Err(_) => {
                                let msg = NetMessage::from(GetMsg::CodeResponse {
                                    id: incoming_tx,
                                    code_hash,
                                    code: None,
                                });
                                if let Err(err) = ctx.send_fire_and_forget(upstream_addr, msg).await
                                {
                                    tracing::debug!(
                                        tx = %incoming_tx,
                                        %code_hash,
                                        target = %upstream_addr,
                                        error = %err,
                                        "FetchCode responder: failed to send reserve-failed None reply"
                                    );
                                }
                            }
                        }
                    }
                } else {
                    let msg = NetMessage::from(GetMsg::CodeResponse {
                        id: incoming_tx,
                        code_hash,
                        code: Some(code.data().to_vec()),
                    });
                    if let Err(err) = ctx.send_fire_and_forget(upstream_addr, msg).await {
                        tracing::debug!(
                            tx = %incoming_tx,
                            %code_hash,
                            target = %upstream_addr,
                            error = %err,
                            "FetchCode responder: failed to send inline CodeResponse"
                        );
                    }
                }
            }
        }
    });
    Ok(())
}

/// Build and send a `GetMsg::Response{Found}` (or code-hash-first variant for
/// capable remote peers, or `ResponseStreaming` when above threshold) to
/// `upstream_addr`. Returns an error on serialization or send failure.
///
/// `hop_count` is the forward-path hop count to embed in the Response:
/// `max_htl - incoming_htl` for the storer's initial Found, or the downstream
/// Response's `hop_count` preserved through the bubble-up chain.
#[allow(clippy::too_many_arguments)]
async fn relay_send_found<CB>(
    op_manager: &OpManager,
    conn_manager: &CB,
    tx: Transaction,
    instance_id: ContractInstanceId,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    key: ContractKey,
    state: WrappedState,
    contract: Option<ContractContainer>,
    hop_count: usize,
    stream_kind: crate::node::OutboundStreamKind,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    let mut ctx = op_manager.op_ctx(tx);
    // Originator-loopback: route via `send_local_loopback` to avoid
    // the wire-bound self-connection failure. See `relay_send_not_found`
    // for the full rationale. No streaming over loopback — there's no
    // network benefit and it avoids loopback-stream complexity.
    if originator_loopback {
        let msg = NetMessage::from(GetMsg::Response {
            id: tx,
            instance_id,
            result: GetMsgResult::Found {
                key,
                value: StoreResponse {
                    state: Some(state),
                    contract,
                },
            },
            hop_count,
        });
        return ctx
            .send_local_loopback(msg)
            .await
            .map_err(|_| OpError::NotificationError);
    }

    // Code-hash-first GET (#5707): when sending a Found response with contract
    // code to a remote peer at or above `CODE_HASH_FIRST_MIN_VERSION`, omit the
    // WASM binary and send `ResponseCodeHash` / `ResponseCodeHashStreaming`.
    if op_manager
        .ring
        .connection_manager
        .supports_code_hash_first(upstream_addr)
        && let Some(ref c) = contract
        && let Some((code, params)) = extract_code_and_params(c)
        && CodeHash::from_code(code.data()) == *key.code_hash()
        && *code.hash() == *key.code_hash()
        && crate::contract::wasm_is_valid_without_debug_sections(code.data()).is_ok()
    {
        return relay_send_found_code_hash(
            op_manager,
            conn_manager,
            &mut ctx,
            tx,
            instance_id,
            upstream_addr,
            key,
            state,
            code,
            params,
            hop_count,
            stream_kind,
        )
        .await;
    }

    // Remote upstream: stream large payloads instead of falling back to
    // message-level store-and-forward. The legacy GET producer (#3586,
    // removed by the task-per-tx migration) did exactly this; restoring
    // it here closes #4307. Mirrors `drive_relay_put`'s streaming-upgrade
    // producer branch (put/op_ctx_task.rs).
    //
    // Capture `includes_contract` BEFORE moving `contract` into the
    // payload, since the wire header needs it but serialization consumes
    // the contract.
    let includes_contract = contract.is_some();
    let payload = GetStreamingPayload {
        key,
        value: StoreResponse {
            state: Some(state),
            contract,
        },
    };
    // The length, without allocating, so a response the budget refuses is
    // never serialized.
    let payload_len = match bincode::serialized_size(&payload) {
        Ok(len) => len,
        Err(e) => {
            return Err(OpError::NotificationChannelError(format!(
                "Failed to size GET relay forward payload: {e}"
            )));
        }
    };

    if crate::operations::should_use_streaming(op_manager.streaming_threshold, payload_len as usize)
    {
        // The relay dedup gate bounds requests, not queued response bytes.
        // Charge this response to the recipient's source and to the node
        // BEFORE the header goes out; concurrent streams of the same response
        // share one serialized copy. The charge lives as long as the transport
        // holds the bytes. A refusal is an `Err`, which `drive_relay_get` answers
        // upstream with NotFound, so the requester moves on to its next peer.
        // A response the budget has no room for is refused on its length
        // alone, before the state is hashed.
        if let Err(refusal) = op_manager.outbound_payload_budget.precheck(
            upstream_addr,
            key,
            crate::node::outbound_budget::SharedPayloadKind::Legacy { includes_contract },
            payload_len,
        ) {
            tracing::debug!(
                tx = %tx,
                contract = %key,
                target = %upstream_addr,
                total_size = payload_len,
                reason = %refusal,
                "GET relay: response refused by the outbound payload budget"
            );
            return Err(OpError::NotificationChannelError(format!(
                "GET response of {payload_len} bytes for {key} to {upstream_addr} \
                 refused: {refusal}"
            )));
        }
        // The state's hash names the serialized copy that concurrent streams
        // of this response share. Only an admitted streamed response needs it.
        let state_hash: [u8; 32] = payload
            .value
            .state
            .as_ref()
            .map(|state| blake3::hash(state.as_ref()).into())
            .unwrap_or([0; 32]);
        let shared_key = crate::node::outbound_budget::SharedPayloadKey {
            contract: key,
            state_hash,
            kind: crate::node::outbound_budget::SharedPayloadKind::Legacy { includes_contract },
        };
        let payload_bytes = match op_manager.outbound_payload_budget.try_reserve_shared(
            upstream_addr,
            shared_key,
            payload_len,
            || bincode::serialize(&payload),
        ) {
            Ok(bytes) => bytes,
            Err(crate::node::outbound_budget::SharedReserveError::Refused(refusal)) => {
                // Debug: the driver logs the returned error at warn already.
                tracing::debug!(
                    tx = %tx,
                    contract = %key,
                    target = %upstream_addr,
                    total_size = payload_len,
                    reason = %refusal,
                    "GET relay: response refused by the outbound payload budget"
                );
                return Err(OpError::NotificationChannelError(format!(
                    "GET response of {payload_len} bytes for {key} to {upstream_addr} \
                     refused: {refusal}"
                )));
            }
            Err(crate::node::outbound_budget::SharedReserveError::Serialize(e)) => {
                return Err(OpError::NotificationChannelError(format!(
                    "Failed to serialize GET relay forward payload: {e}"
                )));
            }
            Err(crate::node::outbound_budget::SharedReserveError::LengthMismatch {
                charged,
                produced,
            }) => {
                return Err(OpError::NotificationChannelError(format!(
                    "GET relay payload serialized to {produced} bytes, charged {charged}"
                )));
            }
        };
        let sid = StreamId::next();
        tracing::info!(
            tx = %tx,
            contract = %key,
            target = %upstream_addr,
            total_size = payload_bytes.len(),
            %sid,
            phase = "relay_streaming_forward",
            "GET relay: payload exceeds threshold, streaming response upstream"
        );
        // NOTE: `hop_count` is intentionally NOT carried on the streaming
        // wire path — the `ResponseStreaming` variant has no such field
        // (unlike the inline `Response{Found}` below, which propagates
        // `hop_count`). This matches the legacy streaming producer's
        // limitation; transfer-rate routing observations on the originator
        // come from `total_size` instead, so the lost hop depth does not
        // degrade routing.
        let header = NetMessage::from(GetMsg::ResponseStreaming {
            id: tx,
            instance_id,
            stream_id: sid,
            key,
            total_size: payload_bytes.len() as u64,
            includes_contract,
        });
        // Embed a serialized copy of the metadata header in fragment #1
        // (fix #2757). On a lossy link the separately-sent fire-and-forget
        // header can be lost while fragments arrive — without self-describing
        // metadata the upstream waiter never matches the orphan stream and
        // the GET times out. Mirrors the forward path's `embedded`.
        let embedded = bincode::serialize(&header).ok().map(bytes::Bytes::from);
        if embedded.is_none() {
            tracing::warn!(
                tx = %tx,
                target = %upstream_addr,
                %sid,
                "GET relay: failed to serialize ResponseStreaming header for \
                 fragment-#1 embedding; sending stream without embedded metadata"
            );
        }
        // Install nothing — the upstream already has its waiter (it sent
        // us the Request). Send the metadata header first, then push the
        // raw fragments. Ordering matches the PUT producer.
        ctx.send_fire_and_forget(upstream_addr, header)
            .await
            .map_err(|_| OpError::NotificationError)?;
        conn_manager
            .send_stream(upstream_addr, sid, payload_bytes, embedded, stream_kind)
            .await
            .map_err(|e| {
                OpError::NotificationChannelError(format!("get relay send_stream failed: {e}"))
            })?;
        Ok(())
    } else {
        // Below threshold: inline Response{Found} (legacy behavior).
        let StoreResponse { state, contract } = payload.value;
        let msg = NetMessage::from(GetMsg::Response {
            id: tx,
            instance_id,
            result: GetMsgResult::Found {
                key,
                value: StoreResponse { state, contract },
            },
            hop_count,
        });
        ctx.send_fire_and_forget(upstream_addr, msg)
            .await
            .map_err(|_| OpError::NotificationError)
    }
}

/// Hosting attribution for a local store made by the GET forwarding driver:
/// did this node's OWN request put the contract here, or did someone else's
/// merely transit?
///
/// `node.rs` passes `originator_loopback = source_addr.is_none()` explicitly
/// when driving a locally-originated GET through this same forwarding driver,
/// so "this driver is running" does NOT imply transit. Counting that loopback as
/// transit defeats the whole point of the enum, which exists to separate our own
/// demand from someone else's. `start_relay_get` already applies the same
/// `originator_loopback` gate before `record_relayed_get`; this is the
/// hosting-side twin of it.
fn relay_get_hosting_cause(originator_loopback: bool) -> crate::ring::HostingCause {
    if originator_loopback {
        crate::ring::HostingCause::ClientGet
    } else {
        crate::ring::HostingCause::TransitGet
    }
}

/// Resolve code-hash-first GET replies (`InlineCodeHash` / `StreamingCodeHash`)
/// into `Terminal::InlineFound` before `drive_relay_get_inner`'s main outcome
/// match (#5707), so forwarding-before-caching, existence proofs, and
/// downstream subscriber registration stay centralized in the single
/// `InlineFound` arm. A `StreamingCodeHash` reaches this only for an upstream
/// that cannot take a code-hash reply; otherwise the relay pipes it
/// (`relay_pipes_code_hash_stream`, #6606), because assembling here is bounded
/// by `relay_deadline`.
async fn resolve_relay_code_hash_outcome(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    instance_id: &ContractInstanceId,
    peer_addr: SocketAddr,
    outcome: AttemptOutcome<Terminal>,
    relay_deadline: tokio::time::Instant,
) -> Result<AttemptOutcome<Terminal>, AssemblyFailure> {
    match outcome {
        AttemptOutcome::Terminal(Terminal::InlineCodeHash {
            key,
            state,
            params,
            hop_count,
        }) => {
            let contract = resolve_code_hash_contract_with_deadline(
                op_manager,
                peer_addr,
                key,
                params,
                crate::contract::Priority::NetworkRelay,
                Some(relay_deadline),
            )
            .await
            .inspect_err(|err| {
                tracing::warn!(
                    tx = %incoming_tx,
                    %instance_id,
                    contract = %key,
                    target = %peer_addr,
                    error = %err.message,
                    "GET relay: failed to resolve code-hash response, trying next peer"
                );
            })?;
            Ok(AttemptOutcome::Terminal(Terminal::InlineFound {
                key,
                state,
                contract: Some(contract),
                hop_count,
            }))
        }
        AttemptOutcome::Terminal(Terminal::StreamingCodeHash {
            key,
            stream_id,
            hop_count,
            ..
        }) => {
            let (payload, _) = assemble_code_hash_stream_payload_with_deadline(
                op_manager,
                peer_addr,
                stream_id,
                key,
                instance_id,
                Some(relay_deadline),
            )
            .await
            .inspect_err(|err| {
                tracing::warn!(
                    tx = %incoming_tx,
                    %instance_id,
                    contract = %key,
                    target = %peer_addr,
                    error = %err.message,
                    "GET relay: failed to assemble code-hash stream, trying next peer"
                );
            })?;
            let contract = resolve_code_hash_contract_with_deadline(
                op_manager,
                peer_addr,
                key,
                payload.params,
                crate::contract::Priority::NetworkRelay,
                Some(relay_deadline),
            )
            .await
            .inspect_err(|err| {
                    tracing::warn!(
                        tx = %incoming_tx,
                        %instance_id,
                        contract = %key,
                        target = %peer_addr,
                        error = %err.message,
                        "GET relay: failed to resolve code for streamed code-hash response, trying next peer"
                    );
                })?;
            Ok(AttemptOutcome::Terminal(Terminal::InlineFound {
                key,
                state: payload.state,
                contract: Some(contract),
                hop_count,
            }))
        }
        other @ (AttemptOutcome::Terminal(
            Terminal::InlineFound { .. } | Terminal::Streaming { .. } | Terminal::LocalCompletion,
        )
        | AttemptOutcome::Retry
        | AttemptOutcome::Unexpected) => Ok(other),
    }
}

/// Whether a relay pipes a downstream `ResponseCodeHashStreaming` reply
/// upstream as it arrives, instead of assembling the whole body first (#6606).
///
/// Piping needs an upstream that takes a code-hash reply: the relay forwards
/// the same `GetCodeHashStreamingPayload` bytes under a fresh stream id. An
/// older upstream needs the full contract in a legacy `ResponseStreaming`,
/// which can only be built from the assembled body, so it keeps the
/// assemble-then-forward path (`resolve_relay_code_hash_outcome`), whose
/// `relay_deadline` still bounds the body: a path through such an upstream
/// keeps the #6606 limit until it updates. The `originator_loopback` term is
/// defensive: a loopback relay forwards fire-and-forget and returns before any
/// reply is classified, so the originator receives the stream itself.
///
/// Why piping matters: assembling first must finish inside the hop's
/// `relay_deadline` (12 s..=57 s), so a body that takes longer to arrive
/// failed every relay on the path. A 50 MB state at about 1 MB/s takes 50 s
/// per hop, and the release soak's 50 MB GET failed as NotFound for exactly
/// this (#6606).
fn relay_pipes_code_hash_stream(
    op_manager: &OpManager,
    originator_loopback: bool,
    upstream_addr: SocketAddr,
) -> bool {
    !originator_loopback
        && op_manager
            .ring
            .connection_manager
            .supports_code_hash_first(upstream_addr)
}

/// What a relay's best-effort local copy of a piped code-hash stream came to
/// (#6606). Mirrors the bookkeeping of the legacy `ResponseStreaming` arm.
struct PipedCodeHashCopy {
    stream_assembled: bool,
    /// The body arrived but was unusable: undecodable, for another contract,
    /// or failing verification. The downstream is blamed, never credited.
    body_rejected: bool,
    forward_outcome: crate::ring::ForwardedGetOutcome,
    cached: CacheOutcome,
    /// The key the body carried, when it was for the requested contract.
    payload_key: Option<ContractKey>,
    /// The body was usable but the downstream did not supply valid code (it
    /// refused, sent code that does not match the hash, or the fetch failed in
    /// transit). Neither credited nor blamed: a holder may refuse for its
    /// outbound budget, and a refusal is not told apart from bad bytes.
    code_unavailable: bool,
}

/// Assemble the relay's held half of a piped code-hash stream and cache it
/// locally (#6606). Runs AFTER the pipe started, so nothing here delays the
/// upstream; a failure only means this node keeps no copy.
///
/// The code is obtained only once the body is in, from local storage or from
/// `peer_addr`, the downstream that sent the stream, as every code-hash
/// requester did before #6606. Asking while the body streams would be refused
/// by the downstream's outbound budget whenever the body is over its
/// per-source cap, which a 50 MB body is on most hosts. The reply goes to
/// `code_slot` as soon as it arrives, so the upstream's own `FetchCode` is
/// served from this one transfer.
///
/// Like the body, the code transfer is bounded only by the stream's fragment
/// gap, not by a deadline: a downstream that sends slowly keeps this driver
/// (and its relay admission permit) for as long as it keeps sending.
#[allow(clippy::too_many_arguments)]
async fn cache_piped_code_hash_stream(
    op_manager: &OpManager,
    tx: Transaction,
    handle: &crate::transport::IncomingStream,
    peer_addr: SocketAddr,
    instance_id: &ContractInstanceId,
    header_key: ContractKey,
    code_slot: &crate::operations::get::piped_code::PipedCodeSlot,
    hosting_cause: crate::ring::HostingCause,
    subscribe: bool,
    demand_origin: crate::ring::DemandOrigin,
) -> PipedCodeHashCopy {
    let mut copy = PipedCodeHashCopy {
        stream_assembled: false,
        body_rejected: false,
        forward_outcome: crate::ring::ForwardedGetOutcome::Found,
        cached: CacheOutcome::default(),
        payload_key: None,
        code_unavailable: false,
    };
    let bytes = match handle.assemble().await {
        Ok(bytes) => bytes,
        Err(e) => {
            handle.cancel();
            tracing::warn!(
                tx = %tx,
                %instance_id,
                error = %e,
                "GET relay (code-hash): stream assembly failed for local cache (pipe already sent)"
            );
            copy.forward_outcome = crate::ring::ForwardedGetOutcome::SendFailure;
            return copy;
        }
    };
    copy.stream_assembled = true;
    let payload: GetCodeHashStreamingPayload = match bincode::deserialize(&bytes) {
        Ok(payload) => payload,
        Err(e) => {
            tracing::warn!(
                tx = %tx,
                %instance_id,
                error = %e,
                "GET relay (code-hash): failed to deserialize piped payload for local cache"
            );
            copy.body_rejected = true;
            copy.forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
            return copy;
        }
    };
    if payload.key.id() != instance_id || payload.key.code_hash() != header_key.code_hash() {
        tracing::warn!(
            tx = %tx,
            requested = %instance_id,
            payload_key = %payload.key,
            "GET relay (code-hash): piped payload names another contract; not caching it \
             and not crediting the peer"
        );
        copy.body_rejected = true;
        copy.forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
        return copy;
    }
    if !crate::operations::put::verify_key_matches_params(&payload.key, &payload.params) {
        tracing::warn!(
            tx = %tx,
            contract = %payload.key,
            "GET relay (code-hash): piped payload params do not derive the contract id"
        );
        copy.body_rejected = true;
        copy.forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
        return copy;
    }
    let (code, fetched) = match obtain_code_with_deadline(
        op_manager,
        peer_addr,
        *payload.key.code_hash(),
        crate::contract::Priority::NetworkRelay,
        None,
        Some(code_slot),
    )
    .await
    {
        Ok(code) => code,
        Err(err) => {
            // The body was forwarded intact; only this node's copy is lost.
            tracing::debug!(
                tx = %tx,
                contract = %payload.key,
                error = %err.message,
                "GET relay (code-hash): no code for the piped body; keeping no local copy"
            );
            // A refusal and wrong code bytes carry the same cause, and a holder
            // may refuse for its outbound budget, so neither is blamed.
            copy.code_unavailable = true;
            return copy;
        }
    };
    let contract =
        match reconstruct_and_verify_container(&payload.key, payload.params, code.clone()) {
            Ok(contract) => contract,
            Err(reason) => {
                tracing::warn!(
                    tx = %tx,
                    contract = %payload.key,
                    %reason,
                    "GET relay (code-hash): piped payload failed verification; not caching it"
                );
                copy.body_rejected = true;
                copy.forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
                return copy;
            }
        };
    if fetched {
        op_manager.cache_recent_code(code);
    }
    copy.payload_key = Some(payload.key);
    copy.cached = cache_contract_locally(
        op_manager,
        instance_id,
        payload.key,
        payload.state,
        Some(contract),
        false,
        hosting_cause,
        subscribe,
        demand_origin,
    )
    .await;
    copy
}

/// Fewest bytes a streamed reply must carry before a relay trusts its arrival
/// time as a transfer-speed sample (#6643). (A piece count adds nothing: it is
/// derived from the declared size, which this already bounds.) Deliberately
/// independent of the configurable streaming threshold: that setting decides
/// when a payload streams, this decides when the timing is long enough to
/// measure, and raising the former must not silence relay samples.
const RELAY_SAMPLE_MIN_PAYLOAD: u64 = 64 * 1024;
/// Shortest first-to-last arrival span that counts as a measurement. A stream
/// that lands within this is one burst, and `size / span` would report a rate
/// far above anything the link sustains.
const RELAY_SAMPLE_MIN_SPAN: std::time::Duration = std::time::Duration::from_millis(20);
/// Highest rate one relay sample may report, in bytes per second. Field GET
/// rates are around 0.1-1 MB/s, and a peer's adjustment moves by a tenth of
/// each sample's distance from its curve, so one sample at 100 MiB/s would lift
/// a peer by about 10 MB/s, an order of magnitude above anything measured, and
/// a peer that answered with a small payload at burst speed could attract
/// routes that way. At 20 MiB/s one sample moves it by about 2 MB/s; a faster
/// stream is recorded at this rate.
const RELAY_SAMPLE_MAX_RATE: u64 = 20 * 1024 * 1024;

/// The route outcome a relay records for the downstream peer that served a
/// streamed GET reply it piped upstream.
///
/// A stream that assembled in full yields a timed `Success`, so relays feed the
/// transfer-speed model the way the originator does; without it 97% of nodes had
/// no speed sample and ranked next hops by failure rate alone (#6643). A stream
/// too small or too brief to time (see the `RELAY_SAMPLE_*`
/// constants) keeps the untimed credit, and a very fast one is recorded at the
/// rate cap.
///
/// What the sample measures: how fast bytes reached THIS node from the peer. A
/// relay whose own uplink is starved can slow its acknowledgements and window
/// updates, which lowers the rate the sender achieves, so the sample can blame
/// the downstream peer for the relay's own congestion. The originator's sample
/// has the same shape (its link to its first hop), and a peer is judged over
/// many relays, so this is accepted.
fn relay_stream_route_outcome(
    stream_assembled: bool,
    time_to_response_start: std::time::Duration,
    total_size: u64,
    transfer_time: std::time::Duration,
) -> crate::router::RouteOutcome {
    if stream_assembled
        && total_size >= RELAY_SAMPLE_MIN_PAYLOAD
        && transfer_time >= RELAY_SAMPLE_MIN_SPAN
    {
        let fastest =
            std::time::Duration::from_secs_f64(total_size as f64 / RELAY_SAMPLE_MAX_RATE as f64);
        crate::router::RouteOutcome::Success {
            time_to_response_start,
            payload_size: total_size as usize,
            payload_transfer_time: transfer_time.max(fastest),
        }
    } else {
        crate::router::RouteOutcome::SuccessUntimed
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_relay_get_inner<CB>(
    op_manager: &Arc<OpManager>,
    conn_manager: &CB,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    visited: VisitedPeers,
    fetch_contract: bool,
    subscribe: bool,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    let ring_max_htl = op_manager.ring.max_hops_to_live.max(1);
    let htl = htl.min(ring_max_htl);

    // Anchor the per-relay deadline at entry (before local GetQuery dwell) so
    // deeper hops always time out and bubble `NotFound` back before upstream's
    // own timeout fires (#5829). Shared across local lookup, greedy forward,
    // relay-side stream/code resolution, and any terminal consult.
    let entered = op_manager.ring.time_source.now();
    let relay_deadline =
        entered + relay_get_round_trip_timeout(htl.saturating_sub(1), ring_max_htl);

    let own_addr = op_manager.ring.connection_manager.get_own_addr();

    // Hosting attribution for EVERY local store this driver makes. Computed once
    // here, at the one place that knows whether this driver invocation is transit
    // at all, and threaded down — a per-callsite literal is how the loopback case
    // leaked into the transit row in the first place. See
    // `relay_get_hosting_cause` for why loopback is not transit; `start_relay_get`
    // applies the identical gate to `record_relayed_get`.
    let hosting_cause = relay_get_hosting_cause(originator_loopback);
    let demand_origin = if originator_loopback {
        // Originator loopback is paired with `drive_client_get_inner`, which
        // already credits the genuine client read once. Tagging loopback as
        // `RepairSubOp` prevents double-counting `client_read_count` or
        // inflating `read_count`.
        crate::ring::DemandOrigin::RepairSubOp
    } else {
        crate::ring::DemandOrigin::TransitGet
    };

    // ── Update visited set: mark this peer and the upstream ─────────────
    let mut new_visited = visited.with_transaction(&incoming_tx);
    if let Some(own_addr) = own_addr {
        new_visited.mark_visited(own_addr);
    }
    new_visited.mark_visited(upstream_addr);

    // ── Short-circuit 1: Local cache hit with interest ───────────────────
    let (local_value, local_fallback) = match check_local_with_interest_gate(
        op_manager,
        &instance_id,
        fetch_contract,
        originator_loopback,
    )
    .await
    {
        Ok(local) => local,
        // The handler refused the query for overload (ANT-2026-K0YQ8CG4).
        // Answer NotFound and do NOT forward: forwarding would pass the
        // overload on to the next hop. The requester moves on to
        // its next peer. The node's own client GET (originator loopback)
        // still goes to the network, since it has no other peer to try.
        Err(HandlerOverloaded) if !originator_loopback => {
            tracing::debug!(
                tx = %incoming_tx,
                %instance_id,
                %upstream_addr,
                phase = "local_query_refused",
                "GET relay: contract handler overloaded — sending NotFound upstream, not forwarding"
            );
            crate::operations::relay_admission::record_overload_not_found();
            let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
            relay_send_not_found(
                op_manager,
                incoming_tx,
                instance_id,
                upstream_addr,
                false,
                hop_count,
            )
            .await;
            return Ok(());
        }
        Err(HandlerOverloaded) => (None, None),
    };

    if let Some((key, state, contract)) = local_value {
        tracing::info!(
            tx = %incoming_tx,
            %instance_id,
            contract = %key,
            phase = "complete",
            "GET relay: contract found locally (active interest) — sending Found upstream"
        );

        // EXPERIMENT-ONLY (findability_probe): record that greedy routing REACHED
        // a live local copy at this peer (for the single-seeded-copy experiment
        // this is the rank-0 holder). NOT for ship.
        #[cfg(any(test, feature = "testing"))]
        {
            let visited = new_visited.clone();
            let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
            crate::operations::findability_probe::record_terminus(
                &op_manager.ring,
                crate::operations::findability_probe::ProbeOpKind::Get,
                &incoming_tx,
                crate::ring::Location::from(&instance_id),
                htl,
                hop_count,
                crate::operations::findability_probe::ProbeStopReason::Found,
                move |addr| visited.probably_visited(addr),
            );
        }

        // Register interest for the requester (mirrors get.rs:1447-1476).
        // register-after-state (step 10 §1a): safe to register BEFORE the cache
        // call below because this is the local-hit arm — `local_value` is
        // `Some`, so the contract's state is already present on disk. The
        // phantom (contract_in_use && !state) is impossible here.
        if subscribe {
            crate::operations::subscribe::register_downstream_subscriber(
                op_manager,
                &key,
                upstream_addr,
                None,
                None,
                &incoming_tx,
                " (relay loopback, piggybacked on GET)",
            )
            .await;
        } else if let Some(pkl) = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(upstream_addr)
        {
            let peer_key = crate::ring::interest::PeerKey::from(pkl.pub_key);
            // Refresh-if-present, register-if-absent (#4672). A bare
            // `register_peer_interest` inserts a fresh `PeerInterest` over an
            // existing entry, wiping its cached delta-sync summary and forcing
            // the next broadcast to this peer back to full state.
            //
            // Plain `refresh_peer_interest` here, NOT the `_with_upstream`
            // variant the subscribe finalizers use: this call passes
            // `is_upstream = false`, and asserting that on an existing entry
            // would DOWNGRADE a peer that is legitimately our upstream, which is
            // the `Unsubscribe` routing target. A GET requester's interest must
            // not clear an upstream edge established by SUBSCRIBE.
            //
            // One acquisition, via the refresh's own bool — NOT
            // `get_peer_interest(..).is_some()`, which clones the cached
            // summary (state-sized on the contracts that matter) purely to test
            // presence, and can lose the registration if the entry is removed
            // between the two lookups.
            let is_new = if op_manager
                .interest_manager
                .refresh_peer_interest(&key, &peer_key)
            {
                false
            } else {
                op_manager.interest_manager.register_peer_interest_from(
                    &key,
                    peer_key,
                    None,
                    false,
                    crate::ring::interest::InterestRegistrationSource::Get,
                )
            };
            if is_new {
                // #4359 (MUST-FIX 1): a remote GET with subscribe=false still
                // registers the requester's interest, making them a viable
                // broadcast target. Flush any deferred fresh-contract broadcast
                // so a cold-id PUT that gave up reaches this requester.
                op_manager.flush_pending_broadcast_on_interest(&key).await;
            }
        }

        // Forward upstream FIRST to keep cache work off the critical
        // path (issue #4155). `cache_contract_locally` enqueues a
        // GetQuery + PutQuery on the single-threaded `contract_handling`
        // event loop; the PutQuery runs WASM `validate_state` (and may
        // recursively `RequestRelated` with a 10s
        // `RELATED_FETCH_TIMEOUT`). When that queue is backed up,
        // per-hop dwell can reach many seconds. Forwarding first drops
        // the upstream-visible per-hop dwell from O(validate_state) to
        // O(channel_send).
        //
        // Caching ALWAYS runs after forwarding, even when forwarding
        // returns Err, so the hosting bookkeeping for state this node holds
        // does not depend on the send. The send error is deferred via `let send_result`
        // and propagated after the cache call.
        //
        // R4 (this site) and R10 read from the local store, so the
        // `state_matches` short-circuit inside `cache_contract_locally`
        // skips the expensive PutQuery — the perf win is concentrated
        // at R12a (downstream-Found bubble-up). We still reorder R4/R10
        // uniformly so the invariant "forward before cache" holds across
        // every relay-driver callsite and a future refactor can't
        // accidentally re-introduce cache-before-forward at any one site.
        //
        // The forwarded bytes get re-validated at the next hop /
        // originator, so the relay doesn't need to validate locally to
        // forward safely. `is_client_requester=false` on the cache
        // call: relay peers must not set the sticky
        // `local_client_access` flag — that's exclusively for the
        // client-originating node. Legacy mirror: `get.rs:2260-2262`
        // gates on `is_original_requester`.
        // R4 (local cache hit): this relay IS the storer. hop_count =
        // max_htl - htl_we_received.
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        let send_result = relay_send_found(
            op_manager,
            conn_manager,
            incoming_tx,
            instance_id,
            upstream_addr,
            originator_loopback,
            key,
            state.clone(),
            contract.clone(),
            hop_count,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await;
        if !originator_loopback {
            cache_contract_locally(
                op_manager,
                &instance_id,
                key,
                state,
                contract,
                false,
                hosting_cause,
                subscribe,
                demand_origin,
            )
            .await;
        }
        send_result?;
        return Ok(());
    }

    // ── Short-circuit 2: HTL = 0, nothing fresh to serve ─────────────────
    // Runs AFTER the local-hit arm above on purpose: a peer that holds a
    // fresh copy answers Found whatever the HTL. HTL only bounds FORWARDING,
    // so HTL = 0 never forwards but must not hide a copy this node serves at
    // any other HTL (the sim trace in ~/code/scratch/placement-gap/TRACE.md:
    // a GET reached the holder exactly at HTL 0 and got NotFound). Reaching
    // here means the local arm found no FRESH copy. A stale-but-hosted copy
    // (`local_fallback`: no local interest, still in the update mesh) is served
    // as well, exactly as the exhaustion arm below serves it: at HTL 0 routing
    // is exhausted by definition (this node cannot forward), so the same rule
    // applies. Fresh copy first, fallback second, NotFound only with neither.
    if htl == 0 {
        if let Some((key, state, contract)) = local_fallback {
            tracing::info!(
                tx = %incoming_tx,
                %instance_id,
                contract = %key,
                htl = 0,
                "GET relay: HTL exhausted — serving local fallback"
            );
            // Forward upstream first, cache after (#4155), as at R4 and R10.
            let hop_count = op_manager.ring.max_hops_to_live;
            // EXPERIMENT-ONLY (findability_probe), as at R4: record that a GET
            // reached a live local copy. NOT for ship.
            #[cfg(any(test, feature = "testing"))]
            {
                let visited = new_visited.clone();
                crate::operations::findability_probe::record_terminus(
                    &op_manager.ring,
                    crate::operations::findability_probe::ProbeOpKind::Get,
                    &incoming_tx,
                    crate::ring::Location::from(&instance_id),
                    htl,
                    hop_count,
                    crate::operations::findability_probe::ProbeStopReason::Found,
                    move |addr| visited.probably_visited(addr),
                );
            }
            let send_result = relay_send_found(
                op_manager,
                conn_manager,
                incoming_tx,
                instance_id,
                upstream_addr,
                originator_loopback,
                key,
                state.clone(),
                contract.clone(),
                hop_count,
                crate::node::OutboundStreamKind::GetServe,
            )
            .await;
            if !originator_loopback {
                cache_contract_locally(
                    op_manager,
                    &instance_id,
                    key,
                    state,
                    contract,
                    false,
                    hosting_cause,
                    subscribe,
                    demand_origin,
                )
                .await;
            }
            send_result?;
            return Ok(());
        }
        tracing::warn!(
            tx = %incoming_tx,
            %instance_id,
            %upstream_addr,
            htl = 0,
            phase = "not_found",
            "GET relay: HTL exhausted — sending NotFound upstream"
        );
        if let Some(event) = crate::tracing::NetEventLog::get_not_found(
            &incoming_tx,
            &op_manager.ring,
            instance_id,
            Some(op_manager.ring.max_hops_to_live),
            None,
        ) {
            op_manager
                .ring
                .register_events(either::Either::Left(event))
                .await;
        }
        // HTL=0 path: the original Request reached us with htl already at 0,
        // meaning the request traversed the full max_htl forward hops to get
        // here. hop_count = max_htl - 0 = max_htl.
        let hop_count = op_manager.ring.max_hops_to_live;
        // EXPERIMENT-ONLY (findability_probe): record the HTL-exhaustion GET
        // terminus. NOT for ship.
        #[cfg(any(test, feature = "testing"))]
        {
            let visited = new_visited.clone();
            crate::operations::findability_probe::record_terminus(
                &op_manager.ring,
                crate::operations::findability_probe::ProbeOpKind::Get,
                &incoming_tx,
                crate::ring::Location::from(&instance_id),
                htl,
                hop_count,
                crate::operations::findability_probe::ProbeStopReason::HtlZero,
                move |addr| visited.probably_visited(addr),
            );
        }
        relay_send_not_found(
            op_manager,
            incoming_tx,
            instance_id,
            upstream_addr,
            originator_loopback,
            hop_count,
        )
        .await;
        return Ok(());
    }

    // ── Retry loop: forward to downstream peers ──────────────────────────
    // `tried` tracks the exact addrs we've attempted for retry counting.
    // The bloom filter `new_visited` acts as the skip list for
    // `k_closest_potentially_hosting` (it already has own_addr and
    // upstream_addr marked in).
    let mut tried: Vec<SocketAddr> = Vec::new();
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        tried.push(own_addr);
    }
    tried.push(upstream_addr);

    let mut retries: usize = 0;

    // Labels this relay's downstream attempts for the local router (#5657).
    // A downstream NotFound is held until this search resolves: a later
    // Found (or a local fallback copy) proves the contract exists and turns it
    // into a Failure; otherwise dropping the recorder at return applies
    // `ambiguous_not_found_policy` (not trained). Timeouts and send failures
    // are labelled immediately. Each peer at most once.
    let mut recorder = RouteAttemptRecorder::new(
        op_manager.ring.clone(),
        instance_id,
        crate::node::network_status::OpType::Get,
        AttemptOrigin::Relay,
    );

    // Terminal advertisement consult (hosting redesign piece C, invariant 5).
    // Lazily built the first time location routing is exhausted; each entry
    // is an advertised host to forward to (off the direct routing path).
    let mut local_fallback = local_fallback;
    // Whether this node hosted `instance_id` before forwarding downstream.
    // Used to feed unbiased `!hosted` forwarded-GET outcomes into the
    // alternative-retrievability observation ring (#6636). Check both
    // `local_fallback` and `HostingCache` by instance_id directly so an
    // already-hosted contract whose local lookup was skipped or overloaded
    // is never misclassified as `!hosted`.
    let was_hosted_before_forward = local_fallback
        .as_ref()
        .is_some_and(|(k, _, _)| op_manager.ring.is_hosting_contract(k))
        || op_manager
            .ring
            .is_hosting_contract(&synthetic_key(&instance_id));
    let mut last_forward_outcome = crate::ring::ForwardedGetOutcome::NotFound;
    let mut did_send_forward = false;
    let mut consult_targets: Option<std::vec::IntoIter<(PeerKeyLocation, SocketAddr)>> = None;
    // True while the current attempt targets a consulted advertised host (so
    // its Found reply is attributed to the consult telemetry, not routing).
    // Assigned by every non-returning arm of the peer-selection match below.
    let mut consult_active: bool;
    // True when the most recent forward on `incoming_tx` produced NO reply
    // (timeout or send-failure). In that state the awaited peer may still send
    // a LATE reply on the reused tx, which would satisfy a freshly-registered
    // consult waiter and bubble a false result — so we do NOT consult after a
    // failed forward (Codex P2). Reset by any forward that received a reply.
    let mut last_forward_failed = false;
    // Telemetry only: time this relay spent waiting on downstream peers, and
    // how many of those waits ended in a timeout (silent downstream peers).
    let mut downstream_wait_ms: u64 = 0;
    let mut downstream_timeout_attempts: u32 = 0;
    // True once at least one location-routing forward has happened. When
    // `relay_advance_to_next_peer` returns None on the FIRST iteration (no
    // routing candidate at all), consulting is a no-op — every advertised host
    // is either a visited connection (excluded) or a not-ready/transient one
    // that k_closest deliberately skips — so we skip the consult there for
    // counter accuracy and parity with SUBSCRIBE's `candidates.is_empty()`
    // branch. The consult's value is reaching an unvisited advertised neighbor
    // the single greedy forward (MAX_RELAY_RETRIES) skipped, which requires a
    // routing forward to have occurred.
    let mut did_forward = false;

    // Retry diversity (#5660): on the originator's own loopback, the peers its
    // retry loop asked this relay not to pick as the attempt's first hop, and
    // the first hop it chose itself, if any. Applied to that pick only;
    // `new_visited`, which is forwarded, never carries them.
    let (first_hop_exclusions, first_hop_pin) = if originator_loopback {
        let registry = op_manager.attempt_hop_registry();
        (
            registry.first_hop_exclusions(&incoming_tx),
            registry.first_hop_pin(&incoming_tx),
        )
    } else {
        (Vec::new(), None)
    };

    loop {
        // Pick next downstream peer.
        let (peer, peer_addr) = match relay_advance_to_next_peer(
            op_manager,
            &instance_id,
            &mut tried,
            &mut retries,
            &new_visited,
            &first_hop_exclusions,
            first_hop_pin,
        ) {
            Some(p) => {
                consult_active = false;
                did_forward = true;
                p
            }
            None => {
                // Location routing exhausted → this relay is a terminus for
                // the key. Prefer any (stale) local fallback we already hold —
                // existing behavior, not a dead-end.
                if let Some((key, state, contract)) = local_fallback.take() {
                    // NOT `recorder.contract_exists()`: this node's own copy may
                    // be stale or held by nobody else, so it proves nothing
                    // about what the downstream NotFound peer could reach.
                    tracing::info!(
                        tx = %incoming_tx,
                        %instance_id,
                        contract = %key,
                        "GET relay: all peers exhausted — serving local fallback"
                    );
                    // Forward upstream FIRST to keep cache off the critical
                    // path (issue #4155 — see top-of-loop comment above the
                    // R4 callsite for the full rationale). Cache ALWAYS
                    // runs after forwarding so LRU/TTL bookkeeping fires
                    // even when the forward errors. Relay path:
                    // `is_client_requester=false` on the cache call.
                    // R10 (local fallback): this relay is acting as the
                    // storer; same hop_count semantics as R4.
                    let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                    let send_result = relay_send_found(
                        op_manager,
                        conn_manager,
                        incoming_tx,
                        instance_id,
                        upstream_addr,
                        originator_loopback,
                        key,
                        state.clone(),
                        contract.clone(),
                        hop_count,
                        crate::node::OutboundStreamKind::GetServe,
                    )
                    .await;
                    if !originator_loopback {
                        cache_contract_locally(
                            op_manager,
                            &instance_id,
                            key,
                            state,
                            contract,
                            false,
                            hosting_cause,
                            subscribe,
                            demand_origin,
                        )
                        .await;
                    }
                    send_result?;
                    return Ok(());
                }

                // This relay has exhausted its single greedy routing forward
                // (MAX_RELAY_RETRIES = 1) without finding the contract, and
                // holds no local copy. Before declaring a findability
                // dead-end, consult the host advertisements our neighbors
                // broadcast for this key (invariant 5) and try the closest
                // UNVISITED advertised hosts the retry cap skipped — the "one
                // hop off the routing path" case.
                //
                // `consult_advertised_hosts` returns ONLY peers that already
                // advertised hosting — nothing is pushed or cached, so this is
                // not the speculative-pre-replication anti-pattern. Each
                // candidate is marked tried + visited so the existing dedup
                // prevents loops, and the forward below carries HTL-1.
                //
                // This does NOT re-introduce the removed 3^HTL per-hop retry
                // fan-out: a *local* lookup gates the forward, so a
                // truly-absent contract (no neighbor advertised it) triggers
                // ZERO extra network forwards; and each relay adds at most
                // MAX_TERMINAL_CONSULT_HOSTS forwards, only on the NotFound
                // return path. It can fire at an intermediate relay (not only
                // the deepest terminus), which is intended: the advertised host
                // is a neighbor of THIS relay, invisible to the deeper terminus.
                //
                // LOAD-BEARING assumption: "an advertised host almost always
                // HAS the contract, so the bubble-up halts at the first Found."
                // The rare exception is a host that evicted the contract but
                // whose removal-announce (`on_contract_unhosted`) was lost while
                // it is still a ring connection — the consult can then turn it
                // into a re-routing relay (branching 1 → toward relay fan-out).
                // That branching is bounded and does NOT recreate the 3^HTL
                // tx-minting bug: (a) HTL-1 caps depth; (b) the visited bloom is
                // carried on the forward so no peer is re-probed; (c) the
                // consult only targets CURRENTLY-CONNECTED advertised peers; and
                // (d) eviction retracts the advertisement, so the window is
                // small and self-closing. If a future change weakens any of
                // these, re-evaluate this site.
                //
                // Only consult when the previous forward received a reply; a
                // timed-out / send-failed forward may still reply late on the
                // reused tx and satisfy the consult waiter (Codex P2). And only
                // consult when a routing forward actually happened
                // (`did_forward`) — a no-candidate terminus consult is a no-op
                // (parity with SUBSCRIBE). Either way, skip the consult and
                // report NotFound — the same outcome as before the consult.
                // EXPERIMENT-ONLY (findability_probe): when scatter is disabled,
                // also suppress the piece-C advertisement consult so the GET-reach
                // measurement isolates PURE greedy routing (the consult is a
                // separate advertisement-based findability layer). NOT for ship.
                #[cfg(any(test, feature = "testing"))]
                let consult_suppressed = crate::operations::findability_probe::scatter_disabled();
                #[cfg(not(any(test, feature = "testing")))]
                let consult_suppressed = false;
                let remaining_budget =
                    relay_deadline.saturating_duration_since(op_manager.ring.time_source.now());
                let consult_candidate = if last_forward_failed
                    || !did_forward
                    || consult_suppressed
                    || remaining_budget < GET_RELAY_MIN_FORWARD_BUDGET
                {
                    None
                } else {
                    let targets = consult_targets.get_or_insert_with(|| {
                        let tried_snapshot = tried.clone();
                        let visited_snapshot = new_visited.clone();
                        crate::operations::consult_advertised_hosts(
                            op_manager,
                            &instance_id,
                            MAX_TERMINAL_CONSULT_HOSTS,
                            move |addr| {
                                tried_snapshot.contains(&addr)
                                    || visited_snapshot.probably_visited(addr)
                            },
                        )
                        .into_iter()
                    });
                    targets.next()
                };
                if let Some((consult_peer, consult_addr)) = consult_candidate {
                    tried.push(consult_addr);
                    new_visited.mark_visited(consult_addr);
                    consult_active = true;
                    tracing::debug!(
                        tx = %incoming_tx,
                        %instance_id,
                        target = %consult_addr,
                        "GET relay: terminus consulting advertised host off routing path"
                    );
                    crate::router::dataset::record_bypass(
                        crate::node::network_status::OpType::Get,
                        crate::ring::Location::from(&instance_id),
                        &consult_peer,
                        crate::router::dataset::UncapturedReason::TerminalConsult,
                    );
                    (consult_peer, consult_addr)
                } else {
                    // Dead-end confirmed: no usable advertised host (or every
                    // advertised host was already tried / also failed). Record
                    // a still-not-found outcome only if a consult actually ran
                    // (`consult_targets` was built) — not when it was skipped
                    // after a failed forward. A resolved consult would have
                    // returned from the Found arm above, so this is reached
                    // only when no consult forward succeeded.
                    if consult_targets.is_some() {
                        crate::operations::record_terminal_consult_outcome(false);
                    }
                    tracing::warn!(
                        tx = %incoming_tx,
                        %instance_id,
                        %upstream_addr,
                        phase = "not_found",
                        "GET relay: all peers exhausted — sending NotFound upstream"
                    );
                    // Exhaustion NotFound: this relay is reporting its own
                    // exhaustion of downstream candidates. hop_count is its
                    // forward depth (max_htl - htl).
                    let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                    // EXPERIMENT-ONLY (findability_probe): the pure-routing
                    // GET-reach terminus — greedy routing (+ consult) could not
                    // reach the copy from here. The closer-neighbor field splits
                    // connectivity-gap from routing-give-up. NOT for ship.
                    #[cfg(any(test, feature = "testing"))]
                    {
                        let visited = new_visited.clone();
                        let tried_snapshot = tried.clone();
                        crate::operations::findability_probe::record_terminus(
                            &op_manager.ring,
                            crate::operations::findability_probe::ProbeOpKind::Get,
                            &incoming_tx,
                            crate::ring::Location::from(&instance_id),
                            htl,
                            hop_count,
                            crate::operations::findability_probe::ProbeStopReason::RoutingExhausted,
                            move |addr| {
                                tried_snapshot.contains(&addr) || visited.probably_visited(addr)
                            },
                        );
                    }
                    if let Some(event) = crate::tracing::NetEventLog::get_not_found(
                        &incoming_tx,
                        &op_manager.ring,
                        instance_id,
                        Some(hop_count),
                        Some((downstream_wait_ms, downstream_timeout_attempts)),
                    ) {
                        op_manager
                            .ring
                            .register_events(either::Either::Left(event))
                            .await;
                    }
                    if did_send_forward && !originator_loopback {
                        op_manager.ring.record_forwarded_get_outcome(
                            &instance_id,
                            was_hosted_before_forward,
                            last_forward_outcome,
                        );
                    }
                    relay_send_not_found(
                        op_manager,
                        incoming_tx,
                        instance_id,
                        upstream_addr,
                        originator_loopback,
                        hop_count,
                    )
                    .await;
                    return Ok(());
                }
            }
        };

        // NOTE: legacy path sends a ForwardingAck upstream before forwarding
        // downstream so the upstream's GC can extend its timer on slow
        // multi-hop chains. In the driver relay driver we OMIT that
        // ack: the ack carried `incoming_tx` (which equals the upstream's
        // `attempt_tx` on a relay-to-relay hop), so it matched the
        // upstream's capacity-1 `pending_op_results` waiter and arrived
        // FIRST, before the real Response. `classify` returned
        // `Unexpected`, causing upstream to abandon the downstream probe
        // and spawn a new attempt. That amplified to 3^HTL spawns per
        // origination under ci-fault-loss, driving the 63GB RSS explosion
        // (workflow runs 24600168871 / 24600634908 / 24601267577).
        //
        // Originator's `send_to_and_await` keeps `OPERATION_TTL` (60s), while
        // upstream relays use HTL-scaled `relay_get_round_trip_timeout` budgets
        // (#5829) so deeper silent hops time out and answer `NotFound` before
        // their upstream expires.

        // Guard before emitting telemetry or dispatching on the wire: if local
        // handler dwell or an earlier attempt left less than the minimum viable
        // forward budget (`GET_RELAY_MIN_FORWARD_BUDGET`), skip forwarding so
        // we neither send a doomed request nor falsely blame a healthy peer.
        // Strictly smaller than `GET_RELAY_TERMINAL_BUDGET` (12 s) so `htl == 1`
        // relays still forward normally after real wall-clock local `GetQuery`
        // latency (#5829).
        let pre_forward_budget = if originator_loopback {
            None
        } else {
            let remaining =
                relay_deadline.saturating_duration_since(op_manager.ring.time_source.now());
            if remaining < GET_RELAY_MIN_FORWARD_BUDGET {
                last_forward_failed = true;
                continue;
            }
            Some(remaining)
        };

        tracing::debug!(
            tx = %incoming_tx,
            %instance_id,
            target = %peer,
            target_addr = %peer_addr,
            phase = "forward",
            "GET relay: forwarding request to downstream peer"
        );

        // Emit get_request telemetry for the relay forward.
        let new_htl = htl.saturating_sub(1);
        let new_htl = match pre_forward_budget {
            // Clamp forwarded HTL (for both ordinary forwards and terminal
            // consults) to what `remaining` budget can cover with at least
            // `GET_RELAY_HOP_MARGIN` headroom so local dwell or an earlier
            // attempt cannot grant a downstream relay a deadline later than
            // ours (#5829). `pre_forward_budget` is `None` on
            // `originator_loopback`.
            Some(remaining) => new_htl.min(max_affordable_forward_htl(remaining)),
            None => new_htl,
        };
        if let Some(event) = crate::tracing::NetEventLog::get_request(
            &incoming_tx,
            &op_manager.ring,
            instance_id,
            peer.clone(),
            new_htl,
            op_manager
                .ring
                .connection_manager
                .get_peer_by_addr(upstream_addr),
        ) {
            op_manager
                .ring
                .register_events(either::Either::Left(event))
                .await;
        }

        // Forward downstream using the INCOMING tx (end-to-end preservation,
        // matching legacy relay semantics). Minting a fresh `attempt_tx`
        // per retry was the 3^HTL amplifier: downstream peers saw every
        // retry as a brand-new Request, spawned a fresh relay subtree,
        // and the aggregate spawn rate reached 7M/100s in ci-fault-loss
        // (workflow run 24601908758). Reusing `incoming_tx` keeps the
        // pending_op_results callback bound to a single key per hop;
        // retries re-register the same callback after the previous
        // attempt's receiver was consumed by timeout or reply.
        let request = NetMessage::from(GetMsg::Request {
            id: incoming_tx,
            instance_id,
            fetch_contract,
            htl: new_htl,
            visited: new_visited.clone(),
            subscribe,
        });

        // Originator-loopback: when the relay driver runs on the
        // originator's own node, `incoming_tx == client_tx`. Calling
        // `send_to_and_await(peer_addr, ...)` would install a NEW
        // `pending_op_results[client_tx]` callback OVERWRITING the
        // originator's `start_client_get` waiter (`handle_op_execution`
        // calls `state.pending_op_results.insert(...)` which overwrites).
        // The peer's downstream Response would then land in the
        // relay-driver's callback and never reach the client driver.
        //
        // Fix: in originator-loopback, fire-and-forget the downstream
        // Request and exit without awaiting — `send_fire_and_forget`
        // dispatches a callback whose receiver is dropped, so
        // `handle_op_execution` skips the insert (closed-callback
        // guard at p2p_protoc.rs). The peer's eventual Response
        // returns over the wire, and the bypass at
        // `handle_pure_network_message_v1` forwards it to the
        // originator's still-installed callback. The client driver
        // owns retry semantics; the relay driver has nothing to add.
        // Mirrors `drive_relay_put`'s originator-loopback branch.
        let mut ctx = op_manager.op_ctx(incoming_tx);
        if originator_loopback {
            // Tell the client driver's retry loop which peer this attempt
            // really went to, so its outcome is attributed to that peer
            // (#5657). Recorded before the dispatch so a reply can never beat
            // it; cleared if the dispatch fails locally.
            op_manager
                .attempt_hop_registry()
                .record_hop(&incoming_tx, &peer);
            if let Err(err) = ctx.send_fire_and_forget(peer_addr, request).await {
                op_manager.attempt_hop_registry().clear_hop(&incoming_tx);
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %peer,
                    error = %err,
                    "GET relay (loopback, loopback): \
                     send_fire_and_forget failed"
                );
                // Fall through to NotFound — client driver waiter
                // owns the retry decision.
                return Err(err);
            }
            // The local dispatch has returned: stamp it; the hop's share of
            // the attempt is counted from here (#5657).
            op_manager.attempt_hop_registry().touch_hop(&incoming_tx);
            // Exit driver: client driver owns the response handling.
            return Ok(());
        }

        let attempt_timeout =
            relay_deadline.saturating_duration_since(op_manager.ring.time_source.now());
        if attempt_timeout.is_zero() {
            // `register_events().await` consumed the entire remaining budget;
            // exit to exhaustion without dispatching a 0 ms wait or blaming `peer`.
            last_forward_failed = true;
            continue;
        }
        // Telemetry only (`downstream_wait_ms`): not read by any decision, so
        // not simulation-visible.
        did_send_forward = true;
        let wait_started = tokio::time::Instant::now();
        // The node's time source (virtual in simulation), for the route
        // sample: tokio's clock does not advance with simulated wire time.
        let attempt_sent_at = op_manager.ring.time_source.now();
        let round_trip =
            tokio::time::timeout(attempt_timeout, ctx.send_to_and_await(peer_addr, request)).await;
        // Request sent to reply received, for the timed route sample a
        // streamed reply may yield below, read as the reply arrives.
        let reply_latency = op_manager
            .ring
            .time_source
            .now()
            .saturating_duration_since(attempt_sent_at);
        downstream_wait_ms =
            downstream_wait_ms.saturating_add(wait_started.elapsed().as_millis() as u64);

        // Always release the slot so the next retry can re-register.
        op_manager.release_pending_op_slot(incoming_tx).await;

        let reply = match round_trip {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => {
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %peer,
                    error = %err,
                    "GET relay: send_to_and_await failed; advancing to next peer"
                );
                // Feed the relay's failed peer choice into the local Router
                // so future routing decisions de-prioritize this peer. Without
                // this hook, only originator-side failures train the router
                // and per-peer dashboard panels stay empty on relay-heavy nodes.
                // Same gate as the client path: a local callback drop
                // (`NotificationError`) or a disconnect of some other peer is
                // not this hop's doing.
                let own_hop_disconnected = matches!(
                    &err,
                    OpError::PeerDisconnected { peer } if *peer == peer_addr
                );
                recorder.record_attempt(
                    Some(&peer),
                    AttemptFailure::SendFailure,
                    own_hop_disconnected,
                );
                last_forward_outcome = crate::ring::ForwardedGetOutcome::SendFailure;
                // No reply received — the awaited peer may reply late on the
                // reused tx, so do NOT consult after this (Codex P2).
                last_forward_failed = true;
                // Continue loop to try next peer.
                new_visited.mark_visited(peer_addr);
                continue;
            }
            Err(_elapsed) => {
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %peer,
                    htl = new_htl,
                    timeout_ms = attempt_timeout.as_millis() as u64,
                    "GET relay: attempt timed out; advancing to next peer"
                );
                downstream_timeout_attempts = downstream_timeout_attempts.saturating_add(1);
                recorder.record_attempt(Some(&peer), AttemptFailure::Timeout, true);
                last_forward_outcome = crate::ring::ForwardedGetOutcome::Timeout;
                // Timed out with no reply — the peer may reply late on the
                // reused tx, so do NOT consult after this (Codex P2).
                last_forward_failed = true;
                new_visited.mark_visited(peer_addr);
                continue;
            }
        };

        // A reply was received on `incoming_tx` (the only path past the
        // `round_trip` match), so the awaited peer will not reply late — it is
        // safe to consult after this attempt (Codex P2). Reset regardless of
        // how the reply classifies below.
        last_forward_failed = false;

        // The reply envelope's instance id, for the existence-proof check
        // below (#5657).
        let reply_instance_id = if let NetMessage::V1(NetMessageV1::Get(
            GetMsg::Response { instance_id, .. }
            | GetMsg::ResponseStreaming { instance_id, .. }
            | GetMsg::ResponseCodeHash { instance_id, .. }
            | GetMsg::ResponseCodeHashStreaming { instance_id, .. },
        )) = &reply
        {
            Some(*instance_id)
        } else {
            None
        };

        // Classify the reply.
        let (attempt_outcome, reply_for_another_key) = classify_checked(&instance_id, reply);
        // A streamed code-hash reply is piped upstream as it arrives (#6606)
        // when the upstream can take a code-hash reply: see the
        // `StreamingCodeHash` arm below. Only otherwise is it resolved here,
        // which assembles the whole body within `relay_deadline` before
        // anything goes upstream.
        #[cfg(any(test, feature = "testing"))]
        if !originator_loopback
            && matches!(
                attempt_outcome,
                AttemptOutcome::Terminal(Terminal::StreamingCodeHash { .. })
            )
        {
            op_manager
                .ring
                .relay_code_hash_streams
                .received
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let pipe_code_hash_stream =
            relay_pipes_code_hash_stream(op_manager, originator_loopback, upstream_addr)
                && matches!(
                    attempt_outcome,
                    AttemptOutcome::Terminal(Terminal::StreamingCodeHash { .. })
                );
        let attempt_outcome = if pipe_code_hash_stream {
            attempt_outcome
        } else {
            match resolve_relay_code_hash_outcome(
                op_manager,
                incoming_tx,
                &instance_id,
                peer_addr,
                attempt_outcome,
                relay_deadline,
            )
            .await
            {
                Ok(outcome) => outcome,
                Err(err) => {
                    recorder.record_attempt(
                        Some(&peer),
                        AttemptFailure::SendFailure,
                        err.peer_caused,
                    );
                    last_forward_outcome = crate::ring::ForwardedGetOutcome::SendFailure;
                    new_visited.mark_visited(peer_addr);
                    continue;
                }
            }
        };
        // Terminal-consult telemetry is NOT recorded here: attributing a Found
        // reply from a consulted host at classify time would be premature,
        // because delivery of that Found can still fail by a fallible
        // side-effect below — `send_result?` for InlineFound, `claim_or_wait`
        // for Streaming (the #4345 "classify terminal before a fallible side
        // effect" anti-pattern). `resolved_found` is instead recorded inside
        // the InlineFound / Streaming arms AFTER that side-effect succeeds, so
        // a send/claim failure correctly leaves the op to record
        // still-not-found at the exhaustion arm.
        match attempt_outcome {
            AttemptOutcome::Terminal(Terminal::InlineFound {
                key,
                state,
                contract,
                hop_count: downstream_hop_count,
            }) => {
                tracing::info!(
                    tx = %incoming_tx,
                    %instance_id,
                    contract = %key,
                    phase = "relay_found",
                    "GET relay: downstream returned Found — forwarding upstream then caching locally"
                );

                // Feed the relay's successful peer choice into the local
                // Router. Without this hook, only originator-side successes
                // train the failure-probability model and per-peer dashboard
                // panels stay empty on relay-heavy nodes. In-memory only,
                // safe to run before forwarding.
                crate::operations::record_relay_route_event(
                    op_manager,
                    peer.clone(),
                    crate::ring::Location::from(&instance_id),
                    crate::router::RouteOutcome::SuccessUntimed,
                    crate::node::network_status::OpType::Get,
                );

                // Bubble up to upstream FIRST to keep cache off the
                // critical path (issue #4155 — full rationale at the
                // R4 callsite earlier in this fn). This is THE site
                // where the perf win matters: a freshly-arrived
                // downstream payload has no `state_matches`
                // short-circuit yet, so the PutQuery runs full WASM
                // `validate_state` + `update_state`. Caching ALWAYS
                // runs after forwarding so LRU/TTL and
                // `announce_contract_hosted` semantics are preserved
                // even on send error.
                // Preserve the storer-side hop_count so the originator
                // sees the *forward* depth from Request to storer, not
                // the depth from Request to this relay.
                let send_result = relay_send_found(
                    op_manager,
                    conn_manager,
                    incoming_tx,
                    instance_id,
                    upstream_addr,
                    originator_loopback,
                    key,
                    state.clone(),
                    contract.clone(),
                    downstream_hop_count,
                    crate::node::OutboundStreamKind::GetRelay,
                )
                .await;

                // Cache locally (relay opportunistically caches forwarded
                // Found payloads). `is_client_requester=false` so this node
                // does NOT set `mark_local_client_access` — the sticky flag
                // belongs to the upstream client-originating node, not a
                // forwarder. The host-formation sequence (announce included)
                // DOES run when this cache newly hosts the contract with its
                // state held locally (`forms_host`), so first-time hosting at
                // a relay is still broadcast (matches legacy `get.rs:2370`,
                // which announces on any first-time relay cache).
                let cached = if !originator_loopback {
                    cache_contract_locally(
                        op_manager,
                        &instance_id,
                        key,
                        state,
                        contract,
                        false,
                        hosting_cause,
                        subscribe,
                        demand_origin,
                    )
                    .await
                } else {
                    CacheOutcome::default()
                };
                if !originator_loopback {
                    op_manager.ring.record_forwarded_get_outcome(
                        &instance_id,
                        was_hosted_before_forward,
                        crate::ring::ForwardedGetOutcome::Found,
                    );
                }
                let state_present = cached.local_copy;
                // Existence proof (#5657) requires state from THIS reply that
                // this node accepted; an older local copy proves nothing about
                // the peer. It settles earlier NotFounds as failures.
                if cached.accepted_remote
                    && is_existence_proof(&instance_id, &key, reply_instance_id.as_ref())
                {
                    recorder.contract_exists();
                }
                send_result?;

                // Register the requester as a downstream subscriber (subscribe
                // only), gated on actually holding state after the cache
                // (register-after-state, step 10 §1a). Registering only once we
                // hold state makes the phantom (contract_in_use && !state)
                // unrepresentable and closes the findability gap where a
                // subscribe=true GET relayed a Found through this hop but never
                // recorded the requester's demand (so updates never reached it).
                // On cache failure (put rejected / no contract code) we register
                // NOTHING; the chain hole heals on the requester's next renewal.
                if subscribe && state_present {
                    crate::operations::subscribe::register_downstream_subscriber(
                        op_manager,
                        &key,
                        upstream_addr,
                        None,
                        None,
                        &incoming_tx,
                        " (relay, inline Found GET response)",
                    )
                    .await;
                }
                // Delivery succeeded (`send_result?` did not return): a
                // consulted advertised host closed the dead-end. Record now,
                // AFTER the fallible upstream forward, not at classify time.
                // This arm returns, so exactly one consult outcome is recorded.
                if consult_active {
                    crate::operations::record_terminal_consult_outcome(true);
                }
                return Ok(());
            }
            AttemptOutcome::Terminal(Terminal::Streaming {
                key,
                stream_id,
                includes_contract,
                total_size,
            }) => {
                // Downstream answered with a streaming response. Restore the
                // relay fork+pipe forward (reverted #3586 / port plan §7,
                // issue #4307): claim the inbound stream, fork it, send the
                // metadata header upstream, then pipe fragments onward. The
                // relay caches a best-effort local copy from the held handle
                // AFTER initiating the pipe. Mirrors
                // `drive_relay_put_streaming`.
                tracing::info!(
                    tx = %incoming_tx,
                    %instance_id,
                    contract = %key,
                    target = %peer,
                    %stream_id,
                    total_size,
                    phase = "relay_streaming_forward",
                    "GET relay: downstream returned ResponseStreaming — forwarding stream upstream"
                );

                // ── Step 1: Claim the inbound stream (atomic dedup). The
                //    DOWNSTREAM peer (`peer_addr`) is the responder. Bound by
                //    `relay_deadline` (#5829) so a missing stream does not
                //    stall the relay for 60 s and cascade timeouts upstream.
                let claim_timeout = relay_deadline
                    .saturating_duration_since(op_manager.ring.time_source.now())
                    .min(STREAM_CLAIM_TIMEOUT);
                if claim_timeout.is_zero() {
                    tracing::warn!(
                        tx = %incoming_tx,
                        %stream_id,
                        target = %peer,
                        "GET relay: relay budget exhausted before stream claim; advancing"
                    );
                    last_forward_outcome = crate::ring::ForwardedGetOutcome::Timeout;
                    new_visited.mark_visited(peer_addr);
                    continue;
                }
                let handle = match op_manager
                    .orphan_stream_registry()
                    .claim_or_wait(peer_addr, stream_id, claim_timeout)
                    .await
                {
                    Ok(h) => h,
                    Err(OrphanStreamError::AlreadyClaimed) => {
                        // Dedup, NOT a routing failure: another task already
                        // owns this stream. Do NOT record a Failure route
                        // event here — the downstream peer behaved correctly.
                        tracing::debug!(
                            tx = %incoming_tx,
                            %stream_id,
                            "GET relay: inbound stream already claimed (dedup), skipping"
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        tracing::warn!(
                            tx = %incoming_tx,
                            %stream_id,
                            target = %peer,
                            error = %e,
                            "GET relay: orphan stream claim failed; advancing to next peer"
                        );
                        // The downstream advertised a `ResponseStreaming`
                        // header but never delivered an assemblable stream
                        // (timeout / claim error) — a genuine routing failure
                        // for this peer. Train the router the same way the
                        // transport-failure arms above do, so a peer that
                        // stalls on stream delivery gets de-prioritised
                        // instead of being re-selected. (AlreadyClaimed above
                        // is deliberately NOT counted — that's dedup, not a
                        // failure.) If the claim window was already shorter
                        // than `GET_RELAY_MIN_FORWARD_BUDGET` because the
                        // forward itself consumed most of `relay_deadline`,
                        // do not blame the peer for timeout.
                        let is_timeout = matches!(e, OrphanStreamError::Timeout);
                        let blame = stream_failure_is_peer_caused(&StreamFailure::Claim(e))
                            && !(is_timeout && claim_timeout < GET_RELAY_MIN_FORWARD_BUDGET);
                        recorder.record_attempt(Some(&peer), AttemptFailure::SendFailure, blame);
                        last_forward_outcome = if is_timeout {
                            crate::ring::ForwardedGetOutcome::Timeout
                        } else {
                            crate::ring::ForwardedGetOutcome::SendFailure
                        };
                        // Treat as a failed attempt — try another peer.
                        new_visited.mark_visited(peer_addr);
                        continue;
                    }
                };

                // NOTE: the terminal-consult `resolved_found` for a streaming
                // reply is recorded only AFTER the payload is actually
                // delivered — the loopback cache (below) or the remote
                // `pipe_stream` success (Step 3). Recording here, right after
                // the claim, would be a false positive: assembly, the header
                // send, and the pipe can all still fail without the requester
                // receiving the Found result.

                // ── Step 2: Loopback safety net. If upstream IS us
                //    (originator-loopback edge — rare), assemble + cache
                //    locally instead of piping to self. This branch is
                //    cache-only with NO wire Response: relay-loopback
                //    initiators (GC-spawned retries / start_targeted_op
                //    auto-fetch) only need the local cache populated — the
                //    interactive client GET uses the separate
                //    `drive_client_get_inner` driver, which owns its own
                //    client delivery.
                if originator_loopback {
                    match handle.assemble().await {
                        Ok(bytes) => match bincode::deserialize::<GetStreamingPayload>(&bytes) {
                            Ok(payload) => {
                                if let Some(state) = payload.value.state {
                                    let contract = if includes_contract {
                                        payload.value.contract
                                    } else {
                                        None
                                    };
                                    let stored = cache_contract_locally(
                                        op_manager,
                                        &instance_id,
                                        payload.key,
                                        state,
                                        contract,
                                        false,
                                        hosting_cause,
                                        subscribe,
                                        demand_origin,
                                    )
                                    .await
                                    .accepted_remote;
                                    // Existence proof (#5657) requires state
                                    // this node stored.
                                    if stored
                                        && is_existence_proof(
                                            &instance_id,
                                            &payload.key,
                                            reply_instance_id.as_ref(),
                                        )
                                    {
                                        recorder.contract_exists();
                                    }
                                    // Loopback delivery succeeded (state cached
                                    // locally): a consulted advertised host
                                    // closed the dead-end.
                                    if consult_active {
                                        crate::operations::record_terminal_consult_outcome(true);
                                    }
                                } else {
                                    tracing::warn!(
                                        tx = %incoming_tx,
                                        %stream_id,
                                        "GET relay (loopback): streamed payload has no state"
                                    );
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    tx = %incoming_tx,
                                    %stream_id,
                                    error = %e,
                                    "GET relay (loopback): failed to deserialize streamed payload"
                                );
                            }
                        },
                        Err(e) => {
                            handle.cancel();
                            tracing::warn!(
                                tx = %incoming_tx,
                                %stream_id,
                                error = %e,
                                "GET relay (loopback): stream assembly failed"
                            );
                        }
                    }
                    return Ok(());
                }

                // ── Step 3: Forward path (remote upstream). Fork, send
                //    metadata header, pipe — BEFORE any local assemble/cache.
                //    Re-key with a FRESH outbound stream_id per hop.
                let outbound_sid = StreamId::next();
                let forked = handle.fork();
                let header = GetMsg::ResponseStreaming {
                    id: incoming_tx,
                    instance_id,
                    stream_id: outbound_sid,
                    key,
                    total_size,
                    includes_contract,
                };
                let header_net = NetMessage::from(header);
                // Serialize metadata for embedding in fragment #1 (fix #2757).
                let embedded = bincode::serialize(&header_net).ok().map(bytes::Bytes::from);

                // Committed to forking + piping to a remote upstream: count
                // this streaming-forward hop (test-only; see counter doc).
                #[cfg(any(test, feature = "testing"))]
                RELAY_GET_STREAMING_FORWARD_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

                // Send the metadata header BEFORE piping. The upstream
                // already has its waiter installed (it sent us the Request),
                // so a fire-and-forget header suffices.
                op_manager
                    .op_ctx(incoming_tx)
                    .send_fire_and_forget(upstream_addr, header_net)
                    .await
                    .map_err(|_| OpError::NotificationError)?;

                // `pipe_stream` spawns a background task and returns
                // promptly, so this does not block on the full transfer.
                //
                // Do NOT `?` this error: the `ResponseStreaming` header has
                // already gone upstream (see send above), so the upstream is
                // committed to assembling a stream. Propagating the error
                // would bubble up to `drive_relay_get`, which sends a
                // compensating `Response{NotFound}` to the SAME upstream — a
                // contradictory double-signal that stalls the upstream ~60s
                // on `claim_or_wait`. Instead, log and return cleanly so the
                // upstream's claim simply times out without a NotFound. We do
                // NOT fall through to the local-cache step: the held `handle`
                // may be partial after a pipe failure.
                let kind = crate::node::OutboundStreamKind::GetRelay;
                if let Err(e) = conn_manager
                    .pipe_stream(upstream_addr, outbound_sid, forked, embedded, kind)
                    .await
                {
                    tracing::warn!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        %outbound_sid,
                        error = %e,
                        "GET relay: pipe_stream failed AFTER the ResponseStreaming \
                         header already went upstream; letting the upstream's claim \
                         time out cleanly rather than sending a contradictory NotFound"
                    );
                    return Ok(());
                }

                // Remote delivery committed: the ResponseStreaming header went
                // upstream and `pipe_stream` started successfully. A consulted
                // advertised host closed the dead-end — record now, AFTER the
                // fallible header send + pipe, not at claim time.
                if consult_active {
                    crate::operations::record_terminal_consult_outcome(true);
                }

                // ── Step 4 (after Step 6): the route outcome for the downstream
                //    peer is recorded once the payload has been read, because
                //    the key inside the stream body can only be compared with
                //    the requested key after assembly. The header already went
                //    upstream and the body is piped as it arrives; holding the
                //    pipe back until assembly would stall the upstream's stream
                //    claim. The originator rejects a payload whose key differs
                //    from the one it asked for, and nothing is cached under it.

                // ── Step 6: Best-effort local cache (legacy parity — relays
                //    cache forwarded payloads). `fork()` SHARES the buffer,
                //    so the held `handle` can still assemble. On error, log
                //    and continue — the pipe already succeeded. The returned
                //    bool (state-present-after) gates Step 7's registration.
                // An unusable body (another contract, or undecodable) blames
                // the downstream instead of crediting it.
                let mut body_rejected = false;
                let mut stream_forward_outcome = crate::ring::ForwardedGetOutcome::Found;
                let assembly_result = handle.assemble().await;
                // First fragment to last, as the stream's own buffer recorded
                // them. Not claim-to-assembled: the header can be handled after
                // the fragments have arrived (the claim then finds a finished
                // stream and measures 0), and the cache work below is not
                // transfer time.
                let transfer_time = handle.arrival_span().unwrap_or_default();
                let stream_assembled = assembly_result.is_ok();
                let state_present = match assembly_result {
                    Ok(bytes) => match bincode::deserialize::<GetStreamingPayload>(&bytes) {
                        Ok(payload) if !reply_key_matches_request(&instance_id, &payload.key) => {
                            tracing::warn!(
                                tx = %incoming_tx,
                                requested = %instance_id,
                                payload_key = %payload.key,
                                "GET relay: streamed payload key differs from the requested \
                                 key; not caching it and not crediting the peer"
                            );
                            body_rejected = true;
                            stream_forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
                            false
                        }
                        Ok(payload) => {
                            if let Some(state) = payload.value.state {
                                let contract = if includes_contract {
                                    payload.value.contract
                                } else {
                                    None
                                };
                                let cached = cache_contract_locally(
                                    op_manager,
                                    &instance_id,
                                    payload.key,
                                    state,
                                    contract,
                                    false,
                                    hosting_cause,
                                    subscribe,
                                    demand_origin,
                                )
                                .await;
                                // Existence proof (#5657) requires state from
                                // this reply that this node accepted.
                                if cached.accepted_remote
                                    && is_existence_proof(
                                        &instance_id,
                                        &payload.key,
                                        reply_instance_id.as_ref(),
                                    )
                                {
                                    recorder.contract_exists();
                                }
                                cached.local_copy
                            } else {
                                tracing::warn!(
                                    tx = %incoming_tx,
                                    %stream_id,
                                    "GET relay: streamed payload has no state; skipping local cache"
                                );
                                stream_forward_outcome =
                                    crate::ring::ForwardedGetOutcome::WrongReply;
                                false
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                tx = %incoming_tx,
                                %stream_id,
                                error = %e,
                                "GET relay: failed to deserialize streamed payload for local cache"
                            );
                            body_rejected = true;
                            stream_forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
                            false
                        }
                    },
                    Err(e) => {
                        handle.cancel();
                        tracing::warn!(
                            tx = %incoming_tx,
                            %stream_id,
                            error = %e,
                            "GET relay: stream assembly failed for local cache (pipe already sent)"
                        );
                        stream_forward_outcome = crate::ring::ForwardedGetOutcome::SendFailure;
                        false
                    }
                };

                // ── Step 4: Record the relay route event for the downstream
                //    peer that served the stream: a failure if the body named
                //    another contract, otherwise it behaved correctly.
                if body_rejected {
                    recorder.record_attempt(Some(&peer), AttemptFailure::WrongReply, true);
                } else {
                    // A fully assembled stream is a transfer-speed sample for
                    // the downstream peer: `total_size` bytes in `transfer_time`
                    // as measured here. A stream that did not assemble keeps
                    // the untimed credit it always had (no measurement to
                    // record; the failure paths above are unchanged).
                    let outcome = relay_stream_route_outcome(
                        stream_assembled,
                        reply_latency,
                        total_size,
                        transfer_time,
                    );
                    crate::operations::record_relay_route_event(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&instance_id),
                        outcome,
                        crate::node::network_status::OpType::Get,
                    );
                }
                op_manager.ring.record_forwarded_get_outcome(
                    &instance_id,
                    was_hosted_before_forward,
                    stream_forward_outcome,
                );

                // ── Step 7: Subscriber-forwarding parity (subscribe only).
                //    register-after-state (step 10 §1a): moved AFTER the Step 6
                //    cache and gated on `state_present`. Registering the
                //    requester as a downstream subscriber only once we actually
                //    hold state makes the phantom (contract_in_use && !state)
                //    unrepresentable. On stream-assembly failure we register
                //    NOTHING (was: register-before-cache, which left a phantom on
                //    assembly failure); the chain hole heals on the requester's
                //    next renewal — acceptable (D-CACHE-RET).
                if subscribe && state_present {
                    crate::operations::subscribe::register_downstream_subscriber(
                        op_manager,
                        &key,
                        upstream_addr,
                        None,
                        None,
                        &incoming_tx,
                        " (relay, streamed GET response)",
                    )
                    .await;
                }

                return Ok(());
            }
            AttemptOutcome::Terminal(Terminal::StreamingCodeHash {
                key,
                stream_id,
                total_size,
                hop_count: downstream_hop_count,
            }) => {
                // Reached only when `pipe_code_hash_stream` held above: the
                // upstream takes a code-hash reply, so the body is piped on
                // as it arrives (#6606), like the legacy `ResponseStreaming`
                // arm. Assembling it first had to finish inside
                // `relay_deadline`, which a large body cannot.
                tracing::info!(
                    tx = %incoming_tx,
                    %instance_id,
                    contract = %key,
                    target = %peer,
                    %stream_id,
                    total_size,
                    phase = "relay_streaming_forward",
                    "GET relay: downstream returned ResponseCodeHashStreaming — piping stream upstream"
                );

                // ── Step 1: Claim the inbound stream, bounded by
                //    `relay_deadline` (#5829). Only the claim is bounded: the
                //    transfer itself runs past the deadline through the pipe.
                let claim_timeout = relay_deadline
                    .saturating_duration_since(op_manager.ring.time_source.now())
                    .min(STREAM_CLAIM_TIMEOUT);
                if claim_timeout.is_zero() {
                    tracing::warn!(
                        tx = %incoming_tx,
                        %stream_id,
                        target = %peer,
                        "GET relay (code-hash): relay budget exhausted before stream claim; advancing"
                    );
                    last_forward_outcome = crate::ring::ForwardedGetOutcome::Timeout;
                    new_visited.mark_visited(peer_addr);
                    continue;
                }
                let handle = match op_manager
                    .orphan_stream_registry()
                    .claim_or_wait(peer_addr, stream_id, claim_timeout)
                    .await
                {
                    Ok(h) => h,
                    Err(OrphanStreamError::AlreadyClaimed) => {
                        // Dedup: another task owns this stream. Not a routing
                        // failure (see the legacy streaming arm).
                        tracing::debug!(
                            tx = %incoming_tx,
                            %stream_id,
                            "GET relay (code-hash): inbound stream already claimed (dedup), skipping"
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        tracing::warn!(
                            tx = %incoming_tx,
                            %stream_id,
                            target = %peer,
                            error = %e,
                            "GET relay (code-hash): orphan stream claim failed; advancing to next peer"
                        );
                        // Same labelling as the legacy streaming arm's claim.
                        let is_timeout = matches!(e, OrphanStreamError::Timeout);
                        let blame = stream_failure_is_peer_caused(&StreamFailure::Claim(e))
                            && !(is_timeout && claim_timeout < GET_RELAY_MIN_FORWARD_BUDGET);
                        recorder.record_attempt(Some(&peer), AttemptFailure::SendFailure, blame);
                        last_forward_outcome = if is_timeout {
                            crate::ring::ForwardedGetOutcome::Timeout
                        } else {
                            crate::ring::ForwardedGetOutcome::SendFailure
                        };
                        new_visited.mark_visited(peer_addr);
                        continue;
                    }
                };

                // ── Step 2: Open the slot the upstream's `FetchCode` is
                //    answered from when this node holds no code (`piped_code`).
                //    The upstream asks once the body is in; this node's own
                //    code fetch, made after the body too, fills the slot.
                //    Fetching while the body streams would be refused by the
                //    downstream's outbound budget whenever the body is over
                //    its per-source cap.
                let code_slot = op_manager.piped_code.open(*key.code_hash(), upstream_addr);

                // ── Step 3: Fork, send the header, pipe. Re-key with a FRESH
                //    outbound stream id per hop (#4307).
                let outbound_sid = StreamId::next();
                let forked = handle.fork();
                // The size the pipe will actually send, so header and body
                // cannot disagree.
                let total_size = handle.total_bytes();
                let header_net = NetMessage::from(GetMsg::ResponseCodeHashStreaming {
                    id: incoming_tx,
                    instance_id,
                    stream_id: outbound_sid,
                    key,
                    total_size,
                    hop_count: downstream_hop_count,
                });
                // Embedded in fragment #1 (fix #2757).
                let embedded = bincode::serialize(&header_net).ok().map(bytes::Bytes::from);

                // Counted per node, not in `RELAY_GET_STREAMING_FORWARD_COUNT`,
                // which counts the legacy `ResponseStreaming` forward only.
                #[cfg(any(test, feature = "testing"))]
                op_manager
                    .ring
                    .relay_code_hash_streams
                    .piped
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                if op_manager
                    .op_ctx(incoming_tx)
                    .send_fire_and_forget(upstream_addr, header_net)
                    .await
                    .is_err()
                {
                    // Nothing will read the claimed stream now.
                    handle.cancel();
                    return Err(OpError::NotificationError);
                }

                // Do NOT `?` a pipe failure: the header already went upstream,
                // and a NotFound now would contradict it (see the legacy arm).
                let kind = crate::node::OutboundStreamKind::GetRelay;
                if let Err(e) = conn_manager
                    .pipe_stream(upstream_addr, outbound_sid, forked, embedded, kind)
                    .await
                {
                    tracing::warn!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        %outbound_sid,
                        error = %e,
                        "GET relay (code-hash): pipe_stream failed AFTER the \
                         ResponseCodeHashStreaming header already went upstream; letting the \
                         upstream's claim time out cleanly rather than sending a contradictory \
                         NotFound"
                    );
                    // Nothing will read the claimed stream now. This records
                    // no route event: the failure is on the upstream side.
                    handle.cancel();
                    return Ok(());
                }

                if consult_active {
                    crate::operations::record_terminal_consult_outcome(true);
                }

                // ── Step 4: Best-effort local copy, after the pipe started.
                let copy = cache_piped_code_hash_stream(
                    op_manager,
                    incoming_tx,
                    &handle,
                    peer_addr,
                    &instance_id,
                    key,
                    &code_slot,
                    hosting_cause,
                    subscribe,
                    demand_origin,
                )
                .await;
                drop(code_slot);
                if let Some(payload_key) = copy.payload_key
                    && copy.cached.accepted_remote
                    && is_existence_proof(&instance_id, &payload_key, reply_instance_id.as_ref())
                {
                    recorder.contract_exists();
                }
                if copy.body_rejected {
                    recorder.record_attempt(Some(&peer), AttemptFailure::WrongReply, true);
                } else if copy.code_unavailable {
                    // The body went upstream, but this node could not complete
                    // the contract: no timed success for the downstream.
                } else {
                    let outcome = relay_stream_route_outcome(
                        copy.stream_assembled,
                        reply_latency,
                        total_size,
                        handle.arrival_span().unwrap_or_default(),
                    );
                    crate::operations::record_relay_route_event(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&instance_id),
                        outcome,
                        crate::node::network_status::OpType::Get,
                    );
                }
                op_manager.ring.record_forwarded_get_outcome(
                    &instance_id,
                    was_hosted_before_forward,
                    copy.forward_outcome,
                );
                // register-after-state (step 10 §1a), as in the legacy arm.
                if subscribe && copy.cached.local_copy {
                    crate::operations::subscribe::register_downstream_subscriber(
                        op_manager,
                        &key,
                        upstream_addr,
                        None,
                        None,
                        &incoming_tx,
                        " (relay, piped code-hash GET response)",
                    )
                    .await;
                }
                return Ok(());
            }
            AttemptOutcome::Terminal(Terminal::InlineCodeHash { .. }) => {
                // Defensive: `resolve_relay_code_hash_outcome` normalizes this
                // variant before this match; log and advance rather than panic.
                tracing::warn!(
                    tx = %incoming_tx,
                    %instance_id,
                    "GET relay: unnormalized code-hash terminal reached outcome match; trying next peer"
                );
                new_visited.mark_visited(peer_addr);
                continue;
            }
            AttemptOutcome::Terminal(Terminal::LocalCompletion) => {
                // A relay driver should never receive a Request-echo because
                // `send_to_and_await` targets a specific remote peer (not
                // loopback). If this arrives, it is a local protocol bug —
                // not a peer-routing failure. Do NOT record a route event.
                tracing::warn!(
                    tx = %incoming_tx,
                    %instance_id,
                    "GET relay: unexpected LocalCompletion (Request-echo) — trying next peer"
                );
                new_visited.mark_visited(peer_addr);
                continue;
            }
            AttemptOutcome::Retry => {
                // Downstream peer answered NotFound: routing via it did not
                // deliver this contract. This used to be recorded as
                // `SuccessUntimed` ("the peer behaved well"), which trained the
                // failure model on positive labels for dead-ends (#5657). It is
                // a routing failure; the recorder labels it once this search
                // resolves (see `ambiguous_not_found_policy`). It never reaches
                // peer_health.
                tracing::debug!(
                    tx = %incoming_tx,
                    target = %peer,
                    "GET relay: downstream returned NotFound; advancing to next peer"
                );
                recorder.record_attempt(
                    Some(&peer),
                    if reply_for_another_key {
                        AttemptFailure::WrongReply
                    } else {
                        AttemptFailure::NotFound
                    },
                    true,
                );
                last_forward_outcome = if reply_for_another_key {
                    crate::ring::ForwardedGetOutcome::WrongReply
                } else {
                    crate::ring::ForwardedGetOutcome::NotFound
                };
                // Mark the failed peer so future iterations don't re-select it.
                new_visited.mark_visited(peer_addr);
                // Loop iterates to next peer.
                continue;
            }
            AttemptOutcome::Unexpected => {
                // Unexpected reply variant — could be a local bug or a peer
                // misbehaviour. Without knowing which, do NOT record a route
                // event; the helper's invariant is one event per
                // unambiguously-attributable observation.
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %peer,
                    "GET relay: unexpected reply variant; advancing to next peer"
                );
                last_forward_outcome = crate::ring::ForwardedGetOutcome::WrongReply;
                new_visited.mark_visited(peer_addr);
                continue;
            }
        }
    }
}

// ── End of relay GET driver ──────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::stored_state_and_code_match;

    fn stored_reply(
        stored_key: Option<ContractKey>,
        with_code: bool,
    ) -> Result<ContractHandlerEvent, crate::contract::ContractError> {
        let contract = with_code.then(|| {
            ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                std::sync::Arc::new(ContractCode::from(vec![1u8, 2, 3])),
                Parameters::from(vec![]),
            )))
        });
        Ok(ContractHandlerEvent::GetResponse {
            key: stored_key,
            response: Ok(StoreResponse {
                state: Some(WrappedState::new(vec![7u8])),
                contract,
            }),
        })
    }

    /// A state-only re-host forms a host only if the stored copy has code
    /// and was stored under the same full key, code hash included (#5782).
    #[test]
    fn stored_state_and_code_match_requires_code_and_the_same_code_hash() {
        let id = ContractInstanceId::new([5u8; 32]);
        let key = ContractKey::from_id_and_code(id, CodeHash::new([6u8; 32]));
        let other_code = ContractKey::from_id_and_code(id, CodeHash::new([9u8; 32]));
        assert!(stored_state_and_code_match(
            &stored_reply(Some(key), true),
            &key
        ));
        assert!(
            !stored_state_and_code_match(&stored_reply(Some(other_code), true), &key),
            "same instance, different code hash"
        );
        assert!(
            !stored_state_and_code_match(&stored_reply(Some(key), false), &key),
            "no code on disk"
        );
        assert!(
            !stored_state_and_code_match(&stored_reply(None, true), &key),
            "no stored key"
        );
    }

    fn dummy_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([1u8; 32]), CodeHash::new([2u8; 32]))
    }

    fn dummy_tx() -> Transaction {
        Transaction::new::<GetMsg>()
    }

    /// `start_client_get` must acquire a `ClientOpGuard` before the
    /// `GlobalExecutor::spawn` and move it into the spawned future.
    /// See the sibling pin in `put/op_ctx_task.rs` for the full
    /// rationale (shutdown drain depends on the per-driver counter).
    #[test]
    fn start_client_get_acquires_inflight_guard_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_get(")
            .expect("start_client_get must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_get must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("op_manager.admit_client_op()"),
            "start_client_get must call op_manager.admit_client_op() \
             before GlobalExecutor::spawn (atomic admission gate + \
             counter bump; closes the Codex r2 TOCTOU)."
        );
        assert!(
            before_spawn.contains("OpError::NodeShuttingDown"),
            "start_client_get must early-return OpError::NodeShuttingDown \
             on a refused admission."
        );
        let spawned = &src[entry + after_spawn..];
        let block_end = spawned
            .find("\n    Ok(client_tx)")
            .expect("start_client_get must return Ok(client_tx)");
        let spawn_block = &spawned[..block_end];
        assert!(
            spawn_block.contains("let _inflight_guard = inflight_guard;"),
            "the ClientOpGuard must be moved into the spawned future \
             via `let _inflight_guard = inflight_guard;`."
        );
    }

    /// Phase 7 egress self-block pin (#4300). `start_client_get` MUST
    /// reject a banned contract BEFORE spawning the driver task. Mirrors
    /// the receive-side `get_dispatch_gates_banned_contracts` pin in
    /// `ring/contract_ban_list.rs`. See the sibling pin in
    /// `put/op_ctx_task.rs` for the full rationale.
    #[test]
    fn start_client_get_gates_banned_contracts_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_get(")
            .expect("start_client_get must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_get must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("reject_if_contract_banned"),
            "start_client_get must call reject_if_contract_banned() \
             before GlobalExecutor::spawn so a banned contract's GET is \
             rejected with a typed error instead of being driven to peers \
             (#4300 egress self-block)."
        );
    }

    // --- Bootstrap gateway fallback (#4361) ---
    //
    // The pure-selection unit tests for `select_bootstrap_gateway` now live
    // alongside the helper in `operations/bootstrap.rs`. The source pin below
    // stays here because it asserts on GET's own call sites.

    /// Source pin (#4361): the GET peer-selection sites — client
    /// initial pick, sub-op initial pick, client advance, relay advance —
    /// must all consult `bootstrap_gateway_target` when
    /// `k_closest_potentially_hosting` yields nothing. A refactor that
    /// drops any of these calls silently reintroduces the empty-ring
    /// instant-NotFound bug. Uses `extract_fn_body` (brace-matched) so
    /// the pins cannot false-pass on neighboring code or false-fail on
    /// comment growth.
    #[test]
    fn all_selection_sites_use_bootstrap_gateway_fallback() {
        let src = production_source();

        for entry in [
            "async fn drive_client_get_inner",
            // The sub-op driver's initial pick lives in its constructor.
            "fn sub_op_driver<'a>(",
            "fn advance_to_next_peer",
            "fn relay_advance_to_next_peer",
        ] {
            let body = extract_fn_body(src, entry);
            assert!(
                body.contains("bootstrap_gateway_target("),
                "{entry} must consult bootstrap_gateway_target when \
                 k_closest_potentially_hosting yields no candidates (#4361)"
            );
        }

        // The relay fallback's exclusion predicate must respect the
        // request's visited bloom — dropping the `probably_visited` half
        // would silently reintroduce gateway<->relay bounce (cross-hop
        // loop prevention; testing review of #4364).
        let relay_body = extract_fn_body(src, "fn relay_advance_to_next_peer");
        assert!(
            relay_body.contains("new_visited.probably_visited"),
            "relay_advance_to_next_peer's fallback exclusion must include \
             new_visited.probably_visited (#4361 cross-hop loop prevention)"
        );

        // The client driver must carry its tried set into each new
        // attempt's visited bloom — without it the per-attempt loopback
        // relay re-picks the same first gateway and multi-gateway
        // failover never reaches the wire (skeptical review H1 on
        // #4364). The carry's exclusion semantics are behaviorally
        // pinned by the `carry_tried_into_visited_*` tests below.
        let nat_body = extract_fn_body(src, "fn new_attempt_tx");
        assert!(
            nat_body.contains("carry_tried_into_visited("),
            "GetRetryDriver::new_attempt_tx must carry tried addrs into \
             the fresh attempt_visited bloom so gateway failover reaches \
             the wire (#4361 / #4364 H1)"
        );
        assert!(
            nat_body.contains("connection_count()"),
            "the failover carry must stay gated on the empty-ring case so \
             normal-path retry routing semantics are unchanged (#4364)"
        );
    }

    /// Behavioral pin for the failover carry (#4364 H1): previously
    /// tried addrs must be excluded from the next attempt, while the
    /// attempt's intended destination must NOT be — marking it would
    /// make the loopback relay skip the client's own pick, and
    /// single-gateway retries would exhaust instantly.
    #[test]
    fn carry_tried_into_visited_excludes_current_target() {
        let tx = dummy_tx();
        let mut visited = VisitedPeers::new(&tx);
        let own = SocketAddr::from(([127, 0, 0, 1], 4000));
        let gw1 = SocketAddr::from(([127, 0, 0, 1], 4001));
        let gw2 = SocketAddr::from(([127, 0, 0, 1], 4002));

        carry_tried_into_visited(&mut visited, &[own, gw1, gw2], Some(gw2));

        assert!(
            visited.probably_visited(own),
            "own addr must be carried into the bloom"
        );
        assert!(
            visited.probably_visited(gw1),
            "a previously tried gateway must be excluded from the next attempt"
        );
        assert!(
            !visited.probably_visited(gw2),
            "the attempt's intended destination must NOT be excluded"
        );
    }

    /// With no current target (genuinely isolated retry), everything
    /// tried is carried.
    #[test]
    fn carry_tried_into_visited_marks_all_without_current_target() {
        let tx = dummy_tx();
        let mut visited = VisitedPeers::new(&tx);
        let own = SocketAddr::from(([127, 0, 0, 1], 4000));

        carry_tried_into_visited(&mut visited, &[own], None);

        assert!(visited.probably_visited(own));
    }

    #[test]
    fn classify_response_found_is_inline_terminal() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            id: tx,
            instance_id: *key.id(),
            result: GetMsgResult::Found {
                key,
                value: StoreResponse {
                    state: Some(WrappedState::new(vec![1u8])),
                    contract: None,
                },
            },
            hop_count: 0,
        }));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Terminal(Terminal::InlineFound { .. })
        ));
    }

    /// Regression pin: `classify` MUST extract the wire-carried hop_count
    /// from `Response{Found}` and propagate it into `Terminal::InlineFound`
    /// unchanged.  The relay bubble-up at line 2355 uses this field as the
    /// hop_count for the upstream Response; a regression that synthesised 0
    /// here (or dropped the field) would silently collapse the storer's
    /// forward-path depth at every relay, defeating the whole PR.  The
    /// bincode-roundtrip unit test in `get.rs` catches the wire format only.
    /// This pins the classifier side.
    #[test]
    fn classify_response_found_preserves_hop_count() {
        for hc in [0_usize, 1, 4, 10, 64] {
            let tx = dummy_tx();
            let key = dummy_key();
            let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                id: tx,
                instance_id: *key.id(),
                result: GetMsgResult::Found {
                    key,
                    value: StoreResponse {
                        state: Some(WrappedState::new(vec![1u8])),
                        contract: None,
                    },
                },
                hop_count: hc,
            }));
            match classify(dummy_key().id(), msg) {
                AttemptOutcome::Terminal(Terminal::InlineFound { hop_count, .. }) => {
                    assert_eq!(
                        hop_count, hc,
                        "classifier must preserve hop_count={hc} unchanged"
                    );
                }
                AttemptOutcome::Terminal(_)
                | AttemptOutcome::Retry
                | AttemptOutcome::Unexpected => {
                    panic!("expected Terminal(InlineFound) for hop_count={hc}");
                }
            }
        }
    }

    /// [`classify_checked`] without the mismatch flag.
    fn classify(requested: &ContractInstanceId, reply: NetMessage) -> AttemptOutcome<Terminal> {
        classify_checked(requested, reply).0
    }

    fn other_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([9u8; 32]), CodeHash::new([2u8; 32]))
    }

    /// A reply for a different contract is a failed attempt, never a terminal
    /// success, whether it is inline or the header of a stream.
    #[test]
    fn classify_found_for_another_key_is_retry() {
        let requested = dummy_key();
        for state in [Some(WrappedState::new(vec![1u8])), None] {
            let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                id: dummy_tx(),
                instance_id: *requested.id(),
                result: GetMsgResult::Found {
                    key: other_key(),
                    value: StoreResponse {
                        state,
                        contract: None,
                    },
                },
                hop_count: 0,
            }));
            assert!(
                matches!(classify(requested.id(), msg), AttemptOutcome::Retry),
                "a Found for another key must advance to the next candidate"
            );
        }
    }

    #[test]
    fn classify_streaming_for_another_key_is_retry() {
        let requested = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseStreaming {
            id: dummy_tx(),
            instance_id: *requested.id(),
            stream_id: crate::transport::StreamId::next(),
            key: other_key(),
            total_size: 1024,
            includes_contract: true,
        }));
        assert!(matches!(
            classify(requested.id(), msg),
            AttemptOutcome::Retry
        ));
    }

    /// The same key with a different code hash is the same instance: the
    /// comparison is on the instance id, which is what the request names.
    #[test]
    fn classify_found_with_other_code_hash_for_same_instance_is_accepted() {
        let requested = dummy_key();
        let same_instance =
            ContractKey::from_id_and_code(*requested.id(), CodeHash::new([7u8; 32]));
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            id: dummy_tx(),
            instance_id: *requested.id(),
            result: GetMsgResult::Found {
                key: same_instance,
                value: StoreResponse {
                    state: Some(WrappedState::new(vec![1u8])),
                    contract: None,
                },
            },
            hop_count: 0,
        }));
        assert!(matches!(
            classify(requested.id(), msg),
            AttemptOutcome::Terminal(Terminal::InlineFound { .. })
        ));
    }

    /// Source pins, read with comments stripped: every GET reply
    /// classification goes through `classify_checked`, which consults the
    /// shared comparison, and the driver and relay hand it the REQUESTED id.
    #[test]
    fn reply_key_comparison_is_applied_by_every_get_classify_caller() {
        use crate::contract::source_pin_util::strip_comments;
        let src = production_source();
        let free = strip_comments(extract_fn_body(src, "fn classify_checked("));
        assert!(
            free.contains("reply_key_matches_request(requested, &key)")
                && free.contains("(AttemptOutcome::Retry, true)"),
            "GET classify_checked must compare the reply key with the requested key \
             and report the mismatch"
        );
        let driver = strip_comments(extract_fn_body(
            src,
            "fn classify(&mut self, reply: NetMessage)",
        ));
        assert!(
            driver.contains("classify_checked(&self.instance_id, reply)")
                && driver.contains("self.last_reply_wrong_key = wrong_key;"),
            "the client and sub-op driver must classify against the requested id \
             and keep the mismatch for the label"
        );
        let relay = strip_comments(extract_fn_body(src, "async fn drive_relay_get_inner<CB>("));
        assert!(
            relay.contains("classify_checked(&instance_id, reply)"),
            "the relay must classify against the requested id before forwarding or crediting"
        );
        // The relay credits a route success only inside the Found arm, which
        // classify gates.
        let classify_at = relay.find("classify_checked(&instance_id, reply)").unwrap();
        let credit_at = relay
            .find("RouteOutcome::SuccessUntimed")
            .expect("relay Found arm credits the route");
        assert!(classify_at < credit_at);
        // The streamed payload's own key is compared before the stream's
        // sender is credited, and a mismatch is labelled instead.
        let payload_cmp = relay
            .find("reply_key_matches_request(&instance_id, &payload.key)")
            .expect("the relay compares the streamed payload's key");
        let stream_credit = relay[payload_cmp..]
            .find("if body_rejected {")
            .map(|i| payload_cmp + i)
            .expect("the streaming credit is decided by the payload comparison");
        assert!(
            relay[stream_credit..].contains("AttemptFailure::WrongReply")
                && relay[stream_credit..].contains("relay_stream_route_outcome("),
            "a mismatching payload is labelled WrongReply, a matching one credited \
             through the shared timed-outcome helper (#6643)"
        );
        // The helper is what records the speed sample: timed only for a fully
        // assembled stream, untimed otherwise. Measured at the relay, not
        // re-derived from the originator's figures.
        let helper = strip_comments(extract_fn_body(src, "fn relay_stream_route_outcome("));
        assert!(
            helper.contains("stream_assembled")
                && helper.contains("RouteOutcome::Success {")
                && helper.contains("RouteOutcome::SuccessUntimed"),
            "relay_stream_route_outcome must time only an assembled stream"
        );
        assert!(
            relay.contains("handle.arrival_span()")
                && relay.contains(".saturating_duration_since(attempt_sent_at);"),
            "the relay must time the stream from its own arrival span (#6643)"
        );
    }

    /// #6643: a relay credits a stream that assembled in full, with enough
    /// bytes and time to measure, with a timed `Success` carrying the bytes and
    /// the transfer time; anything else keeps the untimed credit, and a burst
    /// faster than the rate cap is recorded at the cap.
    #[test]
    fn relay_stream_outcome_is_timed_only_for_a_measurable_assembled_stream() {
        use std::time::Duration;
        let latency = Duration::from_millis(80);
        let took = Duration::from_secs(2);
        let size = 1_000_000;
        match relay_stream_route_outcome(true, latency, size, took) {
            RouteOutcome::Success {
                time_to_response_start,
                payload_size,
                payload_transfer_time,
            } => {
                assert_eq!(time_to_response_start, latency);
                assert_eq!(payload_size, 1_000_000);
                assert_eq!(payload_transfer_time, took);
            }
            other @ (RouteOutcome::SuccessUntimed | RouteOutcome::Failure) => {
                panic!("expected a timed Success, got {other:?}")
            }
        }
        for (what, assembled, size, time) in [
            ("not assembled", false, size, took),
            ("empty", true, 0, took),
            ("too small", true, RELAY_SAMPLE_MIN_PAYLOAD - 1, took),
            ("zero span", true, size, Duration::ZERO),
            ("one burst", true, size, RELAY_SAMPLE_MIN_SPAN / 2),
        ] {
            assert!(
                matches!(
                    relay_stream_route_outcome(assembled, latency, size, time),
                    RouteOutcome::SuccessUntimed
                ),
                "{what} must stay untimed"
            );
        }
        // Just over the minimum span, 50 MiB in 20 ms would be 2.5 GB/s: it is
        // recorded at the cap, not at that rate.
        let RouteOutcome::Success {
            payload_transfer_time,
            payload_size,
            ..
        } = relay_stream_route_outcome(true, latency, 50 * 1024 * 1024, RELAY_SAMPLE_MIN_SPAN)
        else {
            panic!("a fast but long enough stream is still timed");
        };
        let rate = payload_size as f64 / payload_transfer_time.as_secs_f64();
        assert!(
            (rate - RELAY_SAMPLE_MAX_RATE as f64).abs() < 1e-3 * RELAY_SAMPLE_MAX_RATE as f64,
            "rate {rate} must be recorded at the cap"
        );
    }

    #[test]
    fn classify_response_notfound_is_retry() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            id: tx,
            instance_id: *key.id(),
            result: GetMsgResult::NotFound,
            hop_count: 0,
        }));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Retry
        ));
    }

    #[test]
    fn classify_response_streaming_is_streaming_terminal() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseStreaming {
            id: tx,
            instance_id: *key.id(),
            stream_id: crate::transport::StreamId::next(),
            key,
            total_size: 1024,
            includes_contract: true,
        }));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Terminal(Terminal::Streaming { .. })
        ));
    }

    #[test]
    fn classify_forwarding_ack_is_unexpected() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::ForwardingAck {
            id: tx,
            instance_id: *key.id(),
        }));
        assert!(
            matches!(classify(dummy_key().id(), msg), AttemptOutcome::Unexpected),
            "ForwardingAck must NOT be classified as terminal"
        );
    }

    #[test]
    fn classify_response_streaming_ack_is_unexpected() {
        let tx = dummy_tx();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseStreamingAck {
            id: tx,
            stream_id: crate::transport::StreamId::next(),
        }));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Unexpected
        ));
    }

    #[test]
    fn classify_request_echo_is_local_completion() {
        // When process_message completes locally (no next hop, contract
        // already cached), the Request is echoed back via
        // forward_pending_op_result_if_completed.
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Request {
            id: tx,
            instance_id: *key.id(),
            fetch_contract: true,
            htl: 5,
            visited: VisitedPeers::new(&tx),
            subscribe: false,
        }));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Terminal(Terminal::LocalCompletion)
        ));
    }

    #[test]
    fn classify_response_found_without_state_is_unexpected() {
        // Defensive: if a peer somehow returns Found but the inner
        // StoreResponse has no state, the driver must NOT build an
        // InlineFound Terminal with a missing state.
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            id: tx,
            instance_id: *key.id(),
            result: GetMsgResult::Found {
                key,
                value: StoreResponse {
                    state: None,
                    contract: None,
                },
            },
            hop_count: 0,
        }));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Unexpected
        ));
    }

    #[test]
    fn classify_unexpected_for_non_get_message() {
        let tx = dummy_tx();
        let msg = NetMessage::V1(NetMessageV1::Aborted(tx));
        assert!(matches!(
            classify(dummy_key().id(), msg),
            AttemptOutcome::Unexpected
        ));
    }

    #[test]
    fn max_retries_boundary_exhausts_at_limit() {
        let mut retries: usize = 0;
        for _ in 0..MAX_RETRIES {
            assert!(retries < MAX_RETRIES, "should not exhaust before limit");
            retries += 1;
        }
        assert!(
            retries >= MAX_RETRIES,
            "should exhaust at MAX_RETRIES={MAX_RETRIES}"
        );
    }

    /// Regression for the peer-dashboard prediction-graph data-collection
    /// regression: the client GET driver must emit a TIMED
    /// `RouteOutcome::Success { time_to_response_start, payload_size,
    /// payload_transfer_time }` on the success path so the router's
    /// `response_start_time_estimator` and `transfer_rate_estimator`
    /// receive observations. Before this fix the driver always emitted
    /// `RouteOutcome::SuccessUntimed`, leaving the Response Time and
    /// Transfer Rate charts on the peer dashboard permanently empty.
    #[test]
    fn drive_client_get_inner_emits_timed_success_on_success_path() {
        let src = production_source();
        let inner_body = extract_fn_body(src, "async fn drive_client_get_inner(");
        let build_body =
            extract_fn_body(src, "fn build_request(&mut self, attempt_tx: Transaction)");
        let classify_body = extract_fn_body(src, "fn classify(&mut self, reply: NetMessage)");

        // Driver must capture send time at attempt construction. The
        // body must use `tokio::time::Instant::now()` — `std::time::Instant::now()`
        // is banned in `crates/core/` by Rule Lint (see
        // .claude/rules/code-style.md) AND would not virtualize under
        // `start_paused(true)` in DST simulation tests.
        assert!(
            build_body.contains("self.request_sent_at = Some(tokio::time::Instant::now())"),
            "GetRetryDriver::build_request must capture request_sent_at via \
             tokio::time::Instant::now(); without this the Done branch has \
             no `time_to_response_start`."
        );
        // Driver must capture receive time on Terminal classification.
        assert!(
            classify_body.contains("self.response_received_at = Some(tokio::time::Instant::now())"),
            "GetRetryDriver::classify must capture response_received_at on \
             Terminal via tokio::time::Instant::now(); without this the Done \
             branch has no `time_to_response_start`."
        );
        // Done branch must construct a timed Success with all three fields.
        assert!(
            inner_body.contains("RouteOutcome::Success {")
                && inner_body.contains("time_to_response_start")
                && inner_body.contains("payload_size")
                && inner_body.contains("payload_transfer_time"),
            "drive_client_get_inner Done branch must build RouteOutcome::Success \
             with time_to_response_start + payload_size + payload_transfer_time. \
             Emitting SuccessUntimed instead leaves the router's response-time \
             and transfer-rate estimators with zero observations forever \
             (Failure-Probability-only peer-dashboard regression)."
        );
        // SuccessUntimed remains as a fallback when timing was not captured
        // (e.g., Request-echo / LocalCompletion paths).
        assert!(
            inner_body.contains("RouteOutcome::SuccessUntimed"),
            "Done branch must keep a SuccessUntimed fallback for paths \
             without timing capture."
        );
        // The streaming path must use the wire-authoritative `total_size`
        // rather than re-querying the store after assembly. Re-querying
        // races a concurrent UPDATE on the same contract and can also
        // return 0 if the LRU evicted the entry under cache pressure —
        // both failure modes silently zero out the transfer-rate sample.
        assert!(
            inner_body.contains("payload_size = *total_size as usize"),
            "Streaming branch must use wire-authoritative total_size for \
             payload_size, not a post-assembly store re-query."
        );
        // The `Terminal::LocalCompletion` arm is a loopback Request-echo
        // with no wire round-trip. Emitting timed Success there would
        // poison the response-time model with sub-millisecond loopback
        // samples attributed to the selected target peer.
        assert!(
            inner_body.contains("matches!(terminal, Terminal::LocalCompletion)"),
            "Done branch must skip timed Success for Terminal::LocalCompletion \
             (loopback Request-echo — no network round-trip to measure)."
        );
    }

    /// Regression: when the GET retry loop exhausts all peers without a
    /// Terminal classification, no `RouteOutcome::Success` is emitted.
    /// A future "always emit a final route-event" refactor would silently
    /// poison the success estimator with timed entries from peers that
    /// returned NotFound for the whole retry chain.
    #[test]
    fn drive_client_get_inner_exhausted_does_not_emit_success() {
        let src = production_source();
        let inner_body = extract_fn_body(src, "async fn drive_client_get_inner(");
        let exhausted_pos = inner_body
            .find("RetryLoopOutcome::Exhausted(")
            .expect("Done/Exhausted match must exist");
        let exhausted_arm = &inner_body[exhausted_pos..];
        // Bound the arm to the next match-arm by clipping at the next
        // top-level `RetryLoopOutcome::` token.
        let arm_end = exhausted_arm[1..]
            .find("RetryLoopOutcome::")
            .map(|p| p + 1)
            .unwrap_or(exhausted_arm.len());
        let arm_body = &exhausted_arm[..arm_end];
        assert!(
            !arm_body.contains("RouteOutcome::Success {"),
            "Exhausted arm must NOT emit a timed RouteOutcome::Success — \
             that would poison the response-time/transfer-rate estimators \
             with synthetic data for peers that never produced a Terminal."
        );
        assert!(
            !arm_body.contains("routing_finished("),
            "Exhausted arm must NOT call routing_finished — no wire success \
             attribution is appropriate for a peer set that returned NotFound."
        );
    }

    /// The pure outcome-mapping functions the terminal arms use.
    #[test]
    fn get_terminal_outcome_mappings() {
        // Done arm: state delivered => Success. A located-but-undelivered
        // terminal (e.g. streaming assembly exhausted its retry budget,
        // #4345) delivered nothing => TimeoutExhausted (the `streamed` flag
        // on the event distinguishes it from a routing timeout).
        assert_eq!(done_terminal_outcome(true), GetTerminalOutcome::Success);
        assert_eq!(
            done_terminal_outcome(false),
            GetTerminalOutcome::TimeoutExhausted
        );
        // Exhausted arm: a reachable peer answered NotFound => NotFound;
        // otherwise the budget was burned by timeouts / unroutable attempts.
        assert_eq!(
            exhausted_terminal_outcome(true),
            GetTerminalOutcome::NotFound
        );
        assert_eq!(
            exhausted_terminal_outcome(false),
            GetTerminalOutcome::TimeoutExhausted
        );
        // Stable OTLP `outcome` strings.
        assert_eq!(GetTerminalOutcome::Success.as_str(), "success");
        assert_eq!(GetTerminalOutcome::NotFound.as_str(), "not_found");
        assert_eq!(
            GetTerminalOutcome::TimeoutExhausted.as_str(),
            "timeout_exhausted"
        );
    }

    /// The client GET driver must emit exactly ONE terminal telemetry event
    /// on EACH terminal arm (Done + Exhausted), tag `is_sub_op` from the tx
    /// (never a hardcoded true on the client path), and map the outcome via
    /// the pure helpers. Source-scrape pin.
    #[test]
    fn client_get_emits_terminal_event_on_both_arms() {
        let src = production_source();
        let inner_body = extract_fn_body(src, "async fn drive_client_get_inner(");
        let emits = inner_body.matches("emit_get_terminal_event(").count();
        assert_eq!(
            emits, 3,
            "drive_client_get_inner must have three static emit sites: the \
             Done arm's mutually-exclusive blocking/non-blocking pair (exactly \
             one runs per op) plus the Exhausted arm (found {emits})"
        );
        assert!(
            inner_body.contains("let blocking_hand_off = subscribe && blocking_subscribe;"),
            "Done arm must gate the terminal-event emit on blocking_hand_off so a \
             blocking subscribe hand-off emits AFTER the inline subscribe wait \
             (so elapsed_ms includes the wait and a cancellation records no success)"
        );
        assert!(
            inner_body.contains("done_terminal_outcome(host_result.is_ok())"),
            "Done arm must map its outcome via done_terminal_outcome(host_result.is_ok())"
        );
        assert!(
            inner_body.contains("exhausted_terminal_outcome(driver.saw_not_found)"),
            "Exhausted arm must map its outcome via \
             exhausted_terminal_outcome(driver.saw_not_found)"
        );
        assert!(
            inner_body.contains("client_tx.is_sub_operation()"),
            "client GET terminal events must tag is_sub_op from \
             client_tx.is_sub_operation(), not a hardcoded value"
        );
    }

    /// #5252: the Exhausted arm of both GET drivers must forward WHY the
    /// retry loop gave up (`driver.exhaustion_reason`) to the
    /// terminal-telemetry event. This is the enumerated replacement for a
    /// `debug!` log line that never ran in a release build
    /// (`release_max_level_info`) and was never wired to reach an
    /// `EventKind` even when it did. Source-scrape pin — a refactor that
    /// drops this argument silently reverts the terminal event to carrying
    /// no exhaustion discriminator at all. (An earlier version of this
    /// field pair also forwarded a `peer_advancements` count derived from
    /// `driver.retries`; review found that counter overcounts by one on the
    /// `NoRoutingCandidates` path — the same overcount already documented
    /// on the sibling `requests_sent` field — so it was dropped in favor of
    /// the terminal event's existing, accurate `attempts` field.)
    #[test]
    fn exhausted_arm_forwards_exhaustion_reason() {
        let src = production_source();
        for entry in [
            "async fn drive_client_get_inner(",
            "async fn drive_sub_op_get(",
        ] {
            let body = extract_fn_body(src, entry);
            // Pin the forward to the Exhausted ARM's own block — bounded on
            // BOTH sides — not to "the first mention of the marker onwards".
            // A left-bounded split is arm-ORDER dependent: it only excludes
            // the Done arm while Done happens to be written first, and
            // reordering the match (legal, and rustfmt will not stop it)
            // would make the negative assertion vacuous AND leave a
            // `driver.exhaustion_reason` moved into Done sitting inside the
            // "exhausted" region. `extract_match_arm_block` walks braces, so
            // `rest` below is the whole body minus this arm regardless of
            // where the arm sits.
            let (exhausted_arm, rest) =
                extract_match_arm_block(body, "RetryLoopOutcome::Exhausted(");
            assert!(
                exhausted_arm.contains("driver.exhaustion_reason"),
                "{entry}'s Exhausted arm must forward driver.exhaustion_reason \
                 to emit_get_terminal_event (#5252)"
            );
            assert!(
                !rest.contains("driver.exhaustion_reason"),
                "{entry} must reference driver.exhaustion_reason ONLY in its \
                 Exhausted arm — the Done arm passes None, because a terminal \
                 reply was received and the search never exhausted"
            );
        }
    }

    // ── #5252: behavioural exhaustion-reason tests ───────────────────────
    //
    // These replace a source-scrape that counted literal occurrences of each
    // variant inside `advance_to_next_peer`'s body. That guard did not
    // guard: swapping the `RetryBudget` return with the addressless
    // `NoRoutingCandidates` return preserved both counts, so the mutant
    // passed. The tests below call the real function against a real
    // `OpManager` and assert the reason it actually produces, so each cause
    // is pinned to its own branch.

    /// Build a real `OpManager` backed by a temp-dir `Config`, mirroring
    /// `client_events::tests::build_op_manager`. The returned guard bundle
    /// holds the channel endpoints open — drop it only when the test ends.
    async fn build_op_manager(id: &str) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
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
            OpManager::new(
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

    /// Budget spent: `advance_to_next_peer` must report `RetryBudget` — the
    /// retry cap ended the search, and candidates may well still exist.
    ///
    /// This is the test the old source-scrape could not express. The
    /// mutation it missed (swap this arm's return with the addressless
    /// arm's) makes this call return `AddresslessCandidate` instead, which
    /// fails here.
    #[tokio::test(flavor = "current_thread")]
    async fn advance_to_next_peer_reports_retry_budget_when_budget_spent() {
        let (op_manager, _guards) = build_op_manager("advance-retry-budget").await;
        let instance_id = ContractInstanceId::new([3u8; 32]);
        let mut tried: Vec<SocketAddr> = Vec::new();
        let mut retries = MAX_RETRIES;

        let outcome = advance_to_next_peer(&op_manager, &instance_id, &mut tried, &mut retries);

        assert_eq!(
            outcome.err(),
            Some(crate::tracing::GetExhaustionReason::RetryBudget),
            "a search that has spent MAX_RETRIES advancements must report \
             RetryBudget, not a candidate-supply problem"
        );
        assert_eq!(
            retries, MAX_RETRIES,
            "the budget check must short-circuit BEFORE incrementing retries"
        );
    }

    /// Budget left but nothing to ask: an empty ring with no configured
    /// gateways must report `NoRoutingCandidates` — a topology signal.
    #[tokio::test(flavor = "current_thread")]
    async fn advance_to_next_peer_reports_no_routing_candidates_on_empty_ring() {
        let (op_manager, _guards) = build_op_manager("advance-no-candidates").await;
        assert_eq!(
            op_manager.ring.connection_manager.connection_count(),
            0,
            "fixture must start with an empty ring"
        );
        assert!(
            op_manager.configured_gateways.is_empty(),
            "fixture must have no configured gateways, or the bootstrap \
             fallback would supply a candidate and this branch never runs"
        );

        let instance_id = ContractInstanceId::new([4u8; 32]);
        let mut tried: Vec<SocketAddr> = Vec::new();
        let mut retries = 0usize;

        let outcome = advance_to_next_peer(&op_manager, &instance_id, &mut tried, &mut retries);

        assert_eq!(
            outcome.err(),
            Some(crate::tracing::GetExhaustionReason::NoRoutingCandidates),
            "an empty ring with no gateway fallback must report \
             NoRoutingCandidates"
        );
    }

    /// The ring returned a candidate with no wire address: that must report
    /// `AddresslessCandidate`, not `NoRoutingCandidates` — a malformed entry
    /// in a NON-EMPTY candidate set is a local ring defect, and folding it
    /// into the topology reason would send an analyst hunting for missing
    /// peers when the peers are present.
    ///
    /// **This test constructs a state no production path can produce, and
    /// that is deliberate.** It pins the branch→variant mapping (it catches
    /// a swap of the two returns), but it is NOT evidence that the branch is
    /// live. Every production write to `connections_by_location` stores a
    /// `PeerAddr::Known`, so `socket_addr()` is always `Some` and this branch
    /// is dead today — see `GetExhaustionReason::AddresslessCandidate` for
    /// the full argument. Staging it therefore needs two things no
    /// production path does:
    ///
    /// 1. `insert_raw_connection_for_test` to put a `PeerAddr::Unknown`
    ///    connection in the ring at all — `add_connection`'s signature takes
    ///    a `SocketAddr` and cannot express one.
    /// 2. A router primed past `MIN_EVENTS_FOR_PREDICTION`. Below that
    ///    threshold the router `filter_map`s on `peer.location()` and
    ///    silently drops addressless candidates, so even a staged one would
    ///    not reach the branch.
    ///
    /// Step 1 is the part that is unreachable in production; step 2 is a real
    /// property of the router that would also apply if step 1 ever became
    /// reachable.
    #[tokio::test(flavor = "current_thread")]
    async fn advance_to_next_peer_reports_addressless_candidate() {
        let (op_manager, _guards) = build_op_manager("advance-addressless").await;

        // Prime the router past MIN_EVENTS_FOR_PREDICTION (50) so it uses
        // the prediction path, which ranks addressless peers (distance
        // defaults to 0.5) instead of filtering them out.
        {
            let mut router = op_manager.ring.router.write();
            for i in 0..60u16 {
                router.add_event(RouteEvent {
                    peer: PeerKeyLocation::new(
                        crate::transport::TransportPublicKey::from_bytes([i as u8; 32]),
                        SocketAddr::from(([127, 0, 0, 1], 40000 + i)),
                    ),
                    contract_location: Location::new(0.5),
                    outcome: RouteOutcome::SuccessUntimed,
                    op_type: None,
                });
            }
        }

        // The one connection in the ring has an UNKNOWN address.
        op_manager
            .ring
            .connection_manager
            .insert_raw_connection_for_test(
                Location::new(0.25),
                PeerKeyLocation::with_unknown_addr(
                    crate::transport::TransportPublicKey::from_bytes([200u8; 32]),
                ),
            );

        let instance_id = ContractInstanceId::new([5u8; 32]);
        let mut tried: Vec<SocketAddr> = Vec::new();
        let mut retries = 0usize;

        let outcome = advance_to_next_peer(&op_manager, &instance_id, &mut tried, &mut retries);

        assert_eq!(
            outcome.err(),
            Some(crate::tracing::GetExhaustionReason::AddresslessCandidate),
            "an addressless routing candidate is a ring defect and must be \
             reported as such, not folded into NoRoutingCandidates"
        );
        assert!(
            tried.is_empty(),
            "an unusable candidate must not be recorded as tried"
        );
    }

    /// The driver wiring: `GetRetryDriver::advance` must copy the reason out
    /// of `advance_to_next_peer` into `exhaustion_reason` and report
    /// `Exhausted`. Without this the discriminator never reaches the
    /// terminal event no matter how accurate `advance_to_next_peer` is.
    #[tokio::test(flavor = "current_thread")]
    async fn get_retry_driver_advance_records_exhaustion_reason() {
        let (op_manager, _guards) = build_op_manager("driver-records-reason").await;
        let client_tx = Transaction::new::<GetMsg>();
        let instance_id = ContractInstanceId::new([6u8; 32]);

        let mut driver = GetRetryDriver {
            op_manager: &op_manager,
            instance_id,
            htl: 1,
            tried: Vec::new(),
            retries: MAX_RETRIES,
            current_target: op_manager.ring.connection_manager.own_location(),
            attempt_visited: VisitedPeers::new(&client_tx),
            request_sent_at: None,
            response_received_at: None,
            saw_not_found: false,
            requests_sent: 0,
            exhaustion_reason: None,
            recorder: RouteAttemptRecorder::disabled(
                instance_id,
                crate::node::network_status::OpType::Get,
            ),
            terminal_hop: None,
            not_found_hops: Vec::new(),
            last_reply_wrong_key: false,
            asked_hops: Vec::new(),
            guesses_exhausted: false,
            first_hop_pin: None,
            pinned_only: false,
            first_hops: Default::default(),
        };

        assert!(
            matches!(driver.advance(), AdvanceOutcome::Exhausted),
            "a driver with no budget left must report Exhausted"
        );
        assert_eq!(
            driver.exhaustion_reason,
            Some(crate::tracing::GetExhaustionReason::RetryBudget),
            "advance() must record WHY it exhausted for the terminal event"
        );

        // Same driver, budget restored, empty ring: a different cause must
        // be recorded, proving the field tracks the real reason rather than
        // being pinned to one constant.
        driver.retries = 0;
        driver.exhaustion_reason = None;
        assert!(matches!(driver.advance(), AdvanceOutcome::Exhausted));
        assert_eq!(
            driver.exhaustion_reason,
            Some(crate::tracing::GetExhaustionReason::NoRoutingCandidates),
            "an empty ring must be recorded as NoRoutingCandidates"
        );
    }

    /// Core-bug regression guard: a streaming (> 64 KB) GET success must be
    /// tagged `streamed=true`. The Done arm derives `streamed` from whether
    /// the terminal was `Terminal::Streaming` (delivered as
    /// `ResponseStreaming`, the class of success the inline `GetSuccess`
    /// path could not observe).
    #[test]
    fn client_get_terminal_marks_streaming_success() {
        let src = production_source();
        let inner_body = extract_fn_body(src, "async fn drive_client_get_inner(");
        assert!(
            inner_body.contains("let streamed = matches!(terminal, Terminal::Streaming { .. });"),
            "Done arm must set `streamed` true for the Streaming terminal so \
             streaming (>64KB) successes are measurable."
        );
    }

    /// Sub-op GETs (phantom-repair, renewal, related-fetch) construct their
    /// tx via `Transaction::new` (parent = None), so `is_sub_operation()`
    /// under-reports them. The sub-op driver must emit a terminal event on
    /// both arms and tag `is_sub_op` EXPLICITLY (not derive it from the tx),
    /// so client-findability metrics can exclude these. Source-scrape pin.
    #[test]
    fn sub_op_get_tags_terminal_event_explicitly() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_sub_op_get(");
        let emits = body.matches("emit_get_terminal_event(").count();
        assert_eq!(
            emits, 2,
            "drive_sub_op_get must emit a terminal event on each of the Done \
             and Exhausted arms (found {emits})"
        );
        assert!(
            !body.contains("is_sub_operation()"),
            "sub-op terminal events must pass is_sub_op=true explicitly, not \
             derive it from tx.is_sub_operation() — the sub-op tx has no \
             parent, so is_sub_operation() would wrongly report false."
        );
    }

    /// `attempts` must reflect requests actually SENT (`driver.requests_sent`,
    /// incremented once per `build_request`), NOT `driver.retries` — which
    /// `advance_to_next_peer` bumps BEFORE its candidate lookup and so
    /// overcounts by one on exhaustion (an isolated one-candidate search that
    /// sent a single request would otherwise report 2). Source-scrape pin.
    #[test]
    fn get_terminal_attempts_counts_requests_sent_not_retries() {
        let src = production_source();
        let build_body =
            extract_fn_body(src, "fn build_request(&mut self, attempt_tx: Transaction)");
        assert!(
            build_body.contains("self.requests_sent += 1;"),
            "build_request must increment requests_sent once per request sent"
        );
        assert!(
            !src.contains("driver.retries + 1"),
            "terminal-event attempts must come from driver.requests_sent, not \
             driver.retries + 1 (retries overcounts by one on exhaustion)"
        );
        // attempts is wired from requests_sent (1 client-Done local + the 3
        // direct emit-site args = 4 occurrences of `driver.requests_sent`).
        let count = src.matches("driver.requests_sent").count();
        assert_eq!(
            count, 4,
            "the four driver terminal-event attempts values must all come from \
             driver.requests_sent (found {count})"
        );
    }

    /// The two local-serve GET paths in `client_events.rs` (pre-join cache
    /// and serve-DURING / subscribed local hit) bypass `start_client_get`, so
    /// they must emit a client-terminal event directly — otherwise the client
    /// findability metric omits every local hit (gateways serve many), biasing
    /// it toward network misses. Source-scrape pin.
    #[test]
    fn client_events_local_get_paths_emit_terminal_event() {
        const CLIENT_EVENTS: &str = include_str!("../../client_events.rs");
        let count = CLIENT_EVENTS
            .matches("emit_local_get_terminal_event(")
            .count();
        assert_eq!(
            count, 2,
            "both local-serve GET paths (pre-join + serve-DURING) must call \
             emit_local_get_terminal_event (found {count})"
        );
    }

    /// The local-hit helper marks a client-visible LOCAL success:
    /// `outcome=Success`, `attempts=0` (the local-hit convention), not
    /// streamed, not a sub-op. Source-scrape pin.
    #[test]
    fn emit_local_get_terminal_event_marks_local_hit() {
        let src = production_source();
        let body = extract_fn_body(src, "pub(crate) async fn emit_local_get_terminal_event(");
        assert!(
            body.contains("GetTerminalOutcome::Success"),
            "a local-cache hit is a client-visible success"
        );
        assert!(
            body.contains("no network request was sent"),
            "local hit must pass attempts=0 (documented convention)"
        );
    }

    #[test]
    fn driver_outcome_exhausted_produces_client_error() {
        let cause = "GET to contract failed after 3 attempts".to_string();
        let outcome: DriverOutcome = match RetryLoopOutcome::<()>::Exhausted(cause) {
            RetryLoopOutcome::Exhausted(cause) => {
                DriverOutcome::Publish(Err(ErrorKind::OperationError {
                    cause: cause.into(),
                }
                .into()))
            }
            RetryLoopOutcome::Done(_)
            | RetryLoopOutcome::Unexpected
            | RetryLoopOutcome::InfraError(_) => unreachable!(),
        };
        assert!(
            matches!(outcome, DriverOutcome::Publish(Err(_))),
            "Exhaustion must produce a client error, not be swallowed"
        );
    }

    /// Extract the non-test source of `op_ctx_task.rs` by truncating
    /// at the `#[cfg(test)]` marker. Used by the bug-reproduction
    /// source-scrape tests below so that comments inside this test
    /// module don't create false positives.
    fn production_source() -> &'static str {
        const FULL: &str = include_str!("op_ctx_task.rs");
        let cutoff = FULL
            .find("#[cfg(test)]")
            .expect("file must have a #[cfg(test)] section");
        // The str literal outlives `cutoff`; slicing gives a &'static str.
        &FULL[..cutoff]
    }

    /// Isolate the body of a named function inside production source.
    fn extract_fn_body<'a>(source: &'a str, signature_prefix: &str) -> &'a str {
        let start = source
            .find(signature_prefix)
            .unwrap_or_else(|| panic!("could not find {signature_prefix}"));
        // Find the opening `{` of the body.
        let brace = source[start..].find('{').expect("fn sig must have body");
        let body_start = start + brace + 1;
        // Walk to the matching closing brace, tracking nesting.
        let bytes = source.as_bytes();
        let mut depth: i32 = 1;
        let mut i = body_start;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &source[body_start..i];
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unterminated fn body for {signature_prefix}");
    }

    /// GET hop diagnostics: the relay driver must pass its upstream into the
    /// forward `get_request` event and its accumulated downstream wait /
    /// timeout-attempt counters into the exhaustion `get_not_found` event, and
    /// count timeouts only in the timeout arm. Fields reach production only
    /// through these call sites.
    #[test]
    fn relay_get_hop_telemetry_is_populated_at_emit_sites() {
        let body = extract_fn_body(production_source(), "async fn drive_relay_get_inner<CB>(");
        let code: String = body
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let window = |from: usize, to_marker: &str| -> String {
            let rest = &code[from..];
            rest[..rest.find(to_marker).expect("window end")].to_string()
        };

        let req = window(
            code.find("NetEventLog::get_request(")
                .expect("get_request call"),
            "register_events",
        );
        assert!(
            req.contains("get_peer_by_addr(upstream_addr)"),
            "forward get_request must carry the upstream peer"
        );

        // The exhaustion NotFound is the LAST get_not_found call; the HTL=0
        // one legitimately has no downstream wait.
        let nf = window(
            code.rfind("NetEventLog::get_not_found(")
                .expect("get_not_found call"),
            "register_events",
        );
        assert!(
            nf.contains("Some((downstream_wait_ms, downstream_timeout_attempts))"),
            "exhaustion get_not_found must carry the downstream wait counters"
        );

        let timeout_arm = window(
            code.find("Err(_elapsed) =>").expect("timeout arm"),
            "continue;",
        );
        assert!(
            timeout_arm.contains("downstream_timeout_attempts =")
                && timeout_arm.contains("saturating_add(1)"),
            "timeout arm must count the timed-out attempt"
        );
        let send_err_arm = window(
            code.find("Ok(Err(err)) =>").expect("send-error arm"),
            "continue;",
        );
        assert!(
            !send_err_arm.contains("downstream_timeout_attempts"),
            "send errors must not be counted as timeouts"
        );
        let wait = window(
            code.find("let wait_started").expect("wait start"),
            "release_pending_op_slot",
        );
        assert!(wait.contains("downstream_wait_ms =") && wait.contains("wait_started.elapsed()"));
    }

    /// Isolate a single `match` arm's brace-delimited block, returning
    /// `(arm_block, everything_else)`.
    ///
    /// Bounding an arm on BOTH sides is what makes a source pin
    /// order-independent. Locating an arm by `body.find(marker)` and taking
    /// the remainder of the function bounds it on the left only: it excludes
    /// the sibling arms that happen to be written ABOVE it and none of the
    /// ones below, so swapping two arms — a legal, formatter-invisible edit —
    /// silently changes what the pin covers.
    ///
    /// Panics if the arm is not found or is not a block (`=> { .. }`); a pin
    /// whose region has quietly become empty is worse than no pin.
    fn extract_match_arm_block<'a>(body: &'a str, arm_marker: &str) -> (&'a str, String) {
        let start = body
            .find(arm_marker)
            .unwrap_or_else(|| panic!("could not find match arm {arm_marker}"));
        let brace_rel = body[start..]
            .find('{')
            .unwrap_or_else(|| panic!("{arm_marker} has no block"));
        // Guard the `=> EXPR,` shape: without a block of its own the next `{`
        // belongs to a LATER arm and the region would silently cover the
        // wrong code.
        let gap = &body[start..start + brace_rel];
        assert!(
            gap.contains("=>") && !gap.contains(';'),
            "{arm_marker} must be a block arm (`=> {{ .. }}`) for this pin to \
             bound a region; found: {gap:?}"
        );
        let block_start = start + brace_rel;
        let bytes = body.as_bytes();
        let mut depth: i32 = 0;
        let mut i = block_start;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        let arm = &body[start..=i];
                        let mut rest = String::from(&body[..start]);
                        rest.push_str(&body[i + 1..]);
                        return (arm, rest);
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unterminated match arm block for {arm_marker}");
    }

    /// Pin (telemetry accuracy): `start_relay_get` must gate
    /// `record_relayed_get` on `!originator_loopback`. node.rs maps a
    /// client-originated GET (`source_addr=None`) to `upstream_addr=own_addr`
    /// and drives it through this same entry, so counting the loopback edge
    /// would inflate `relayed_gets_total` with the node's own originations.
    #[test]
    fn start_relay_get_excludes_originator_loopback_from_relayed_counter() {
        let src = production_source();
        let body = extract_fn_body(src, "pub(crate) async fn start_relay_get<CB>(");
        assert!(
            body.contains("record_relayed_get()"),
            "start_relay_get must record the relayed GET counter"
        );
        assert!(
            body.contains("if !originator_loopback"),
            "record_relayed_get must be gated on !originator_loopback so the \
             node's own originated GET (loopback) is not counted as a relay"
        );
    }

    /// Bug #3 reproduction: the legacy Response{Found} branch at
    /// `get.rs:2218-2241` reads the local store via
    /// `ContractHandlerEvent::GetQuery` FIRST, compares the stored bytes
    /// against the incoming `value`, and skips the `PutQuery` entirely
    /// when they match. This prevents re-invoking `update_state()` on
    /// contracts that implement idempotency checks (see #2018). The
    /// driver's `cache_contract_locally` must replicate
    /// this idempotency short-circuit.
    #[test]
    fn cache_contract_locally_has_state_matches_short_circuit() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn cache_contract_locally(");
        // A proper idempotency short-circuit reads the local state
        // first (GetQuery BEFORE PutQuery) and compares bytes.
        let get_pos = body
            .find("ContractHandlerEvent::GetQuery")
            .unwrap_or(usize::MAX);
        let put_pos = body
            .find("ContractHandlerEvent::PutQuery")
            .unwrap_or(usize::MAX);
        let has_byte_compare = body.contains("as_ref() ==") || body.contains("state_matches");
        let has_short_circuit = get_pos < put_pos && has_byte_compare;
        assert!(
            has_short_circuit,
            "cache_contract_locally is missing the state_matches idempotency \
             short-circuit from the legacy Response{{Found}} branch \
             (get.rs:2218-2241). Without it the driver re-invokes PutQuery \
             on identical state — regressing issue #2018 for contracts \
             that enforce idempotency in update_state()."
        );
    }

    /// The hosting side effects (`record_get_access` and what follows) sit
    /// AFTER the PutResponse match and AFTER the held-or-accepted gate, so a
    /// rejected reply for a contract this node does not host never reaches
    /// them. The behavioural tests in `reply_hosting_gate_tests` are the real
    /// pin; this one fails if the call is moved above the gate.
    #[test]
    fn cache_contract_locally_gates_hosting_side_effects_on_held_or_accepted() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn cache_contract_locally(");
        let err_arm = body
            .find("new_value: Err(")
            .expect("PutResponse Err arm must exist");
        let gate = body
            .find("if !accepted && held.is_none()")
            .expect("the held-or-accepted gate must exist");
        let side_effect = body
            .find("admit_hosted_contract(")
            .expect("admit_hosted_contract must be called");
        assert!(
            err_arm < gate && gate < side_effect,
            "admit_hosted_contract must run after the PutResponse match and after \
             the held-or-accepted gate"
        );
    }

    /// Existence proofs may only come from reply state this node accepted
    /// (`accepted_remote`), never from `local_copy`, which an older local copy
    /// also satisfies (operations.md, existence proofs). The client path is
    /// driven by `a_rejected_reply_for_a_held_contract_is_no_existence_proof`;
    /// the relay arms cannot be reached with a held copy in the fixture (a
    /// held copy ends the relay's consult at the local fallback), so they are
    /// pinned here by source.
    #[test]
    fn existence_proofs_read_accepted_remote_state_only() {
        let src = production_source();
        let relay = code_only(extract_fn_body(src, "async fn drive_relay_get_inner<CB>("));
        // Relay inline arm, relay stream-forward arm, and the piped
        // code-hash arm (#6606).
        assert_eq!(
            relay
                .matches("cached.accepted_remote&&is_existence_proof(")
                .count(),
            3,
            "every relay cache arm must gate the existence proof on accepted_remote"
        );
        // Relay loopback arm: the stored flag IS accepted_remote, and the proof
        // is gated on it.
        assert_eq!(
            relay
                .matches(".await.accepted_remote;ifstored&&is_existence_proof(")
                .count(),
            1,
            "the loopback arm must bind `stored` from accepted_remote and gate on it"
        );
        assert_eq!(
            relay.matches("ifstored&&").count(),
            1,
            "no other relay proof may be gated on a bare `stored`"
        );
        assert!(
            !relay.contains("local_copy&&is_existence_proof")
                && !relay.contains("state_present&&is_existence_proof"),
            "a local copy is not an existence proof"
        );
        let client = code_only(extract_fn_body(src, "async fn drive_client_get_inner("));
        assert!(
            client.contains("driver.note_stored_state(key,state_stored.accepted_remote)"),
            "originator inline path"
        );
        let stream = code_only(extract_fn_body(src, "async fn assemble_and_cache_stream("));
        assert!(
            stream.contains("state_stored:state_stored.accepted_remote"),
            "originator stream path"
        );
    }

    /// Every originator and relay call must pass the request's OWN instance id
    /// as `requested`; an id read from the reply makes the check compare the
    /// reply with itself. The streamed originator path takes the driver's id.
    #[test]
    fn cache_contract_locally_callers_pass_the_requests_own_instance_id() {
        let code = code_only(production_source());
        assert!(
            code.contains(
                "assemble_and_cache_stream(op_manager,peer_addr,stream_id,key,&driver.instance_id,"
            ),
            "the streamed originator path must pass driver.instance_id"
        );
        assert!(
            !code.contains("cache_contract_locally(op_manager,key.id(),")
                && !code.contains("cache_contract_locally(op_manager,payload.key.id(),")
                && !code.contains("cache_contract_locally(op_manager,expected_key.id(),"),
            "a reply-derived id must not stand in for the requested one"
        );
    }

    /// Pin (PR #4734 Fix 1): the GET eviction handler must sync the
    /// InterestManager for any subscribed contract the subscriber-primary
    /// eviction shed + tore down. `teardown_evicted_in_use_contract` clears the
    /// hosting maps, but the InterestManager lives on `OpManager`, so a dropped
    /// `remove_evicted_in_use` call leaves ghost `interested_peers` /
    /// `peer_contracts` / `local_client_count` entries that mis-target UPDATE
    /// broadcasts and do NOT self-heal. A refactor that drops the call must trip
    /// this pin (the "manually-inlined side effect after a task-per-tx
    /// migration" class — see .claude/rules/bug-prevention-patterns.md).
    #[test]
    fn cache_contract_locally_syncs_interest_on_subscribed_eviction() {
        let src = production_source();
        let get_body = extract_fn_body(src, "async fn cache_contract_locally(");
        assert!(
            get_body.contains("crate::operations::admit_hosted_contract("),
            "GET cache path must route admission through operations::admit_hosted_contract"
        );
        const OPS: &str = include_str!("../../operations.rs");
        let admit_body = extract_fn_body(OPS, "pub(crate) async fn admit_hosted_contract(");
        assert!(
            admit_body.contains("evicted_in_use_teardown"),
            "shared admission chokepoint must consume access_result.evicted_in_use_teardown"
        );
        assert!(
            admit_body.contains("sync_interest_for_evicted_in_use("),
            "shared admission chokepoint must call sync_interest_for_evicted_in_use \
             to sync the InterestManager (and release delegate demand) after a \
             subscribed eviction"
        );
    }

    /// Code-only, whitespace-free text of `src`: comment lines dropped and all
    /// whitespace removed, so a pin matches the code whatever rustfmt does to
    /// its layout and is never satisfied by a commented-out line.
    fn code_only(src: &str) -> String {
        src.lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .flat_map(|line| line.chars())
            .filter(|c| !c.is_whitespace())
            .collect()
    }

    /// #5780: a GET that re-hosts a contract whose state was already on disk
    /// (`state_matches`) must form a host exactly like one that persisted new
    /// state, through the shared helper, and only if the newcomer is still
    /// hosted (a concurrent eviction can remove it before this runs).
    #[test]
    fn cache_contract_locally_forms_a_host_whenever_state_is_held() {
        let get_body = code_only(extract_fn_body(
            production_source(),
            "async fn cache_contract_locally(",
        ));
        assert!(
            get_body.contains("crate::operations::admit_hosted_contract("),
            "cache_contract_locally must delegate admission to operations::admit_hosted_contract"
        );
        const OPS: &str = include_str!("../../operations.rs");
        let body = code_only(extract_fn_body(
            OPS,
            "pub(crate) async fn admit_hosted_contract(",
        ));
        let gate = concat!(
            "letforms_host=access_result.is_new&&(state_persisted_now||rehost_has_code)",
            "&&op_manager.ring.is_hosting_contract(&key);"
        );
        // A state-only re-host must also find the code on disk: the query
        // asks for the code and only a returned contract counts.
        let check = body
            .split_once("letrehost_has_code=")
            .expect("rehost_has_code")
            .1
            .split_once("letforms_host=")
            .expect("forms_host after rehost_has_code")
            .0;
        assert!(
            check.starts_with(concat!(
                "ifaccess_result.is_new&&verify_code_on_rehost&&!state_persisted_now&&op_manager.ring.is_hosting_contract(&key)",
                "{letquery=crate::contract::ContractHandlerEvent::GetQuery{",
                "instance_id:*key.id(),return_contract_code:true,};"
            )) && check.contains("stored_state_and_code_match(&stored,&key)"),
            "a state-only re-host must check the contract code is present, under the same key"
        );
        assert!(
            body.contains(gate),
            "forms_host must require is_new, held state and still hosted"
        );
        let call = concat!("ifforms_host{", "complete_host_formation(");
        assert!(
            body.contains(call),
            "a forming host must run the shared host-formation helper"
        );
    }

    /// #5780: the shared host-formation helper runs the whole sequence, so no
    /// caller can register without advertising (or the reverse).
    #[test]
    fn complete_host_formation_runs_announce_register_and_interest_change() {
        const OPS: &str = include_str!("../../operations.rs");
        let body = code_only(extract_fn_body(
            OPS,
            "pub(crate) async fn complete_host_formation(",
        ));
        // Order: announce, then the re-check (which returns early), then the
        // migration nudge and the registration.
        let pos = |needle: &str| {
            body.find(needle)
                .unwrap_or_else(|| panic!("complete_host_formation must contain `{needle}`"))
        };
        let announce = pos(concat!(
            "announce_contract_hosted(",
            "op_manager,&key).await;"
        ));
        let recheck = pos(concat!(
            "if!op_manager.ring.is_hosting_contract(&key){",
            "retract_"
        ));
        let bail = pos(concat!(
            "broadcast_change_interests(op_manager,Vec::new(),removed)",
            ".await;}return;}"
        ));
        let register = pos(concat!("interest_manager.", "register_local_hosting(&key)"));
        assert!(announce < recheck && recheck < bail && bail < register);
        for leg in [
            concat!("announce_contract_hosted(", "op_manager,&key).await;"),
            // re-checked after the announce await; an eviction there is retracted
            concat!(
                "if!op_manager.ring.is_hosting_contract(&key){",
                "retract_advertisement_for_evicted_contract(op_manager,&key);"
            ),
            concat!("interest_manager.", "register_local_hosting(&key)"),
            concat!(
                "broadcast_change_interests(",
                "op_manager,added,removed).await;"
            ),
        ] {
            assert!(
                body.contains(leg),
                "complete_host_formation must contain `{leg}`"
            );
        }
    }

    /// #5780: the PUT relay store forms its host through the shared helper,
    /// and only while the contract is still hosted, so a concurrent eviction
    /// cannot leave an advertisement and a local-hosting flag behind.
    #[test]
    fn relay_put_store_forms_a_host_only_while_still_hosted() {
        const PUT: &str = include_str!("../put/op_ctx_task.rs");
        let put = code_only(extract_fn_body(PUT, "async fn relay_put_store_locally("));
        assert!(
            put.contains("crate::operations::admit_hosted_contract("),
            "PUT must route admission and host formation through operations::admit_hosted_contract"
        );
        for inlined in [
            concat!("announce_contract_", "hosted("),
            concat!("interest_manager.", "register_local_hosting("),
        ] {
            assert!(!put.contains(inlined), "PUT must not inline `{inlined}`");
        }
    }

    /// #5780: the shared admission eviction loop must not unregister a contract
    /// that has been re-hosted since the eviction decision, and both GET and
    /// PUT must route through it.
    #[test]
    fn eviction_loops_skip_unregister_for_a_rehosted_contract() {
        let get = code_only(extract_fn_body(
            production_source(),
            "async fn cache_contract_locally(",
        ));
        assert!(get.contains("crate::operations::admit_hosted_contract("));
        const PUT: &str = include_str!("../put/op_ctx_task.rs");
        let put = code_only(extract_fn_body(PUT, "async fn relay_put_store_locally("));
        assert!(put.contains("crate::operations::admit_hosted_contract("));
        const OPS: &str = include_str!("../../operations.rs");
        let admit = code_only(extract_fn_body(
            OPS,
            "pub(crate) async fn admit_hosted_contract(",
        ));
        assert!(admit.contains(concat!(
            "if!op_manager.ring.is_hosting_contract(evicted_key)&&op_manager",
            ".interest_manager.unregister_local_hosting(evicted_key){",
            "removed_contracts.push(*evicted_key);"
        )));
    }

    /// Piece E (demand-driven hosting): GET-auto-subscribe was REMOVED.
    /// A successful GET with `subscribe=false` must NOT install a durable
    /// subscription — that is the "GET-auto-subscribe" anti-pattern
    /// (hosting-invariants, invariants 1 & 2). The driver must therefore
    /// never call `auto_subscribe_on_get_response`; the only subscribe path
    /// left is the explicit-`subscribe=true` `maybe_subscribe_child`. This
    /// pairs with `test_driver_inline_get_does_not_auto_subscribe`
    /// (integration), which asserts the requesting node does NOT subscribe.
    #[test]
    fn driver_does_not_auto_subscribe_on_get_response() {
        let src = production_source();
        assert!(
            !src.contains("auto_subscribe_on_get_response"),
            "GET must NOT auto-subscribe (piece E removed AUTO_SUBSCRIBE_ON_GET). \
             A GET with subscribe=false hosts on the return path only under the \
             demand gauge (cache_contract_locally); ongoing freshness requires an \
             explicit subscribe=true. do NOT re-add auto_subscribe_on_get_response \
             — see hosting-invariants."
        );
        // Belt-and-braces: catch a re-subscribe reintroduced via a DIFFERENT
        // mechanism than the removed helper. The GET driver installs durable
        // subscriptions ONLY through `maybe_subscribe_child` (a subscribe sub-op
        // spawned on the explicit subscribe=true path); it must never call
        // `ring.subscribe(` directly, which would re-open the GET-auto-subscribe
        // anti-pattern regardless of the helper name.
        assert!(
            !src.contains("ring.subscribe("),
            "GET driver must NOT call ring.subscribe( directly — the only durable \
             subscribe path is maybe_subscribe_child (explicit subscribe=true). A \
             direct ring.subscribe( in this driver re-introduces GET-auto-subscribe \
             under a new name — see hosting-invariants (invariants 1 & 2)."
        );
        // The explicit subscribe path must still be wired in.
        assert!(
            src.contains("maybe_subscribe_child"),
            "the explicit subscribe=true path (maybe_subscribe_child) must remain"
        );
    }

    /// Bug #5 reproduction (source-level): `record_op_result` in the
    /// Done arm must NOT be emitted unconditionally as success — if
    /// `build_host_response` returned `Err`, the telemetry should
    /// reflect failure. Otherwise the router's prediction model and
    /// the network_status dashboard say "GET succeeded" while the
    /// client sees an OperationError.
    #[test]
    fn record_op_result_reflects_host_result_outcome() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        // Find the Done arm (the `RetryLoopOutcome::Done` branch).
        let done_arm_start = SOURCE
            .find("RetryLoopOutcome::Done(")
            .expect("Done arm must exist");
        let next_arm = SOURCE[done_arm_start..]
            .find("RetryLoopOutcome::Exhausted")
            .expect("Exhausted arm must follow");
        let arm = &SOURCE[done_arm_start..done_arm_start + next_arm];
        // Locate the record_op_result call inside the arm.
        let call_pos = arm
            .find("record_op_result")
            .expect("record_op_result must be called in Done arm");
        // Get the surrounding ~200 chars to inspect the success flag.
        let tail = &arm[call_pos..];
        let call_window = &tail[..tail.len().min(200)];
        // Unconditional `true` is the bug. A proper implementation
        // derives the success flag from `host_result.is_ok()` or a
        // similarly named value.
        let looks_unconditional = call_window.contains("true,") && !call_window.contains("is_ok()");
        assert!(
            !looks_unconditional,
            "record_op_result in the Done arm is passed an unconditional \
             `true`. The success flag must track `host_result.is_ok()` so \
             telemetry does not diverge from the client-visible outcome. \
             Call window: {call_window}"
        );
    }

    /// Issue #4828: the `Exhausted` arm publishes `NotFound` to the
    /// client — the contract was never delivered — but before #4828 it
    /// called `record_op_result` nowhere at all, so a GET dead-end
    /// incremented NEITHER `op_stats.gets.0` nor `.1`. GET dead-ends are
    /// the dominant production `not_found` mode, so the ops card showed
    /// an idle-looking node while every GET failed.
    ///
    /// Note GET cannot use PUT/UPDATE's `deliver_outcome` funnel shape:
    /// exhaustion publishes `Ok(HostResponse::…NotFound)`, so a
    /// `matches!(Publish(Ok(_)))` classifier would score a dead-end as a
    /// SUCCESS. The arm must therefore record `false` explicitly, which
    /// is what this pin enforces.
    #[test]
    fn exhausted_arm_records_get_failure() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source();
        // Isolate the Exhausted arm: from its match pattern to the start
        // of the following `Unexpected` arm.
        let arm_start = prod
            .find("RetryLoopOutcome::Exhausted(cause) => {")
            .expect("Exhausted arm must exist");
        let arm_end = prod[arm_start..]
            .find("RetryLoopOutcome::Unexpected")
            .expect("Unexpected arm must follow Exhausted");
        let arm = &prod[arm_start..arm_start + arm_end];

        assert!(
            arm.contains("record_op_result"),
            "the GET Exhausted arm must call record_op_result — it \
             publishes NotFound to the client, so the op_stats.gets \
             counter must see it. Without this a GET dead-end increments \
             neither ok nor fail and the node looks idle. Issue #4828."
        );
        assert!(
            arm.contains("OpType::Get"),
            "record_op_result in the Exhausted arm must be passed OpType::Get."
        );
        // Exhaustion delivered no state, so it must be recorded as a
        // FAILURE. `true` here would be the mirror-image of the #4828 PUT
        // bug (successes counted, failures invisible).
        let call_pos = arm
            .find("record_op_result")
            .expect("record_op_result must be called in the Exhausted arm");
        let tail = &arm[call_pos..];
        let call_window = &tail[..tail.len().min(200)];
        assert!(
            call_window.contains("false,"),
            "the GET Exhausted arm must record a FAILURE (`false`) — it \
             publishes NotFound, having delivered no state to the client. \
             Issue #4828. Call window: {call_window}"
        );
        // Guard the pin itself: `production_source` must actually be
        // trimming the test module, or this test could match its own text.
        assert!(
            prod.len() < SOURCE.len(),
            "production_source must trim the test module"
        );
    }

    /// Issue #4828: the `Unexpected` / `InfraError` terminal outcomes
    /// return `Err` from `drive_client_get_inner`, are mapped to
    /// `DriverOutcome::InfrastructureError` in `drive_client_get`, and
    /// publish a synthesized client error in `deliver_outcome`'s
    /// `InfrastructureError` arm — a terminal client-visible FAILED GET.
    /// Before #4828 that arm recorded no `op_stats.gets` counter, so this
    /// GET failure path silently rotted the counter, the same bug class
    /// this PR fixes (Codex + Claude Rule Review both flagged it). Unlike
    /// the `Exhausted` arm (which publishes `Ok(NotFound)`), the failure
    /// classification here is unambiguous: an `InfrastructureError` always
    /// publishes a client `Err`, so this arm records `false`.
    ///
    /// No double count: the `Done` and `Exhausted` arms record in the
    /// driver and return `DriverOutcome::Publish`, so they reach
    /// `deliver_outcome`'s `Publish` arm, never this one.
    #[test]
    fn infra_error_arm_records_get_failure() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source();
        let body = extract_fn_body(prod, "fn deliver_outcome(");
        // Isolate the InfrastructureError arm within deliver_outcome.
        let arm_start = body
            .find("DriverOutcome::InfrastructureError(err) => {")
            .expect("deliver_outcome must have an InfrastructureError arm");
        let arm = &body[arm_start..];

        assert!(
            arm.contains("record_op_result"),
            "deliver_outcome's InfrastructureError arm must call \
             record_op_result — it publishes a synthesized client error, so \
             this terminal GET failure must increment op_stats.gets. Without \
             it the Unexpected/InfraError GET failure path silently rots the \
             counter. Issue #4828."
        );
        assert!(
            arm.contains("OpType::Get"),
            "record_op_result in the InfrastructureError arm must be passed \
             OpType::Get."
        );
        // Infrastructure errors publish a client `Err`, so they are an
        // unambiguous FAILURE and must record `false`.
        let call_pos = arm
            .find("record_op_result")
            .expect("record_op_result must be called in the InfraError arm");
        let tail = &arm[call_pos..];
        let call_window = &tail[..tail.len().min(200)];
        assert!(
            call_window.contains("false,"),
            "deliver_outcome's InfrastructureError arm must record a FAILURE \
             (`false`) — it publishes a synthesized client error, delivering \
             no state. Issue #4828. Call window: {call_window}"
        );
        // Exact-once: a second record_op_result in this arm would
        // double-count every infrastructure-error GET. Pin the count so a
        // future edit that adds a stray call fails CI.
        assert_eq!(
            arm.matches("record_op_result(").count(),
            1,
            "deliver_outcome's InfrastructureError arm must record exactly \
             once — a duplicate would double-count op_stats.gets. Issue #4828."
        );
        // And the Publish arm (which the Done/Exhausted driver arms reach,
        // since they return DriverOutcome::Publish) must record NOTHING here
        // — those arms already record in the driver, so recording again in
        // deliver_outcome's Publish arm would double-count them.
        let publish_region = &body[..arm_start];
        assert!(
            !publish_region.contains("record_op_result"),
            "deliver_outcome's Publish arm must NOT call record_op_result — \
             the Done/Exhausted arms already record in the driver and return \
             Publish, so recording here too would double-count. Issue #4828."
        );
        // Guard the pin itself: `production_source` must actually be
        // trimming the test module, or this test could match its own text.
        assert!(
            prod.len() < SOURCE.len(),
            "production_source must trim the test module"
        );
    }

    /// Non-bug: per #3757, the node ALWAYS requests contract code on
    /// the wire regardless of what the client asked for, so it can
    /// cache WASM for validation/hosting. The driver matches legacy
    /// `start_op` behaviour (`get.rs:59` hard-codes the same value).
    /// This test pins the intentional choice so a future refactor
    /// doesn't silently reintroduce client-flag pass-through.
    #[test]
    fn driver_hardcodes_fetch_contract_true_per_issue_3757() {
        let src = production_source();
        let build_body = extract_fn_body(
            src,
            "fn build_request(&mut self, attempt_tx: Transaction) -> NetMessage {",
        );
        assert!(
            build_body.contains("fetch_contract: true,"),
            "GetMsg::Request.fetch_contract must stay hard-coded `true` — \
             the node needs WASM for local validation/hosting regardless of \
             the client's return_contract_code preference (issue #3757 / \
             get.rs:52-55)."
        );
    }

    /// Bug #1 regression: `Terminal::Streaming` in the Done arm must
    /// invoke `assemble_and_cache_stream` so that streamed GET
    /// responses actually write the contract state into the local
    /// executor. Without this call, a cold-cache client GET of a
    /// \>threshold contract succeeds on the wire but leaves the
    /// originator's local store empty — the client gets
    /// `OperationError` via `build_host_response`'s re-query miss.
    ///
    /// The simulation-level driver-isolation tests for this path are
    /// `#[ignore]`'d pending infrastructure work (#3883); this
    /// source-scrape pins the wiring so the call can't be silently
    /// removed.
    #[test]
    fn streaming_terminal_calls_assemble_and_cache_stream() {
        let src = production_source();
        // Since #4345, assembly runs inside `drive_get_with_assembly_retry`
        // (so a failed assembly can advance to the next candidate and
        // re-enter the retry loop). Both drivers must route through the
        // wrapper, and the wrapper must perform the assemble+cache.
        let client_body = extract_fn_body(src, "async fn drive_client_get_inner(");
        assert!(
            client_body.contains("drive_get_with_assembly_retry("),
            "drive_client_get_inner must drive the loop via \
             `drive_get_with_assembly_retry`. Without it, cold-cache \
             streaming GETs return OperationError because nothing writes \
             the local store (bug #1 in PR #3884 review), and assembly \
             failures burn the whole GET without consuming the retry \
             budget (#4345)."
        );
        let sub_op_body = extract_fn_body(src, "async fn drive_sub_op_get(");
        assert!(
            sub_op_body.contains("drive_get_with_assembly_retry("),
            "drive_sub_op_get must drive the loop via \
             `drive_get_with_assembly_retry` — the sub-op path has the \
             same assembly-failure-burns-the-op gap as the client path \
             (#4345)."
        );
        let wrapper_body = extract_fn_body(src, "async fn drive_get_with_assembly_retry(");
        assert!(
            wrapper_body.contains("assemble_and_cache_stream("),
            "drive_get_with_assembly_retry must call \
             `assemble_and_cache_stream` on the Streaming terminal."
        );
    }

    /// #4345: a failed stream assembly must be a *retryable* attempt
    /// failure — advance to the next candidate, fresh attempt tx — and
    /// exhaustion must still surface as `Done` (OperationError), never
    /// as `Exhausted` (which the caller maps to a false `NotFound`:
    /// a streaming header proves the contract exists).
    #[test]
    fn assembly_failure_advances_with_fresh_tx_and_never_exhausts_to_notfound() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_get_with_assembly_retry(");

        // Anchor on the assembly call first so a future earlier
        // `Err(e)` arm (e.g. around the claim) can't silently shift
        // the slice this test inspects.
        let assemble_call = body
            .find("match assemble_and_cache_stream")
            .expect("wrapper must match on assemble_and_cache_stream");
        let err_arm = body[assemble_call..]
            .find("Err(e) =>")
            .map(|p| p + assemble_call)
            .expect("wrapper must handle assembly Err");
        let err_body = &body[err_arm..];

        // The routing penalty must land on the candidate whose header
        // never became a stream — capture it BEFORE advance() mutates
        // `current_target`.
        let capture_pos = err_body
            .find("let failed_target = driver.current_target.clone()")
            .expect("Err arm must capture the failing target");
        let advance_pos = err_body
            .find("driver.advance()")
            .expect("Err arm must call driver.advance()");
        assert!(
            capture_pos < advance_pos,
            "failed_target must be captured BEFORE driver.advance() — \
             advance() replaces current_target, so capturing after \
             penalizes the wrong (fresh) candidate."
        );
        // The #5657 router label for the failing hop is recorded BEFORE
        // advance() starts the next attempt, too.
        let label_pos = err_body
            .find("failed_hop.as_ref(),\n                    AttemptFailure::SendFailure,")
            .expect("Err arm must label the failing hop");
        assert!(
            label_pos < advance_pos,
            "the failing hop must be labelled BEFORE driver.advance()"
        );

        // Re-entry must use a fresh attempt tx: reusing the previous tx
        // collides with the relay dedup gates (`active_relay_get_txs`)
        // while the failed attempt's relay chain is still draining.
        assert!(
            err_body.contains("attempt_tx = driver.new_attempt_tx()"),
            "assembly-failure retry must re-enter the loop with a fresh \
             attempt tx via driver.new_attempt_tx()"
        );

        // The advancing path must penalize the failed candidate (the
        // router only learns about header-without-stream peers from
        // this call) and must remember the header for the
        // wire-exhaustion conversion below.
        let next_arm = err_body
            .find("AdvanceOutcome::Next =>")
            .expect("Err arm must handle Next");
        let next_body = &err_body[next_arm
            ..err_body
                .find("AdvanceOutcome::Exhausted =>")
                .expect("Err arm must handle Exhausted")];
        assert!(
            next_body.contains("emit_get_route_failure("),
            "the advancing path must emit a route failure for the \
             failed candidate (gated on emit_route_failure_on_retry)"
        );
        assert!(
            next_body
                .contains("failed_header = Some((key, stream_id, includes_contract, total_size))"),
            "the advancing path must remember the streaming header so a \
             later wire exhaustion can't surface as a false NotFound"
        );

        // Exhaustion keeps the Done(Streaming) outcome. The wrapper
        // only reaches the assembly Err arm after `result` matched
        // `Done(Terminal::Streaming { .. })`, so `break result` returns
        // that original outcome unchanged.
        let exhausted_arm = err_body
            .find("AdvanceOutcome::Exhausted =>")
            .expect("Err arm must handle Exhausted");
        let exhausted_body = &err_body[exhausted_arm..];
        assert!(
            exhausted_body.contains("break result"),
            "exhausted assembly retries must break with the original \
             Done(Streaming) outcome (`break result`) so the client sees \
             OperationError, NOT RetryLoopOutcome::Exhausted (which maps \
             to a false NotFound for a contract that provably exists)."
        );
        assert!(
            !exhausted_body.contains("RetryLoopOutcome::Exhausted("),
            "exhausted assembly retries must not be converted into \
             RetryLoopOutcome::Exhausted"
        );
        // ...and the budget-exhausted path must NOT emit a route
        // failure: the caller's final route event (driven by the
        // failed host_result) already records the Failure for the
        // last target — emitting here too would double-count it.
        assert!(
            !exhausted_body.contains("emit_get_route_failure("),
            "the budget-exhausted path must not emit a per-retry route \
             failure — the caller's final Failure event covers the last \
             target (double-count otherwise)"
        );
        // Wire exhaustion AFTER a failed assembly must convert back to
        // the remembered Done(Streaming): a header proved the contract
        // exists, so RetryLoopOutcome::Exhausted (mapped to NotFound by
        // both callers) would be a false NotFound. This state is only
        // reachable post-#4345 (assembly failure re-enters the loop).
        let exhausted_passthrough = body
            .find("RetryLoopOutcome::Exhausted(cause) =>")
            .expect("wrapper must have an Exhausted pass-through arm");
        let passthrough_body = &body[exhausted_passthrough..];
        assert!(
            passthrough_body.contains(
                "if let Some((key, stream_id, includes_contract, total_size)) = failed_header"
            ),
            "the Exhausted pass-through must check failed_header"
        );
        assert!(
            passthrough_body.contains("break RetryLoopOutcome::Done(Terminal::Streaming {"),
            "wire exhaustion after a seen streaming header must convert \
             back to Done(Streaming) so the client sees OperationError, \
             not a false NotFound"
        );
    }

    /// #4345: the synthesized client error must carry the assembly
    /// failure cause when one occurred, and fall back to the generic
    /// store-lookup message otherwise. Behavioral coverage for the
    /// cause construction both callers use on the exhaustion path.
    #[test]
    fn synthesized_error_causes_carry_assembly_failure() {
        let instance_id = ContractInstanceId::new([0xC1; 32]);

        let with_assembly = synthesized_get_error_cause(
            &instance_id,
            Some("stream assembly: no fragments received within inactivity timeout"),
        );
        assert!(
            with_assembly.contains("stream assembly failed")
                && with_assembly.contains("no fragments received"),
            "assembly-exhaustion cause must be diagnostic: {with_assembly}"
        );

        let without = synthesized_get_error_cause(&instance_id, None);
        assert!(
            without.contains("local store lookup failed"),
            "fallback cause must keep the store-lookup message: {without}"
        );
        assert!(
            !without.contains("assembly"),
            "fallback cause must not mention assembly: {without}"
        );

        let sub_with = sub_op_not_found_cause(&instance_id, Some("injected failure"));
        assert!(
            sub_with.contains(&missing_state_cause(&instance_id))
                && sub_with.contains("injected failure"),
            "sub-op cause must append the assembly failure: {sub_with}"
        );
        assert_eq!(
            sub_op_not_found_cause(&instance_id, None),
            missing_state_cause(&instance_id)
        );
    }

    /// #4345: the injection budget is keyed by contract so parallel
    /// tests in one process can't consume each other's failures.
    #[test]
    fn assembly_fault_injection_is_per_key_and_bounded() {
        let key_a = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xA1; 32]),
            CodeHash::new([0xA2; 32]),
        );
        let key_b = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xB1; 32]),
            CodeHash::new([0xB2; 32]),
        );

        // Unarmed keys never fail.
        assert!(assembly_fault_injection::consume(&key_b).is_none());

        assembly_fault_injection::inject_failures(key_a, 2);
        assert!(assembly_fault_injection::consume(&key_a).is_some());
        // Other keys are unaffected while a budget is armed.
        assert!(assembly_fault_injection::consume(&key_b).is_none());
        assert!(assembly_fault_injection::consume(&key_a).is_some());
        // Budget exhausted → assembly succeeds again.
        assert!(assembly_fault_injection::consume(&key_a).is_none());
    }

    /// Pure-data regression test for the streaming payload shape the
    /// driver deserializes. Locks down the invariant that
    /// `GetStreamingPayload` round-trips via bincode, so a regression
    /// that changes the wire format would break `assemble_and_cache_stream`
    /// loudly at this level instead of silently producing an empty
    /// store (bug #1 class).
    #[test]
    fn streaming_payload_round_trips_via_bincode() {
        let key = dummy_key();
        let state_bytes = vec![0x42u8; 512];
        let payload = GetStreamingPayload {
            key,
            value: StoreResponse {
                state: Some(WrappedState::new(state_bytes.clone())),
                contract: None,
            },
        };
        let encoded = bincode::serialize(&payload).expect("bincode encode");
        let decoded: GetStreamingPayload = bincode::deserialize(&encoded).expect("bincode decode");
        assert_eq!(decoded.key, key);
        assert_eq!(
            decoded.value.state.as_ref().map(|s| s.as_ref().to_vec()),
            Some(state_bytes),
            "state bytes must round-trip through the streaming payload"
        );
    }

    /// #5838: a client GET's stream claim keeps the drain waiting only
    /// while it is pending. Once it resolves, the extension must lapse
    /// within a couple of seconds, so a stream that then stalls is not
    /// held for the whole drain (the round-6 review finding).
    #[tokio::test(start_paused = true)]
    async fn claim_wait_holds_the_drain_only_while_pending() {
        use crate::node::op_state_manager_test_support::{admit_test_client_op, deadlines};
        use std::time::Duration;

        let registry = deadlines();
        let guard = admit_test_client_op(&registry);
        tokio::time::advance(Duration::from_secs(100)).await;
        let t0 = tokio::time::Instant::now();

        let mid = Arc::new(parking_lot::Mutex::new(None));
        let observer = {
            let mid = mid.clone();
            let registry = registry.clone();
            tokio::spawn(async move {
                tokio::time::sleep_until(t0 + Duration::from_millis(10_500)).await;
                *mid.lock() = registry.latest_deadline();
            })
        };
        crate::node::with_client_op_drain(
            guard.drain_handle(),
            claim_noting_progress(tokio::time::sleep(Duration::from_secs(20))),
        )
        .await;
        let resolved = tokio::time::Instant::now();
        observer.await.unwrap();

        assert!(
            mid.lock().unwrap() > t0 + Duration::from_millis(10_500),
            "a pending claim must keep the deadline ahead of now"
        );
        let after = registry.latest_deadline().unwrap();
        assert!(
            after <= resolved + Duration::from_secs(3),
            "once the claim resolves the extension must lapse within ~3 s \
             (2 s window + 1 s note slack), not run on to the claim's own \
             60 s bound"
        );
    }

    /// #5838: starting assembly, each check that sees new fragments, and
    /// success must each extend a client GET's shutdown-drain deadline by
    /// the progress window; checks that see no new fragments must not.
    #[tokio::test(start_paused = true)]
    async fn assembly_notes_client_op_progress_only_while_fragments_arrive() {
        use crate::node::op_state_manager_test_support::{
            TAIL_WINDOW, admit_test_client_op, deadlines,
        };
        const FRAGMENT_WINDOW: Duration = Duration::from_secs(
            crate::transport::peer_connection::streaming::STREAM_INACTIVITY_TIMEOUT.as_secs() + 1,
        );
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let registry = deadlines();
        let guard = admit_test_client_op(&registry);
        tokio::time::advance(Duration::from_secs(100)).await;
        let stale = registry.latest_deadline().unwrap();

        let fragments = Arc::new(AtomicUsize::new(0));
        let feeder = {
            let fragments = fragments.clone();
            tokio::spawn(async move {
                // Fragments for 5 s, then a stall until completion at 26 s.
                for _ in 0..5 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    fragments.fetch_add(1, Ordering::SeqCst);
                }
            })
        };
        let t0 = tokio::time::Instant::now();
        let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let observer = {
            let observed = observed.clone();
            let registry = registry.clone();
            tokio::spawn(async move {
                // 7.5 s, not 6 s: clear of the tick that may note the fifth
                // fragment, so the stall sample cannot race it.
                for at in [500, 7_500, 24_000] {
                    tokio::time::sleep_until(t0 + Duration::from_millis(at)).await;
                    observed.lock().push((
                        tokio::time::Instant::now(),
                        registry.latest_deadline().unwrap(),
                    ));
                }
            })
        };
        let assembly = async {
            tokio::time::sleep(Duration::from_secs(26)).await;
            Ok::<_, ()>(())
        };
        let counter = fragments.clone();
        crate::node::with_client_op_drain(
            guard.drain_handle(),
            assemble_noting_progress(
                assembly,
                move || counter.load(Ordering::SeqCst),
                crate::transport::peer_connection::streaming::STREAM_INACTIVITY_TIMEOUT,
            ),
        )
        .await
        .unwrap();
        let done = tokio::time::Instant::now();
        feeder.await.unwrap();
        observer.await.unwrap();

        let observed = observed.lock().clone();
        let (_, deadline_start) = observed[0];
        assert!(
            deadline_start > stale && deadline_start >= t0 + FRAGMENT_WINDOW,
            "starting assembly must extend the deadline before any fragment arrives"
        );
        let (_, deadline_flowing) = observed[1];
        assert!(
            deadline_flowing >= t0 + Duration::from_secs(4) + FRAGMENT_WINDOW,
            "fragments must keep the deadline a fragment window ahead"
        );
        let (at_stall, deadline_stall) = observed[2];
        assert_eq!(
            deadline_stall, deadline_flowing,
            "no fragments arrived between 7.5 s and 24 s, so the deadline must not move"
        );
        assert!(
            deadline_stall < at_stall,
            "a stalled stream must age out of the drain"
        );
        assert!(
            registry.latest_deadline().unwrap() >= done + TAIL_WINDOW,
            "a completed assembly must give the tail its window"
        );
    }

    /// Bug #1 follow-through: `assemble_and_cache_stream` must claim
    /// the stream by `(peer_addr, stream_id)`, await assembly, and
    /// check the key matches before caching. The source-scrape
    /// verifies the function's structure hasn't been simplified in a
    /// way that would skip any of those steps.
    #[test]
    fn assemble_and_cache_stream_performs_claim_assemble_key_check() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn assemble_and_cache_stream(");

        assert!(
            body.contains("orphan_stream_registry") && body.contains("claim_or_wait"),
            "assemble_and_cache_stream must claim the stream via \
             orphan_stream_registry().claim_or_wait()"
        );
        // Assembly runs through `assemble_noting_progress` (#5838), with the
        // stream's own gap limit, which is not 5 s on a QUIC path.
        let compact: String = body.split_whitespace().collect();
        assert!(
            compact.contains(
                "assemble_noting_progress(handle.assemble(),||{letreceived=handle.received_fragments();ifletSome(progress)=&progress{progress.observe(received);}received},handle.fragment_gap_limit(),)"
            ) && body.contains(".await"),
            "assemble_and_cache_stream must await stream assembly, noting \
             progress against the stream's own gap limit"
        );
        assert!(
            body.contains("GetStreamingPayload") && body.contains("bincode::deserialize"),
            "assemble_and_cache_stream must deserialize the payload \
             as GetStreamingPayload"
        );
        assert!(
            body.contains("payload.key != expected_key"),
            "assemble_and_cache_stream must verify the stream payload's \
             key matches the expected ContractKey — a mismatch would \
             silently cache the wrong contract under the expected key"
        );
        assert!(
            body.contains("cache_contract_locally"),
            "assemble_and_cache_stream must delegate the actual write \
             and hosting side effects to cache_contract_locally"
        );
    }

    /// Guard against subscribe firing when the client did not request it.
    /// Source-scrape to verify `maybe_subscribe_child` short-circuits on
    /// `!subscribe`. Mirrors the spirit of PUT 3a's
    /// `finalize_put_at_originator_never_subscribes_from_driver`.
    #[test]
    fn maybe_subscribe_child_short_circuits_on_false() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let fn_start = SOURCE
            .find("async fn maybe_subscribe_child(")
            .expect("maybe_subscribe_child must exist");
        let body = &SOURCE[fn_start..];
        body.find("if !subscribe {")
            .expect("maybe_subscribe_child must short-circuit on !subscribe");
    }

    // ── Relay driver source-scrape tests (#3883) ─────────────────────────────
    //
    // These tests validate the structural invariants of the relay GET driver
    // without requiring a full simulation harness.  They mirror the pattern
    // established by the client driver tests above.

    /// T1: the HTL=0 short-circuit (serve a held copy, else NotFound) must
    /// return without entering the retry loop.  The source must contain the
    /// htl==0 guard BEFORE the first `relay_advance_to_next_peer` call.
    #[test]
    fn relay_driver_htl_zero_guard_precedes_retry_loop() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let htl_guard = body
            .find("if htl == 0")
            .expect("drive_relay_get_inner must have an `if htl == 0` guard");
        let retry_loop = body
            .find("relay_advance_to_next_peer")
            .expect("drive_relay_get_inner must call relay_advance_to_next_peer");
        assert!(
            htl_guard < retry_loop,
            "HTL=0 guard must appear BEFORE the retry loop; \
             otherwise HTL exhaustion enters the retry loop and forwards unnecessarily"
        );
    }

    /// T2: Local cache short-circuit must send Found upstream without entering
    /// the retry loop.  The source must contain the local-cache check BEFORE
    /// `relay_advance_to_next_peer` and BEFORE the HTL guard (HTL only bounds
    /// forwarding, so a held copy is served at HTL 0 too; see
    /// `htl_zero_relay_serves_a_held_copy_before_answering_not_found`).
    #[test]
    fn relay_driver_local_cache_check_precedes_retry_loop() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let local_check = body
            .find("check_local_with_interest_gate")
            .expect("drive_relay_get_inner must call check_local_with_interest_gate");
        let retry_loop = body
            .find("relay_advance_to_next_peer")
            .expect("drive_relay_get_inner must call relay_advance_to_next_peer");
        assert!(
            local_check < retry_loop,
            "Local-cache check must appear BEFORE the retry loop; \
             otherwise a hosting relay forwards instead of answering immediately"
        );
    }

    /// T3: Interest gate in `check_local_with_interest_gate` — stale cache
    /// (no local interest) must NOT return a local_value (must go to fallback).
    #[test]
    fn check_local_with_interest_gate_has_interest_check() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn check_local_with_interest_gate(");
        assert!(
            body.contains("has_local_interest"),
            "check_local_with_interest_gate must call `has_local_interest` to gate \
             whether stale cache is served immediately or deferred to network"
        );
        // The stale-cache branch must put the value into the fallback slot,
        // not into local_value.
        assert!(
            body.contains("None, Some("),
            "check_local_with_interest_gate must return (None, Some(fallback)) \
             when there is local state but no active interest"
        );
    }

    // ── ANT-2026-K0YQ8CG4: overload is not "not held here" ─────────────────

    /// Only the typed `ContractQueueFull` refusal counts as overload. A miss,
    /// a hit, a timeout or another error must keep today's handling.
    /// FALSIFY: make `local_get_was_refused` return true for any `Err`
    /// response, or false always.
    #[test]
    fn only_a_queue_full_answer_counts_as_overload() {
        use crate::contract::{ContractError, ContractQueueFull, ExecutorError};
        let refused = Ok(ContractHandlerEvent::GetResponse {
            key: None,
            response: Err(ExecutorError::other(ContractQueueFull)),
        });
        assert!(local_get_was_refused(&refused));
        let other_error = Ok(ContractHandlerEvent::GetResponse {
            key: None,
            response: Err(ExecutorError::other(anyhow::anyhow!("boom"))),
        });
        assert!(!local_get_was_refused(&other_error));
        let miss = Ok(ContractHandlerEvent::GetResponse {
            key: None,
            response: Ok(StoreResponse {
                state: None,
                contract: None,
            }),
        });
        assert!(!local_get_was_refused(&miss));
        let no_answer: Result<ContractHandlerEvent, ContractError> =
            Err(ContractError::NoEvHandlerResponse);
        assert!(!local_get_was_refused(&no_answer));
    }

    /// A relay GET whose local query the handler refused for overload answers
    /// NotFound and returns BEFORE the forward loop, so the overload is not
    /// passed down the path; the node's own client GET is exempt. The query
    /// itself goes through the relay wait ([`RELAY_HANDLER_TIMEOUT`]).
    ///
    /// FALSIFY: map `Err(HandlerOverloaded)` to `(None, None)` for every
    /// upstream (the arm no longer replies and returns), or send the query with
    /// `notify_contract_handler` (the 300 s wait).
    #[test]
    fn a_refused_local_query_answers_not_found_without_forwarding() {
        let src = production_source();
        let gate = extract_fn_body(src, "async fn check_local_with_interest_gate(");
        assert!(
            gate.contains("notify_contract_handler_relay(")
                && gate.contains("local_get_was_refused("),
            "the local query must use the relay wait and detect the refusal"
        );
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let arm_start = body
            .find("Err(HandlerOverloaded) if !originator_loopback =>")
            .expect("drive_relay_get_inner must handle an overloaded local query for a peer");
        let arm = &body[arm_start..];
        let arm = &arm[..arm.find("Err(HandlerOverloaded) =>").expect("loopback arm")];
        let reply = arm
            .find("relay_send_not_found(")
            .expect("the arm answers NotFound");
        let ret = arm.find("return Ok(());").expect("the arm returns");
        assert!(reply < ret, "NotFound is sent before returning");
        let forward = body
            .find("relay_advance_to_next_peer")
            .expect("drive_relay_get_inner must have a forward loop");
        assert!(
            arm_start < forward,
            "the overload arm must come before the forward loop"
        );
    }

    /// `start_relay_get` takes a relay driver permit after the dedup gate,
    /// for every request from a peer, and the driver holds it until it exits.
    /// A refusal undoes the dedup entry and answers NotFound.
    ///
    /// FALSIFY: skip `try_admit`, or drop the permit before spawning.
    #[test]
    fn start_relay_get_holds_a_driver_permit_for_the_driver_lifetime() {
        let src = production_source();
        let body = extract_fn_body(src, "pub(crate) async fn start_relay_get<CB>(");
        let dedup = body
            .find("active_relay_get_txs.insert(incoming_tx)")
            .expect("dedup gate");
        let admit = body
            .find(".try_admit_logged(upstream_addr,")
            .expect("start_relay_get must take a relay driver permit");
        assert!(dedup < admit, "a duplicate must take no slot");
        let refusal = &body[admit..];
        assert!(
            refusal.contains("active_relay_get_txs.remove(&incoming_tx)")
                && refusal.contains("relay_send_not_found("),
            "a refusal must undo the dedup entry and answer NotFound"
        );
        assert!(
            body.contains("GlobalExecutor::spawn(run_relay_get(\n        driver_permit,"),
            "the permit must move into the spawned driver"
        );
        let run = extract_fn_body(src, "async fn run_relay_get<CB>(");
        assert!(
            !run.contains("drop(_driver_permit)"),
            "the driver holds its permit until it exits"
        );
    }

    /// T4: Downstream `Response{Found}` must forward upstream FIRST,
    /// then cache locally. This pins the issue #4155 fix: caching runs
    /// WASM `validate_state` on the single-threaded contract_handling
    /// event loop and can take seconds. Forwarding first keeps cache
    /// time off the upstream-visible critical path. The relay STILL
    /// caches (just after forwarding) so local LRU/TTL and
    /// `announce_contract_hosted` semantics are preserved.
    ///
    /// Reverting this ordering — putting `cache_contract_locally`
    /// before `relay_send_found` — re-introduces the per-hop dwell
    /// latency that #4155 was opened to fix.
    #[test]
    fn relay_driver_forwards_upstream_before_caching_on_found_response() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // Find the InlineFound arm inside the loop.
        let found_arm = body
            .find("Terminal::InlineFound {")
            .expect("drive_relay_get_inner must handle Terminal::InlineFound");
        let tail = &body[found_arm..];
        // The arm must STILL cache locally — caching is opportunistic
        // but load-bearing for hosting LRU/TTL.
        let cache_pos = tail.find("cache_contract_locally").unwrap_or(usize::MAX);
        let send_pos = tail.find("relay_send_found").unwrap_or(usize::MAX);
        assert!(
            cache_pos != usize::MAX,
            "relay InlineFound arm must STILL call cache_contract_locally — \
             caching is opportunistic but load-bearing for LRU/TTL and \
             `announce_contract_hosted` semantics"
        );
        assert!(
            send_pos != usize::MAX,
            "relay InlineFound arm must call relay_send_found"
        );
        assert!(
            send_pos < cache_pos,
            "issue #4155: relay_send_found must be called BEFORE \
             cache_contract_locally in the InlineFound arm. Caching first \
             blocks the upstream-visible forward behind WASM validate_state \
             on the single-threaded contract_handling event loop, which is \
             the root cause of the per-hop dwell observed in #4155"
        );
    }

    /// T4b: All four relay-driver callsites must forward upstream
    /// BEFORE caching locally (issue #4155). Mirrors T4 for the other
    /// three relay paths that the source-scrape
    /// `all_relay_callsites_pass_is_client_requester_false` test already
    /// recognizes (R4 immediate-serve, the HTL-0 stale fallback, R10
    /// exhaustion fallback, R12a bubble-up).
    #[test]
    fn all_relay_callsites_forward_before_caching() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");

        // For each relay-style block in the function, when both
        // `relay_send_found(` and `cache_contract_locally(` appear, the
        // forward must come first. We scan all paired occurrences.
        let send_positions: Vec<usize> = body
            .match_indices("relay_send_found(")
            .map(|(i, _)| i)
            .collect();
        let cache_positions: Vec<usize> = body
            .match_indices("cache_contract_locally(")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            send_positions.len(),
            4,
            "drive_relay_get_inner should have exactly four \
             `relay_send_found(` callsites (R4 immediate, the HTL-0 stale \
             fallback, R10 exhaustion fallback, R12a bubble-up). The HTL-0 \
             site exists because at HTL 0 routing is exhausted by definition \
             (the node cannot forward), so a stale-but-hosted copy is served \
             exactly as R10 serves it. Found {} — a refactor has changed the \
             shape.",
            send_positions.len(),
        );
        assert_eq!(
            cache_positions.len(),
            6,
            "drive_relay_get_inner should have exactly six \
             `cache_contract_locally(` callsites (R4, HTL-0 fallback, R10, \
             R12a, plus the two #4307 streaming-arm caches). Found {} — a \
             refactor has changed the shape.",
            cache_positions.len(),
        );
        // Pair the four `relay_send_found` callsites (R4, HTL-0, R10, R12a) with
        // their corresponding inline-Found caches and verify each `send`
        // comes before its `cache`. The streaming-arm caches (positions
        // 5 and 6) forward via `pipe_stream` rather than `relay_send_found`
        // and are covered by `relay_streaming_arm_forwards_before_caching`,
        // so they are intentionally excluded from this positional pairing.
        // The four sends all precede the streaming arm in source order, so
        // zipping against the first four caches is correct.
        for (idx, (send_pos, cache_pos)) in send_positions
            .iter()
            .zip(cache_positions.iter())
            .enumerate()
        {
            assert!(
                send_pos < cache_pos,
                "issue #4155: relay callsite #{idx} must forward upstream \
                 (`relay_send_found`) BEFORE caching locally \
                 (`cache_contract_locally`). Found send at {send_pos}, \
                 cache at {cache_pos}."
            );
        }
    }

    /// T5: Exhaustion path must send NotFound upstream.
    #[test]
    fn relay_driver_exhaustion_sends_not_found_upstream() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // Find the exhaustion branch (None arm of relay_advance_to_next_peer).
        assert!(
            body.contains("relay_send_not_found"),
            "drive_relay_get_inner must call `relay_send_not_found` on exhaustion"
        );
    }

    /// Piece C (invariant 5): the relay terminus must consult neighbor host
    /// advertisements BEFORE declaring a NotFound dead-end. The consult call
    /// must appear before `relay_send_not_found` in source order so the
    /// advertised-host forward is attempted first.
    #[test]
    fn relay_terminus_consults_advertised_hosts_before_not_found() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let consult_pos = body.find("consult_advertised_hosts").expect(
            "drive_relay_get_inner must consult advertised hosts at the routing \
             terminus (hosting redesign piece C, invariant 5)",
        );
        // Anchor on the exhaustion dead-end marker (unique to the consult's
        // else branch); the driver has an earlier HTL-exhaustion NotFound, so
        // a bare `relay_send_not_found` anchor would match the wrong site.
        let deadend_pos = body
            .find("Dead-end confirmed")
            .expect("consult exhaustion branch must confirm the dead-end before NotFound");
        assert!(
            consult_pos < deadend_pos,
            "the terminal advertisement consult must run BEFORE the NotFound \
             send so an off-path advertised host gets a chance to answer"
        );
        assert!(
            body.contains("relay_send_not_found"),
            "drive_relay_get_inner must still send NotFound on a true dead-end"
        );
        // The consult outcome must be recorded so the telemetry measures
        // whether the consult closes dead-ends.
        assert!(
            body.contains("record_terminal_consult_outcome"),
            "drive_relay_get_inner must record the terminal consult outcome"
        );
    }

    /// Piece C P2 (Codex): the consult reuses `incoming_tx`, so it must NOT run
    /// after a forward that got NO reply (timeout / send-failure) — a late
    /// reply from the timed-out peer could satisfy the consult waiter and
    /// bubble a false NotFound. Pin that both failure arms flag
    /// `last_forward_failed` and the consult is gated on it.
    #[test]
    fn consult_skipped_after_failed_forward() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // Both no-reply arms set the guard.
        assert!(
            body.matches("last_forward_failed = true").count() >= 2,
            "both the send-failure and timeout arms must set last_forward_failed = true"
        );
        // A received reply clears it.
        assert!(
            body.contains("last_forward_failed = false"),
            "a received reply must reset last_forward_failed so the consult can run"
        );
        // The consult is gated on the guard.
        assert!(
            body.contains("if last_forward_failed"),
            "the consult must be gated on !last_forward_failed (skip after a no-reply forward)"
        );
    }

    /// T6 (superseded): Originally required `relay_send_forwarding_ack`
    /// to be emitted before the downstream send. That ack collided with
    /// the upstream relay driver's capacity-1 `pending_op_results`
    /// waiter (the ack carried `incoming_tx`, which equals the
    /// upstream's `attempt_tx` on a relay-to-relay hop). The waiter
    /// would fire on the ack, return `AttemptOutcome::Unexpected`, and
    /// cause the upstream to immediately retry with a fresh tx — which
    /// the downstream's dispatch gate saw as a brand-new Request and
    /// spawned another full relay subtree. Net amplification was
    /// 3^HTL spawns per origination, observed as 6.8M spawns and 63GB
    /// RSS in workflow runs 24600168871 / 24600634908 / 24601267577.
    ///
    /// Fix: drop the ack entirely from the driver relay driver.
    /// The originator's `send_to_and_await` keeps `OPERATION_TTL` (60s), while
    /// intermediate relays use HTL-scaled `relay_get_round_trip_timeout`
    /// budgets (#5829) so silent downstream hops time out before upstream.
    #[test]
    fn relay_driver_does_not_send_forwarding_ack() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        assert!(
            !body.contains("relay_send_forwarding_ack"),
            "drive_relay_get_inner must NOT call relay_send_forwarding_ack \
             — the ack collided with upstream's attempt_tx waiter and \
             amplified spawns (workflow 24600634908: 6.8M spawns, 63GB RSS)"
        );
        // A literal `GetMsg::ForwardingAck { ... }` construction would reintroduce
        // the bug. Comments/doc-strings mentioning "ForwardingAck" are fine.
        assert!(
            !body.contains("GetMsg::ForwardingAck {"),
            "drive_relay_get_inner must not construct GetMsg::ForwardingAck — \
             dropped to break the spawn-amplification cycle"
        );
    }

    /// T7: `relay_advance_to_next_peer` must respect incoming `VisitedPeers`
    /// by using the bloom filter as the skip list for `k_closest_potentially_hosting`.
    #[test]
    fn relay_advance_uses_visited_bloom_filter_as_skip_list() {
        let src = production_source();
        let body = extract_fn_body(src, "fn relay_advance_to_next_peer(");
        assert!(
            body.contains("k_closest_potentially_hosting"),
            "relay_advance_to_next_peer must use k_closest_potentially_hosting"
        );
        assert!(
            body.contains("new_visited"),
            "relay_advance_to_next_peer must pass new_visited as the skip list \
             so the upstream's VisitedPeers is respected"
        );
    }

    /// T8: Classify reuse — relay driver must call `classify` (the same
    /// function the client driver uses) for reply classification.
    #[test]
    fn relay_driver_reuses_classify_function() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        assert!(
            body.contains("classify_checked(&instance_id, reply)"),
            "drive_relay_get_inner must call `classify_checked(&instance_id, reply)` to classify \
             downstream replies — reusing the client driver's classify avoids \
             duplicate terminal-variant handling"
        );
    }

    /// T9 (commit 2 version): start_relay_get is now live — the #[allow(dead_code)]
    /// attribute must have been removed when dispatch was wired in node.rs.
    ///
    /// This test replaces the commit-1 version that asserted the attribute WAS
    /// present. Now it asserts the attribute is ABSENT so a future refactor can't
    /// accidentally re-suppress the live driver with #[allow(dead_code)].
    #[test]
    fn relay_entry_point_no_longer_annotated_dead_code_after_commit2() {
        let src = production_source();
        let fn_start = src
            .find("pub(crate) async fn start_relay_get<CB>(")
            .expect("start_relay_get must exist");
        // Look in the 500 chars before the fn signature for the attribute.
        let window_start = fn_start.saturating_sub(500);
        let window = &src[window_start..fn_start];
        assert!(
            !window.contains("#[allow(dead_code)]"),
            "start_relay_get must NOT be annotated with #[allow(dead_code)] in commit 2 \
             — the driver is now live (wired in node.rs dispatch). Remove the attribute \
             to keep dead-code warnings effective."
        );
    }

    // ── Coverage-gap tests for PR #3896 (follow-up to T1-T9) ────────────────
    //
    // The T1-T9 suite above covers top-level structural ordering (guard-before-
    // loop, cache-before-send, ack-before-request, etc). The tests below
    // cover the behavioral contracts T1-T9 do NOT pin:
    //
    //   - G1/G2: dispatch gates in node.rs (source_addr=None loopback and
    //     has_get_op=true both fall through to legacy)
    //   - A   : HTL=0 emits NotFound upstream frame (not just logs-and-
    //     returns)
    //   - G/R10: downstream NotFound → exhaustion path; stale-cache
    //     fallback answers Found instead of NotFound when local state
    //     exists but interest is absent
    //   - R7  : ForwardingAck emitted exactly once, not per retry
    //   - R8  : wire-side Request propagation carries htl-1 and
    //     updated visited bloom
    //   - R12a→R13: send_found failure → compensating NotFound in outer
    //     `drive_relay_get` error funnel
    //   - R12b: streaming-downstream currently WARN+continue (regression
    //     guard until follow-up PR migrates streaming relay)
    //   - N   : concurrent same-key GET: gate condition at dispatch is
    //     per-tx (has_get_op), NOT per-key (by design; documented)
    //
    // All tests below are source-scrape style to match the T1-T9 shape —
    // they catch accidental code reorders or deletions without needing a
    // full turmoil harness. Behavioral coverage for the happy path is
    // already provided by `test_get_routing_coverage_low_htl` and
    // `test_get_reliability_*` (nightly).

    // ── Dispatch shape pin ────────────────────────────────────────────────
    //
    // The GET arm in node.rs dispatches every wire variant
    // unconditionally to a driver. Originator loopback
    // (`source_addr=None`) is mapped to `upstream_addr=own_addr`.
    // Structural guard lives at
    // `node::tests::callback_forward_tests::get_branch_dispatches_relay_driver`.

    #[test]
    fn relay_dispatch_target_is_start_relay_get() {
        const NODE_RS: &str = include_str!("../../node.rs");
        let arm_start = NODE_RS
            .find("NetMessageV1::Get(ref op) => {")
            .expect("Get arm must exist in handle_pure_network_message_v1");
        let next_variant = NODE_RS[arm_start..]
            .find("NetMessageV1::Update(ref op) => {")
            .expect("Update arm must follow Get arm")
            + arm_start;
        let arm = &NODE_RS[arm_start..next_variant];
        assert!(
            arm.contains("get::op_ctx_task::start_relay_get("),
            "GET arm must dispatch fresh inbound Request to \
             `get::op_ctx_task::start_relay_get`."
        );
    }

    // ── A: HTL=0 actually sends a NotFound frame upstream ──────────────────

    /// The HTL=0 short-circuit in `drive_relay_get_inner` must call
    /// `relay_send_not_found(..., upstream_addr)` (not just log+return).
    /// If this frame isn't emitted, the upstream peer waits for the full
    /// `OPERATION_TTL` (60s) instead of seeing a fast NotFound — a
    /// regression would show up as slow tail-latency under HTL-pressure,
    /// not as a functional failure.
    #[test]
    fn htl_zero_guard_emits_not_found_upstream_frame() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // Isolate the `if htl == 0 { ... }` block (before the retry loop).
        let guard_start = body.find("if htl == 0").expect("htl==0 guard must exist");
        let after_guard = &body[guard_start..];
        // Closing brace of the guard block — walk until depth returns to 0.
        let body_open = after_guard
            .find('{')
            .expect("htl==0 guard must have a body");
        let bytes = after_guard.as_bytes();
        let mut depth: i32 = 1;
        let mut i = body_open + 1;
        while i < bytes.len() && depth > 0 {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        let guard_block = &after_guard[body_open..i];
        assert!(
            guard_block.contains("relay_send_not_found"),
            "HTL=0 guard block must call `relay_send_not_found(...)` so the \
             upstream gets a prompt NotFound frame instead of hanging until \
             OPERATION_TTL. Guard body was: {guard_block}"
        );
        assert!(
            guard_block.contains("upstream_addr"),
            "HTL=0 NotFound must be sent to `upstream_addr`, not any other \
             peer. Guard body was: {guard_block}"
        );
        // The fallback arm also returns, so look for the return only after the
        // NotFound send.
        let not_found_at = guard_block
            .find("relay_send_not_found")
            .expect("checked above");
        assert!(
            guard_block[not_found_at..].contains("return Ok(())"),
            "HTL=0 guard must return early after sending NotFound; otherwise \
             execution would fall into the retry loop with htl=0."
        );
    }

    /// A relay that holds a servable copy answers Found whatever the request's
    /// HTL: HTL only bounds forwarding. A GET that reached the holder with
    /// HTL = 0 used to get NotFound because the `htl == 0` guard ran before the
    /// local lookup (sim trace, placement-gap TRACE.md). The guard must come
    /// after the local-hit arm, so a held copy is served by the same
    /// `check_local_with_interest_gate` path (and its interest/freshness rule)
    /// as at any other HTL, and only a node with nothing to serve answers
    /// NotFound. HTL = 0 still never forwards.
    ///
    /// Source-scrape pin: the relay driver needs a full `OpManager`, which no
    /// unit harness builds. Mutation check: moving the guard back above the
    /// local lookup turns this red (run when written; see the commit message).
    #[test]
    fn htl_zero_relay_serves_a_held_copy_before_answering_not_found() {
        let body = code_only(extract_fn_body(
            production_source(),
            "async fn drive_relay_get_inner<CB>(",
        ));
        let guard = body
            .find("ifhtl==0{")
            .expect("htl==0 guard must exist at statement position");
        let lookup = body
            .find("check_local_with_interest_gate(")
            .expect("local lookup must exist");
        let serve = body
            .find("ifletSome((key,state,contract))=local_value{")
            .expect("local-hit arm must exist");
        assert!(
            lookup < guard && serve < guard,
            "the `htl == 0` guard must come AFTER the local lookup and the \
             local-hit arm, or a peer holding the contract answers NotFound \
             when the request arrives with HTL 0"
        );
        // Fresh copy first, then the stale-but-hosted fallback (routing is
        // exhausted at HTL 0), then NotFound; and HTL 0 never forwards.
        let tail = &body[guard..];
        let fallback = tail
            .find("ifletSome((key,state,contract))=local_fallback{")
            .expect("HTL 0 must serve a stale-but-hosted local_fallback");
        let not_found = tail
            .find("relay_send_not_found(")
            .expect("the not-held branch must send NotFound upstream");
        assert!(
            fallback < not_found,
            "the HTL-0 fallback must be tried before NotFound is sent"
        );
        let fallback_arm = &tail[fallback..not_found];
        assert!(
            fallback_arm.contains("relay_send_found("),
            "the HTL-0 fallback arm must send Found upstream, not just log"
        );
        let guard_end = not_found
            + tail[not_found..]
                .find("returnOk(());")
                .expect("guard returns early");
        let guard_block = &tail[..guard_end];
        assert!(
            !guard_block.contains("relay_advance_to_next_peer")
                && !guard_block.contains("send_to_and_await"),
            "HTL=0 must never forward"
        );
    }

    // ── G/R10: Exhaustion path — NotFound vs stale-cache fallback ──────────

    /// Exhaustion (None from `relay_advance_to_next_peer`) must branch on
    /// `local_fallback`: with stale local state, serve Found from that
    /// state (R10); without, send NotFound (G/R11). A regression where
    /// both branches send NotFound silently loses availability for stale-
    /// cache relays (they would forward then lose the fallback even though
    /// they still hold the state locally).
    #[test]
    fn exhaustion_branches_on_local_fallback_presence() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // The exhaustion (terminus) path disposes of the request in this order:
        //   1. serve a local stale-cache fallback if present (Found, R10);
        //   2. else consult neighbor host advertisements (piece C) and forward
        //      to an advertised off-path host;
        //   3. else send NotFound upstream.
        // Assert all three dispositions exist in that source order.
        assert!(
            body.contains("local_fallback.take()"),
            "Exhaustion arm must branch on `local_fallback`; otherwise the \
             stale-cache fallback semantic (R3d → R10) is lost."
        );
        let fallback_pos = body
            .find("serving local fallback")
            .expect("exhaustion must serve the stale local copy when `local_fallback` is Some");
        let consult_pos = body.find("consult_advertised_hosts").expect(
            "exhaustion must consult advertised hosts before NotFound (piece C, invariant 5)",
        );
        let not_found_pos = body
            .find("all peers exhausted — sending NotFound upstream")
            .expect("exhaustion must send NotFound when there is no fallback or advertised host");
        assert!(
            fallback_pos < consult_pos && consult_pos < not_found_pos,
            "Exhaustion order must be: serve local fallback (Found) → consult \
             advertised hosts → NotFound. Got fallback={fallback_pos}, \
             consult={consult_pos}, not_found={not_found_pos}."
        );
        assert!(
            body.contains("relay_send_found") && body.contains("relay_send_not_found"),
            "Exhaustion arm must be able to send both Found (fallback) and \
             NotFound (true dead-end)."
        );
    }

    /// `check_local_with_interest_gate` must return the local state in
    /// the fallback slot (not `local_value`) when the relay holds state
    /// but `has_local_interest` is false. This locks down the interest
    /// gate: hosting relays serve immediately, stale-cache relays defer
    /// to the network and hold local state as a fallback.
    #[test]
    fn interest_gate_returns_fallback_when_not_actively_hosting() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn check_local_with_interest_gate(");
        // The interest-gated branch structure must be:
        //   if !has_local_interest(&key) {
        //     (None, Some((key, state, contract)))
        //   } else {
        //     (Some((key, state, contract)), None)
        //   }
        let neg_gate = body
            .find("if !op_manager.interest_manager.has_local_interest(&key)")
            .expect("interest gate must check `!has_local_interest` branch explicitly");
        let tail = &body[neg_gate..];
        let stale_pos = tail.find("(None, Some(").expect("stale branch must exist");
        let active_pos = tail.find("(Some(").expect("active branch must exist");
        // active branch (Some(...), None) must come AFTER the stale branch in
        // the `else` arm.
        assert!(
            stale_pos < active_pos,
            "`if !has_local_interest` arm (stale → fallback slot) must appear \
             before the `else` arm (active → local_value slot) in source order."
        );
    }

    // ── R7 (superseded): ForwardingAck removed from driver relay ──────
    //
    // Superseded by `relay_driver_does_not_send_forwarding_ack` (T6
    // rewrite). The original latch logic was pinned here to ensure the
    // ack fired exactly once per relay invocation, which was the legacy
    // behavior. In the migration the ack's `id` collides
    // with the upstream relay driver's `attempt_tx` on its capacity-1
    // `pending_op_results` waiter — causing 3^HTL spawn amplification.
    // The ack is now never sent; see the T6 test for the invariant.

    // ── R8: Wire-side Request propagation (htl-1 + updated visited) ────────

    /// Each retry iteration must build a downstream `GetMsg::Request` with:
    ///   - `htl: new_htl` where `new_htl = htl.saturating_sub(1)`
    ///   - `visited: new_visited.clone()` (the bloom filter containing
    ///     own_addr and upstream_addr plus the caller's skip set)
    ///   - `id: incoming_tx` (reused across retries — matches legacy
    ///     end-to-end tx preservation; see the amplification comment
    ///     on that line for why the original per-iteration `attempt_tx`
    ///     caused 7M spawns / 100s in ci-fault-loss)
    ///
    /// Without `new_visited.clone()` the downstream relay's skip list is
    /// missing upstream hops, leading to loop formation.
    #[test]
    fn forwarded_request_decrements_htl_and_propagates_visited() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // The forwarded Request must be built with the decremented HTL.
        assert!(
            body.contains("let new_htl = htl.saturating_sub(1);"),
            "Retry loop must compute `new_htl = htl.saturating_sub(1)` so \
             the forwarded Request carries one-less HTL — otherwise the \
             downstream relay would forward with the same HTL and loops \
             could form."
        );
        // The forwarded Request body must thread `new_htl` and `new_visited`.
        let request_build = body
            .find("NetMessage::from(GetMsg::Request")
            .expect("retry loop must build the forwarded GetMsg::Request");
        // Take the next ~400 chars after the `GetMsg::Request {` opening as
        // the struct-literal window.
        let window = &body[request_build..(request_build + 400).min(body.len())];
        assert!(
            window.contains("htl: new_htl"),
            "Forwarded GetMsg::Request must set `htl: new_htl` (not `htl`) so \
             the decremented value actually propagates on the wire. Window: {window}"
        );
        assert!(
            window.contains("visited: new_visited.clone()"),
            "Forwarded GetMsg::Request must set `visited: new_visited.clone()` \
             so the downstream sees the updated skip set — without this, \
             the downstream could forward back to peers the upstream already \
             tried, forming routing loops. Window: {window}"
        );
        assert!(
            window.contains("id: incoming_tx"),
            "Forwarded GetMsg::Request must reuse `id: incoming_tx` (legacy \
             end-to-end tx preservation). Minting a fresh tx per retry (the \
             original phase-5 implementation) caused downstream to treat each \
             retry as a brand-new Request and spawn a fresh relay subtree, \
             producing 7M spawns in 100s of ci-fault-loss and 63GB RSS."
        );
    }

    /// The `new_visited` bloom filter must be seeded with `own_addr` and
    /// `upstream_addr` BEFORE the retry loop runs, so
    /// `k_closest_potentially_hosting` can't select the upstream (loop) or
    /// this peer (self-forward). Regression risk: if either mark is
    /// missing, routing may loop back immediately.
    #[test]
    fn visited_bloom_seeded_with_own_and_upstream_before_loop() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let loop_start = body.find("loop {").expect("retry loop must exist");
        let pre_loop = &body[..loop_start];
        assert!(
            pre_loop.contains("new_visited.mark_visited(upstream_addr);"),
            "`new_visited.mark_visited(upstream_addr)` must run BEFORE the \
             retry loop so downstream routing can't immediately hand back \
             to upstream."
        );
        // own_addr is guarded by `if let Some(...)` so check for the mark call.
        assert!(
            pre_loop.contains("new_visited.mark_visited(own_addr);"),
            "`new_visited.mark_visited(own_addr)` must run BEFORE the retry \
             loop so we don't route back to ourselves."
        );
    }

    // ── R12a→R13: send_found failure → compensating NotFound ───────────────

    /// When `relay_send_found` fails (serialization or transport error
    /// surfaced as `OpError::NotificationError`), the `?` propagation in
    /// `drive_relay_get_inner` surfaces the error to `drive_relay_get`,
    /// which must catch it and send a compensating NotFound upstream —
    /// otherwise the upstream waits for the full OPERATION_TTL on an op
    /// the relay has already abandoned.
    #[test]
    fn drive_relay_get_sends_compensating_not_found_on_inner_err() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get<CB>(");
        // Expected shape:
        //   match drive_relay_get_inner(...).await {
        //     Ok(()) => Ok(()),
        //     Err(err) => {
        //       tracing::warn!(...);
        //       relay_send_not_found(...).await;
        //       Err(err)
        //     }
        //   }
        let err_arm = body
            .find("Err(err) =>")
            .expect("drive_relay_get must have an Err arm");
        let tail = &body[err_arm..];
        assert!(
            tail.contains("relay_send_not_found"),
            "`drive_relay_get` Err arm must call `relay_send_not_found` so \
             that an inner infrastructure error (including `relay_send_found` \
             failures surfaced via `?`) produces a compensating NotFound \
             upstream instead of a silent 60s upstream timeout."
        );
        assert!(
            tail.contains("upstream_addr"),
            "The compensating NotFound in `drive_relay_get` must target \
             `upstream_addr`, not any other peer."
        );
        assert!(
            tail.contains("Err(err)"),
            "`drive_relay_get` Err arm must re-raise `Err(err)` after \
             sending the compensating NotFound, so `run_relay_get`'s \
             infra-error log still fires."
        );
    }

    /// `relay_send_found` must map fire-and-forget send failures to
    /// `OpError::NotificationError` so the `?` in `drive_relay_get_inner`
    /// surfaces them to the outer error funnel. A `?` on an `Ok` unit
    /// type would be a dead propagation; a non-OpError return would
    /// break the error funnel.
    #[test]
    fn relay_send_found_maps_send_failure_to_op_error() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn relay_send_found<CB>(");
        assert!(
            body.contains("map_err(|_| OpError::NotificationError)"),
            "`relay_send_found` must map fire-and-forget send errors to \
             `OpError::NotificationError` so `?` surfaces them to the outer \
             `drive_relay_get` error funnel and triggers the compensating \
             NotFound."
        );
    }

    // ── #4307: Relay streaming-forward regression guards ───────────────────

    /// `relay_send_found` must stream large payloads to a remote upstream
    /// instead of falling back to inline store-and-forward. Regression
    /// guard for #4307 (the task-per-tx migration dropped this producer).
    /// Mirrors PUT's producer pin.
    #[test]
    fn relay_send_found_streams_large_payload_to_remote() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn relay_send_found<CB>(");
        assert!(
            body.contains("should_use_streaming"),
            "`relay_send_found` must gate the remote-upstream path on \
             `should_use_streaming` so large payloads stream (#4307)."
        );
        assert!(
            body.contains("ResponseStreaming"),
            "`relay_send_found` must emit a `GetMsg::ResponseStreaming` \
             metadata header on the streaming branch (#4307)."
        );
        assert!(
            body.contains("conn_manager") && body.contains(".send_stream("),
            "`relay_send_found` must call `conn_manager.send_stream(..)` to \
             push raw fragments on the streaming branch (#4307)."
        );
        // The response is charged before anything is sent, and refused on its
        // length before the state is hashed.
        // Search the code only: comment text cannot satisfy these.
        let code: String = body
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let precheck = code.find("outbound_payload_budget.precheck(");
        let hash = code.find("blake3::hash(");
        let reserve = code.find("try_reserve_shared(");
        let header = code.find("GetMsg::ResponseStreaming {");
        let send = code.find(".send_stream(");
        assert!(
            precheck.is_some() && hash.is_some() && reserve.is_some(),
            "`relay_send_found` must precheck, hash and reserve against the outbound \
             payload budget"
        );
        assert!(
            precheck < hash && hash < reserve,
            "`relay_send_found` must refuse on length (`precheck`) before hashing \
             the state, and reserve after"
        );
        assert!(
            reserve < header && header < send,
            "`relay_send_found` must charge the response before the \
             `ResponseStreaming` header goes out, and send the stream after it"
        );
    }

    /// The relay `Terminal::Streaming` arm must FORWARD (send the metadata
    /// header + pipe fragments) BEFORE assembling/caching locally — the
    /// #4155 forward-before-cache invariant applied to the streaming path.
    #[test]
    fn relay_streaming_arm_forwards_before_caching() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let arm_start = body
            .find("AttemptOutcome::Terminal(Terminal::Streaming {")
            .expect("Streaming arm must exist in relay driver");
        let tail = &body[arm_start..];
        let pipe = tail
            .find("pipe_stream")
            .expect("Streaming arm must call pipe_stream to forward upstream");
        // The forward-path assemble/cache (best-effort local cache after
        // the pipe) are the LAST occurrences in the arm. The loopback
        // safety-net assemble/cache appear earlier but are inside a
        // separate `return Ok(())` branch (upstream == own_addr), so we
        // anchor on the final occurrences to verify the FORWARD path
        // forwards before it caches.
        let assemble = tail
            .rfind(".assemble()")
            .expect("Streaming arm must assemble for local cache");
        let cache = tail
            .rfind("cache_contract_locally")
            .expect("Streaming arm must cache locally");
        assert!(
            pipe < assemble,
            "Streaming arm forward path must `pipe_stream` BEFORE blocking \
             on `handle.assemble()` (forward-before-cache, #4155/#4307)."
        );
        assert!(
            pipe < cache,
            "Streaming arm forward path must forward (pipe_stream) BEFORE \
             `cache_contract_locally` (forward-before-cache, #4155/#4307)."
        );
    }

    /// The relay `Terminal::Streaming` arm must re-key the outbound stream
    /// with a FRESH `StreamId::next()` and `fork()` the inbound
    /// handle so it can both pipe and cache. Never reuse the inbound id.
    #[test]
    fn relay_streaming_arm_uses_fresh_outbound_stream_id() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let arm_start = body
            .find("AttemptOutcome::Terminal(Terminal::Streaming {")
            .expect("Streaming arm must exist in relay driver");
        let tail = &body[arm_start..];
        let clip = tail[1..]
            .find("AttemptOutcome::")
            .map(|p| p + 1)
            .unwrap_or(tail.len());
        let arm = &tail[..clip];
        assert!(
            arm.contains("let outbound_sid = StreamId::next()"),
            "Streaming arm must mint a fresh outbound stream id via \
             `let outbound_sid = StreamId::next()` per hop (#4307)."
        );
        assert!(
            arm.contains(".fork()"),
            "Streaming arm must `fork()` the inbound handle so it can pipe \
             AND assemble for local cache (#4307)."
        );
        // The fresh `outbound_sid` (NOT the inbound `stream_id`) must be the
        // one re-keyed into the forwarded header AND piped. Without these the
        // arm could mint `outbound_sid` yet still pipe/advertise the inbound
        // id — exactly the re-keying bug this pin guards against.
        assert!(
            arm.contains("stream_id: outbound_sid"),
            "Streaming arm must re-key the forwarded `ResponseStreaming` \
             header with the FRESH `outbound_sid` (`stream_id: outbound_sid`), \
             not the inbound `stream_id` (#4307)."
        );
        assert!(
            arm.contains(".pipe_stream(upstream_addr, outbound_sid"),
            "Streaming arm must pipe the forked handle under the FRESH \
             `outbound_sid` (`pipe_stream(upstream_addr, outbound_sid, ..)`), \
             not the inbound `stream_id` (#4307)."
        );
    }

    /// Pin the deliberate non-`?` handling of a `pipe_stream` failure in the
    /// relay `Terminal::Streaming` arm. Once the `ResponseStreaming` header
    /// has gone upstream, the upstream is committed to assembling a stream;
    /// propagating the pipe error would bubble to `drive_relay_get` and send
    /// a compensating `Response{NotFound}` to that SAME upstream — a
    /// contradictory double-signal that stalls it ~60s on `claim_or_wait`.
    /// The arm therefore logs and `return Ok(())` instead. This pins the
    /// SHAPE of the legacy arm: a future refactor flipping `return Ok(())`
    /// to `?`/`return Err(..)`/a NotFound send here would silently regress.
    /// (The code-hash pipe arm's equivalent is exercised behaviourally with
    /// `MockNetworkBridge::fail_pipe_to`.)
    #[test]
    fn relay_streaming_arm_pipe_failure_returns_ok_without_notfound() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let arm_start = body
            .find("AttemptOutcome::Terminal(Terminal::Streaming {")
            .expect("Streaming arm must exist in relay driver");
        let tail = &body[arm_start..];
        let clip = tail[1..]
            .find("AttemptOutcome::")
            .map(|p| p + 1)
            .unwrap_or(tail.len());
        let arm = &tail[..clip];

        // Isolate the `if let Err(e) = conn_manager.pipe_stream(..) { .. }`
        // block: from the `pipe_stream` call to the end of the arm.
        let pipe_pos = arm
            .find(".pipe_stream(upstream_addr, outbound_sid")
            .expect("Streaming arm must call pipe_stream on the forward path");
        let pipe_tail = &arm[pipe_pos..];
        // The error-handling block runs until Step 4 (route-event recording).
        let block_end = pipe_tail
            .find("record_relay_route_event")
            .expect("route-event recording must follow the pipe on success");
        let err_block = &pipe_tail[..block_end];

        assert!(
            err_block.contains("if let Err(e) = conn_manager")
                || arm[..pipe_pos].contains("if let Err(e) = conn_manager"),
            "pipe_stream must be guarded by an `if let Err(e) = ..` block, \
             not `?`-propagated (the header already went upstream)."
        );
        assert!(
            err_block.contains("return Ok(())"),
            "On `pipe_stream` failure AFTER the header was sent upstream, the \
             streaming arm MUST `return Ok(())` (let the upstream's claim time \
             out cleanly), NOT propagate the error — a propagated error makes \
             `drive_relay_get` send a contradictory `Response{{NotFound}}` to \
             the same upstream and stalls it ~60s. #4307."
        );
        assert!(
            !err_block.contains("relay_send_not_found"),
            "The `pipe_stream`-failure block must NOT send a NotFound \
             upstream — the upstream is already committed to a stream."
        );
    }

    // ── R12b (SUPERSEDED): streaming-downstream WARN+continue guard ────────

    /// SUPERSEDED by #4307: relay streaming-forward IS now implemented (the
    /// `Terminal::Streaming` arm forks + pipes the stream upstream), so the
    /// WARN+skip invariant this test pinned no longer holds. Kept as
    /// historical documentation per `git-workflow.md` ("superseded by a
    /// semantic change → add `#[ignore]`, keep as historical documentation").
    /// The behaviour it used to assert is now inverted and pinned by
    /// `relay_send_found_streams_large_payload_to_remote`,
    /// `relay_streaming_arm_forwards_before_caching`,
    /// `relay_streaming_arm_uses_fresh_outbound_stream_id`, and
    /// `relay_streaming_arm_pipe_failure_returns_ok_without_notfound`. This
    /// test references the pre-#4307 non-generic `drive_relay_get_inner`
    /// signature and the old WARN+skip arm on purpose — it is a snapshot of
    /// the prior contract, not a live guard, and is never executed.
    #[test]
    #[ignore = "superseded: relay streaming forwarding now implemented (#4307); kept as historical documentation per git-workflow.md"]
    fn streaming_downstream_is_currently_warned_and_skipped() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner(");
        let streaming_arm_start = body
            .find("AttemptOutcome::Terminal(Terminal::Streaming { .. })")
            .expect("Streaming arm must exist in relay driver");
        let tail = &body[streaming_arm_start..];
        // Bound at the next arm start.
        let clip = tail[1..]
            .find("AttemptOutcome::")
            .map(|p| p + 1)
            .unwrap_or(tail.len());
        let arm = &tail[..clip];
        assert!(
            arm.contains("continue;"),
            "Streaming arm must `continue;` to try the next peer — streaming \
             relay forwarding is out of scope for #3883 (see port plan §7). \
             A future PR will replace this with a proper chunk pipe-through."
        );
        assert!(
            arm.contains("new_visited.mark_visited(peer_addr)"),
            "Streaming arm must mark the streaming peer as visited so the \
             retry loop doesn't re-select it next iteration."
        );
        assert!(
            !arm.contains("relay_send_found"),
            "Streaming arm must NOT call `relay_send_found` — doing so \
             without the chunk payload would send a Found frame with \
             `state: None` (Unexpected at the upstream classify). See R12b \
             gap in port plan risk register."
        );
        assert!(
            !arm.contains("orphan_stream_registry"),
            "Streaming arm must NOT claim the stream via \
             `orphan_stream_registry` — that's the migrated behavior for a \
             follow-up PR. Doing it here without the upstream pipe would \
             leak stream state."
        );
    }

    // ── R9: send_and_await Err/timeout outcomes advance to next peer ───────

    /// Both `Ok(Err(..))` (channel error / event loop gone) and
    /// `Err(Elapsed)` (timeout) arms of the `tokio::time::timeout` wrapper
    /// must:
    ///   - mark the failed peer with `new_visited.mark_visited(peer_addr)`
    ///   - `continue` to the next loop iteration
    ///
    /// A regression where either arm `break`s or `return Err(...)`s would
    /// abandon remaining candidates and send a premature NotFound.
    #[test]
    fn send_and_await_failure_arms_continue_to_next_peer() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        // Match on the outer `round_trip` match arms.
        let round_trip = body
            .find("let reply = match round_trip {")
            .expect("round_trip match must exist");
        let tail = &body[round_trip..];
        // Clip at the end of the match (the `classify(reply)` call that
        // follows it — now bound to `let attempt_outcome = classify_checked(&instance_id, reply);`).
        let clip = tail
            .find("classify_checked(&instance_id, reply)")
            .expect("classify call must follow round_trip match");
        let match_body = &tail[..clip];
        // Channel-error arm: `Ok(Err(err)) => { ... continue; }`.
        let err_arm = match_body
            .find("Ok(Err(err)) =>")
            .expect("channel-error arm must exist");
        let err_tail = &match_body[err_arm..];
        let err_arm_end = err_tail
            .find("Err(_elapsed) =>")
            .expect("timeout arm must follow channel-error arm");
        let err_block = &err_tail[..err_arm_end];
        assert!(
            err_block.contains("continue;"),
            "`Ok(Err(_))` arm must `continue;` so the loop tries the next \
             peer. A regression that returns or breaks here would abandon \
             remaining candidates."
        );
        assert!(
            err_block.contains("mark_visited(peer_addr)"),
            "`Ok(Err(_))` arm must mark the failing peer as visited so the \
             next `relay_advance_to_next_peer` call doesn't re-select it."
        );
        // Timeout arm.
        let timeout_arm = match_body
            .find("Err(_elapsed) =>")
            .expect("timeout arm must exist");
        let timeout_tail = &match_body[timeout_arm..];
        // Clip at the end of the match block.
        let timeout_end = timeout_tail.rfind("};").unwrap_or(timeout_tail.len());
        let timeout_block = &timeout_tail[..timeout_end];
        assert!(
            timeout_block.contains("continue;"),
            "`Err(_elapsed)` (timeout) arm must `continue;` so the loop \
             tries the next peer. A regression that returns here would \
             mean any slow peer permanently blocks the relay."
        );
        assert!(
            timeout_block.contains("mark_visited(peer_addr)"),
            "`Err(_elapsed)` (timeout) arm must mark the timing-out peer \
             as visited; otherwise the retry loop might re-select it and \
             time out again."
        );
    }

    // ── Per-tx independence pin ───────────────────────────────────────────
    //
    // Per-tx independence is enforced by `active_relay_get_txs` —
    // `start_relay_get` rejects a duplicate inbound Request whose
    // `incoming_tx` already has a live driver via the
    // `Relay*InflightGuard` RAII pattern. Dedup is keyed on
    // transaction id (NOT contract instance id), so two concurrent
    // relay GETs for the *same* contract from different upstreams each
    // get their own driver task and their own upstream reply.
    #[test]
    fn relay_inflight_dedup_is_per_transaction_not_per_contract() {
        const SRC: &str = include_str!("../get/op_ctx_task.rs");
        let guard_start = SRC
            .find("RelayGetInflightGuard")
            .expect("RelayGetInflightGuard must exist");
        let window = &SRC[guard_start..(guard_start + 4000).min(SRC.len())];
        assert!(
            window.contains("active_relay_get_txs"),
            "Relay GET inflight dedup must use `active_relay_get_txs` \
             (per-transaction DashSet)."
        );
        // Compose the negative-match needles at runtime so this test's
        // own source doesn't match against `include_str!`.
        let per_key_needle_a = format!("active_relay_get_{}", "keys");
        let per_key_needle_b = format!("active_relay_get_{}", "instance_ids");
        assert!(
            !window.contains(&per_key_needle_a) && !window.contains(&per_key_needle_b),
            "Inflight dedup must NOT key on contract instance id; per-key \
             dedup would break the upstream-reply invariant."
        );
    }

    /// Pin: `run_relay_get` MUST skip `release_pending_op_slot` when running
    /// with `originator_loopback == true`, and MUST NOT infer loopback from
    /// `get_own_addr()`.
    #[test]
    fn run_relay_get_skips_release_in_originator_loopback() {
        let src = production_source();
        let fn_name = "async fn run_relay_get<CB>(";
        let fn_start = src.find(fn_name).expect("run_relay_get not found");
        let brace = src[fn_start..].find('{').expect("fn sig must have body");
        let sig = &src[fn_start..fn_start + brace];
        let body = extract_fn_body(src, fn_name);
        // The release call must be guarded by the explicit `originator_loopback`
        // parameter rather than comparing `upstream_addr == get_own_addr()`.
        let release_pos = body
            .find("release_pending_op_slot(incoming_tx)")
            .expect("release_pending_op_slot call not found in run_relay_get");
        let preceding = &body[..release_pos];
        assert!(
            sig.contains("originator_loopback: bool"),
            "run_relay_get must accept explicit originator_loopback provenance"
        );
        assert!(
            !body.contains("get_own_addr()"),
            "run_relay_get must not infer loopback by comparing against get_own_addr()"
        );
        assert!(
            preceding.rfind("!originator_loopback").is_some(),
            "run_relay_get must guard release_pending_op_slot with the \
             `!originator_loopback` check (originator-loopback exception)"
        );
    }

    /// Pin: `relay_send_not_found` and `relay_send_found` MUST use
    /// `send_local_loopback` when `originator_loopback` is true, and MUST NOT
    /// infer loopback by comparing `upstream_addr` to `get_own_addr()`.
    #[test]
    fn relay_send_responses_use_local_loopback_on_own_addr() {
        let src = production_source();
        for fn_name in [
            "async fn relay_send_not_found(",
            "async fn relay_send_found<CB>(",
        ] {
            let fn_start = src
                .find(fn_name)
                .unwrap_or_else(|| panic!("{fn_name} not found"));
            let brace = src[fn_start..].find('{').expect("fn sig must have body");
            let sig = &src[fn_start..fn_start + brace];
            let body = extract_fn_body(src, fn_name);
            assert!(
                sig.contains("originator_loopback: bool"),
                "{fn_name} must take explicit originator_loopback: bool"
            );
            assert!(
                body.contains("if originator_loopback") && body.contains("send_local_loopback("),
                "{fn_name} must branch on originator_loopback and call \
                 send_local_loopback"
            );
            assert!(
                !body.contains("get_own_addr()"),
                "{fn_name} must not infer loopback from get_own_addr()"
            );
        }
    }

    /// Pin: `drive_relay_get_inner`'s retry loop MUST switch to
    /// `send_fire_and_forget` (no waiter install) when the relay
    /// driver runs in originator-loopback. `send_to_and_await`
    /// would `state.pending_op_results.insert(*tx, callback)`,
    /// silently OVERWRITING the originator's `start_client_get`
    /// waiter (`incoming_tx == client_tx` in loopback). The peer's
    /// downstream Response would then land in the relay-driver's
    /// callback and never reach the client driver. After loopback
    /// dispatch, the driver returns immediately so the client
    /// driver's still-installed callback receives the Response via
    /// the bypass and owns retry semantics. Mirrors
    /// `drive_relay_put`'s originator-loopback branch.
    #[test]
    fn drive_relay_get_loopback_uses_fire_and_forget() {
        let src = include_str!("../get/op_ctx_task.rs");
        let fn_start = src
            .find("async fn drive_relay_get_inner<CB>(")
            .expect("drive_relay_get_inner not found");
        let fn_end = src[fn_start + "async fn drive_relay_get_inner<CB>(".len()..]
            .find("\nasync fn ")
            .map(|idx| idx + fn_start + "async fn drive_relay_get_inner<CB>(".len())
            .unwrap_or(src.len());
        let body = &src[fn_start..fn_end];
        assert!(
            body.contains("originator_loopback"),
            "drive_relay_get_inner must compute originator_loopback \
             in the retry loop to gate the waiter-install branch"
        );
        // `send_fire_and_forget(peer_addr` must appear in the loopback
        // branch (compose at runtime so this test's own source doesn't
        // match the negative-grep).
        let needle = format!("send_fire_and_{}(peer_addr,", "forget");
        assert!(
            body.contains(&needle),
            "drive_relay_get_inner loopback branch must use \
             send_fire_and_forget(peer_addr, ...) to avoid overwriting \
             the originator's pending_op_results waiter"
        );
    }

    // ── C1: cache_contract_locally must gate mark_local_client_access ──────

    /// Regression guard for the relay hosting-cache taint bug caught in
    /// PR #3896 review. The legacy GET branch gates `mark_local_client_access`
    /// on `is_original_requester = upstream_addr.is_none()` (see
    /// `get.rs:2260-2262, :2353-2355, :3056-3058`). The driver
    /// MUST respect that gate: relay peers that merely cache a forwarded
    /// Found must NOT set the sticky `local_client_access` flag, or they
    /// permanently pay subscription-renewal cost for contracts no client
    /// on the relay node ever asked for.
    ///
    /// Source-scrape invariant: `cache_contract_locally` must accept an
    /// `is_client_requester: bool` parameter and gate the
    /// `mark_local_client_access` call on it.
    #[test]
    fn cache_contract_locally_gates_mark_local_client_access_on_requester() {
        let src = production_source();
        // Function signature must carry the new parameter.
        let sig_start = src
            .find("async fn cache_contract_locally(")
            .expect("cache_contract_locally must exist");
        let sig_window = &src[sig_start..(sig_start + 400).min(src.len())];
        assert!(
            sig_window.contains("is_client_requester: bool"),
            "`cache_contract_locally` must accept `is_client_requester: bool` \
             so relay callsites can opt out of the sticky local_client_access \
             flag. Sig window: {sig_window}"
        );
        // Body must thread `is_client_requester` into `admit_hosted_contract`,
        // which gates `mark_local_client_access` on it.
        let body = extract_fn_body(src, "async fn cache_contract_locally(");
        assert!(
            body.contains("crate::operations::admit_hosted_contract(")
                && body.contains("is_client_requester,"),
            "cache_contract_locally must pass is_client_requester to admit_hosted_contract"
        );
        assert!(
            !body.contains("mark_local_client_access("),
            "cache_contract_locally must not call mark_local_client_access directly"
        );
        const OPS: &str = include_str!("../../operations.rs");
        let admit_body = extract_fn_body(OPS, "pub(crate) async fn admit_hosted_contract(");
        let guarded_snippet =
            "if mark_local_client {\n        op_manager.ring.mark_local_client_access";
        assert!(
            admit_body.contains(guarded_snippet),
            "admit_hosted_contract must gate mark_local_client_access inside \
             `if mark_local_client {{ ... }}`.\n{admit_body}"
        );
    }

    /// All relay-driver cache callsites must pass `false`.
    /// Relay caches forwarded Found payloads but MUST NOT flag them as
    /// client-accessed on the relay's own hosting cache. There are six
    /// relay cache callsites in `drive_relay_get_inner`:
    ///   1. Active-interest local Found (R4, immediate serve)
    ///   2. HTL-0 fallback (stale local state, routing exhausted at HTL 0)
    ///   3. Exhaustion fallback (R10, stale local state)
    ///   4. Downstream Found bubble-up (R12a, forwarded payload)
    ///   5. Streaming loopback safety-net (#4307, upstream == own_addr)
    ///   6. Streaming forward best-effort cache (#4307, after pipe_stream)
    #[test]
    fn all_relay_callsites_pass_is_client_requester_false() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");
        let callsites: Vec<usize> = body
            .match_indices("cache_contract_locally(")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            callsites.len(),
            6,
            "drive_relay_get_inner should have exactly six \
             cache_contract_locally callsites (R4 immediate, HTL-0 fallback, \
             R10 fallback, R12a bubble-up, plus the two #4307 streaming-arm \
             caches). \
             Found {} — a refactor has changed the shape.",
            callsites.len(),
        );
        // Each callsite must terminate with `, false)` (the
        // `is_client_requester` argument). The body contains non-ASCII
        // comment decorations, so walk by char rather than by byte to avoid
        // slicing on a multi-byte boundary.
        for (idx, &pos) in callsites.iter().enumerate() {
            let tail = &body[pos..];
            // End-of-args: first matching closing `)` at depth 0.
            let mut depth: i32 = 0;
            let mut end: Option<usize> = None;
            for (i, c) in tail.char_indices() {
                match c {
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            end = Some(i);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let end = end.unwrap_or_else(|| {
                panic!("unterminated cache_contract_locally call at relay callsite #{idx}")
            });
            let call = &tail[..=end];
            // Split the argument list at depth 1 and check arguments BY
            // POSITION. The older form of this check asserted the call "ends
            // with `false`", which silently stopped testing `is_client_requester`
            // the moment a sixth argument was appended — position is what the
            // invariant is actually about.
            let args_start = call.find('(').expect("call must have an arg list");
            let inner = &call[args_start + 1..call.len() - 1];
            let mut args: Vec<String> = Vec::new();
            let mut arg_depth: i32 = 0;
            let mut current = String::new();
            for c in inner.chars() {
                match c {
                    '(' | '[' | '<' => {
                        arg_depth += 1;
                        current.push(c);
                    }
                    ')' | ']' | '>' => {
                        arg_depth -= 1;
                        current.push(c);
                    }
                    ',' if arg_depth == 0 => {
                        args.push(current.trim().to_string());
                        current.clear();
                    }
                    _ => current.push(c),
                }
            }
            if !current.trim().is_empty() {
                args.push(current.trim().to_string());
            }
            assert_eq!(
                args.len(),
                9,
                "relay callsite #{idx} should pass nine arguments (op_manager, \
                 requested, key, state, contract, is_client_requester, cause, \
                 for_subscription, demand_origin). Call text: {call}"
            );
            assert_eq!(
                args[1], "&instance_id",
                "Relay callsite #{idx} must pass the request's own instance id \
                 as `requested`. Call text: {call}"
            );
            assert_eq!(
                args[5], "false",
                "Relay callsite #{idx} of cache_contract_locally must pass \
                 `false` for is_client_requester (relay is not the client). \
                 Call text: {call}"
            );
            // The hosting attribution must be the DRIVER-COMPUTED `hosting_cause`,
            // never a per-callsite literal. `is_client_requester` is `false` at
            // every one of these sites because a forwarder is never the client;
            // the CAUSE is not that simple, because dispatch drives a
            // locally-originated GET through this same driver with
            // `upstream_addr = own_addr`. A hardcoded `TransitGet` here therefore
            // reports this node's OWN request as someone else's transit, which is
            // precisely the distinction the enum exists to make. Threading one
            // value computed by `relay_get_hosting_cause` is what keeps that
            // impossible; a literal at any site re-opens it.
            assert_eq!(
                args[6], "hosting_cause",
                "Relay callsite #{idx} of cache_contract_locally must pass the \
                 driver-computed `hosting_cause`, not a hardcoded variant — \
                 dispatch routes an originator-loopback GET through this same \
                 driver, so a literal `HostingCause::TransitGet` would file this \
                 node's own request under transit. Call text: {call}"
            );
        }
        // ...and `hosting_cause` must be the loopback-aware value, not a
        // constant bound to make the assertion above pass. Matched with
        // whitespace stripped so a future rustfmt line-split cannot disarm it.
        let packed: String = body.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            packed.contains("lethosting_cause=relay_get_hosting_cause(originator_loopback);"),
            "drive_relay_get_inner must bind `hosting_cause` from \
             `relay_get_hosting_cause(originator_loopback)`; binding it to a \
             constant would satisfy the per-callsite check while re-introducing \
             the mislabelling."
        );
    }

    /// The loopback gate itself: `relay_get_hosting_cause` must map an
    /// originator-loopback GET to `ClientGet` and a genuine forward to
    /// `TransitGet`.
    #[test]
    fn relay_get_hosting_cause_attributes_originator_loopback_to_client_get() {
        assert_eq!(
            super::relay_get_hosting_cause(true),
            crate::ring::HostingCause::ClientGet,
            "an originator-loopback GET is this node's OWN demand, not transit"
        );
        assert_eq!(
            super::relay_get_hosting_cause(false),
            crate::ring::HostingCause::TransitGet,
            "a GET forwarded from a genuine upstream peer is transit"
        );
    }

    /// The `client_driver`-side callsite (drive_client_get_inner's
    /// InlineFound arm) must pass `true`. Streaming assembly
    /// (`assemble_and_cache_stream`) serves both the client driver and the
    /// sub-op driver, so it passes `true` only for a client GET (#5846).
    #[test]
    fn client_driver_and_streaming_callsites_mark_client_access_only_for_a_client() {
        let src = production_source();
        // Client driver InlineFound arm.
        let drive_body = extract_fn_body(src, "async fn drive_client_get_inner(");
        let drive_call_pos = drive_body
            .find("cache_contract_locally(")
            .expect("client driver must cache_contract_locally on InlineFound");
        let drive_window =
            &drive_body[drive_call_pos..(drive_call_pos + 400).min(drive_body.len())];
        let drive_normalized: String = drive_window
            .chars()
            .take_while(|&c| c != ';')
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            drive_normalized.contains("true"),
            "Client driver's cache_contract_locally call must pass `true` for \
             is_client_requester (this node initiated the GET). Call window: \
             {drive_window}"
        );
        // Streaming assembly.
        let stream_body = extract_fn_body(src, "async fn assemble_and_cache_stream(");
        let stream_call_pos = stream_body
            .find("cache_contract_locally(")
            .expect("assemble_and_cache_stream must cache_contract_locally");
        let stream_window =
            &stream_body[stream_call_pos..(stream_call_pos + 400).min(stream_body.len())];
        let stream_normalized: String = stream_window
            .chars()
            .take_while(|&c| c != ';')
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            stream_normalized.contains("is_client_requester,"),
            "assemble_and_cache_stream must pass `is_client_requester` (true for \
             a client GET, false for a sub-op GET). Call window: {stream_window}"
        );
        assert!(
            stream_body.contains(
                "let is_client_requester = matches!(cause, crate::ring::HostingCause::ClientGet);"
            ),
            "only a client GET's streamed store may mark local client access"
        );
    }

    /// Docstring-level guard: the legacy-mirror references in
    /// `cache_contract_locally`'s docstring (`get.rs:2260-2262, :2353-2355,
    /// :3056-3058`) name the three legacy sites where the
    /// `is_original_requester` gate lives. If those line numbers ever stop
    /// referring to `mark_local_client_access` call sites, the docstring
    /// has rotted and future maintenance may miss the invariant.
    ///
    /// This test anchors on the function-name reference rather than the
    /// line numbers themselves (line numbers drift on unrelated edits) —
    /// it just verifies the docstring still cites the function by name so
    /// readers can grep for it.
    #[test]
    fn cache_contract_locally_docstring_cites_legacy_mirror() {
        let src = production_source();
        let fn_pos = src
            .find("async fn cache_contract_locally(")
            .expect("cache_contract_locally must exist");
        // Take the WHOLE contiguous comment block above the fn, walking back
        // until a non-comment line. A fixed-size character window (what this
        // used to be) silently drops the TOP of the docstring the moment the
        // docstring grows, which turns a rot guard into a length guard.
        let head = &src[..fn_pos];
        let doc_len: usize = head
            .lines()
            .rev()
            .take_while(|line| {
                let trimmed = line.trim_start();
                trimmed.starts_with("//") || trimmed.starts_with("#[")
            })
            .map(|line| line.len() + 1)
            .sum();
        let window = &head[head.len().saturating_sub(doc_len)..];
        assert!(
            !window.trim().is_empty(),
            "cache_contract_locally must keep a docstring above it"
        );
        assert!(
            window.contains("is_client_requester"),
            "cache_contract_locally docstring must describe the \
             is_client_requester parameter so callers know which value to pass."
        );
        assert!(
            window.contains("mark_local_client_access"),
            "cache_contract_locally docstring must name the legacy call \
             (`mark_local_client_access`) it gates on is_client_requester."
        );
    }

    // ── Counter: relay driver call count is wired ──────────────────────────

    /// The `RELAY_DRIVER_CALL_COUNT` test counter must be incremented at
    /// the top of `start_relay_get` under `#[cfg(any(test, feature =
    /// "testing"))]`. Behavioral tests use this to assert the dispatch
    /// gate routed a fresh inbound Request through the driver rather
    /// than through the legacy fallthrough.
    #[test]
    fn relay_driver_call_count_incremented_on_entry() {
        let src = production_source();
        // Counter declaration must exist.
        assert!(
            src.contains("pub static RELAY_DRIVER_CALL_COUNT"),
            "RELAY_DRIVER_CALL_COUNT static must be declared for behavioral \
             tests to verify the dispatch gate routes through the relay driver."
        );
        // Increment must appear in the body of start_relay_get, under cfg.
        let body = extract_fn_body(src, "pub(crate) async fn start_relay_get<CB>(");
        assert!(
            body.contains("RELAY_DRIVER_CALL_COUNT.fetch_add(1"),
            "`start_relay_get` must increment `RELAY_DRIVER_CALL_COUNT` at \
             entry so integration tests can assert dispatch-gate coverage."
        );
        // The increment must be cfg-gated to avoid shipping test code.
        let counter_pos = body.find("RELAY_DRIVER_CALL_COUNT.fetch_add").unwrap();
        // Walk back ~200 chars for the cfg attribute.
        let pre = &body[counter_pos.saturating_sub(200)..counter_pos];
        assert!(
            pre.contains("#[cfg(any(test, feature = \"testing\"))]"),
            "`RELAY_DRIVER_CALL_COUNT` increment must be gated behind \
             `#[cfg(any(test, feature = \"testing\"))]` so it doesn't ship \
             in release builds."
        );
    }

    /// Pin: `start_sub_op_get` MUST exist as the sub-op GET entry
    /// point. Removing it would force legacy `get::start_op` +
    /// `request_get` revival.
    #[test]
    fn start_sub_op_get_entry_must_exist() {
        let src = include_str!("op_ctx_task.rs");
        let needle = "pub(crate) fn start_sub_op_get(";
        assert!(
            src.contains(needle),
            "start_sub_op_get fn must remain — sub-op GET migration entry point"
        );
    }

    /// Pin: sub-op driver MUST NOT auto-subscribe or hand off to a
    /// child SUBSCRIBE. The caller (executor's
    /// `local_state_or_from_network` or subscribe's
    /// `fetch_contract_if_missing`) drives those side effects when
    /// appropriate. Doubling them up risks duplicate SUBSCRIBE op
    /// dispatch.
    #[test]
    fn sub_op_driver_skips_auto_subscribe_and_maybe_subscribe_child() {
        let src = include_str!("op_ctx_task.rs");
        // Boundary `\n}\n\n/// Cause` matches the literal closing brace
        // of `drive_sub_op_get` followed by the docstring of the
        // immediately-following `missing_state_cause` helper. This
        // anchors the pin to the function body proper, not the helpers
        // and comment blocks that follow.
        let body = src
            .split("async fn drive_sub_op_get(")
            .nth(1)
            .expect("drive_sub_op_get must exist")
            .split("\n}\n\n/// Cause")
            .next()
            .expect("end of drive_sub_op_get body");
        // Future-proofing: `auto_subscribe_on_get_response` no longer exists
        // (piece E removed GET-auto-subscribe); this stays as an absence-pin so
        // a re-added helper of that name would trip here too.
        assert!(
            !body.contains("auto_subscribe_on_get_response"),
            "drive_sub_op_get must NOT call auto_subscribe_on_get_response — \
             sub-op caller owns subscribe semantics"
        );
        assert!(
            !body.contains("maybe_subscribe_child"),
            "drive_sub_op_get must NOT call maybe_subscribe_child — \
             sub-op caller owns subscribe semantics"
        );
        assert!(
            !body.contains("send_client_result"),
            "drive_sub_op_get must NOT publish to result_router via \
             send_client_result — sub-op tx has no client waiter"
        );
    }

    // ── Behavioral coverage for sub-op outcome variants ───────────────────

    /// `start_sub_op_get` must return a tx that is NOT a sub-operation
    /// in the structural sense (no `parent` field) — sub-op GETs are
    /// node-internal but flat in the transaction-tree sense, mirroring
    /// the legacy `request_get` path which used `Transaction::new::<>`.
    /// Regression: if a sub-op tx grew a parent, `is_sub_operation()`
    /// would suppress the legacy `cb.response()` callback path that any
    /// future migration might still rely on.
    #[test]
    fn sub_op_tx_has_no_parent() {
        let tx = crate::message::Transaction::new::<super::GetMsg>();
        assert!(
            !tx.is_sub_operation(),
            "sub-op GET tx must be flat (no parent) — matches legacy \
             request_get + start_op shape"
        );
    }

    /// Behavioral guard: missing-state cause string MUST contain the
    /// instance_id so operators can correlate the warning to a contract.
    /// This is the message surfaced by `SubOpGetOutcome::NotFound` when
    /// the wire layer returned Found but the local store re-query
    /// produced no state — a real failure mode (e.g., contract handler
    /// rejected the PutQuery, or the store was wiped between Response
    /// and re-query).
    #[test]
    fn missing_state_cause_includes_instance_id() {
        use freenet_stdlib::prelude::ContractInstanceId;
        let id = ContractInstanceId::new([0xAB; 32]);
        let cause = super::missing_state_cause(&id);
        assert!(
            cause.contains(&id.to_string()),
            "missing_state_cause must reference the instance_id; got {cause:?}"
        );
        assert!(
            cause.contains("local store"),
            "missing_state_cause must mention local store re-query failure; got {cause:?}"
        );
    }

    /// Behavioral guard: the fire-and-forget caller (subscribe's
    /// `fetch_contract_if_missing`) drops the oneshot receiver
    /// immediately. The driver task's `out_tx.send(outcome)` MUST NOT
    /// panic in that case — the `let _ =` pattern guarantees graceful
    /// receiver-dropped handling. This test exercises the oneshot
    /// shape independently of the driver to lock in that contract.
    #[test]
    fn oneshot_send_after_receiver_drop_is_silent() {
        let (tx, rx) = tokio::sync::oneshot::channel::<super::SubOpGetOutcome>();
        drop(rx);
        // Mirrors the `let _ = out_tx.send(outcome)` pattern in run_sub_op_get.
        // Should return Err(value) without panicking.
        let result = tx.send(super::SubOpGetOutcome::Infra(
            crate::operations::OpError::UnexpectedOpState,
        ));
        assert!(
            result.is_err(),
            "send after receiver drop must return Err, not panic"
        );
    }

    /// Behavioral guard: `SubOpGetOutcome` discriminates the three
    /// distinct delivery cases. Pattern-matching exhaustiveness is
    /// already enforced by the compiler at the executor consumer site
    /// (`local_state_or_from_network`); this test locks in the
    /// constructor shape so future variant additions trip the test.
    #[test]
    fn sub_op_outcome_variants_constructible() {
        use freenet_stdlib::prelude::WrappedState;

        let state = WrappedState::from(vec![1u8, 2, 3]);
        let found =
            super::SubOpGetOutcome::Found(crate::operations::get::GetResult::new(state, None));
        let not_found = super::SubOpGetOutcome::NotFound("exhausted".to_string());
        let infra = super::SubOpGetOutcome::Infra(crate::operations::OpError::UnexpectedOpState);

        assert!(matches!(found, super::SubOpGetOutcome::Found(_)));
        assert!(matches!(not_found, super::SubOpGetOutcome::NotFound(_)));
        assert!(matches!(infra, super::SubOpGetOutcome::Infra(_)));
    }

    /// Pin: each attempt-resolution arm of `drive_relay_get_inner` labels the
    /// failing peer through the relay's `RouteAttemptRecorder`. Without these
    /// hooks the per-peer failure-probability model is trained only on
    /// originated ops (PR #4051), and a downstream NotFound recorded as a
    /// success trains it on positive labels for dead-ends (#5657).
    /// Source-scrape because the behaviour is positional inside the retry loop;
    /// the recorder's own labelling rules are unit-tested in
    /// `operations::route_attempt`.
    #[test]
    fn drive_relay_get_inner_records_route_events_on_transport_failure() {
        let src = include_str!("op_ctx_task.rs");
        let body = extract_fn_body(src, "async fn drive_relay_get_inner<CB>(");

        for (log_phrase, needles) in [
            (
                "send_to_and_await failed; advancing to next peer",
                &[
                    "AttemptFailure::SendFailure,",
                    "own_hop_disconnected,",
                    "OpError::PeerDisconnected { peer } if *peer == peer_addr",
                ][..],
            ),
            (
                "attempt timed out; advancing to next peer",
                &["recorder.record_attempt(Some(&peer), AttemptFailure::Timeout, true);"][..],
            ),
            // #4307: a downstream that advertised a ResponseStreaming header
            // but never delivered an assemblable stream is also a routing
            // failure for that peer.
            (
                "orphan stream claim failed; advancing to next peer",
                &[
                    "stream_failure_is_peer_caused(&StreamFailure::Claim(e))",
                    "recorder.record_attempt(Some(&peer), AttemptFailure::SendFailure, blame);",
                ][..],
            ),
            // #5657: a downstream NotFound goes to the recorder (a failure
            // only if this search then finds the contract) — never
            // SuccessUntimed.
            (
                "downstream returned NotFound; advancing",
                &[
                    "recorder.record_attempt(",
                    "AttemptFailure::WrongReply",
                    "AttemptFailure::NotFound",
                ][..],
            ),
        ] {
            let pos = body.unwrap_or_default_pos(log_phrase);
            let arm = &body[pos..];
            let arm = &arm[..arm.find("continue;").expect("arm must `continue;`")];
            for needle in needles {
                assert!(
                    arm.contains(needle),
                    "drive_relay_get_inner arm for `{log_phrase}` must contain `{needle}`. \
                     Arm:\n{arm}"
                );
            }
            assert!(
                !arm.contains("RouteOutcome::SuccessUntimed"),
                "drive_relay_get_inner arm for `{log_phrase}` must not record a \
                 success (#5657). Arm:\n{arm}"
            );
        }

        // Read with comments stripped, so neither a comment nor commented-out
        // code satisfies (or trips) the pins below.
        let code = crate::contract::source_pin_util::strip_comments(body);
        // The InlineFound success arm records SuccessUntimed, and settles the
        // search's pending NotFounds as failures only after storing the
        // Found's state in `cache_contract_locally` (#5657).
        let found_arm = &code[code
            .find("downstream returned Found")
            .expect("InlineFound arm")..];
        let found_arm = &found_arm[..found_arm
            .find("return Ok(());")
            .expect("InlineFound arm returns")];
        assert!(
            found_arm.contains("record_relay_route_event")
                && found_arm.contains("RouteOutcome::SuccessUntimed"),
            "drive_relay_get_inner InlineFound arm must call \
             record_relay_route_event with RouteOutcome::SuccessUntimed."
        );
        let cache = found_arm
            .find("cache_contract_locally(")
            .expect("InlineFound arm caches");
        let proof = found_arm
            .find("recorder.contract_exists();")
            .expect("InlineFound arm settles pending NotFounds");
        assert!(
            cache < proof && found_arm[cache..proof].contains("if cached.accepted_remote"),
            "existence proof requires state this node stored: \
             contract_exists() must follow the store and be gated on it"
        );
        // Each streaming store settles pending NotFounds only after storing
        // the streamed state, gated on that store's result (#5657).
        let streaming_arm = &code[code
            .find("AttemptOutcome::Terminal(Terminal::Streaming {")
            .expect("streaming arm")..];
        let proofs: Vec<usize> = streaming_arm
            .match_indices("recorder.contract_exists();")
            .map(|(at, _)| at)
            .collect();
        // The legacy stream's two stores, and the piped code-hash arm's
        // store, which runs inside `cache_piped_code_hash_stream` (#6606).
        assert_eq!(
            proofs.len(),
            3,
            "every streaming store settles pending NotFounds"
        );
        for at in proofs {
            let store = ["cache_contract_locally(", "cache_piped_code_hash_stream("]
                .iter()
                .filter_map(|needle| streaming_arm[..at].rfind(needle))
                .max()
                .expect("a store precedes each streaming contract_exists()");
            assert!(
                streaming_arm[store..at].contains("if stored")
                    || streaming_arm[store..at].contains("if cached.accepted_remote")
                    || streaming_arm[store..at].contains("&& copy.cached.accepted_remote"),
                "existence proof requires state this node stored: each streaming \
                 contract_exists() must be gated on its store's result"
            );
        }
        let fallback_arm = &code[code
            .find("local_fallback.take()")
            .expect("local fallback arm")..];
        let fallback_arm = &fallback_arm[..fallback_arm
            .find("return Ok(());")
            .expect("fallback arm returns")];
        assert!(
            !fallback_arm.contains("recorder.contract_exists();"),
            "this node's own (possibly stale) copy proves nothing about the \
             downstream NotFound peer (#5657)"
        );
        assert!(
            body.contains("AttemptOrigin::Relay"),
            "the relay GET recorder must count as a relay route event"
        );
    }

    /// `start_client_get` is where a gateway fetch's cell reaches the driver.
    /// Driving it end to end needs a whole network, so pin the one thing that
    /// can be silently dropped: the driver runs inside `with_progress_scope`
    /// for the client's id.
    #[test]
    fn start_client_get_scopes_the_driver_to_the_clients_progress_cell() {
        let src = production_source();
        let body = extract_fn_body(src, "pub(crate) async fn start_client_get(");
        let compact: String = body.split_whitespace().collect();
        assert!(
            compact.contains("with_progress_scope(node_key,client_id,"),
            "start_client_get must run the driver inside with_progress_scope(node_key, client_id, ..) \
             or the gateway's wait cannot see the GET's progress (#6639)"
        );
        assert!(
            compact.find("with_progress_scope(").unwrap()
                < compact.find("with_client_op_drain(").unwrap(),
            "the progress scope must wrap the drain scope and the driver"
        );
    }

    /// Regression for #4066: the originator's first
    /// `send_and_await(target=None)` loops back as an InboundMessage
    /// with `source_addr=None`, which falls through to legacy
    /// `process_message` (the relay-driver dispatch is gated on
    /// `source_addr.is_some()`) and pushes a `GetOp` into
    /// `OpManager.ops.get` keyed by `client_tx`. If the driver task
    /// exits without `op_manager.completed()` having been called for
    /// `client_tx`, the legacy entry lingers until the periodic GC
    /// sweep at OPERATION_TTL=60s (which races the driver's
    /// per-attempt timeout, also 60s) and emits a misleading
    /// `phase=get_timeout` log + duplicate `OperationError` to the
    /// client.
    ///
    /// Implemented via an RAII guard installed at the top of
    /// `run_client_get` so cleanup runs on every exit path —
    /// including a panic inside the driver loop, which the previous
    /// per-arm `completed()` calls did not cover (skeptical-reviewer
    /// callout on PR #4070, "panic / abort path still leaks").
    /// Pin both the guard installation and the Drop impl that clears
    /// the legacy entry.
    #[test]
    fn run_client_get_installs_completion_guard() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn run_client_get(");
        assert!(
            body.contains("ClientGetCompletionGuard {"),
            "run_client_get must install a ClientGetCompletionGuard so the \
             legacy ops.get entry created by the originator-loopback Request \
             is cleared on every exit path including a driver panic (#4066). \
             Per-arm completed() calls in drive_client_get_inner are NOT \
             enough — a panic inside drive_retry_loop or any of its awaits \
             aborts the task before reaching the match block, leaving the \
             entry to be reaped by the GC sweep that emits phantom \
             phase=get_timeout."
        );
        assert!(
            body.contains("let _completion_guard = ClientGetCompletionGuard"),
            "ClientGetCompletionGuard must be bound to a guard binding \
             (`let _completion_guard = ...`) so it lives for the full \
             function scope. A bare `let _ = ...` would drop it immediately."
        );

        // The guard's Drop must call op_manager.completed.
        let drop_impl = src
            .split("impl Drop for ClientGetCompletionGuard")
            .nth(1)
            .expect("ClientGetCompletionGuard must have an explicit Drop impl");
        let drop_body = drop_impl
            .split("fn drop")
            .nth(1)
            .expect("ClientGetCompletionGuard Drop impl must define fn drop");
        // Bound the search to the body of fn drop — the next `}` after
        // the opening `{` belongs to the inner block; we just need to
        // confirm `completed(` appears somewhere inside the impl block.
        assert!(
            drop_body.contains(".completed(self.client_tx)"),
            "ClientGetCompletionGuard::drop must call \
             op_manager.completed(self.client_tx) — see #4066"
        );
    }

    /// Same invariant for the sub-op driver: callers (executor's
    /// `local_state_or_from_network`, subscribe's
    /// `fetch_contract_if_missing`) feed the sub-op outcome into their
    /// own logic, but the originator-loopback path that creates the
    /// legacy `ops.get` entry runs on the SAME node, keyed by the
    /// sub-op `tx`. Without the guard, the sub-op's caller observes a
    /// clean failure but the node still emits `phase=get_timeout` 60s
    /// later for the orphaned entry.
    #[test]
    fn run_sub_op_get_installs_completion_guard() {
        let src = production_source();
        let body = extract_fn_body(src, "async fn run_sub_op_get(");
        assert!(
            body.contains("SubOpGetCompletionGuard {"),
            "run_sub_op_get must install a SubOpGetCompletionGuard so the \
             legacy ops.get entry created by the originator-loopback Request \
             is cleared on every exit path — see \
             run_client_get_installs_completion_guard for the failure mode \
             (#4066)"
        );
        assert!(
            body.contains("let _completion_guard = SubOpGetCompletionGuard"),
            "SubOpGetCompletionGuard must be bound to a guard binding so it \
             lives for the full function scope"
        );

        let drop_impl = src
            .split("impl Drop for SubOpGetCompletionGuard")
            .nth(1)
            .expect("SubOpGetCompletionGuard must have an explicit Drop impl");
        let drop_body = drop_impl
            .split("fn drop")
            .nth(1)
            .expect("SubOpGetCompletionGuard Drop impl must define fn drop");
        assert!(
            drop_body.contains(".completed(self.tx)"),
            "SubOpGetCompletionGuard::drop must call \
             op_manager.completed(self.tx) — see #4066"
        );
    }

    trait FindOrPanic {
        fn unwrap_or_default_pos(&self, needle: &str) -> usize;
    }
    impl FindOrPanic for str {
        fn unwrap_or_default_pos(&self, needle: &str) -> usize {
            self.find(needle).unwrap_or_else(|| {
                panic!("expected `{needle}` to appear in drive_relay_get_inner body")
            })
        }
    }
}

/// Driver-level tests for GET per-attempt route labelling (#5657). They run the
/// real drivers (`drive_client_get_inner`, `drive_get_with_assembly_retry`,
/// `drive_relay_get_inner`) against a scripted event loop that plays the
/// originator-loopback relay and the network, then read the real Router.
#[cfg(test)]
mod route_attempt_driver_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        Answer, Step, failed_addrs, failure_window, health_inputs, op_manager_with_peers,
        op_manager_with_peers_and_store, recorded_sources, reject_stores, route_log,
        serve_attempts,
    };
    use crate::router::dataset::RouteSource;
    use std::sync::atomic::Ordering;

    fn not_found(msg: &NetMessage, instance_id: ContractInstanceId) -> NetMessage {
        NetMessage::from(GetMsg::Response {
            id: *msg.id(),
            instance_id,
            result: GetMsgResult::NotFound,
            hop_count: 1,
        })
    }

    /// The instance id of the contract code the fixtures carry. A reply that
    /// carries code is stored only when the key it names is the key that code
    /// derives, so fixtures that send code request this id.
    fn coded_id() -> ContractInstanceId {
        *crate::operations::test_utils::make_test_contract(&[9u8; 8])
            .key()
            .id()
    }

    fn key_for(instance_id: ContractInstanceId) -> ContractKey {
        if instance_id == coded_id() {
            return crate::operations::test_utils::make_test_contract(&[9u8; 8]).key();
        }
        ContractKey::from_id_and_code(instance_id, CodeHash::new([9u8; 32]))
    }

    fn found(msg: &NetMessage, instance_id: ContractInstanceId) -> NetMessage {
        NetMessage::from(GetMsg::Response {
            id: *msg.id(),
            instance_id,
            result: GetMsgResult::Found {
                key: key_for(instance_id),
                value: StoreResponse {
                    state: Some(WrappedState::new(vec![1, 2, 3])),
                    contract: None,
                },
            },
            hop_count: 1,
        })
    }

    /// [`found`] carrying contract code, so the receiving node can store it
    /// (the stub handler accepts it unless `reject_stores`).
    fn found_with_code(msg: &NetMessage, instance_id: ContractInstanceId) -> NetMessage {
        NetMessage::from(GetMsg::Response {
            id: *msg.id(),
            instance_id,
            result: GetMsgResult::Found {
                key: key_for(instance_id),
                value: StoreResponse {
                    state: Some(WrappedState::new(vec![1, 2, 3])),
                    contract: Some(crate::operations::test_utils::make_test_contract(&[9u8; 8])),
                },
            },
            hop_count: 1,
        })
    }

    /// [`found_with_code`] for `instance_id`, in an envelope naming
    /// `envelope_id`. The key matches the request, so the reply is accepted,
    /// but the envelope does not match, so it is not existence proof.
    fn found_with_code_in_envelope(
        msg: &NetMessage,
        instance_id: ContractInstanceId,
        envelope_id: ContractInstanceId,
    ) -> NetMessage {
        let NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            id,
            result,
            hop_count,
            ..
        })) = found_with_code(msg, instance_id)
        else {
            unreachable!("found_with_code builds a GET Response")
        };
        NetMessage::from(GetMsg::Response {
            id,
            instance_id: envelope_id,
            result,
            hop_count,
        })
    }

    /// [`streaming_header`] announcing that the stream carries the contract
    /// code.
    fn streaming_header_with_code(
        msg: &NetMessage,
        instance_id: ContractInstanceId,
        stream_id: StreamId,
    ) -> NetMessage {
        NetMessage::from(GetMsg::ResponseStreaming {
            id: *msg.id(),
            instance_id,
            stream_id,
            key: key_for(instance_id),
            total_size: 64,
            includes_contract: true,
        })
    }

    /// Register, as already arrived from `from`, a complete stream `stream_id`
    /// carrying `instance_id`'s state and contract code, the way the transport
    /// registers an inbound stream before its header is claimed.
    fn register_stream(
        op_manager: &OpManager,
        from: SocketAddr,
        stream_id: StreamId,
        instance_id: ContractInstanceId,
    ) {
        register_stream_keyed(op_manager, from, stream_id, instance_id, instance_id);
    }

    /// [`register_stream`] for a payload whose own key names
    /// `payload_instance_id`, which a header for `instance_id` may disagree
    /// with.
    fn register_stream_keyed(
        op_manager: &OpManager,
        from: SocketAddr,
        stream_id: StreamId,
        _instance_id: ContractInstanceId,
        payload_instance_id: ContractInstanceId,
    ) {
        let payload = GetStreamingPayload {
            key: key_for(payload_instance_id),
            value: StoreResponse {
                state: Some(WrappedState::new(vec![1, 2, 3])),
                contract: Some(crate::operations::test_utils::make_test_contract(&[9u8; 8])),
            },
        };
        let bytes = bincode::serialize(&payload).expect("payload encodes");
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            stream_id,
            bytes.len() as u64,
        );
        handle
            .push_fragment(1, bytes::Bytes::from(bytes))
            .expect("the fragment is accepted");
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(from, stream_id, handle);
    }

    fn streaming_header(
        msg: &NetMessage,
        instance_id: ContractInstanceId,
        stream_id: StreamId,
        total_size: u64,
    ) -> NetMessage {
        NetMessage::from(GetMsg::ResponseStreaming {
            id: *msg.id(),
            instance_id,
            stream_id,
            key: key_for(instance_id),
            total_size,
            includes_contract: false,
        })
    }

    fn is_request(msg: &NetMessage) -> bool {
        matches!(
            msg,
            NetMessage::V1(NetMessageV1::Get(GetMsg::Request { .. }))
        )
    }

    fn client_driver<'a>(
        op_manager: &'a Arc<OpManager>,
        client_tx: Transaction,
        instance_id: ContractInstanceId,
        current_target: PeerKeyLocation,
    ) -> GetRetryDriver<'a> {
        GetRetryDriver {
            op_manager,
            instance_id,
            htl: 3,
            tried: current_target.socket_addr().into_iter().collect(),
            retries: 0,
            current_target,
            attempt_visited: VisitedPeers::new(&client_tx),
            request_sent_at: None,
            response_received_at: None,
            saw_not_found: false,
            requests_sent: 0,
            exhaustion_reason: None,
            recorder: RouteAttemptRecorder::new(
                op_manager.ring.clone(),
                instance_id,
                crate::node::network_status::OpType::Get,
                AttemptOrigin::Originator,
            ),
            terminal_hop: None,
            not_found_hops: Vec::new(),
            last_reply_wrong_key: false,
            asked_hops: Vec::new(),
            guesses_exhausted: false,
            first_hop_pin: None,
            pinned_only: false,
            first_hops: Default::default(),
        }
    }

    async fn run(
        op_manager: &OpManager,
        client_tx: Transaction,
        driver: &mut GetRetryDriver<'_>,
    ) -> (RetryLoopOutcome<Terminal>, AssemblyOutcome) {
        drive_get_with_assembly_retry(
            op_manager,
            client_tx,
            "get-test",
            driver,
            true,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
        )
        .await
    }

    fn addr(p: &PeerKeyLocation) -> SocketAddr {
        p.socket_addr().unwrap()
    }

    /// NotFound from the hop the loopback relay really forwarded to, then a
    /// Found this node stores: the NotFound peer is labelled
    /// a Failure (the contract exists), exactly once, and NOT the driver's own
    /// `current_target` guess; the success is credited to the delivering hop.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn not_found_then_found_blames_the_forwarded_not_found_hop() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-nf-then-found", 3).await;
        let instance_id = coded_id();
        let (hop_nf, hop_found) = (peers[2].clone(), peers[1].clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                if i == 0 {
                    Step {
                        hop: Some(hop_nf.clone()),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                } else {
                    Step {
                        hop: Some(hop_found.clone()),
                        answer: Answer::Reply(found_with_code(msg, instance_id)),
                    }
                }
            },
        );

        let outcome = drive_client_get_inner(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            false,
            false,
        )
        .await
        .expect("driver returns an outcome");
        assert!(matches!(outcome, DriverOutcome::Publish(Ok(_))));
        assert_eq!(
            failure_window(&op_manager),
            vec![(peers[2].socket_addr(), 1.0), (peers[1].socket_addr(), 0.0)],
            "the NotFound hop is labelled once; the delivering hop, not \
             current_target, is credited"
        );
        assert_eq!(op_manager.attempt_hop_registry().len(), 0);
        let sources = recorded_sources(&op_manager);
        assert!(
            sources.iter().all(|(_, s)| *s == RouteSource::Originator),
            "a client GET's labels are originator observations: {sources:?}"
        );
    }

    /// A timed-out attempt and an attempt whose connection to ITS hop dropped
    /// are each labelled a Failure immediately; a disconnect reported for a
    /// DIFFERENT peer blames nobody (#5657 G); the later success adds no
    /// failure.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn timeout_and_own_hop_disconnect_blame_the_hop_other_disconnect_does_not() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-timeout", 5).await;
        let instance_id = ContractInstanceId::new([42u8; 32]);
        let hops = peers.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| match i {
                0 => Step {
                    hop: Some(hops[1].clone()),
                    answer: Answer::Never,
                },
                1 => Step {
                    hop: Some(hops[0].clone()),
                    answer: Answer::PeerDisconnected,
                },
                2 => Step {
                    hop: Some(hops[3].clone()),
                    // The waiter is woken for a peer that is not this hop.
                    answer: Answer::PeerDisconnectedFor(addr(&hops[4])),
                },
                _ => Step {
                    hop: Some(hops[2].clone()),
                    answer: Answer::Reply(found(msg, instance_id)),
                },
            },
        );

        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Done(_)));
        drop(driver);
        assert_eq!(
            failure_window(&op_manager),
            vec![(peers[1].socket_addr(), 1.0), (peers[0].socket_addr(), 1.0)],
            "exactly the timeout and the own-hop disconnect"
        );
    }

    /// A hop that times out on several attempts of one operation is labelled
    /// a failure ONCE (#5657 C).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn repeated_timeouts_of_one_hop_are_labelled_once() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-dedup", 5).await;
        let instance_id = ContractInstanceId::new([48u8; 32]);
        let same = peers[3].clone();
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, _, _| Step {
                hop: Some(same.clone()),
                answer: Answer::Never,
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        drop(driver);
        assert!(served.load(Ordering::SeqCst) >= 2);
        assert_eq!(failed_addrs(&op_manager), vec![addr(&peers[3])]);
    }

    /// Every attempt answers NotFound and the retry budget exhausts: the
    /// NotFounds are ambiguous (the contract may not exist, or not yet), so
    /// nothing is trained (#5657 A).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn exhausted_all_not_found_trains_nothing() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-exhausted", 5).await;
        let instance_id = ContractInstanceId::new([43u8; 32]);
        let hops = peers.clone();
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| Step {
                hop: Some(hops[i % hops.len()].clone()),
                answer: Answer::Reply(not_found(msg, instance_id)),
            },
        );

        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        drop(driver);
        assert!(served.load(Ordering::SeqCst) >= 2);
        assert!(failure_window(&op_manager).is_empty());
        // A later store of the contract proves nothing about the past
        // NotFounds and must not train them either.
        op_manager.ring.commit_state_write(&key_for(instance_id), 3);
        assert!(failure_window(&op_manager).is_empty());
    }

    /// A streamed reply is claimed from the hop the attempt was actually
    /// forwarded to, in both label modes. The stream is registered at that
    /// hop's address only, so claiming from `current_target` would time out
    /// and fail the assembly.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streamed_reply_is_claimed_from_the_forwarded_hop() {
        use crate::operations::route_attempt::{LabelMode, force_label_mode};
        for mode in [LabelMode::Current, LabelMode::Legacy] {
            let _mode = force_label_mode(mode);
            let (op_manager, rx, peers, _guards) =
                op_manager_with_peers(&format!("get-stream-claim-{mode:?}"), 3).await;
            let instance_id = ContractInstanceId::new([50u8; 32]);
            let stream_id = StreamId::next();
            let payload = bincode::serialize(&GetStreamingPayload {
                key: key_for(instance_id),
                value: StoreResponse {
                    state: Some(WrappedState::new(vec![5, 6, 7])),
                    contract: None,
                },
            })
            .unwrap();
            let total = payload.len() as u64;
            let handle =
                crate::transport::peer_connection::streaming::StreamHandle::new(stream_id, total);
            handle
                .push_fragment(1, bytes::Bytes::from(payload))
                .expect("fragment accepted");
            op_manager.orphan_stream_registry().register_test_orphan(
                addr(&peers[2]),
                stream_id,
                handle,
            );

            let hop = peers[2].clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| Step {
                    hop: Some(hop.clone()),
                    answer: if i == 0 {
                        Answer::Reply(streaming_header(msg, instance_id, stream_id, total))
                    } else {
                        Answer::Reply(not_found(msg, instance_id))
                    },
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
            let (outcome, assembly) = run(&op_manager, client_tx, &mut driver).await;
            assert!(
                matches!(outcome, RetryLoopOutcome::Done(Terminal::Streaming { .. })),
                "{mode:?}"
            );
            assert!(
                assembly.error.is_none(),
                "{mode:?}: the stream must be claimed from the forwarded hop: {:?}",
                assembly.error
            );
            drop(driver);
            assert!(failure_window(&op_manager).is_empty(), "{mode:?}");
        }
    }

    /// E + no double counting (#5657): a streaming header whose stream never
    /// arrives is labelled once in the ROUTER against the hop that sent it, and
    /// when the retries then exhaust on the wire and the header is re-surfaced
    /// as the terminal, the client driver's final outcome adds no second router
    /// label. peer_health still receives its pre-#5657 failure input.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn failed_stream_is_labelled_once_and_keeps_its_peer_health_input() {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-stream-fail", 5).await;
        let instance_id = ContractInstanceId::new([51u8; 32]);
        let key = key_for(instance_id);
        assembly_fault_injection::inject_failures(key, 1);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        // The first attempt's `current_target`, which the loopback relay also
        // forwards to: the stream is claimed from, and labelled against, it.
        let initial = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .unwrap();
        let (health_before, _) = health_inputs(&op_manager, &initial);
        let others: Vec<_> = peers
            .iter()
            .filter(|p| addr(p) != addr(&initial))
            .cloned()
            .collect();
        let header_hop = initial.clone();
        let stream_id = StreamId::next();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                if i == 0 {
                    Step {
                        hop: Some(header_hop.clone()),
                        answer: Answer::Reply(streaming_header(msg, instance_id, stream_id, 64)),
                    }
                } else {
                    Step {
                        hop: Some(others[i % 2].clone()),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                }
            },
        );

        let outcome = drive_client_get_inner(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            false,
            false,
        )
        .await
        .expect("driver returns an outcome");
        assert!(
            matches!(outcome, DriverOutcome::Publish(Err(_))),
            "a proven-existing contract whose stream failed is an operation error"
        );
        // A header is not existence proof (no state from it was stored), so
        // the later NotFounds stay untrained. The header hop is labelled once
        // and NOT a second time by the re-surfaced terminal.
        let window = failure_window(&op_manager);
        assert!(window.iter().all(|(_, r)| *r == 1.0), "{window:?}");
        let header_labels = window
            .iter()
            .filter(|(a, _)| *a == initial.socket_addr())
            .count();
        assert_eq!(
            header_labels, 1,
            "header hop labelled exactly once: {window:?}"
        );
        let distinct: std::collections::HashSet<_> = window.iter().map(|(a, _)| *a).collect();
        assert_eq!(
            distinct.len(),
            window.len(),
            "one failure per peer: {window:?}"
        );
        assert_eq!(
            window.len(),
            1,
            "only the failed stream is labelled: {window:?}"
        );
        // The ROUTER label is the recorder's one Failure above; peer_health
        // and telemetry keep their pre-#5657 input for a stream that never
        // arrived, against `current_target`.
        let ((_, health_failures), _) = health_inputs(&op_manager, &initial);
        assert!(
            health_failures > health_before.1,
            "a failed stream must still reach peer_health"
        );
        assert_eq!(
            route_log("get-stream-fail").first(),
            Some(&(initial.socket_addr(), true)),
            "the advancing path still emits its route_failure telemetry"
        );
    }

    /// #5657 H: a success produced locally (the loopback relay served its own
    /// copy, so no hop was recorded) credits nobody; the same success through a
    /// recorded hop credits exactly that hop.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn success_credits_only_a_recorded_hop() {
        for (label, with_hop) in [("get-local-success", false), ("get-hop-success", true)] {
            let (op_manager, rx, peers, _guards, store) =
                op_manager_with_peers_and_store(label, 3).await;
            let instance_id = ContractInstanceId::new([52u8; 32]);
            *store.lock() = Some((key_for(instance_id), WrappedState::new(vec![1, 2, 3])));
            let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
            let initial = op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &instance_id,
                    [own].as_slice(),
                    1,
                )
                .into_iter()
                .next()
                .unwrap();
            // A delivering hop that is NOT the driver's `current_target`.
            let other = peers
                .iter()
                .find(|p| addr(p) != addr(&initial))
                .unwrap()
                .clone();
            let hop = with_hop.then(|| other.clone());
            let (target_before, other_before) = (
                health_inputs(&op_manager, &initial),
                health_inputs(&op_manager, &other),
            );
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, _| {
                    if !is_request(msg) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    Step {
                        hop: hop.clone(),
                        answer: Answer::Reply(found(msg, instance_id)),
                    }
                },
            );
            let outcome = drive_client_get_inner(
                &op_manager,
                Transaction::new::<GetMsg>(),
                instance_id,
                false,
                false,
                false,
            )
            .await
            .expect("driver returns an outcome");
            assert!(matches!(outcome, DriverOutcome::Publish(Ok(_))), "{label}");
            let expected = if with_hop {
                vec![(other.socket_addr(), 0.0)]
            } else {
                vec![]
            };
            assert_eq!(failure_window(&op_manager), expected, "{label}");
            // peer_health, topology and telemetry are exactly main's, hop or
            // not: one success and one outbound request for `current_target`,
            // nothing for the hop.
            let ((s0, f0), o0) = target_before;
            assert_eq!(
                health_inputs(&op_manager, &initial),
                ((s0 + 1, f0), o0 + 1),
                "{label}: current_target keeps main's health and topology input"
            );
            assert_eq!(
                health_inputs(&op_manager, &other),
                other_before,
                "{label}: the hop gets no health or topology input"
            );
            assert_eq!(
                route_log(label),
                vec![(initial.socket_addr(), false)],
                "{label}: route_success telemetry is main's"
            );
        }
    }

    /// An attempt the loopback relay never forwarded (no routing candidate,
    /// e.g. an empty ring, answers NotFound locally) blames nobody, even though
    /// the driver has a `current_target`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn attempts_with_no_forwarded_hop_record_nothing() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-no-hop", 3).await;
        let instance_id = ContractInstanceId::new([44u8; 32]);
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| Step {
                hop: None,
                answer: match i {
                    1 => Answer::Never,
                    2 => Answer::PeerDisconnected,
                    _ => Answer::Reply(not_found(msg, instance_id)),
                },
            },
        );

        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        drop(driver);
        assert!(served.load(Ordering::SeqCst) >= 2);
        assert!(failure_window(&op_manager).is_empty());
    }

    /// The sub-op GET driver deliberately does not feed the router. Driven
    /// through `drive_sub_op_get` itself, so this fails if that driver wires a
    /// live recorder: every attempt times out on a recorded hop, which a live
    /// recorder would label.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn sub_op_recorder_records_nothing() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-subop", 3).await;
        let instance_id = ContractInstanceId::new([45u8; 32]);
        let hops = peers.clone();
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, _, _| Step {
                hop: Some(hops[1].clone()),
                answer: Answer::Never,
            },
        );
        let _outcome = drive_sub_op_get(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            Some(peers[0].clone()),
            false,
            crate::ring::DemandOrigin::RepairSubOp,
        )
        .await;
        assert!(
            served.load(Ordering::SeqCst) >= 1,
            "the sub-op attempted a hop"
        );
        assert!(failure_window(&op_manager).is_empty());
    }

    /// Driver-level relay test: `drive_relay_get_inner` forwards to its greedy
    /// candidate, which answers NotFound, then consults an advertised host,
    /// which answers Found. The relay node's OWN router must get exactly one
    /// Failure for the NotFound peer (this node stored the Found's state,
    /// proving existence in this search) and one success for the host.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_not_found_then_consulted_found_labels_both_peers_once() {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-relay", 4).await;
        let instance_id = coded_id();
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let upstream = peers[0].clone();
        let greedy = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own, addr(&upstream)].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .expect("a greedy candidate");
        let host = peers[1..]
            .iter()
            .find(|p| addr(p) != addr(&greedy))
            .unwrap()
            .clone();
        op_manager.neighbor_hosting.handle_message(
            host.pub_key(),
            crate::message::NeighborHostingMessage::HostingAnnounce {
                added: vec![instance_id],
                removed: vec![],
                is_response: true,
            },
        );

        // The consulted host is a live capture, so the consult must close it.
        let (recorder, _dir, path) = crate::ring::candidate_log_wiring_tests::recorder();
        let _log = crate::router::dataset::force_candidate_log(recorder.clone(), 1.0);
        recorder.record_decision(crate::ring::candidate_log_wiring_tests::live_capture(
            &host,
            crate::node::network_status::OpType::Get,
            crate::ring::Location::from(&instance_id),
        ));
        let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = targets.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, target| {
                if !is_request(msg) {
                    // The relay's fire-and-forget reply upstream.
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                seen.lock().push(target);
                let answer = if target == Some(greedy_addr) {
                    Answer::Reply(not_found(msg, instance_id))
                } else if target == Some(host_addr) {
                    Answer::Reply(found_with_code(msg, instance_id))
                } else {
                    Answer::Never
                };
                Step { hop: None, answer }
            },
        );

        let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
        let incoming_tx = tx_without_bloom_false_positive(&op_manager, addr(&upstream));
        let result = drive_relay_get_inner(
            &op_manager,
            &conn_manager,
            incoming_tx,
            instance_id,
            3,
            addr(&upstream),
            false,
            VisitedPeers::new(&incoming_tx),
            false,
            false,
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(
            targets.lock().clone(),
            vec![Some(greedy_addr), Some(host_addr)],
            "greedy forward, then the consulted host"
        );
        // Compared by peer, not order: the host's success is recorded before
        // the store that then settles the greedy NotFound.
        assert_eq!(
            by_peer(failure_window(&op_manager)),
            by_peer(vec![(Some(greedy_addr), 1.0), (Some(host_addr), 0.0)]),
        );
        let lines =
            crate::ring::candidate_log_wiring_tests::lines_through_sentinel(&recorder, &path);
        let consults: Vec<&serde_json::Value> = lines
            .iter()
            .filter(|line| line["reason"] == "terminal_consult")
            .collect();
        assert_eq!(consults.len(), 1, "{lines:?}");
        assert_eq!(consults[0]["op"], "GET");
        assert_eq!(
            consults[0]["selected"],
            serde_json::json!([crate::router::dataset::peer_hash(&host)])
        );
    }

    /// #6636: `drive_relay_get_inner` records `!was_hosted` forwarded GET
    /// outcomes (Found and NotFound) into the bounded observation buckets so
    /// the alternative-retrievability estimator `P_alt(d)` can learn from real
    /// forwarded GET outcomes.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_get_records_forwarded_get_observations_for_unhosted_contracts() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-relay-fwd-obs", 3).await;
        let upstream = peers[0].clone();
        let found_id = ContractInstanceId::new([0x51; 32]);
        let missing_id = ContractInstanceId::new([0x52; 32]);

        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _target| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                let answer = match msg {
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Request { instance_id, .. }))
                        if *instance_id == found_id =>
                    {
                        Answer::Reply(found_with_code(msg, found_id))
                    }
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Request { instance_id, .. })) => {
                        Answer::Reply(not_found(msg, *instance_id))
                    }
                    _ => Answer::DropWaiter,
                };
                Step { hop: None, answer }
            },
        );

        let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
        for id in [found_id, missing_id] {
            let incoming_tx = tx_without_bloom_false_positive(&op_manager, addr(&upstream));
            let res = drive_relay_get_inner(
                &op_manager,
                &conn_manager,
                incoming_tx,
                id,
                3,
                addr(&upstream),
                false,
                VisitedPeers::new(&incoming_tx),
                false,
                false,
            )
            .await;
            assert!(res.is_ok(), "{res:?}");
        }

        let snap = op_manager.ring.hosting_observation_snapshot();
        let total_found: u64 = snap
            .unhosted_forwarded_get_buckets
            .iter()
            .map(|b| b.found)
            .sum();
        let total_not_found: u64 = snap
            .unhosted_forwarded_get_buckets
            .iter()
            .map(|b| b.not_found)
            .sum();
        assert_eq!(total_found, 1, "one forwarded Found must be recorded");
        assert_eq!(
            total_not_found, 1,
            "one forwarded NotFound must be recorded"
        );
    }

    /// `entries` sorted by peer address, for assertions about which peers got
    /// which label regardless of the order they were recorded in.
    fn by_peer<T>(mut entries: Vec<(Option<SocketAddr>, T)>) -> Vec<(Option<SocketAddr>, T)> {
        entries.sort_by_key(|a| a.0);
        entries
    }

    /// #5657 item 2: the peer_health inputs that existed before #5657 still
    /// drive health-based eviction. Every client GET's first attempt gets a
    /// header whose stream never arrives from its `current_target` (the peer
    /// the loopback relay also forwards to), then NotFounds exhaust it: each
    /// GET must feed peer_health exactly main's two failures (the advancing
    /// stream failure and the final failed delivery), and the repeated failures
    /// must make a peer evictable.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stream_failures_still_make_a_hop_evictable() {
        const GETS: u8 = 30;
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-evict", 5).await;
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let view = op_manager.clone();
        let stream_id = StreamId::next();
        let all_peers = peers.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            {
                let mut seen = std::collections::HashSet::new();
                move |i, msg, _| {
                    let NetMessage::V1(NetMessageV1::Get(GetMsg::Request { instance_id, .. })) =
                        msg
                    else {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    };
                    if seen.insert(*instance_id) {
                        // The driver's first pick, evaluated now, exactly as
                        // `drive_client_get_inner` just evaluated it.
                        let first = view
                            .ring
                            .k_closest_potentially_hosting(
                                crate::router::dataset::DecisionLog::Unlogged,
                                instance_id,
                                [own].as_slice(),
                                1,
                            )
                            .into_iter()
                            .next()
                            .expect("a candidate");
                        Step {
                            hop: Some(first),
                            answer: Answer::Reply(streaming_header(
                                msg,
                                *instance_id,
                                stream_id,
                                64,
                            )),
                        }
                    } else {
                        Step {
                            hop: Some(all_peers[i % all_peers.len()].clone()),
                            answer: Answer::Reply(not_found(msg, *instance_id)),
                        }
                    }
                }
            },
        );
        for b in 0..GETS {
            let instance_id = ContractInstanceId::new([100 + b; 32]);
            assembly_fault_injection::inject_failures(key_for(instance_id), 1);
            let _ = drive_client_get_inner(
                &op_manager,
                Transaction::new::<GetMsg>(),
                instance_id,
                false,
                false,
                false,
            )
            .await
            .expect("driver returns an outcome");
        }
        let failures: u64 = peers
            .iter()
            .map(|p| health_inputs(&op_manager, p).0.1)
            .sum();
        assert_eq!(
            failures,
            2 * u64::from(GETS),
            "each GET feeds peer_health main's stream failure and final failure"
        );
        let unhealthy = op_manager
            .ring
            .connection_manager
            .peer_health
            .lock()
            // A floor of 0 asserts the eviction CRITERION; the real floor caps
            // the list at the connections above the minimum.
            .unhealthy_peers(0, op_manager.ring.connection_manager.connection_count());
        assert!(
            !unhealthy.is_empty(),
            "repeated failures must make a peer evictable"
        );
    }

    /// #5657 item 2: a client GET whose delivery fails (a Found arrived but
    /// the local store has no state to return) keeps its pre-#5657
    /// peer_health input against `current_target`, while the ROUTER gets no
    /// label for it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn failed_delivery_keeps_its_peer_health_input_without_a_router_label() {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-failed-delivery", 3).await;
        let instance_id = ContractInstanceId::new([62u8; 32]);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let initial = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .unwrap();
        let hop = peers
            .iter()
            .find(|p| addr(p) != addr(&initial))
            .unwrap()
            .clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                Step {
                    hop: Some(hop.clone()),
                    answer: Answer::Reply(found(msg, instance_id)),
                }
            },
        );
        let before = op_manager
            .ring
            .connection_manager
            .peer_health
            .lock()
            .counts(&addr(&initial))
            .unwrap();
        let outcome = drive_client_get_inner(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            false,
            false,
        )
        .await
        .expect("driver returns an outcome");
        assert!(
            matches!(outcome, DriverOutcome::Publish(Err(_))),
            "the store stub holds no state, so delivery fails"
        );
        let after = op_manager
            .ring
            .connection_manager
            .peer_health
            .lock()
            .counts(&addr(&initial))
            .unwrap();
        assert_eq!(
            after.1,
            before.1 + 1,
            "a failed delivery is a peer_health failure against current_target"
        );
        assert!(
            failure_window(&op_manager).is_empty(),
            "but not a router label: {:?}",
            failure_window(&op_manager)
        );
        assert_eq!(
            route_log("get-failed-delivery"),
            vec![(initial.socket_addr(), true)],
            "the GET route_failure telemetry is emitted exactly as before #5657"
        );
    }

    /// #5657 item 3: only a REMOTE reply proves the contract exists. A NotFound
    /// followed by a terminal the loopback relay produced from this node's own
    /// copy (no recorded hop: an inline Found or a local completion) labels
    /// nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_terminal_after_not_found_is_not_proof() {
        for (label, local_terminal_is_found) in
            [("get-local-found", true), ("get-local-completion", false)]
        {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([60u8; 32]);
            let hop = peers[2].clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| match i {
                    0 => Step {
                        hop: Some(hop.clone()),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    },
                    _ => Step {
                        hop: None,
                        answer: Answer::Reply(if local_terminal_is_found {
                            found(msg, instance_id)
                        } else {
                            // The loopback Request echo is a local completion.
                            msg.clone()
                        }),
                    },
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
            let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
            assert!(matches!(outcome, RetryLoopOutcome::Done(_)), "{label}");
            drop(driver);
            assert!(
                failure_window(&op_manager).is_empty(),
                "{label}: a local terminal proves nothing: {:?}",
                failure_window(&op_manager)
            );
        }
    }

    /// A NotFound is labelled only with existence proof from the same
    /// operation: with proof the NotFound hop is labelled, and the same script
    /// with a reply that is not existence proof labels nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn not_found_is_trained_only_with_existence_proof() {
        for (label, proof) in [("get-proof", true), ("get-no-proof", false)] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = coded_id();
            let (nf_hop, found_hop) = (peers[2].clone(), peers[1].clone());
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| match i {
                    0 => Step {
                        hop: Some(nf_hop.clone()),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    },
                    _ => Step {
                        hop: Some(found_hop.clone()),
                        answer: Answer::Reply(if proof {
                            found_with_code(msg, instance_id)
                        } else {
                            // Accepted (it names the requested contract) but
                            // not proof: it carries no contract code, so this
                            // node cannot store it.
                            found(msg, instance_id)
                        }),
                    },
                },
            );
            let _outcome = drive_client_get_inner(
                &op_manager,
                Transaction::new::<GetMsg>(),
                instance_id,
                false,
                false,
                false,
            )
            .await;
            let expected = if proof { vec![addr(&peers[2])] } else { vec![] };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// Relay side: the greedy hop's NotFound is settled as a failure only by
    /// existence proof from a consulted reply.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_not_found_is_trained_only_with_existence_proof() {
        for (label, proof) in [("get-relay-proof", true), ("get-relay-no-proof", false)] {
            let (op_manager, rx, _store, upstream, greedy, host, _guards) =
                relay_fixture(label, true).await;
            let instance_id = coded_id();
            let non_proof = ContractInstanceId::new([54u8; 32]);
            let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    let answer = if !is_request(msg) {
                        Answer::DropWaiter
                    } else if target == Some(greedy_addr) {
                        Answer::Reply(not_found(msg, instance_id))
                    } else if target == Some(host_addr) {
                        Answer::Reply(if proof {
                            found_with_code(msg, instance_id)
                        } else {
                            found_with_code_in_envelope(msg, instance_id, non_proof)
                        })
                    } else {
                        Answer::Never
                    };
                    Step { hop: None, answer }
                },
            );
            run_relay(&op_manager, &upstream).await;
            let expected = if proof { vec![greedy_addr] } else { vec![] };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// A reply naming another contract is a failure for the peer that sent it
    /// (`WrongReply`), and it does not settle an earlier NotFound: that hop
    /// stays untrained because the wrong-key reply is not existence proof.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn wrong_key_reply_labels_its_sender_and_is_not_existence_proof() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-wrong-key", 3).await;
        let instance_id = coded_id();
        let other = ContractInstanceId::new([64u8; 32]);
        let (nf_hop, wrong_hop) = (peers[2].clone(), peers[1].clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| match i {
                0 => Step {
                    hop: Some(nf_hop.clone()),
                    answer: Answer::Reply(not_found(msg, instance_id)),
                },
                _ => Step {
                    hop: Some(wrong_hop.clone()),
                    // The envelope names the requested contract; the key does not.
                    answer: Answer::Reply(found_with_code_in_envelope(msg, other, instance_id)),
                },
            },
        );
        let _outcome = drive_client_get_inner(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            false,
            false,
        )
        .await;
        assert_eq!(failed_addrs(&op_manager), vec![addr(&peers[1])]);
    }

    /// Relay side of the same: the host that answered for another contract is
    /// a failure, the greedy hop's NotFound stays untrained.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_wrong_key_reply_labels_its_sender_and_is_not_existence_proof() {
        let (op_manager, rx, _store, upstream, greedy, host, _guards) =
            relay_fixture("get-relay-wrong-key", true).await;
        let instance_id = coded_id();
        let other = ContractInstanceId::new([54u8; 32]);
        let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, target| {
                let answer = if !is_request(msg) {
                    Answer::DropWaiter
                } else if target == Some(greedy_addr) {
                    Answer::Reply(not_found(msg, instance_id))
                } else if target == Some(host_addr) {
                    Answer::Reply(found_with_code_in_envelope(msg, other, instance_id))
                } else {
                    Answer::Never
                };
                Step { hop: None, answer }
            },
        );
        run_relay(&op_manager, &upstream).await;
        assert_eq!(failed_addrs(&op_manager), vec![host_addr]);
    }

    /// Existence proof requires state this node stored (#5657): a NotFound
    /// hop is labelled only once this node stored a later reply's state.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn not_found_is_trained_only_after_a_store() {
        for (label, with_code, rejected, proof) in [
            ("get-stored", true, false, true),
            ("get-store-refused", true, true, false),
            ("get-no-code", false, false, false),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            if rejected {
                reject_stores(label);
            }
            let instance_id = coded_id();
            let (nf_hop, found_hop) = (peers[2].clone(), peers[1].clone());
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| {
                    if !is_request(msg) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    if i == 0 {
                        Step {
                            hop: Some(nf_hop.clone()),
                            answer: Answer::Reply(not_found(msg, instance_id)),
                        }
                    } else {
                        Step {
                            hop: Some(found_hop.clone()),
                            answer: Answer::Reply(if with_code {
                                found_with_code(msg, instance_id)
                            } else {
                                found(msg, instance_id)
                            }),
                        }
                    }
                },
            );
            let _outcome = drive_client_get_inner(
                &op_manager,
                Transaction::new::<GetMsg>(),
                instance_id,
                false,
                false,
                false,
            )
            .await;
            let expected = if proof { vec![addr(&peers[2])] } else { vec![] };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// Relay side of the same rule: the greedy hop's NotFound is settled as a
    /// failure only once this node stored the consulted host's state.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_not_found_is_trained_only_after_a_store() {
        for (label, rejected) in [
            ("get-relay-stored", false),
            ("get-relay-store-refused", true),
        ] {
            let (op_manager, rx, _store, upstream, greedy, host, _guards) =
                relay_fixture(label, true).await;
            if rejected {
                reject_stores(label);
            }
            let instance_id = coded_id();
            let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    let answer = if !is_request(msg) {
                        Answer::DropWaiter
                    } else if target == Some(greedy_addr) {
                        Answer::Reply(not_found(msg, instance_id))
                    } else if target == Some(host_addr) {
                        Answer::Reply(found_with_code(msg, instance_id))
                    } else {
                        Answer::Never
                    };
                    Step { hop: None, answer }
                },
            );
            run_relay(&op_manager, &upstream).await;
            let expected = if rejected { vec![] } else { vec![greedy_addr] };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// A rejected reply for a contract this node already hosts must not be read
    /// as proof the contract exists at the peer that answered: the only copy
    /// behind the `true` is this node's own older one (operations.md, existence
    /// proofs). Driven through the client driver.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_rejected_reply_for_a_held_contract_is_no_existence_proof() {
        let label = "get-held-rejected";
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        let instance_id = coded_id();
        let held_key = key_for(instance_id);
        *store.lock() = Some((held_key, WrappedState::new(vec![8; 4])));
        op_manager.ring.host_contract(
            held_key,
            4,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        reject_stores(label);
        let (nf_hop, found_hop) = (peers[2].clone(), peers[1].clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                if i == 0 {
                    Step {
                        hop: Some(nf_hop.clone()),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                } else {
                    Step {
                        hop: Some(found_hop.clone()),
                        answer: Answer::Reply(found_with_code(msg, instance_id)),
                    }
                }
            },
        );
        let _outcome = drive_client_get_inner(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            false,
            false,
        )
        .await;
        assert_eq!(failed_addrs(&op_manager), Vec::<SocketAddr>::new());
    }

    /// A timeout is blamed on the recorded hop only if the hop had a meaningful
    /// share of the attempt (#5657): forwarded to early, it is labelled;
    /// forwarded to just before the deadline (an overloaded originator), not.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_hop_is_not_blamed_for_the_attempt_timeout() {
        let budget = crate::config::OPERATION_TTL;
        for (label, delay, blamed) in [
            ("get-hop-early", std::time::Duration::from_secs(1), true),
            (
                "get-hop-late",
                budget - std::time::Duration::from_secs(1),
                false,
            ),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([67u8; 32]);
            let late_hop = peers[1].clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| {
                    if i == 0 {
                        Step {
                            hop: None,
                            answer: Answer::NeverWithHopAfter(delay, late_hop.clone()),
                        }
                    } else {
                        Step {
                            hop: None,
                            answer: Answer::Reply(not_found(msg, instance_id)),
                        }
                    }
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
            let _outcome = run(&op_manager, client_tx, &mut driver).await;
            drop(driver);
            let expected = if blamed {
                vec![addr(&peers[1])]
            } else {
                vec![]
            };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// The one stream-failure classification (#5657), exhaustively: every
    /// assembly failure and a claim timeout are attributed to the peer; a
    /// claim waiter dropped on this node and a claim another task owns are not.
    #[test]
    fn stream_failure_classification() {
        use crate::operations::orphan_streams::OrphanStreamError as Claim;
        for (failure, peer_caused) in [
            (StreamFailure::Claim(Claim::Timeout), true),
            (StreamFailure::Claim(Claim::Refused), true),
            (StreamFailure::Claim(Claim::Disconnected), true),
            (StreamFailure::Claim(Claim::WaiterCancelled), false),
            (StreamFailure::Claim(Claim::AlreadyClaimed), false),
            (StreamFailure::Assembly(StreamError::Cancelled), true),
            (StreamFailure::Assembly(StreamError::NotFound), true),
            (
                StreamFailure::Assembly(StreamError::InactivityTimeout),
                true,
            ),
            (
                StreamFailure::Assembly(StreamError::InvalidFragment {
                    message: "bad".into(),
                }),
                true,
            ),
        ] {
            assert_eq!(
                stream_failure_is_peer_caused(&failure),
                peer_caused,
                "{failure:?}"
            );
            assert_eq!(
                AssemblyFailure::from_failure(&failure, None, None).peer_caused,
                peer_caused,
                "{failure:?}: the constructor applies the classification"
            );
        }
    }

    /// Driver level: a failed stream is labelled against its hop exactly when
    /// the shared classification attributes it to the peer. The injected
    /// failures go through the production classification.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stream_failure_labels_follow_the_shared_classification() {
        use crate::operations::orphan_streams::OrphanStreamError as Claim;
        for (label, seed, failure, blamed) in [
            (
                "get-stream-claim-timeout",
                68u8,
                StreamFailure::Claim(Claim::Timeout),
                true,
            ),
            (
                "get-stream-waiter-dropped",
                69u8,
                StreamFailure::Claim(Claim::WaiterCancelled),
                false,
            ),
            (
                "get-stream-cancelled",
                74u8,
                StreamFailure::Assembly(StreamError::Cancelled),
                true,
            ),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([seed; 32]);
            assembly_fault_injection::inject_stream_failures(key_for(instance_id), 1, failure);
            let header_hop = peers[0].clone();
            let stream_id = StreamId::next();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| {
                    if i == 0 {
                        Step {
                            hop: Some(header_hop.clone()),
                            answer: Answer::Reply(streaming_header(
                                msg,
                                instance_id,
                                stream_id,
                                64,
                            )),
                        }
                    } else {
                        Step {
                            hop: None,
                            answer: Answer::Reply(not_found(msg, instance_id)),
                        }
                    }
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            // The stream is claimed from `current_target`, which is the
            // header's hop here, so only the classification decides the label.
            let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
            let _outcome = run(&op_manager, client_tx, &mut driver).await;
            drop(driver);
            let expected = if blamed {
                vec![addr(&peers[0])]
            } else {
                vec![]
            };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// A real stream cancelled mid-transfer (no injection): the claim succeeds,
    /// assembly reports the cancellation, and the hop is labelled.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn cancelled_stream_is_labelled_against_its_hop() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("get-stream-really-cancelled", 3).await;
        let instance_id = ContractInstanceId::new([75u8; 32]);
        let stream_id = StreamId::next();
        let handle =
            crate::transport::peer_connection::streaming::StreamHandle::new(stream_id, 4096);
        handle.cancel();
        op_manager.orphan_stream_registry().register_test_orphan(
            addr(&peers[0]),
            stream_id,
            handle,
        );
        let header_hop = peers[0].clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                if i == 0 {
                    Step {
                        hop: Some(header_hop.clone()),
                        answer: Answer::Reply(streaming_header(msg, instance_id, stream_id, 4096)),
                    }
                } else {
                    Step {
                        hop: None,
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
        let _outcome = run(&op_manager, client_tx, &mut driver).await;
        drop(driver);
        assert_eq!(failed_addrs(&op_manager), vec![addr(&peers[0])]);
    }

    /// Existence proof from a streamed reply requires state this node stored
    /// (#5657): the NotFound hop is labelled only when the assembled stream's
    /// state is stored.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn not_found_is_trained_only_after_a_streamed_store() {
        for (label, refused) in [
            ("get-stream-stored", false),
            ("get-stream-store-refused", true),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            if refused {
                reject_stores(label);
            }
            let instance_id = coded_id();
            let stream_id = StreamId::next();
            // The stream is claimed from the driver's `current_target` after
            // its advance; offer it from every peer so the pick does not matter.
            for peer in &peers {
                register_stream(&op_manager, addr(peer), stream_id, instance_id);
            }
            let (nf_hop, header_hop) = (peers[2].clone(), peers[1].clone());
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| {
                    if !is_request(msg) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    if i == 0 {
                        Step {
                            hop: Some(nf_hop.clone()),
                            answer: Answer::Reply(not_found(msg, instance_id)),
                        }
                    } else {
                        Step {
                            hop: Some(header_hop.clone()),
                            answer: Answer::Reply(streaming_header_with_code(
                                msg,
                                instance_id,
                                stream_id,
                            )),
                        }
                    }
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
            let (outcome, assembly) = run(&op_manager, client_tx, &mut driver).await;
            drop(driver);
            assert!(
                matches!(outcome, RetryLoopOutcome::Done(Terminal::Streaming { .. }))
                    && assembly.error.is_none(),
                "{label}: the stream assembles either way: {:?}",
                assembly.error
            );
            let expected = if refused {
                vec![]
            } else {
                vec![addr(&peers[2])]
            };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// Relay side: the greedy hop's NotFound is settled by a consulted host's
    /// streamed reply only when the relay stores the assembled state.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_not_found_is_trained_only_after_a_streamed_store() {
        for (label, refused) in [
            ("get-relay-stream-stored", false),
            ("get-relay-stream-store-refused", true),
        ] {
            let (op_manager, rx, _store, upstream, greedy, host, _guards) =
                relay_fixture(label, true).await;
            if refused {
                reject_stores(label);
            }
            let instance_id = coded_id();
            let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
            let stream_id = StreamId::next();
            register_stream(&op_manager, host_addr, stream_id, instance_id);
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    let answer = if !is_request(msg) {
                        Answer::DropWaiter
                    } else if target == Some(greedy_addr) {
                        Answer::Reply(not_found(msg, instance_id))
                    } else if target == Some(host_addr) {
                        Answer::Reply(streaming_header_with_code(msg, instance_id, stream_id))
                    } else {
                        Answer::Never
                    };
                    Step { hop: None, answer }
                },
            );
            run_relay(&op_manager, &upstream).await;
            let expected = if refused {
                vec![(Some(host_addr), 0.0)]
            } else {
                vec![(Some(greedy_addr), 1.0), (Some(host_addr), 0.0)]
            };
            assert_eq!(
                by_peer(failure_window(&op_manager)),
                by_peer(expected),
                "{label}"
            );
        }
    }

    /// A streamed reply whose header names the requested contract but whose
    /// payload names another one: the relay labels the sender `WrongReply`
    /// (never credits it), caches nothing, and the greedy hop's NotFound stays
    /// untrained.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_streamed_payload_for_another_key_is_not_credited() {
        let label = "get-relay-stream-wrong-payload";
        let (op_manager, rx, store, upstream, greedy, host, _guards) =
            relay_fixture(label, true).await;
        let instance_id = coded_id();
        let other = ContractInstanceId::new([55u8; 32]);
        let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
        let stream_id = StreamId::next();
        register_stream_keyed(&op_manager, host_addr, stream_id, instance_id, other);
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, target| {
                let answer = if !is_request(msg) {
                    Answer::DropWaiter
                } else if target == Some(greedy_addr) {
                    Answer::Reply(not_found(msg, instance_id))
                } else if target == Some(host_addr) {
                    Answer::Reply(streaming_header_with_code(msg, instance_id, stream_id))
                } else {
                    Answer::Never
                };
                Step { hop: None, answer }
            },
        );
        run_relay(&op_manager, &upstream).await;
        assert_eq!(
            by_peer(failure_window(&op_manager)),
            by_peer(vec![(Some(host_addr), 1.0)]),
            "the host is a failure and the greedy NotFound stays untrained"
        );
        assert_eq!(
            op_manager
                .ring
                .wrong_reply_route_failure_count(crate::node::network_status::OpType::Get),
            1
        );
        assert!(
            store.lock().is_none(),
            "nothing is cached under the payload's key"
        );
    }

    /// A legacy streamed reply whose bytes do not decode: the relay labels the
    /// sender `WrongReply` (#6606 extended the label to this case) and caches
    /// nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_streamed_undecodable_payload_is_labelled_wrong_reply() {
        let label = "get-relay-stream-undecodable";
        let (op_manager, rx, store, upstream, greedy, host, _guards) =
            relay_fixture(label, true).await;
        let instance_id = coded_id();
        let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
        let stream_id = StreamId::next();
        let garbage = vec![0xFFu8; 512];
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            stream_id,
            garbage.len() as u64,
        );
        handle
            .push_fragment(1, bytes::Bytes::from(garbage))
            .expect("the fragment is accepted");
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(host_addr, stream_id, handle);
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, target| {
                let answer = if !is_request(msg) {
                    Answer::DropWaiter
                } else if target == Some(greedy_addr) {
                    Answer::Reply(not_found(msg, instance_id))
                } else if target == Some(host_addr) {
                    Answer::Reply(streaming_header_with_code(msg, instance_id, stream_id))
                } else {
                    Answer::Never
                };
                Step { hop: None, answer }
            },
        );
        run_relay(&op_manager, &upstream).await;
        assert_eq!(
            op_manager
                .ring
                .wrong_reply_route_failure_count(crate::node::network_status::OpType::Get),
            1,
            "the sender of an undecodable body is labelled WrongReply"
        );
        assert!(store.lock().is_none(), "nothing is cached");
    }

    /// A remote reply whose state equals the copy this node already holds is
    /// existence proof too, contract code or not (#5657).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn reply_equal_to_the_held_copy_is_existence_proof() {
        let label = "get-held-copy";
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        let instance_id = ContractInstanceId::new([72u8; 32]);
        // The reply's exact state; `found` carries no contract code.
        *store.lock() = Some((key_for(instance_id), WrappedState::new(vec![1, 2, 3])));
        let (nf_hop, found_hop) = (peers[2].clone(), peers[1].clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                if i == 0 {
                    Step {
                        hop: Some(nf_hop.clone()),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                } else {
                    Step {
                        hop: Some(found_hop.clone()),
                        answer: Answer::Reply(found(msg, instance_id)),
                    }
                }
            },
        );
        let _outcome = drive_client_get_inner(
            &op_manager,
            Transaction::new::<GetMsg>(),
            instance_id,
            false,
            false,
            false,
        )
        .await;
        assert_eq!(failed_addrs(&op_manager), vec![addr(&peers[2])]);
    }

    /// The originator-loopback relay stamps its hop once the dispatch has
    /// returned (#5657): a dispatch held up on a full event-loop channel does
    /// not count as the hop's share of the attempt.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn loopback_hop_is_stamped_after_its_dispatch() {
        use crate::operations::route_attempt::{
            driver_test_support::op_manager_with_peers_and_store_on, hop_had_budget_share,
        };
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store_on("get-slow-dispatch", 3, Some(1)).await;
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let start = tokio::time::Instant::now();
        let tx = Transaction::new::<GetMsg>();
        let instance_id = ContractInstanceId::new([73u8; 32]);
        let slot = op_manager.attempt_hop_registry().register(tx);
        // Fill the one-slot channel (unless the ring's own traffic already
        // did), so the relay's dispatch has to wait for it to drain.
        let filler_tx = Transaction::new::<GetMsg>();
        let filler = NetMessage::from(GetMsg::Request {
            id: filler_tx,
            instance_id,
            fetch_contract: false,
            htl: 1,
            visited: VisitedPeers::new(&filler_tx),
            subscribe: false,
        });
        let mut filler_ctx = op_manager.op_ctx(filler_tx);
        let _filled = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            filler_ctx.send_fire_and_forget(own, filler),
        )
        .await;
        let relay_manager = op_manager.clone();
        let relay = tokio::spawn(async move {
            let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
            drive_relay_get_inner(
                &relay_manager,
                &conn_manager,
                tx,
                instance_id,
                3,
                own,
                true,
                VisitedPeers::new(&tx),
                false,
                false,
            )
            .await
        });
        // The dispatch waits 40 s for the channel.
        tokio::time::sleep(std::time::Duration::from_secs(40)).await;
        let (_, dispatched) = slot
            .hop_record()
            .expect("the hop is recorded before the dispatch");
        assert!(
            dispatched.is_none(),
            "while the local dispatch is blocked the hop has no dispatch time"
        );
        assert!(
            !hop_had_budget_share(start, dispatched, start + crate::config::OPERATION_TTL),
            "a timeout during the stall blames nobody"
        );
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply, _, _)) = rx.recv().await {
                held.push(reply);
            }
        });
        relay
            .await
            .expect("relay task")
            .expect("the loopback dispatch succeeds");
        let (_, dispatched) = slot.hop_record().expect("the hop is still recorded");
        let dispatched = dispatched.expect("the returned dispatch stamps the hop");
        assert!(
            dispatched >= start + std::time::Duration::from_secs(40),
            "the hop must be stamped when its dispatch returned, not before it waited"
        );
        assert!(
            !hop_had_budget_share(
                start,
                Some(dispatched),
                start + crate::config::OPERATION_TTL
            ),
            "a hop reached 40 s into a 60 s attempt did not have half of it"
        );
    }

    /// An attempt whose loopback relay's local dispatch had not returned when
    /// it timed out blames nobody (#5657); the same timeout after a returned
    /// dispatch blames the hop.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn timeout_while_the_dispatch_is_blocked_blames_nobody() {
        for (label, dispatched) in [
            ("get-dispatch-returned", true),
            ("get-dispatch-blocked", false),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([78u8; 32]);
            let hop = peers[1].clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| {
                    if i > 0 {
                        return Step {
                            hop: None,
                            answer: Answer::Reply(not_found(msg, instance_id)),
                        };
                    }
                    if dispatched {
                        Step {
                            hop: Some(hop.clone()),
                            answer: Answer::Never,
                        }
                    } else {
                        Step {
                            hop: None,
                            answer: Answer::NeverDispatched(hop.clone()),
                        }
                    }
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
            let _outcome = run(&op_manager, client_tx, &mut driver).await;
            drop(driver);
            let expected = if dispatched {
                vec![addr(&peers[1])]
            } else {
                vec![]
            };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// The relay's claim arm uses the shared classification (#5657): a claim
    /// that times out labels the consulted host; a claim whose waiter this
    /// node dropped labels nobody.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_claim_failures_follow_the_shared_classification() {
        for (label, drop_waiter, blamed) in [
            ("get-relay-claim-timeout", false, true),
            ("get-relay-claim-waiter-dropped", true, false),
        ] {
            let (op_manager, rx, _store, upstream, greedy, host, _guards) =
                relay_fixture(label, true).await;
            let instance_id = coded_id();
            let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
            let stream_id = StreamId::next();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    let answer = if !is_request(msg) {
                        Answer::DropWaiter
                    } else if target == Some(greedy_addr) {
                        Answer::Reply(not_found(msg, instance_id))
                    } else if target == Some(host_addr) {
                        // A header whose stream never arrives.
                        Answer::Reply(streaming_header(msg, instance_id, stream_id, 64))
                    } else {
                        Answer::Never
                    };
                    Step { hop: None, answer }
                },
            );
            let relay_manager = op_manager.clone();
            let relay = tokio::spawn(async move { run_relay(&relay_manager, &upstream).await });
            if drop_waiter {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                assert_eq!(
                    op_manager.orphan_stream_registry().waiter_count(),
                    1,
                    "{label}: the relay is waiting on its claim"
                );
                op_manager.orphan_stream_registry().drop_waiters();
            }
            relay.await.expect("relay task");
            let expected = if blamed { vec![host_addr] } else { vec![] };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// Relay scenario shared by the relay tests: the relay's greedy candidate
    /// and, when `advertise_host`, an advertised host it can consult.
    async fn relay_fixture(
        label: &str,
        advertise_host: bool,
    ) -> (
        Arc<OpManager>,
        tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        crate::operations::route_attempt::driver_test_support::LocalStore,
        PeerKeyLocation,
        PeerKeyLocation,
        PeerKeyLocation,
        Box<dyn std::any::Any>,
    ) {
        let (op_manager, rx, peers, guards, store) =
            op_manager_with_peers_and_store(label, 4).await;
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let upstream = peers[0].clone();
        let instance_id = coded_id();
        let greedy = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own, addr(&upstream)].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .expect("a greedy candidate");
        let host = peers[1..]
            .iter()
            .find(|p| addr(p) != addr(&greedy))
            .unwrap()
            .clone();
        if advertise_host {
            op_manager.neighbor_hosting.handle_message(
                host.pub_key(),
                crate::message::NeighborHostingMessage::HostingAnnounce {
                    added: vec![instance_id],
                    removed: vec![],
                    is_response: true,
                },
            );
        }
        (op_manager, rx, store, upstream, greedy, host, guards)
    }

    /// The ring connections a relay at `upstream_addr` may pick among.
    fn relay_candidates(op_manager: &OpManager, upstream_addr: SocketAddr) -> Vec<SocketAddr> {
        let own = op_manager.ring.connection_manager.get_own_addr();
        op_manager
            .ring
            .connection_manager
            .get_connections_by_location()
            .values()
            .flatten()
            .filter_map(|conn| conn.location.socket_addr())
            .filter(|a| *a != upstream_addr && Some(*a) != own)
            .collect()
    }

    /// True if `tx`'s visited bloom would make the relay skip a candidate it
    /// should be able to pick: either right after marking its own and the
    /// upstream address, or after one candidate has also been marked (the
    /// greedy peer answered NotFound or failed, so the relay moves to the
    /// next one, e.g. the advertised-host consult).
    fn bloom_skips_a_candidate(
        tx: &Transaction,
        own: Option<SocketAddr>,
        upstream_addr: SocketAddr,
        candidates: &[SocketAddr],
    ) -> bool {
        let mut base = VisitedPeers::new(tx);
        if let Some(own) = own {
            base.mark_visited(own);
        }
        base.mark_visited(upstream_addr);
        if candidates.iter().any(|a| base.probably_visited(*a)) {
            return true;
        }
        candidates.iter().any(|failed| {
            let mut after = base.clone();
            after.mark_visited(*failed);
            candidates
                .iter()
                .any(|other| other != failed && after.probably_visited(*other))
        })
    }

    /// A GET transaction whose visited bloom does not skip any ring
    /// connection by false positive, neither after the relay marks its own and
    /// `upstream_addr` nor after one further candidate is marked. The bloom's
    /// hash keys come from the transaction id, so with a random id an
    /// occasional draw makes `probably_visited` a false positive for a
    /// candidate the test expects the relay to pick (or pick next); the relay
    /// then routes elsewhere and the test's scripted replies never run (CI run
    /// 40224533131). A 2M-draw probe saw a false positive on one of two
    /// candidates in about 1 draw in 12,000; that is a single measurement, not
    /// an established rate. With false positives excluded for these paths, the
    /// relay's selection in these tests is deterministic.
    pub(super) fn tx_without_bloom_false_positive(
        op_manager: &OpManager,
        upstream_addr: SocketAddr,
    ) -> Transaction {
        let own = op_manager.ring.connection_manager.get_own_addr();
        let candidates = relay_candidates(op_manager, upstream_addr);
        loop {
            let tx = Transaction::new::<GetMsg>();
            if !bloom_skips_a_candidate(&tx, own, upstream_addr, &candidates) {
                return tx;
            }
        }
    }

    /// The helper rejects a transaction that is clean after the first hop but
    /// whose bloom, once one candidate is marked, false-positives on another.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn bloom_helper_rejects_a_second_hop_false_positive() {
        let (op_manager, _rx, _store, upstream, _greedy, _host, _guards) =
            relay_fixture("get-relay-bloom-helper", true).await;
        let own = op_manager.ring.connection_manager.get_own_addr();
        let up = addr(&upstream);
        let candidates = relay_candidates(&op_manager, up);
        let first_hop_clean = |tx: &Transaction| {
            let mut base = VisitedPeers::new(tx);
            if let Some(own) = own {
                base.mark_visited(own);
            }
            base.mark_visited(up);
            !candidates.iter().any(|a| base.probably_visited(*a))
        };
        let mut draws = 0u32;
        let bad = loop {
            draws += 1;
            assert!(draws < 20_000_000, "no second-hop false positive found");
            let tx = Transaction::new::<GetMsg>();
            if first_hop_clean(&tx) && bloom_skips_a_candidate(&tx, own, up, &candidates) {
                break tx;
            }
        };
        assert!(bloom_skips_a_candidate(&bad, own, up, &candidates));
        let good = tx_without_bloom_false_positive(&op_manager, up);
        assert!(!bloom_skips_a_candidate(&good, own, up, &candidates));
    }

    /// Register a stream from `from` whose payload is `state_len` bytes of state
    /// split into transport-sized fragments that landed `gap` apart on the
    /// (paused) clock, and return the stream's total length.
    async fn register_paced_stream(
        op_manager: &OpManager,
        from: SocketAddr,
        stream_id: StreamId,
        instance_id: ContractInstanceId,
        state_len: usize,
        gap: std::time::Duration,
    ) -> u64 {
        let payload = GetStreamingPayload {
            key: key_for(instance_id),
            value: StoreResponse {
                state: Some(WrappedState::new(vec![7u8; state_len])),
                contract: None,
            },
        };
        let bytes = bincode::serialize(&payload).expect("payload encodes");
        let total = bytes.len() as u64;
        let handle =
            crate::transport::peer_connection::streaming::StreamHandle::new(stream_id, total);
        let chunk = crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        let pieces: Vec<bytes::Bytes> = bytes::Bytes::from(bytes)
            .chunks(chunk)
            .map(bytes::Bytes::copy_from_slice)
            .collect();
        for (index, piece) in pieces.into_iter().enumerate() {
            if index > 0 {
                tokio::time::advance(gap).await;
            }
            handle
                .push_fragment(index as u32 + 1, piece)
                .expect("the fragment is accepted");
        }
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(from, stream_id, handle);
        total
    }

    /// #6643, through the real relay path: a multi-fragment stream that arrived
    /// over measurable time yields exactly one timed transfer sample for the
    /// host that sent it, with the stream's size and arrival span; a
    /// single-fragment stream yields none (and keeps its untimed credit).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_credits_a_piped_stream_with_a_timed_sample_for_the_host() {
        use std::time::Duration;
        const GAP: Duration = Duration::from_millis(10);
        for (label, multi) in [
            ("get-relay-timed-sample", true),
            ("get-relay-single-fragment", false),
        ] {
            let (op_manager, rx, _store, upstream, greedy, host, _guards) =
                relay_fixture(label, true).await;
            let instance_id = coded_id();
            let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
            let stream_id = StreamId::next();
            let (total, span) = if multi {
                let total = register_paced_stream(
                    &op_manager,
                    host_addr,
                    stream_id,
                    instance_id,
                    80_000,
                    GAP,
                )
                .await;
                let fragments = total.div_ceil(
                    crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE
                        as u64,
                );
                (total, GAP * (fragments as u32 - 1))
            } else {
                register_stream(&op_manager, host_addr, stream_id, instance_id);
                (64, Duration::ZERO)
            };
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    let answer = if !is_request(msg) {
                        Answer::DropWaiter
                    } else if target == Some(greedy_addr) {
                        Answer::Reply(not_found(msg, instance_id))
                    } else if target == Some(host_addr) {
                        Answer::Reply(streaming_header(msg, instance_id, stream_id, total))
                    } else {
                        Answer::Never
                    };
                    Step { hop: None, answer }
                },
            );
            run_relay(&op_manager, &upstream).await;
            let samples = op_manager.ring.router.read().transfer_samples_for_test();
            if multi {
                assert_eq!(samples.len(), 1, "{label}: {samples:?}");
                let (peer, rate) = samples[0];
                assert_eq!(peer, Some(host_addr), "{label}: credited to the sender");
                let expected = total as f64 / span.as_secs_f64();
                assert!(
                    (rate - expected).abs() < 1e-6 * expected,
                    "{label}: rate {rate} must be {total} bytes over {span:?} ({expected})"
                );
            } else {
                assert!(samples.is_empty(), "{label}: {samples:?}");
                assert!(
                    failure_window(&op_manager).contains(&(Some(host_addr), 0.0)),
                    "{label}: the host is still credited untimed"
                );
            }
        }
    }

    async fn run_relay(op_manager: &Arc<OpManager>, upstream: &PeerKeyLocation) {
        let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
        let incoming_tx = tx_without_bloom_false_positive(op_manager, addr(upstream));
        let result = drive_relay_get_inner(
            op_manager,
            &conn_manager,
            incoming_tx,
            coded_id(),
            3,
            addr(upstream),
            false,
            VisitedPeers::new(&incoming_tx),
            false,
            false,
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
    }

    /// #5657 item 3, relay side: a downstream NotFound followed by the relay
    /// serving its OWN stale copy labels nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_stale_local_copy_after_not_found_is_not_proof() {
        let (op_manager, rx, store, upstream, greedy, _host, _guards) =
            relay_fixture("get-relay-stale", false).await;
        let instance_id = coded_id();
        // A local copy with no local interest: the relay forwards first and
        // falls back to it only after the downstream NotFound.
        *store.lock() = Some((key_for(instance_id), WrappedState::new(vec![9, 9])));
        let greedy_addr = addr(&greedy);
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, target| Step {
                hop: None,
                answer: if is_request(msg) && target == Some(greedy_addr) {
                    Answer::Reply(not_found(msg, instance_id))
                } else {
                    Answer::DropWaiter
                },
            },
        );
        run_relay(&op_manager, &upstream).await;
        assert!(
            failure_window(&op_manager).is_empty(),
            "the relay's own stale copy proves nothing about the downstream \
             NotFound peer: {:?}",
            failure_window(&op_manager)
        );
    }

    /// #5657 item 4: the relay's send-failure arm is gated like the client
    /// path. A local callback drop and a disconnect of some OTHER peer blame
    /// nobody; a disconnect of the hop itself blames it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_send_failure_blames_only_a_disconnect_of_its_hop() {
        for (label, case) in [
            ("get-relay-drop", 0u8),
            ("get-relay-other-disconnect", 1),
            ("get-relay-own-disconnect", 2),
        ] {
            let (op_manager, rx, _store, upstream, greedy, _host, _guards) =
                relay_fixture(label, false).await;
            let greedy_addr = addr(&greedy);
            let greedy_hop = greedy.clone();
            let bystander: SocketAddr = "127.0.0.1:1".parse().unwrap();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    if !is_request(msg) || target != Some(greedy_addr) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    Step {
                        hop: Some(greedy_hop.clone()),
                        answer: match case {
                            0 => Answer::DropWaiter,
                            1 => Answer::PeerDisconnectedFor(bystander),
                            _ => Answer::PeerDisconnectedFor(greedy_addr),
                        },
                    }
                },
            );
            run_relay(&op_manager, &upstream).await;
            let expected = if case == 2 {
                vec![(Some(greedy_addr), 1.0)]
            } else {
                vec![]
            };
            assert_eq!(failure_window(&op_manager), expected, "{label}");
            let expected_sources = if case == 2 {
                vec![(Some(greedy_addr), RouteSource::Relay)]
            } else {
                vec![]
            };
            assert_eq!(
                recorded_sources(&op_manager),
                expected_sources,
                "{label}: a relay's labels are relay observations"
            );
        }
    }

    /// #5657 item 6: `FREENET_ROUTING_LEGACY_LABELS` restores the pre-#5657
    /// relay labels. The same greedy-NotFound-then-consulted-Found scenario
    /// labels the NotFound peer a Failure under the current rules and a
    /// SuccessUntimed under the legacy ones.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_labels_follow_the_legacy_switch() {
        use crate::operations::route_attempt::{LabelMode, force_label_mode};
        for mode in [LabelMode::Current, LabelMode::Legacy] {
            let _mode = force_label_mode(mode);
            let (op_manager, rx, _store, upstream, greedy, host, _guards) =
                relay_fixture(&format!("get-relay-mode-{mode:?}"), true).await;
            let instance_id = coded_id();
            let (greedy_addr, host_addr) = (addr(&greedy), addr(&host));
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, target| {
                    let answer = if !is_request(msg) {
                        Answer::DropWaiter
                    } else if target == Some(greedy_addr) {
                        Answer::Reply(not_found(msg, instance_id))
                    } else if target == Some(host_addr) {
                        Answer::Reply(found_with_code(msg, instance_id))
                    } else {
                        Answer::Never
                    };
                    Step { hop: None, answer }
                },
            );
            run_relay(&op_manager, &upstream).await;
            let greedy_label = match mode {
                LabelMode::Current => 1.0,
                LabelMode::Legacy => 0.0,
            };
            let window = failure_window(&op_manager);
            let expected = vec![(Some(greedy_addr), greedy_label), (Some(host_addr), 0.0)];
            let sources = recorded_sources(&op_manager);
            let expected_sources = vec![
                (Some(greedy_addr), RouteSource::Relay),
                (Some(host_addr), RouteSource::Relay),
            ];
            match mode {
                // Legacy order is main's: the greedy NotFound's SuccessUntimed
                // is recorded when it arrives.
                LabelMode::Legacy => {
                    assert_eq!(window, expected, "{mode:?}");
                    assert_eq!(sources, expected_sources, "{mode:?}");
                }
                // Compared by peer, not order: under the current rules the
                // greedy NotFound is settled only after the host's state is
                // stored.
                LabelMode::Current => {
                    assert_eq!(by_peer(window), by_peer(expected), "{mode:?}");
                    assert_eq!(
                        by_peer(sources),
                        by_peer(expected_sources),
                        "{mode:?}: relay labels are relay observations in both modes"
                    );
                }
            }
        }
    }

    /// #5657 item 6, originator side: under the legacy switch the client GET
    /// labels no attempt and credits its success to `current_target`, exactly
    /// as before #5657; under the current rules the NotFound hop is labelled
    /// and the delivering hop credited.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn client_labels_follow_the_legacy_switch() {
        use crate::operations::route_attempt::{LabelMode, force_label_mode};
        for mode in [LabelMode::Current, LabelMode::Legacy] {
            let _mode = force_label_mode(mode);
            let (op_manager, rx, peers, _guards, store) =
                op_manager_with_peers_and_store(&format!("get-client-mode-{mode:?}"), 4).await;
            let instance_id = ContractInstanceId::new([61u8; 32]);
            *store.lock() = Some((key_for(instance_id), WrappedState::new(vec![1, 2, 3])));
            let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
            let initial = op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &instance_id,
                    [own].as_slice(),
                    1,
                )
                .into_iter()
                .next()
                .unwrap();
            // The driver's own second pick (its `current_target` after one
            // advance). The delivering hop is deliberately a DIFFERENT peer,
            // so crediting `current_target` (legacy) and crediting the hop
            // (current) are distinguishable.
            let second = op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &instance_id,
                    [own, addr(&initial)].as_slice(),
                    1,
                )
                .into_iter()
                .next()
                .unwrap();
            let others: Vec<_> = peers
                .iter()
                .filter(|p| addr(p) != addr(&initial) && addr(p) != addr(&second))
                .cloned()
                .collect();
            let (nf_hop, found_hop) = (others[0].clone(), others[1].clone());
            let (nf_addr, found_addr) = (addr(&nf_hop), addr(&found_hop));
            let second_addr = addr(&second);
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |i, msg, _| {
                    if !is_request(msg) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    if i == 0 {
                        Step {
                            hop: Some(nf_hop.clone()),
                            answer: Answer::Reply(not_found(msg, instance_id)),
                        }
                    } else {
                        Step {
                            hop: Some(found_hop.clone()),
                            answer: Answer::Reply(found(msg, instance_id)),
                        }
                    }
                },
            );
            let outcome = drive_client_get_inner(
                &op_manager,
                Transaction::new::<GetMsg>(),
                instance_id,
                false,
                false,
                false,
            )
            .await
            .expect("driver returns an outcome");
            assert!(matches!(outcome, DriverOutcome::Publish(Ok(_))), "{mode:?}");
            let window = failure_window(&op_manager);
            match mode {
                LabelMode::Current => assert_eq!(
                    window,
                    vec![(Some(nf_addr), 1.0), (Some(found_addr), 0.0)],
                    "{mode:?}"
                ),
                // No attempt label; the success is credited to the driver's
                // own `current_target`, not the hop that delivered.
                LabelMode::Legacy => {
                    assert_eq!(window, vec![(Some(second_addr), 0.0)], "{mode:?}");
                }
            }
        }
    }

    /// Pick an attempt's first hop exactly as the originator-loopback relay
    /// does: `relay_advance_to_next_peer` over the request's own visited bloom
    /// plus this node and the upstream (itself), skipping the first-hop
    /// exclusions the retry loop registered for the attempt. `None` = no
    /// candidate.
    fn loopback_relay_pick(
        op_manager: &OpManager,
        msg: &NetMessage,
    ) -> Option<(PeerKeyLocation, SocketAddr)> {
        let NetMessage::V1(NetMessageV1::Get(GetMsg::Request {
            id,
            instance_id,
            visited,
            ..
        })) = msg
        else {
            panic!("expected a GET request");
        };
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let mut relay_visited = visited.clone().with_transaction(id);
        relay_visited.mark_visited(own);
        let mut tried = vec![own];
        let mut retries = 0;
        let exclusions = op_manager.attempt_hop_registry().first_hop_exclusions(id);
        let pin = op_manager.attempt_hop_registry().first_hop_pin(id);
        relay_advance_to_next_peer(
            op_manager,
            instance_id,
            &mut tried,
            &mut retries,
            &relay_visited,
            &exclusions,
            pin,
        )
    }

    /// Whether the visited bloom of an attempt's request, which the loopback
    /// relay forwards on to later relays, marks `peer`.
    fn request_bloom_marks(msg: &NetMessage, peer: SocketAddr) -> bool {
        let NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, visited, .. })) = msg else {
            panic!("expected a GET request");
        };
        visited.clone().with_transaction(id).probably_visited(peer)
    }

    /// A client driver starting exactly as `drive_client_get_inner` does: its
    /// initial target is the ring's best candidate and `tried` holds this node
    /// and that target.
    fn driver_as_client<'a>(
        op_manager: &'a Arc<OpManager>,
        client_tx: Transaction,
        instance_id: ContractInstanceId,
    ) -> GetRetryDriver<'a> {
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let initial = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .unwrap();
        let mut driver = client_driver(op_manager, client_tx, instance_id, initial);
        driver.tried.insert(0, own);
        driver
    }

    /// Retry diversity: on a non-empty ring, a retry after NotFound reaches a
    /// peer not asked before. Every hop is chosen by the REAL loopback-relay
    /// selection over the request's visited bloom. Before the fix every
    /// retry re-picked the same best candidate.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn retries_after_not_found_reach_distinct_peers() {
        let (op_manager, rx, _peers, _guards) = op_manager_with_peers("get-diversify", 6).await;
        let instance_id = ContractInstanceId::new([70u8; 32]);
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                Step {
                    hop: Some(peer),
                    answer: Answer::Reply(not_found(msg, instance_id)),
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        let hops = hops.lock().clone();
        assert!(hops.len() >= 3, "several attempts: {hops:?}");
        let distinct: std::collections::HashSet<_> = hops.iter().collect();
        assert_eq!(
            distinct.len(),
            hops.len(),
            "every retry after NotFound must reach a new peer: {hops:?}"
        );
    }

    /// A hop that TIMED OUT is not excluded: it may be the only host. The
    /// retry re-picks it and succeeds when it answers.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_timed_out_hop_is_retried_not_excluded() {
        let (op_manager, rx, _peers, _guards) = op_manager_with_peers("get-timeout-retry", 5).await;
        let instance_id = ContractInstanceId::new([71u8; 32]);
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                Step {
                    hop: Some(peer),
                    answer: if i == 0 {
                        Answer::Never
                    } else {
                        Answer::Reply(found(msg, instance_id))
                    },
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Done(_)));
        let hops = hops.lock().clone();
        assert_eq!(hops.len(), 2, "{hops:?}");
        assert_eq!(
            hops[0], hops[1],
            "the stalled peer must stay reachable on the retry: {hops:?}"
        );
    }

    /// A small non-empty ring: each ring peer is asked exactly once, then the
    /// GET exhausts. (Whether the empty-ring gateway fallback could misfire is
    /// not observable here: it is off whenever the ring is non-empty.)
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn small_ring_asks_each_peer_once_then_exhausts() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-small-ring", 2).await;
        let instance_id = ContractInstanceId::new([72u8; 32]);
        let view = op_manager.clone();
        let picks = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = picks.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| match loopback_relay_pick(&view, msg) {
                Some((peer, peer_addr)) => {
                    seen.lock().push(Some(peer_addr));
                    Step {
                        hop: Some(peer),
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                }
                None => {
                    // The relay answers NotFound locally: no hop.
                    seen.lock().push(None);
                    Step {
                        hop: None,
                        answer: Answer::Reply(not_found(msg, instance_id)),
                    }
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        let picks = picks.lock().clone();
        let ring: std::collections::HashSet<_> = peers.iter().map(|p| Some(addr(p))).collect();
        let remote: Vec<_> = picks.iter().filter(|p| p.is_some()).cloned().collect();
        let asked: std::collections::HashSet<_> = remote.iter().cloned().collect();
        assert_eq!(
            remote.len(),
            2,
            "two remote attempts, one per ring peer: {picks:?}"
        );
        assert_eq!(
            asked, ring,
            "each ring peer is asked exactly once: {picks:?}"
        );
        assert!(
            matches!(
                driver.exhaustion_reason,
                Some(crate::tracing::GetExhaustionReason::NoRoutingCandidates)
            ),
            "every ring peer was asked, so the driver exhausts on routing candidates, \
             not on its retry budget"
        );
    }

    /// The REAL originator-loopback relay applies the first-hop exclusions its
    /// retry loop registered: the excluded peer is not the first hop, and the
    /// request it forwards does not carry it in the visited bloom, so relays
    /// further along can still route through it. Without exclusions the same
    /// relay picks that peer, so the exclusion is what moves the hop.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn loopback_relay_exclusions_skip_the_first_hop_and_stay_off_the_forwarded_bloom() {
        for (label, exclude) in [
            ("get-loopback-no-exclusion", false),
            ("get-loopback-exclusion", true),
        ] {
            let (op_manager, mut rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(label, 4).await;
            let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
            let instance_id = ContractInstanceId::new([79u8; 32]);
            let best = op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &instance_id,
                    [own].as_slice(),
                    1,
                )
                .into_iter()
                .next()
                .unwrap();
            let tx = tx_without_bloom_false_positive(&op_manager, own);
            let exclusions = if exclude { vec![addr(&best)] } else { vec![] };
            let _slot = op_manager
                .attempt_hop_registry()
                .register_excluding(tx, exclusions, None);
            let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
            let result = drive_relay_get_inner(
                &op_manager,
                &conn_manager,
                tx,
                instance_id,
                3,
                own,
                true,
                VisitedPeers::new(&tx),
                false,
                false,
            )
            .await;
            assert!(result.is_ok(), "{label}: {result:?}");
            // The loopback relay fire-and-forgets its forward: find it among
            // the outbound messages (the ring's own traffic may be there too).
            let mut forwarded = None;
            while let Ok((_reply, outbound, target)) = rx.try_recv() {
                if *outbound.id() == tx && is_request(&outbound) {
                    forwarded = Some((outbound, target));
                    break;
                }
            }
            let (msg, target) = forwarded.expect("the loopback relay forwarded the request");
            let target = target.expect("the forward names its peer");
            if exclude {
                assert_ne!(
                    target,
                    addr(&best),
                    "{label}: the excluded peer must not be the first hop"
                );
                assert!(
                    !request_bloom_marks(&msg, addr(&best)),
                    "{label}: the forwarded visited bloom must not carry the exclusion"
                );
            } else {
                assert_eq!(
                    target,
                    addr(&best),
                    "{label}: without exclusions the relay picks the best candidate"
                );
            }
        }
    }

    /// The REAL originator-loopback relay uses the first hop its retry loop
    /// pinned over its own ranking, but only while that peer is a routing
    /// candidate: a pinned peer that has left the ring, or that is still
    /// connected but has turned transient, is ignored, and the relay picks as
    /// usual.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn loopback_relay_honours_a_pinned_first_hop_only_while_it_is_a_candidate() {
        #[derive(Clone, Copy, PartialEq, Debug)]
        enum Pin {
            Candidate,
            Departed,
            Transient,
        }
        for (label, pin_state) in [
            ("get-loopback-pin", Pin::Candidate),
            ("get-loopback-pin-gone", Pin::Departed),
            ("get-loopback-pin-transient", Pin::Transient),
        ] {
            let (op_manager, mut rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(label, 4).await;
            let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
            let instance_id = ContractInstanceId::new([84u8; 32]);
            let closest = |skip: &[SocketAddr]| {
                op_manager
                    .ring
                    .k_closest_potentially_hosting(
                        crate::router::dataset::DecisionLog::Unlogged,
                        &instance_id,
                        skip,
                        1,
                    )
                    .into_iter()
                    .next()
                    .unwrap()
            };
            let best = closest(&[own]);
            let second = closest(&[own, addr(&best)]);
            match pin_state {
                Pin::Candidate => {}
                Pin::Departed => {
                    let _pruned = op_manager
                        .ring
                        .connection_manager
                        .prune_alive_connection(addr(&second));
                }
                Pin::Transient => assert!(
                    op_manager
                        .ring
                        .connection_manager
                        .try_register_transient(addr(&second), None)
                ),
            }
            let tx = tx_without_bloom_false_positive(&op_manager, own);
            let _slot = op_manager.attempt_hop_registry().register_excluding(
                tx,
                Vec::new(),
                Some(addr(&second)),
            );
            let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
            let result = drive_relay_get_inner(
                &op_manager,
                &conn_manager,
                tx,
                instance_id,
                3,
                own,
                true,
                VisitedPeers::new(&tx),
                false,
                false,
            )
            .await;
            assert!(result.is_ok(), "{label}: {result:?}");
            let mut forwarded = None;
            while let Ok((_reply, outbound, target)) = rx.try_recv() {
                if *outbound.id() == tx && is_request(&outbound) {
                    forwarded = Some(target);
                    break;
                }
            }
            let target = forwarded
                .expect("the loopback relay forwarded the request")
                .expect("the forward names its peer");
            let expected = if pin_state == Pin::Candidate {
                addr(&second)
            } else {
                addr(&best)
            };
            assert_eq!(
                target, expected,
                "{label}: a pinned candidate is the first hop; a departed or \
                 transient one is ignored"
            );
        }
    }

    /// A closest peer that times out on every attempt keeps the driver's
    /// guesses apart from the hops actually asked, so on a three-peer ring the
    /// guesses run out while two peers were never asked. The last attempt must
    /// then go to one of them rather than to the stalled peer again: `advance`
    /// steers the relay there through the first-hop exclusions.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stalled_closest_peer_does_not_absorb_the_last_attempt() {
        let (op_manager, rx, _peers, _guards) =
            op_manager_with_peers("get-stalled-closest", 3).await;
        let instance_id = ContractInstanceId::new([80u8; 32]);
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                Step {
                    hop: Some(peer),
                    answer: Answer::Never,
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        let hops = hops.lock().clone();
        assert_eq!(hops.len(), 4, "one attempt per retry: {hops:?}");
        assert!(
            hops[..3].iter().all(|h| *h == hops[0]),
            "precondition: the relay re-asks the stalled closest peer: {hops:?}"
        );
        assert_ne!(
            hops[3], hops[0],
            "the last attempt must go to a peer never asked: {hops:?}"
        );
    }

    /// The only holder of a contract times out once, transiently, and then
    /// recovers. On 1-, 2- and 3-peer rings the other peers answer NotFound
    /// first, so the driver's guesses run out with every ring peer asked: the
    /// fallback must re-ask the holder rather than exhaust. On a 4-peer ring
    /// the guesses do not run out, so it is the control.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_single_holder_that_timed_out_once_is_re_asked_after_the_guesses_run_out() {
        for peers_in_ring in [1usize, 2, 3, 4] {
            let label = format!("get-single-holder-{peers_in_ring}");
            let (op_manager, rx, _peers, _guards) =
                op_manager_with_peers(&label, peers_in_ring).await;
            let instance_id = ContractInstanceId::new([81u8; 32]);
            let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
            // Ring peers from closest to farthest.
            let mut order: Vec<SocketAddr> = Vec::new();
            for _ in 0..peers_in_ring {
                let mut skip = order.clone();
                skip.push(own);
                let next = op_manager
                    .ring
                    .k_closest_potentially_hosting(
                        crate::router::dataset::DecisionLog::Unlogged,
                        &instance_id,
                        skip.as_slice(),
                        1,
                    )
                    .into_iter()
                    .next()
                    .expect("a ring peer");
                order.push(addr(&next));
            }
            // The holder is the farthest peer on 1- to 3-peer rings, so every
            // other peer is asked first; on the 4-peer ring it is third.
            let holder = order[peers_in_ring.min(3) - 1];
            let view = op_manager.clone();
            let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let seen = hops.clone();
            let mut holder_asks = 0usize;
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Get,
                move |_, msg, _| {
                    let (peer, peer_addr) =
                        loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                    seen.lock().push(peer_addr);
                    let answer = if peer_addr == holder {
                        holder_asks += 1;
                        if holder_asks == 1 {
                            Answer::Never
                        } else {
                            Answer::Reply(found(msg, instance_id))
                        }
                    } else {
                        Answer::Reply(not_found(msg, instance_id))
                    };
                    Step {
                        hop: Some(peer),
                        answer,
                    }
                },
            );
            let client_tx = Transaction::new::<GetMsg>();
            let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
            let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
            let hops = hops.lock().clone();
            let asked: std::collections::HashSet<_> = hops.iter().copied().collect();
            if peers_in_ring <= 3 {
                assert_eq!(
                    asked.len(),
                    peers_in_ring,
                    "{label}: precondition: every ring peer was asked, so the guesses \
                     ran out: {hops:?}"
                );
            }
            assert!(
                matches!(outcome, RetryLoopOutcome::Done(_)),
                "{label}: the recovered single holder must be re-asked: {hops:?}"
            );
            assert_eq!(hops.last(), Some(&holder), "{label}: {hops:?}");
        }
    }

    /// One ring peer's answer to one attempt, in the scripted-ring tests.
    #[derive(Clone, Copy, Debug)]
    enum Scripted {
        /// Never answer: the attempt times out.
        Stall,
        NotFound,
        Found,
        /// The connection drops: the peer leaves the ring and the waiter wakes
        /// with `PeerDisconnected`.
        Disconnect,
        /// The callback is dropped on this node: a `NotificationError`, which
        /// the retry loop retries on the same peer.
        DropCallback,
        /// Never answer, and the peer turns transient for the rest of the run:
        /// it stays connected but is no longer a routing candidate. The
        /// harness keeps refreshing the transient entry, since the transient
        /// TTL would otherwise lapse within one attempt timeout.
        StallTransient,
    }

    /// How a scripted ring differs from a plain one.
    #[derive(Default)]
    struct RingSetup {
        /// A peer, by ring order, that is off the ring until the hop of the
        /// attempt with the given index (infra retries included) is picked.
        joins_late: Option<(usize, usize)>,
        /// Routing events fed to the router before the GET, all for a peer
        /// outside the ring, so the ring's own peers start without history.
        router_events: usize,
        /// Ring peers, by ring order, given one routing event of their own
        /// before the GET, after the outside ones.
        history_for: Vec<usize>,
        /// Run a sub-op GET targeted at this ring peer (by ring order), as
        /// `start_targeted_sub_op_get` does, instead of a client GET.
        sub_op_target: Option<usize>,
        /// With `sub_op_target`: ask only the target, as
        /// `start_pinned_sub_op_get` does.
        pinned_only: bool,
    }

    /// The outcome of a scripted-ring GET.
    struct ScriptedRun {
        done: bool,
        /// The ring peers from closest to farthest.
        order: Vec<SocketAddr>,
        /// The first hop of every attempt, in order.
        hops: Vec<SocketAddr>,
        /// The first hop the retry loop pinned for every attempt, in order.
        pins: Vec<Option<SocketAddr>>,
        exhausted: Option<crate::tracing::GetExhaustionReason>,
        op_manager: Arc<OpManager>,
        instance_id: ContractInstanceId,
    }

    /// A client GET on a ring of `script.len()` peers. `script[i]` lists what
    /// the i-th closest peer answers to its first, second, ... attempt, the
    /// last entry repeating; every hop is picked by the real loopback-relay
    /// selection, pin and exclusions included.
    async fn run_scripted_ring(
        label: &str,
        script: Vec<Vec<Scripted>>,
        setup: RingSetup,
    ) -> ScriptedRun {
        let peers = script.len();
        let (op_manager, rx, ring_peers, _guards) = op_manager_with_peers(label, peers).await;
        let instance_id = ContractInstanceId::new([82u8; 32]);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let mut order: Vec<SocketAddr> = Vec::new();
        for _ in 0..peers {
            let mut skip = order.clone();
            skip.push(own);
            let next = op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &instance_id,
                    skip.as_slice(),
                    1,
                )
                .into_iter()
                .next()
                .expect("a ring peer");
            order.push(addr(&next));
        }
        // Seeded only now, so `order` above is by distance alone.
        if setup.router_events > 0 || !setup.history_for.is_empty() {
            let outsider = PeerKeyLocation::random();
            let mut router = op_manager.ring.router.write();
            for i in 0..setup.router_events {
                router.add_event(crate::router::RouteEvent {
                    peer: outsider.clone(),
                    contract_location: crate::ring::Location::new((0.03 * i as f64) % 1.0),
                    outcome: crate::router::RouteOutcome::Failure,
                    op_type: None,
                });
            }
            for &i in &setup.history_for {
                let peer = ring_peers
                    .iter()
                    .find(|p| addr(p) == order[i])
                    .cloned()
                    .expect("a ring peer");
                router.add_event(crate::router::RouteEvent {
                    peer,
                    contract_location: crate::ring::Location::new(0.5),
                    outcome: crate::router::RouteOutcome::Failure,
                    op_type: None,
                });
            }
        }
        // The late peer leaves the ring now and is re-added, with its own
        // location and key, once its attempt's hop is picked.
        let mut late = setup.joins_late.map(|(i, after)| {
            let peer = ring_peers
                .iter()
                .find(|p| addr(p) == order[i])
                .cloned()
                .expect("a ring peer");
            let location = op_manager
                .ring
                .connection_manager
                .prune_alive_connection(order[i])
                .expect("the late peer was connected");
            (peer, location, after)
        });
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        let pins = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let pins_seen = pins.clone();
        let ring_order = order.clone();
        let mut asks = vec![0usize; peers];
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |attempt, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                pins_seen
                    .lock()
                    .push(view.attempt_hop_registry().first_hop_pin(msg.id()));
                if late.as_ref().is_some_and(|(_, _, after)| attempt >= *after) {
                    if let Some((late_peer, location, _)) = late.take() {
                        assert!(view.ring.connection_manager.add_connection(
                            location,
                            addr(&late_peer),
                            late_peer.pub_key().clone(),
                            false,
                        ));
                    }
                }
                let i = ring_order
                    .iter()
                    .position(|a| *a == peer_addr)
                    .expect("a ring peer");
                let answers = &script[i];
                let scripted = answers[asks[i].min(answers.len() - 1)];
                asks[i] += 1;
                let answer = match scripted {
                    Scripted::Stall => Answer::Never,
                    Scripted::NotFound => Answer::Reply(not_found(msg, instance_id)),
                    Scripted::Found => Answer::Reply(found(msg, instance_id)),
                    Scripted::Disconnect => {
                        let _pruned = view
                            .ring
                            .connection_manager
                            .prune_alive_connection(peer_addr);
                        Answer::PeerDisconnected
                    }
                    Scripted::DropCallback => Answer::DropWaiter,
                    Scripted::StallTransient => {
                        assert!(
                            view.ring
                                .connection_manager
                                .try_register_transient(peer_addr, None)
                        );
                        // The transient TTL (30s) is shorter than the attempt
                        // timeout (60s), so without a refresh the maintenance
                        // sweep drops the entry before the next attempt and
                        // the peer is an ordinary candidate again. Re-register
                        // it every second, with no await between the drop and
                        // the re-register, so it stays transient throughout.
                        // One refresher per `StallTransient` hit, and nothing
                        // stops it: a script that stalls the same peer twice
                        // runs two of them against one entry (harmless, since
                        // `try_register_transient` returns true on the
                        // already-registered path, but it doubles the 1s
                        // timers the paused clock steps through). Every
                        // script here hits it once.
                        let refresher = view.clone();
                        tokio::spawn(async move {
                            loop {
                                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                                let cm = &refresher.ring.connection_manager;
                                let _was_transient = cm.drop_transient(peer_addr);
                                let _registered = cm.try_register_transient(peer_addr, None);
                            }
                        });
                        Answer::Never
                    }
                };
                Step {
                    hop: Some(peer),
                    answer,
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = match setup.sub_op_target {
            Some(i) => {
                let target = ring_peers
                    .iter()
                    .find(|p| addr(p) == order[i])
                    .cloned()
                    .expect("a ring peer");
                sub_op_driver(
                    &op_manager,
                    client_tx,
                    instance_id,
                    Some(target),
                    setup.pinned_only,
                )
            }
            None => driver_as_client(&op_manager, client_tx, instance_id),
        };
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        let hops = hops.lock().clone();
        let pins = pins.lock().clone();
        ScriptedRun {
            done: matches!(outcome, RetryLoopOutcome::Done(_)),
            order,
            hops,
            pins,
            exhausted: driver.exhaustion_reason,
            op_manager,
            instance_id,
        }
    }

    /// A holder that timed out once keeps its second chance when the driver's
    /// guesses run out while a ring peer was never asked. Three peers, closest
    /// first: the closest times out and then answers NotFound, the holder
    /// (second) times out once, on the third attempt, and the third peer is
    /// never asked. The last attempt must go back to the holder rather than to
    /// the never-asked peer: a peer that failed once gets its second attempt
    /// before a peer never asked.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_holder_that_timed_out_once_keeps_its_second_chance_over_an_unasked_peer() {
        use Scripted as S;
        let ScriptedRun {
            done, order, hops, ..
        } = run_scripted_ring(
            "get-second-chance",
            vec![
                vec![S::Stall, S::NotFound],
                vec![S::Stall, S::Found],
                vec![S::NotFound],
            ],
            RingSetup::default(),
        )
        .await;
        assert_eq!(
            hops,
            vec![order[0], order[0], order[1], order[1]],
            "the holder's second attempt must not be steered to the unasked peer"
        );
        assert!(done, "the recovered holder answers: {hops:?}");
    }

    /// The holder's single timeout can come BEFORE a closer peer's two. Here
    /// connection timing produces that order; the router's own re-ranking
    /// after a timeout is covered by
    /// `a_holder_keeps_its_second_chance_when_the_router_prefers_untried_peers`.
    /// Ring order is Y (closest), the holder, U, and Y joins only after the
    /// first attempt. So the holder is asked first and times out once, Y then
    /// stalls and drops its connection, and U is never asked. The last attempt
    /// must go back to the holder rather than to U, however early its failure
    /// came.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_holder_asked_before_a_closer_peer_keeps_its_second_chance() {
        use Scripted as S;
        let ScriptedRun {
            done, order, hops, ..
        } = run_scripted_ring(
            "get-second-chance-reranked",
            vec![
                vec![S::Stall, S::Disconnect],
                vec![S::Stall, S::Found],
                vec![S::NotFound],
            ],
            RingSetup {
                joins_late: Some((0, 0)),
                ..RingSetup::default()
            },
        )
        .await;
        assert_eq!(
            hops,
            vec![order[1], order[0], order[0], order[1]],
            "the holder's second attempt must not be steered to the unasked peer"
        );
        assert!(done, "the recovered holder answers: {hops:?}");
    }

    /// When every ring peer was asked, the fallback re-asks one that failed
    /// only once AND is still connected. Three peers, closest first: the
    /// closest drops its connection and leaves the ring, the second answers
    /// NotFound, and the holder (third) times out once. The first hop that
    /// failed only once is the peer that left, so the holder must be found
    /// behind it rather than the GET giving up.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_departed_peer_does_not_hide_a_holder_that_timed_out_once() {
        use Scripted as S;
        let ScriptedRun {
            done, order, hops, ..
        } = run_scripted_ring(
            "get-departed-peer",
            vec![
                vec![S::Disconnect],
                vec![S::NotFound],
                vec![S::Stall, S::Found],
            ],
            RingSetup::default(),
        )
        .await;
        assert_eq!(
            hops,
            vec![order[0], order[1], order[2], order[2]],
            "the holder must be re-asked"
        );
        assert!(done, "the recovered holder answers: {hops:?}");
    }

    /// Once the guesses have run out, a peer that failed twice stays excluded
    /// from the first hop through the re-ask as well. Two peers: the closest
    /// times out on every attempt, and the holder (second) times out once and
    /// then answers. The fallback first picks the holder, a peer never asked,
    /// and then re-asks it, and that re-ask must not go back to the peer that
    /// already stalled twice. The second case is the same run with the
    /// closest peer answering NotFound on its second attempt instead. Only the
    /// first case pins the one re-ask per peer: in the second, the closest
    /// peer is excluded for its NotFound alone.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_peer_that_failed_twice_does_not_absorb_the_re_ask() {
        use Scripted as S;
        for (label, closest) in [
            ("get-re-ask-stalled", vec![S::Stall]),
            ("get-re-ask-not-found", vec![S::Stall, S::NotFound]),
        ] {
            let ScriptedRun {
                done, order, hops, ..
            } = run_scripted_ring(
                label,
                vec![closest, vec![S::Stall, S::Found]],
                RingSetup::default(),
            )
            .await;
            assert_eq!(
                hops,
                vec![order[0], order[0], order[1], order[1]],
                "{label}: the re-ask must reach the holder"
            );
            assert!(done, "{label}: the recovered holder answers: {hops:?}");
        }
    }

    /// How long a GET on a small ring whose every peer stalls takes to fail,
    /// counted in attempts, each of which waits the full attempt timeout (60 s
    /// for GET). The fallback re-asks each peer at most once, and the retry
    /// budget still ends the 2- and 3-peer runs, which is why their reason is
    /// `RetryBudget`. One peer: re-asked once, then no candidate is left, 2
    /// attempts. Two peers: each asked twice, 4 attempts. Three peers: the
    /// relay re-asks the closest before the guesses run out, then the last
    /// attempt goes to a peer never asked, 4 attempts. Without the fallback
    /// these took 1, 2 and 3 attempts.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stalled_small_ring_fails_after_a_bounded_number_of_attempts() {
        use crate::tracing::GetExhaustionReason::{NoRoutingCandidates, RetryBudget};
        use Scripted as S;
        for (peers, expected, reason) in [
            (1usize, vec![0usize, 0], NoRoutingCandidates),
            (2, vec![0, 0, 1, 1], RetryBudget),
            (3, vec![0, 0, 0, 1], RetryBudget),
        ] {
            let label = format!("get-stalled-ring-{peers}");
            let ScriptedRun {
                done,
                order,
                hops,
                exhausted,
                ..
            } = run_scripted_ring(&label, vec![vec![S::Stall]; peers], RingSetup::default()).await;
            assert!(!done, "{label}: every peer stalls");
            let expected: Vec<SocketAddr> = expected.iter().map(|i| order[*i]).collect();
            assert_eq!(hops, expected, "{label}");
            assert_eq!(exhausted, Some(reason), "{label}");
        }
    }

    /// The second chance is the driver's choice, not the router's. Below 50
    /// routing events the router ranks every peer without history ahead of
    /// any peer with some, and a timeout label gives a peer history at once,
    /// so left to the router a holder that timed out once ranks behind a
    /// never-asked peer. The router here holds outside history, which puts it
    /// in that regime. Ring order is Y, the holder, U, and U joins only after
    /// the third attempt's hop is picked. Y stalls, the holder stalls once and
    /// then answers, and U would answer NotFound. When the last attempt is
    /// chosen the router would pick U; the driver pins the holder instead.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_holder_keeps_its_second_chance_when_the_router_prefers_untried_peers() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-second-chance-untried-first",
            vec![vec![S::Stall], vec![S::Stall, S::Found], vec![S::NotFound]],
            RingSetup {
                joins_late: Some((2, 2)),
                router_events: 20,
                ..RingSetup::default()
            },
        )
        .await;
        let (y, holder, u) = (run.order[0], run.order[1], run.order[2]);
        let own = run
            .op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .unwrap();
        // Precondition: with Y set aside, the router picks the never-asked U
        // over the holder, although U is farther from the key, because the
        // holder has routing history and U has none.
        let router_pick = run
            .op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &run.instance_id,
                [own, y].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .and_then(|peer| peer.socket_addr());
        assert_eq!(
            router_pick,
            Some(u),
            "precondition: the router must rank the untried peer above the holder"
        );
        assert_eq!(
            run.hops,
            vec![y, holder, y, holder],
            "the holder's second attempt must not go to the untried peer"
        );
        assert!(run.done, "the recovered holder answers: {:?}", run.hops);
    }

    /// The same regime when every ring peer was already asked. Distance order
    /// is Y, the holder, U, and only Y has routing history before the GET. The
    /// router picks the untried holder first, which stalls once, then the
    /// untried U, which answers NotFound, then Y, which stalls. With the
    /// guesses run out, the holder and Y have both failed once and both have
    /// history, so the router would give the last attempt to the closer Y;
    /// the driver pins the holder instead. It pins the holder because the
    /// holder was asked first: between two peers that each failed once, the
    /// earlier-asked one gets the attempt. The mirror case, where Y is asked
    /// first, is
    /// `a_holder_loses_the_last_attempt_to_an_earlier_asked_once_failed_peer_known_limit`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_holder_keeps_its_second_chance_over_a_closer_once_failed_peer_under_untried_first() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-second-chance-over-closer",
            vec![vec![S::Stall], vec![S::Stall, S::Found], vec![S::NotFound]],
            RingSetup {
                router_events: 20,
                history_for: vec![0],
                ..RingSetup::default()
            },
        )
        .await;
        let (y, holder, u) = (run.order[0], run.order[1], run.order[2]);
        let own = run
            .op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .unwrap();
        // Precondition: with U set aside, the router picks the closer Y over
        // the holder, since both have history now.
        let router_pick = run
            .op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &run.instance_id,
                [own, u].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .and_then(|peer| peer.socket_addr());
        assert_eq!(
            router_pick,
            Some(y),
            "precondition: left to the router, the last attempt goes to Y"
        );
        assert_eq!(
            run.hops,
            vec![holder, u, y, holder],
            "the holder's second attempt must not go to the closer peer"
        );
        assert!(run.done, "the recovered holder answers: {:?}", run.hops);
    }

    /// A KNOWN LIMIT, pinned so that changing it is deliberate. The mirror of
    /// the test above: the same regime and ring, but no peer has history
    /// before the GET, so the router asks Y first (untried and closest), then
    /// the holder, then U, which answers NotFound. Y and the holder have each
    /// failed once when the guesses run out, and with one attempt left the
    /// earlier-asked Y gets it, so the holder's second chance is lost. `main`
    /// and round 4 lose this GET too; with one attempt left and two peers that
    /// each failed once, any rule loses one of the two cases.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_holder_loses_the_last_attempt_to_an_earlier_asked_once_failed_peer_known_limit() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-second-chance-known-limit",
            vec![vec![S::Stall], vec![S::Stall, S::Found], vec![S::NotFound]],
            RingSetup {
                router_events: 20,
                ..RingSetup::default()
            },
        )
        .await;
        let (y, holder, u) = (run.order[0], run.order[1], run.order[2]);
        assert_eq!(
            run.hops,
            vec![y, holder, u, y],
            "the earlier-asked Y takes the last attempt"
        );
        assert!(
            !run.done,
            "the holder never gets its second attempt: {:?}",
            run.hops
        );
    }

    /// A peer that turns transient is not pinned for its second chance: it is
    /// still connected, but no longer a routing candidate. Two peers: the
    /// closest, A, stalls and turns transient, and stays transient; the second,
    /// B, stalls once and then answers. The hops are A, then B (the relay's
    /// own pick skips the transient A), then B again: the driver's guesses have
    /// run out, both peers failed once, and the fallback passes over A, the
    /// earlier-asked, because it is transient, and pins B. The relay would
    /// route around a transient pin anyway, so the pins, not the hops, are what
    /// show the driver's choice.
    ///
    /// The scenario is synthetic: the transient TTL (30s) is shorter than the
    /// attempt timeout (60s), so a peer that turns transient during one
    /// attempt is usually an ordinary candidate again by the time the fallback
    /// runs, and this filter is commonly a no-op. It takes a peer that keeps
    /// re-registering as transient — a flapping CONNECT-coordination peer —
    /// which the harness stands in for (see `Scripted::StallTransient`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_transient_peer_is_not_pinned_for_its_second_chance() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-transient-second-chance",
            vec![vec![S::StallTransient], vec![S::Stall, S::Found]],
            RingSetup::default(),
        )
        .await;
        let (a, b) = (run.order[0], run.order[1]);
        assert_eq!(
            run.hops,
            vec![a, b, b],
            "the second peer gets its second chance"
        );
        assert_eq!(
            run.pins,
            vec![None, None, Some(b)],
            "the transient peer must not be pinned"
        );
        assert!(run.done, "the second peer answers: {:?}", run.hops);
    }

    /// A callback dropped on this node counts as an attempt on the peer once
    /// the infra-retry budget (`MAX_INFRA_RETRIES`, 3) is spent: the first
    /// three drops are retried on the peer uncounted, and the fourth goes to
    /// the retry loop's ordinary error arm and counts. One peer: four drops,
    /// then a stall. The peer has then had two attempts, so the fallback does
    /// not pick it again, and the GET gives up before the answer it would
    /// have got next.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_callback_drop_beyond_the_infra_budget_counts_as_an_attempt() {
        use crate::tracing::GetExhaustionReason::NoRoutingCandidates;
        use Scripted as S;
        let run = run_scripted_ring(
            "get-callback-drop-over-budget",
            vec![vec![
                S::DropCallback,
                S::DropCallback,
                S::DropCallback,
                S::DropCallback,
                S::Stall,
                S::Found,
            ]],
            RingSetup::default(),
        )
        .await;
        let peer = run.order[0];
        assert_eq!(
            run.hops,
            vec![peer; 5],
            "three infra retries, the counted drop, then the second chance"
        );
        assert!(!run.done, "the peer's attempts are used up: {:?}", run.hops);
        assert_eq!(run.exhausted, Some(NoRoutingCandidates));
    }

    /// The pin holds through a local infra retry: a pinned second-chance
    /// attempt whose callback is dropped on this node is retried on the same
    /// pinned peer. One peer: it stalls, is pinned for its second attempt,
    /// that attempt's callback is dropped, and the retry reaches the pinned
    /// peer, which answers.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_pinned_second_chance_survives_a_local_callback_drop() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-pin-survives-callback-drop",
            vec![vec![S::Stall, S::DropCallback, S::Found]],
            RingSetup::default(),
        )
        .await;
        let peer = run.order[0];
        assert_eq!(run.hops, vec![peer, peer, peer]);
        assert_eq!(
            run.pins,
            vec![None, Some(peer), Some(peer)],
            "the infra retry keeps the pin"
        );
        assert!(run.done, "the pinned peer answers: {:?}", run.hops);
    }

    /// A targeted sub-op GET asks its target first (#5846). The attempt goes
    /// to our own loopback relay, which picks the first hop by ring ranking
    /// unless the retry loop pins one, so before the fix a "targeted" GET went
    /// to the peer closest to the key and never to the target. Three peers; the
    /// target is the FARTHEST from the key, so ranking alone never picks it
    /// first, and it answers Found.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_targeted_sub_op_get_asks_its_target_first() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-targeted-sub-op",
            vec![vec![S::NotFound], vec![S::NotFound], vec![S::Found]],
            RingSetup {
                sub_op_target: Some(2),
                ..RingSetup::default()
            },
        )
        .await;
        let target = run.order[2];
        assert_eq!(
            run.hops,
            vec![target],
            "the first attempt goes to the target"
        );
        assert_eq!(run.pins, vec![Some(target)]);
        assert!(run.done, "the target answers: {:?}", run.hops);
    }

    /// The pin covers the first attempt only: a target that answers NotFound
    /// is not asked again, and the next attempt is routed as usual, as
    /// `start_targeted_sub_op_get` documents.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_targeted_sub_op_get_falls_back_to_routing_after_a_not_found() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-targeted-sub-op-fallback",
            vec![vec![S::Found], vec![S::NotFound], vec![S::NotFound]],
            RingSetup {
                sub_op_target: Some(2),
                ..RingSetup::default()
            },
        )
        .await;
        assert_eq!(
            run.hops,
            vec![run.order[2], run.order[0]],
            "target first, then the ring's closest candidate"
        );
        assert_eq!(run.pins, vec![Some(run.order[2]), None]);
        assert!(run.done, "the routed attempt finds it: {:?}", run.hops);
    }

    /// A pinned-only sub-op GET (the stranded-holder recovery fetch, #5846)
    /// asks its target and nobody else: when the target answers NotFound it
    /// gives up rather than route toward a key region already known to be
    /// empty. The closer peers here would answer Found, so a fallback would
    /// show up as a second hop and a success.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_pinned_only_sub_op_get_asks_its_target_and_nobody_else() {
        use crate::tracing::GetExhaustionReason::RetryBudget;
        use Scripted as S;
        let run = run_scripted_ring(
            "get-pinned-only-sub-op",
            vec![vec![S::Found], vec![S::Found], vec![S::NotFound]],
            RingSetup {
                sub_op_target: Some(2),
                pinned_only: true,
                ..RingSetup::default()
            },
        )
        .await;
        assert_eq!(run.hops, vec![run.order[2]], "only the target is asked");
        assert!(!run.done, "a NotFound from the target ends the GET");
        assert_eq!(run.exhausted, Some(RetryBudget));
    }

    /// A pinned fetch is cancelled at its deadline even when its target never
    /// answers, and the caller's slot (`keep_alive`) lives exactly as long as
    /// the fetch: held while it runs, released when it ends (#5846). A slot
    /// freed while the fetch still ran would let a slow peer pile up fetches.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_pinned_sub_op_get_is_cancelled_at_its_deadline_and_holds_its_slot_until_then() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("get-pinned-deadline", 1).await;
        let target = peers[0].clone();
        let hop = target.clone();
        let _served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, _, _| Step {
                hop: Some(hop.clone()),
                answer: Answer::Never,
            },
        );
        let slot = Arc::new(());
        let held = Arc::downgrade(&slot);
        let done: Arc<parking_lot::Mutex<Option<(bool, bool)>>> = Arc::default();
        let seen_done = done.clone();
        let held_at_done = held.clone();
        let deadline = std::time::Duration::from_secs(5);
        let (_tx, outcome) = start_pinned_sub_op_get(
            &op_manager,
            ContractInstanceId::new([91u8; 32]),
            target,
            deadline,
            move |found| {
                *seen_done.lock() = Some((found, held_at_done.upgrade().is_some()));
            },
            slot,
        );

        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        assert!(
            held.upgrade().is_some(),
            "the slot is held while the fetch runs"
        );

        let outcome = outcome.await.expect("the fetch reports an outcome");
        assert!(
            matches!(&outcome, SubOpGetOutcome::NotFound(cause) if cause == PINNED_FETCH_DEADLINE_CAUSE),
            "the deadline ends the fetch: {outcome:?}"
        );
        tokio::task::yield_now().await;
        assert!(
            held.upgrade().is_none(),
            "the slot is released when the fetch ends"
        );
        assert_eq!(
            *done.lock(),
            Some((false, true)),
            "on_done reports the failure while the slot is still held, so what it \
             records is in place before the slot can be reused"
        );
    }

    /// `start_pinned_sub_op_get` really runs pinned-only: when its target
    /// answers NotFound it does not go on to the other peer, which would have
    /// answered Found. Two peers; each hop is picked by the real loopback-relay
    /// selection.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_pinned_sub_op_get_does_not_fall_back_after_a_not_found() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("get-pinned-entry", 2).await;
        let instance_id = ContractInstanceId::new([92u8; 32]);
        let target = peers[1].clone();
        let target_addr = addr(&target);
        let view = op_manager.clone();
        let htls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen_htls = htls.clone();
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                if let NetMessage::V1(NetMessageV1::Get(GetMsg::Request { htl, .. })) = msg {
                    seen_htls.lock().push(*htl);
                }
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                let answer = if peer_addr == target_addr {
                    Answer::Reply(not_found(msg, instance_id))
                } else {
                    Answer::Reply(found(msg, instance_id))
                };
                Step {
                    hop: Some(peer),
                    answer,
                }
            },
        );
        let (_tx, outcome) = start_pinned_sub_op_get(
            &op_manager,
            instance_id,
            target,
            std::time::Duration::from_secs(120),
            |_| {},
            (),
        );
        let outcome = outcome.await.expect("the fetch reports an outcome");
        assert!(
            matches!(outcome, SubOpGetOutcome::NotFound(_)),
            "a pinned-only fetch must not route on to another peer: {outcome:?}"
        );
        assert_eq!(served.load(Ordering::SeqCst), 1, "only the target is asked");
        assert_eq!(
            *htls.lock(),
            // Literal on purpose: 2 is the smallest HTL that lets the target
            // check its own store (loopback relay 2 -> target 1); anything
            // larger lets a target with nothing to serve start a routed walk.
            vec![2],
            "a pinned fetch carries only enough HTL for the target to check its store"
        );
    }

    /// A callback dropped on this node is retried on the same peer without
    /// spending the retry budget, and it does not count as an attempt on the
    /// peer either: no verdict came from it. One peer: its first attempt ends
    /// in a local callback drop, the retry on it times out, and the peer must
    /// still get its second chance and answer.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_callback_drop_does_not_use_up_a_peers_second_chance() {
        use Scripted as S;
        let run = run_scripted_ring(
            "get-callback-drop",
            vec![vec![S::DropCallback, S::Stall, S::Found]],
            RingSetup::default(),
        )
        .await;
        let peer = run.order[0];
        assert_eq!(
            run.hops,
            vec![peer, peer, peer],
            "the callback drop is retried on the peer, then the peer gets its \
             second chance"
        );
        assert!(
            run.done,
            "a local callback drop must not use up the peer's second chance: {:?}",
            run.hops
        );
    }

    /// A peer that answered NotFound is not re-asked when the driver's own
    /// guess lands on it: on a non-empty ring the client's `current_target`
    /// never reaches the wire, so it gets no exemption from the exclusions.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_not_found_hop_is_not_re_asked_when_it_is_the_current_target() {
        let (op_manager, rx, _peers, _guards) = op_manager_with_peers("get-no-exemption", 4).await;
        let instance_id = ContractInstanceId::new([73u8; 32]);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let closest = |skip: &[SocketAddr]| {
            op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &instance_id,
                    skip,
                    1,
                )
                .into_iter()
                .next()
                .unwrap()
        };
        let best = closest(&[own]);
        let second = closest(&[own, addr(&best)]);
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                Step {
                    hop: Some(peer),
                    answer: if i == 0 {
                        Answer::Reply(not_found(msg, instance_id))
                    } else {
                        Answer::Reply(found(msg, instance_id))
                    },
                }
            },
        );
        // Start the driver on the SECOND candidate, so its first `advance()`
        // lands on the best one: the peer the relay asked first, which
        // answered NotFound.
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, second.clone());
        driver.tried.insert(0, own);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(outcome, RetryLoopOutcome::Done(_)));
        let hops = hops.lock().clone();
        assert_eq!(
            hops[0],
            addr(&best),
            "precondition: the relay first asks the best candidate: {hops:?}"
        );
        assert_eq!(
            driver.current_target.socket_addr(),
            Some(addr(&best)),
            "precondition: the driver's guess moved onto the NotFound peer"
        );
        assert_ne!(
            hops[1], hops[0],
            "the peer that answered NotFound must not be asked again: {hops:?}"
        );
    }

    /// A peer that answered NotFound is avoided as a later attempt's FIRST hop
    /// only. The request's visited bloom, which relays forward, does not mark
    /// it, so relays further along can still route through it. That matters
    /// because a relay also answers NotFound when its own forward failed, so
    /// the peer may be the only way to the host. Scripted here: the retry's
    /// first hop reaches the host only through the peer that answered
    /// NotFound, which it can do only if the request's bloom leaves it out.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_not_found_hop_stays_routable_beyond_the_first_hop() {
        let (op_manager, rx, _peers, _guards) = op_manager_with_peers("get-choke-point", 4).await;
        let instance_id = ContractInstanceId::new([74u8; 32]);
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        let mut choke_point: Option<SocketAddr> = None;
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                let answer = match choke_point {
                    // The choke point: its own forward to the host failed.
                    None => {
                        choke_point = Some(peer_addr);
                        Answer::Reply(not_found(msg, instance_id))
                    }
                    Some(choke) if request_bloom_marks(msg, choke) => {
                        Answer::Reply(not_found(msg, instance_id))
                    }
                    Some(_) => Answer::Reply(found(msg, instance_id)),
                };
                Step {
                    hop: Some(peer),
                    answer,
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        let hops = hops.lock().clone();
        assert!(hops.len() >= 2, "{hops:?}");
        assert_ne!(
            hops[1], hops[0],
            "the retry starts from a different first hop: {hops:?}"
        );
        assert!(
            matches!(outcome, RetryLoopOutcome::Done(_)),
            "the retry must still reach the host through the peer that answered \
             NotFound: {hops:?}"
        );
    }

    /// When the first-hop exclusions cover every candidate, the loopback relay
    /// picks as if there were none, rather than failing the attempt locally.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn first_hop_exclusions_are_ignored_when_they_cover_every_candidate() {
        let (op_manager, _rx, peers, _guards) = op_manager_with_peers("get-readmit", 2).await;
        let instance_id = ContractInstanceId::new([75u8; 32]);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let tx = Transaction::new::<GetMsg>();
        let mut visited = VisitedPeers::new(&tx);
        visited.mark_visited(own);
        let pick = |exclusions: &[SocketAddr]| {
            let mut tried = vec![own];
            let mut retries = 0;
            relay_advance_to_next_peer(
                &op_manager,
                &instance_id,
                &mut tried,
                &mut retries,
                &visited,
                exclusions,
                None,
            )
            .map(|(_, addr)| addr)
        };
        let unrestricted = pick(&[]).expect("the ring has candidates");
        let other = pick(&[unrestricted]).expect("one exclusion leaves a candidate");
        assert_ne!(other, unrestricted, "a single exclusion is honoured");
        let every_peer: Vec<_> = peers.iter().map(addr).collect();
        assert_eq!(
            pick(&every_peer),
            Some(unrestricted),
            "with every candidate excluded, the relay picks as if none were"
        );
    }

    /// The driver gives up only once every ring peer was actually asked, not
    /// when its own guesses run out. After a timeout the relay re-asks the
    /// stalled peer while the driver's guess moves on, so on a three-peer ring
    /// the guesses were spent after three attempts with one peer never asked.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn retries_reach_the_peer_the_guesses_skipped_after_a_timeout() {
        let (op_manager, rx, _peers, _guards) = op_manager_with_peers("get-unasked", 3).await;
        let instance_id = ContractInstanceId::new([76u8; 32]);
        let view = op_manager.clone();
        let hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = hops.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| {
                let (peer, peer_addr) =
                    loopback_relay_pick(&view, msg).expect("the relay finds a candidate");
                seen.lock().push(peer_addr);
                Step {
                    hop: Some(peer),
                    answer: match i {
                        0 => Answer::Never,
                        1 | 2 => Answer::Reply(not_found(msg, instance_id)),
                        _ => Answer::Reply(found(msg, instance_id)),
                    },
                }
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = driver_as_client(&op_manager, client_tx, instance_id);
        let (outcome, _) = run(&op_manager, client_tx, &mut driver).await;
        let hops = hops.lock().clone();
        assert_eq!(
            hops.first(),
            hops.get(1),
            "precondition: the relay re-asks the stalled peer: {hops:?}"
        );
        let distinct: std::collections::HashSet<_> = hops.iter().collect();
        assert_eq!(distinct.len(), 3, "every ring peer is asked: {hops:?}");
        assert!(
            matches!(outcome, RetryLoopOutcome::Done(_)),
            "the last ring peer answers: {hops:?}"
        );
    }

    /// A streamed reply with no recorded hop is claimed from `current_target`,
    /// the fallback in the claim. The stream is registered at `current_target`
    /// only, so without the fallback there is no address to claim from and
    /// the assembly fails.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streamed_reply_without_a_recorded_hop_is_claimed_from_current_target() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("get-stream-claim-fallback", 3).await;
        let instance_id = ContractInstanceId::new([77u8; 32]);
        let stream_id = StreamId::next();
        let payload = bincode::serialize(&GetStreamingPayload {
            key: key_for(instance_id),
            value: StoreResponse {
                state: Some(WrappedState::new(vec![8, 9])),
                contract: None,
            },
        })
        .unwrap();
        let total = payload.len() as u64;
        let handle =
            crate::transport::peer_connection::streaming::StreamHandle::new(stream_id, total);
        handle
            .push_fragment(1, bytes::Bytes::from(payload))
            .expect("fragment accepted");
        op_manager.orphan_stream_registry().register_test_orphan(
            addr(&peers[0]),
            stream_id,
            handle,
        );
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |i, msg, _| Step {
                hop: None,
                answer: if i == 0 {
                    Answer::Reply(streaming_header(msg, instance_id, stream_id, total))
                } else {
                    Answer::Reply(not_found(msg, instance_id))
                },
            },
        );
        let client_tx = Transaction::new::<GetMsg>();
        let mut driver = client_driver(&op_manager, client_tx, instance_id, peers[0].clone());
        let (outcome, assembly) = run(&op_manager, client_tx, &mut driver).await;
        assert!(matches!(
            outcome,
            RetryLoopOutcome::Done(Terminal::Streaming { .. })
        ));
        assert!(
            assembly.error.is_none(),
            "with no recorded hop the stream is claimed from current_target: {:?}",
            assembly.error
        );
    }

    /// Source pin: the client GET driver gets a live recorder, the sub-op
    /// driver a disabled one, and the originator-loopback relay reports the
    /// hop it really forwards to before dispatching.
    #[test]
    fn get_drivers_wire_the_recorder_and_the_hop_registry() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let src = include_str!("op_ctx_task.rs");
        let body = |sig: &str| production_fn_body(src, sig);
        let client = body("async fn drive_client_get_inner(");
        assert!(client.contains("recorder: RouteAttemptRecorder::new("));
        let sub_op = body("fn sub_op_driver<'a>(");
        assert!(sub_op.contains("recorder: RouteAttemptRecorder::disabled("));
        let relay = body("async fn drive_relay_get_inner<CB>(");
        let loopback = relay
            .find("if originator_loopback {")
            .expect("loopback branch");
        let record = relay[loopback..]
            .find(".record_hop(&incoming_tx, &peer);")
            .expect("loopback relay must record its hop")
            + loopback;
        let dispatch = relay[loopback..]
            .find("ctx.send_fire_and_forget(peer_addr, request)")
            .expect("loopback dispatch")
            + loopback;
        assert!(
            record < dispatch,
            "the hop must be recorded before the dispatch a reply can race"
        );
        assert!(
            relay[dispatch..dispatch + 300].contains(".clear_hop(&incoming_tx);"),
            "a failed local dispatch must clear the hop"
        );
    }
}

/// Which GET selections write routing-dataset decision lines: only the relay's
/// (and the originator's loopback relay's) next-hop choice, never the client
/// driver's guess or a `first_hop_candidate` probe, and a pinned hop as a
/// bypass rather than as the probe's one-candidate "decision".
#[cfg(test)]
mod candidate_log_call_site_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;
    use crate::ring::candidate_log_wiring_tests::{lines_through_sentinel, recorder};
    use crate::router::dataset;

    #[tokio::test]
    async fn only_the_relay_next_hop_logs_and_a_pinned_hop_logs_as_a_bypass() {
        let (op_manager, _rx, peers, _guards) =
            op_manager_with_peers("get-candidate-sites", 4).await;
        let instance_id = ContractInstanceId::new([43u8; 32]);
        let contract = crate::ring::Location::from(&instance_id);
        {
            let mut router = op_manager.ring.router.write();
            for i in 0..120 {
                router.add_event(crate::router::RouteEvent {
                    peer: peers[i % peers.len()].clone(),
                    contract_location: contract,
                    outcome: crate::router::RouteOutcome::SuccessUntimed,
                    op_type: Some(crate::node::network_status::OpType::Get),
                });
            }
        }
        let (recorder, _dir, path) = recorder();
        let _log = dataset::force_candidate_log(recorder.clone(), 1.0);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();

        let relay = |pin: Option<SocketAddr>| {
            let tx = Transaction::new::<GetMsg>();
            let mut visited = VisitedPeers::new(&tx);
            visited.mark_visited(own);
            let mut tried = vec![own];
            let mut retries = 0;
            relay_advance_to_next_peer(
                &op_manager,
                &instance_id,
                &mut tried,
                &mut retries,
                &visited,
                &[],
                pin,
            )
            .expect("a next hop")
        };
        // Not routing decisions.
        let mut tried = vec![own];
        let mut retries = 0;
        assert!(advance_to_next_peer(&op_manager, &instance_id, &mut tried, &mut retries).is_ok());
        // The relay's own next hop: a captured GET decision.
        let (routed, routed_addr) = relay(None);
        // A probe of that peer, then the same peer pinned: a bypass, which
        // supersedes the capture.
        assert!(first_hop_candidate(&op_manager, &instance_id, routed_addr).is_some());
        let (pinned, _) = relay(Some(routed_addr));
        assert_eq!(pinned, routed);

        let lines = lines_through_sentinel(&recorder, &path);
        let kinds: Vec<&str> = lines.iter().map(|l| l["kind"].as_str().unwrap()).collect();
        assert_eq!(
            kinds,
            ["start", "decision", "decision_uncaptured", "peers"],
            "{lines:?}"
        );
        assert_eq!(lines[1]["op"], "GET");
        let chosen = lines[1]["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["selected_position"] == 0)
            .unwrap()["peer"]
            .clone();
        assert_eq!(chosen, dataset::peer_hash(&routed));
        assert_eq!(lines[2]["reason"], "pinned_first_hop");
        assert_eq!(lines[2]["op"], "GET");
        assert_eq!(
            lines[2]["selected"],
            serde_json::json!([dataset::peer_hash(&pinned)])
        );
    }
}

#[cfg(test)]
mod evicted_copy_fallback_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;

    /// A relay's routing-exhausted fallback must not be an evicted copy that is
    /// awaiting reclamation: it no longer receives updates, so serving it
    /// answers a read from a frozen copy. A hosted contract keeps being served.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_stale_fallback_is_not_an_evicted_unhosted_copy() {
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("get-fallback-evicted", 1).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x5a; 32]),
            freenet_stdlib::prelude::CodeHash::new([0x5b; 32]),
        );
        *store.lock() = Some((key, WrappedState::new(vec![1; 8])));
        assert!(!op_manager.ring.is_hosting_contract(&key));
        assert!(!op_manager.interest_manager.has_local_interest(&key));

        let (served, fallback) =
            check_local_with_interest_gate(&op_manager, key.id(), false, false)
                .await
                .expect("the handler is not overloaded here");
        assert!(served.is_none());
        assert!(
            fallback.is_none(),
            "an evicted, unreclaimed copy must not be offered as the stale fallback"
        );

        op_manager.ring.host_contract(
            key,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        assert!(op_manager.ring.is_hosting_contract(&key));
        let (served, fallback) =
            check_local_with_interest_gate(&op_manager, key.id(), false, false)
                .await
                .expect("the handler is not overloaded here");
        assert!(
            served.is_some() || fallback.is_some(),
            "a hosted contract's local copy is served or kept as the fallback"
        );
    }
}

/// ANT-2026-K0YQ8CG4: a full relay lane on this node.
#[cfg(test)]
mod relay_overload_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::{
        LocalStore, op_manager_with_peers_and_store, overload_relay_lane,
    };
    use crate::operations::test_utils::MockNetworkBridge;
    use std::time::Duration;

    type Sent = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    /// Record every GET message handed to the event loop; no waiter is answered.
    fn record_sends(mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if crate::message::MessageStats::id(&msg).transaction_type()
                    == crate::message::TransactionType::Get
                {
                    log.lock().push((msg.clone(), target));
                }
                held.push(reply_tx);
            }
        });
        sent
    }

    fn hosted_contract(op_manager: &OpManager, store: &LocalStore, seed: u8) -> ContractKey {
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            freenet_stdlib::prelude::CodeHash::new([seed; 32]),
        );
        *store.lock() = Some((key, WrappedState::new(vec![1; 8])));
        op_manager.ring.host_contract(
            key,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        key
    }

    /// M2: the node's own GET of a contract it holds is answered locally even
    /// while the relay lane refuses: it queries on the client lane. A peer's
    /// relay GET of the same contract sees the overload.
    ///
    /// FALSIFY: send the loopback query through `notify_contract_handler_relay`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_nodes_own_get_is_answered_through_a_full_relay_lane() {
        let label = "get-overload-loopback";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 1).await;
        let key = hosted_contract(&op_manager, &store, 0x61);
        overload_relay_lane(label);

        let own = check_local_with_interest_gate(&op_manager, key.id(), false, true)
            .await
            .expect("the node's own query is not refused");
        assert!(
            own.0.is_some() || own.1.is_some(),
            "the node's own GET finds the contract it holds"
        );
        assert!(
            matches!(
                check_local_with_interest_gate(&op_manager, key.id(), false, false).await,
                Err(HandlerOverloaded)
            ),
            "a peer's relay GET sees the overload"
        );
    }

    /// A relay GET the handler refuses for overload is answered `NotFound`
    /// upstream and is NOT forwarded, and is counted as an overload NotFound.
    ///
    /// FALSIFY: map the overload to `(None, None)` for a peer's GET (the GET is
    /// then forwarded to a ring peer).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_overloaded_relay_get_answers_not_found_without_forwarding() {
        let label = "get-overload-no-forward";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        overload_relay_lane(label);
        let sent = record_sends(rx);
        let upstream: SocketAddr = "10.0.0.42:31337".parse().unwrap();
        let tx = Transaction::new::<GetMsg>();
        let before = crate::operations::relay_admission::telemetry_counts().1;
        start_relay_get(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            ContractInstanceId::new([0x62; 32]),
            op_manager.ring.max_hops_to_live,
            upstream,
            false,
            VisitedPeers::new(&tx),
            false,
            false,
        )
        .await
        .expect("the relay starts");
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let sent = sent.lock().clone();
        assert!(
            sent.iter().any(|(msg, target)| *target == Some(upstream)
                && matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                        result: GetMsgResult::NotFound,
                        ..
                    }))
                )),
            "NotFound goes upstream, got {sent:?}"
        );
        assert!(
            sent.iter().all(|(_, target)| *target == Some(upstream)),
            "nothing is forwarded downstream, got {sent:?}"
        );
        assert!(
            crate::operations::relay_admission::telemetry_counts().1 > before,
            "the overload NotFound is counted"
        );
    }

    /// A remote GET whose `upstream_addr` equals `own_addr` (with
    /// `originator_loopback = false`) must still hit `relay_driver_admission`
    /// and shed on an overloaded relay lane instead of bypassing as loopback.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_get_non_loopback_matching_own_addr_is_not_exempt() {
        let label = "get-non-loopback-own-addr";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        overload_relay_lane(label);
        let sent = record_sends(rx);
        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");

        let held: Vec<_> = (0..crate::operations::relay_admission::PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(own_addr)
                    .expect("fill own_addr cap")
            })
            .collect();

        let tx_refused = Transaction::new::<GetMsg>();
        start_relay_get(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_refused,
            ContractInstanceId::new([0x63; 32]),
            op_manager.ring.max_hops_to_live,
            own_addr,
            false,
            VisitedPeers::new(&tx_refused),
            false,
            false,
        )
        .await
        .expect("refused relay starts cleanly");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "non-loopback GET matching own_addr must still hit relay_driver_admission"
        );

        // Once admitted, an overloaded relay lane must still shed with NotFound
        // rather than forwarding downstream or querying on ClientLocal.
        drop(held);
        let tx_shed = Transaction::new::<GetMsg>();
        start_relay_get(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_shed,
            ContractInstanceId::new([0x64; 32]),
            op_manager.ring.max_hops_to_live,
            own_addr,
            false,
            VisitedPeers::new(&tx_shed),
            false,
            false,
        )
        .await
        .expect("admitted relay starts");
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let sent = sent.lock().clone();
        assert!(
            sent.iter().any(|(msg, target)| *target == Some(own_addr)
                && matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                        id,
                        result: GetMsgResult::NotFound,
                        ..
                    })) if *id == tx_shed
                )),
            "non-loopback GET matching own_addr must shed on overloaded relay lane: {sent:?}"
        );
        assert!(
            !sent.iter().any(|(msg, _)| matches!(
                msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, .. })) if *id == tx_shed
            )),
            "non-loopback GET matching own_addr must not forward when relay lane is overloaded: {sent:?}"
        );
    }

    /// `relay_send_found` with `upstream_addr == own_addr` and
    /// `originator_loopback == false` must dispatch over the wire to
    /// `Some(own_addr)` instead of taking the `send_local_loopback` (`None`)
    /// branch.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_send_found_non_loopback_matching_own_addr_uses_wire_send() {
        use crate::message::MessageStats;
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("get-send-found-own-addr-non-lb", 1).await;
        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let bridge = MockNetworkBridge::new();
        let key = crate::operations::test_utils::make_contract_key(77);
        let tx = Transaction::new::<GetMsg>();
        relay_send_found(
            &op_manager,
            &bridge,
            tx,
            *key.id(),
            own_addr,
            false,
            key,
            WrappedState::new(vec![0x77u8; 32]),
            None,
            1,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .expect("relay_send_found succeeds");

        let mut target_for_tx = None;
        while let Ok((_reply, msg, target)) = rx.try_recv() {
            if *msg.id() == tx {
                target_for_tx = Some(target);
                break;
            }
        }
        assert_eq!(
            target_for_tx,
            Some(Some(own_addr)),
            "non-loopback relay_send_found matching own_addr must target Some(own_addr), not loopback None"
        );
    }
}

/// `relay_send_found` charges every response it streams to
/// the node's outbound payload budget before the header goes out, and
/// concurrent streams of one response share one serialized copy.
#[cfg(test)]
mod outbound_budget_relay_tests {
    use super::*;
    use crate::node::OpExecutionPayload;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;
    use crate::operations::test_utils::{MockNetworkBridge, make_contract_key};

    /// Above the 64 KiB streaming threshold.
    const STATE_LEN: usize = 100_000;

    fn upstream(host: u8, port: u16) -> SocketAddr {
        SocketAddr::from(([10, 9, 0, host], port))
    }

    /// Streaming headers the driver handed to the event loop, by target.
    fn headers(rx: &mut tokio::sync::mpsc::Receiver<OpExecutionPayload>) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        while let Ok((_, msg, target)) = rx.try_recv() {
            if matches!(
                msg,
                NetMessage::V1(crate::message::NetMessageV1::Get(
                    GetMsg::ResponseStreaming { .. }
                ))
            ) {
                out.push(target.expect("a wire-bound header"));
            }
        }
        out
    }

    async fn send(
        op_manager: &OpManager,
        bridge: &MockNetworkBridge,
        to: SocketAddr,
        seed: u8,
    ) -> Result<(), OpError> {
        let key = make_contract_key(seed);
        relay_send_found(
            op_manager,
            bridge,
            Transaction::new::<GetMsg>(),
            *key.id(),
            to,
            false,
            key,
            WrappedState::new(vec![seed; STATE_LEN]),
            None,
            1,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
    }

    /// A response over the source's cap is refused BEFORE its header is sent:
    /// a header with no stream behind it would leave the upstream waiting.
    #[tokio::test]
    async fn a_refused_response_sends_nothing() {
        let (op_manager, mut rx, _peers, _guards) =
            op_manager_with_peers("get-budget-refuse", 1).await;
        // P fits one response, not two.
        op_manager
            .outbound_payload_budget
            .set_caps_for_test(64 * STATE_LEN as u64, 3 * STATE_LEN as u64 / 2);
        let bridge = MockNetworkBridge::new();
        let to = upstream(1, 1000);
        send(&op_manager, &bridge, to, 1).await.expect("first fits");
        assert_eq!(headers(&mut rx), vec![to]);
        assert_eq!(bridge.sent_streams().len(), 1);

        // A different contract, another port on the same host: same source.
        let refused = send(&op_manager, &bridge, upstream(1, 2000), 2).await;
        assert!(refused.is_err(), "over the source's cap");
        assert!(
            headers(&mut rx).is_empty(),
            "no header for a refused response"
        );
        assert_eq!(bridge.sent_streams().len(), 1, "no stream either");
        assert_eq!(op_manager.outbound_payload_budget.refused_totals().0, 1);
    }

    /// Two sources that each fill their share do not lock a third out.
    #[tokio::test]
    async fn two_saturated_sources_leave_a_third_served() {
        let (op_manager, mut rx, _peers, _guards) =
            op_manager_with_peers("get-budget-three", 1).await;
        let len = STATE_LEN as u64;
        // P holds two responses; G holds nine.
        op_manager
            .outbound_payload_budget
            .set_caps_for_test(9 * len, 5 * len / 2);
        let bridge = MockNetworkBridge::new();
        for host in 1..=2u8 {
            let mut served = 0;
            for seed in 0..10u8 {
                let to = upstream(host, 1000 + u16::from(seed));
                if send(&op_manager, &bridge, to, 10 * host + seed)
                    .await
                    .is_ok()
                {
                    served += 1;
                }
            }
            assert_eq!(served, 2, "source {host} is held to its cap");
        }
        send(&op_manager, &bridge, upstream(3, 1), 99)
            .await
            .expect("a third source is still served");
        assert_eq!(headers(&mut rx).len(), 5);
    }

    /// The bound must not break legitimate large GETs: with the budget a
    /// typical 8 GiB host gets (G = 512 MiB, P = 128 MiB), a contract at
    /// MAX_STATE_SIZE is served to several peers at once, and a second
    /// largest contract to a peer that already holds one.
    #[tokio::test]
    async fn a_largest_state_get_is_served_to_several_peers_at_once() {
        let (op_manager, mut rx, _peers, _guards) =
            op_manager_with_peers("get-budget-large", 1).await;
        let max = crate::wasm_runtime::MAX_STATE_SIZE;
        op_manager
            .outbound_payload_budget
            .set_caps_for_test(512 * 1024 * 1024, 128 * 1024 * 1024);
        let bridge = MockNetworkBridge::new();
        let key = make_contract_key(5);
        let mut targets = Vec::new();
        for host in 1..=4u8 {
            let to = upstream(host, 1000);
            relay_send_found(
                &op_manager,
                &bridge,
                Transaction::new::<GetMsg>(),
                *key.id(),
                to,
                false,
                key,
                WrappedState::new(vec![5; max]),
                None,
                1,
                crate::node::OutboundStreamKind::GetServe,
            )
            .await
            .expect("a largest-state response is served");
            targets.push(to);
        }
        // Another contract of the largest size to a peer already holding one.
        let key2 = make_contract_key(6);
        relay_send_found(
            &op_manager,
            &bridge,
            Transaction::new::<GetMsg>(),
            *key2.id(),
            upstream(1, 2000),
            false,
            key2,
            WrappedState::new(vec![6; max]),
            None,
            1,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .expect("a second largest state to a source holding one is served");
        assert_eq!(headers(&mut rx).len(), 5);
        assert_eq!(bridge.sent_streams().len(), 5);
        assert_eq!(op_manager.outbound_payload_budget.refused_totals(), (0, 0));
        // Four streams of one copy plus the other contract's copy.
        assert!(op_manager.outbound_payload_budget.node_total() <= 2 * (max as u64 + 4096));
    }

    /// Concurrent GETs for one contract to different peers share one
    /// serialized copy: the node is charged once and both streams carry the
    /// same bytes. The charge goes when the transport drops them.
    #[tokio::test]
    async fn concurrent_streams_share_one_copy() {
        let (op_manager, _rx, _peers, _guards) = op_manager_with_peers("get-budget-share", 1).await;
        let budget = op_manager.outbound_payload_budget.clone();
        let bridge = MockNetworkBridge::new();
        send(&op_manager, &bridge, upstream(1, 1), 5).await.unwrap();
        send(&op_manager, &bridge, upstream(2, 1), 5).await.unwrap();
        let streams = bridge.sent_streams();
        assert_eq!(streams.len(), 2);
        assert_eq!(streams[0].2.as_ptr(), streams[1].2.as_ptr(), "one copy");
        let len = streams[0].2.len() as u64;
        let key = make_contract_key(5);
        let shared = crate::node::outbound_budget::SharedPayloadKey {
            contract: key,
            state_hash: blake3::hash(&[5u8; STATE_LEN]).into(),
            kind: crate::node::outbound_budget::SharedPayloadKind::Legacy {
                includes_contract: false,
            },
        };
        assert_eq!(budget.shared_strong_count(&shared), 2);
        assert_eq!(budget.node_total(), len, "counted once");
        assert_eq!(
            budget.charged_to(upstream(1, 9)),
            len,
            "each source per stream"
        );
        assert_eq!(budget.charged_to(upstream(2, 9)), len);
        // The bytes decode as the response the upstream expects.
        let decoded: GetStreamingPayload = bincode::deserialize(&streams[0].2).unwrap();
        assert_eq!(decoded.key, key);
        drop(streams);
        bridge.clear();
        assert_eq!(budget.node_total(), 0, "released with the last reference");
        assert_eq!(budget.charged_to(upstream(1, 9)), 0);
        assert_eq!(budget.shared_entries(), 0);
    }
}

/// A GET reply reaches the hosting cache only if it is the contract that was
/// asked for and this node ends up holding its state (or already hosted it).
#[cfg(test)]
mod reply_hosting_gate_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::{
        op_manager_with_peers_and_store, reject_stores,
    };
    use crate::operations::test_utils::make_contract_key;
    use freenet_stdlib::prelude::CodeHash;

    /// A container and the key derived from it (code hash included).
    fn contract(seed: u8) -> (ContractContainer, ContractKey) {
        let container = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            std::sync::Arc::new(ContractCode::from(vec![1u8, 2, 3])),
            Parameters::from(vec![seed]),
        )));
        let key = container.key();
        (container, key)
    }

    struct Delivery {
        outcome: CacheOutcome,
        reply_hosted: bool,
        incumbent_hosted: bool,
        hosted_count: usize,
        client_access: bool,
    }

    /// Host one unrelated incumbent, then deliver `state` for `reply_key` while
    /// answering a GET for `requested`.
    async fn deliver(
        label: &str,
        reject: bool,
        requested: ContractInstanceId,
        reply_key: ContractKey,
        container: Option<ContractContainer>,
        client: bool,
        preload_held: bool,
    ) -> Delivery {
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 1).await;
        let incumbent = make_contract_key(90);
        op_manager.ring.host_contract(
            incumbent,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        if preload_held {
            *store.lock() = Some((reply_key, WrappedState::new(vec![1; 4])));
            op_manager.ring.host_contract(
                reply_key,
                4,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::Other,
            );
        }
        let before = op_manager.ring.hosting_contracts_count();
        if reject {
            reject_stores(label);
        }
        let outcome = cache_contract_locally(
            &op_manager,
            &requested,
            reply_key,
            WrappedState::new(vec![9; 16]),
            container,
            client,
            crate::ring::HostingCause::Other,
            false,
            crate::ring::DemandOrigin::Other,
        )
        .await;
        let hosted_count = op_manager.ring.hosting_contracts_count();
        assert!(hosted_count >= before.min(2));
        Delivery {
            outcome,
            reply_hosted: op_manager.ring.is_hosting_contract(&reply_key),
            incumbent_hosted: op_manager.ring.is_hosting_contract(&incumbent),
            hosted_count,
            client_access: op_manager.ring.has_recent_local_client_access(&reply_key),
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_accepted_reply_is_hosted() {
        let (code, key) = contract(11);
        let d = deliver(
            "gate-accept",
            false,
            *key.id(),
            key,
            Some(code),
            false,
            false,
        )
        .await;
        assert!(d.outcome.accepted_remote && d.outcome.local_copy);
        assert!(d.reply_hosted && d.incumbent_hosted);
        assert_eq!(d.hosted_count, 2);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_reply_the_executor_rejects_is_not_hosted() {
        let (code, key) = contract(12);
        let d = deliver(
            "gate-reject",
            true,
            *key.id(),
            key,
            Some(code),
            false,
            false,
        )
        .await;
        assert_eq!(d.outcome, CacheOutcome::default());
        assert!(
            !d.reply_hosted,
            "a rejected reply must not enter the hosting cache"
        );
        assert!(d.incumbent_hosted, "the hosted contract is untouched");
        assert_eq!(d.hosted_count, 1);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_reply_for_a_different_contract_is_not_hosted() {
        let (code, key) = contract(14);
        let (_, asked) = contract(13);
        let d = deliver(
            "gate-mismatch",
            false,
            *asked.id(),
            key,
            Some(code),
            false,
            false,
        )
        .await;
        assert_eq!(d.outcome, CacheOutcome::default());
        assert!(
            !d.reply_hosted,
            "a reply for another contract must not be hosted"
        );
        assert!(d.incumbent_hosted);
        assert_eq!(d.hosted_count, 1);
    }

    /// The reply names the requested instance but its code derives another key.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_reply_whose_code_does_not_match_its_key_is_not_hosted() {
        let (code, real) = contract(15);
        let named = ContractKey::from_id_and_code(*real.id(), CodeHash::new([0x77; 32]));
        let d = deliver(
            "gate-codehash",
            false,
            *real.id(),
            named,
            Some(code),
            false,
            false,
        )
        .await;
        assert_eq!(d.outcome, CacheOutcome::default());
        assert!(!d.reply_hosted);
        assert_eq!(d.hosted_count, 1);
    }

    /// A contract this node already hosts keeps its read refresh, and reports
    /// that it holds state, when the executor rejects the incoming state.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_held_contract_stays_hosted_when_the_reply_is_rejected() {
        let (code, key) = contract(16);
        let d = deliver("gate-held", true, *key.id(), key, Some(code), true, true).await;
        assert!(d.outcome.local_copy, "a held copy answers the read");
        assert!(
            !d.outcome.accepted_remote,
            "an older local copy is not accepted remote state"
        );
        assert!(d.reply_hosted && d.incumbent_hosted);
        assert_eq!(d.hosted_count, 2);
        assert!(d.client_access, "the client read of a held contract counts");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn client_access_is_marked_only_for_state_this_node_holds() {
        let (code, key) = contract(17);
        let rejected = deliver(
            "gate-client-rej",
            true,
            *key.id(),
            key,
            Some(code.clone()),
            true,
            false,
        )
        .await;
        assert!(!rejected.client_access);
        let accepted = deliver(
            "gate-client-ok",
            false,
            *key.id(),
            key,
            Some(code),
            true,
            false,
        )
        .await;
        assert!(accepted.client_access);
    }

    /// A code-less reply carrying the bytes the store already holds is hosted
    /// under the key the store has, not the code hash the reply names.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn identical_bytes_are_hosted_under_the_stored_key() {
        let (_, real) = contract(20);
        let named = ContractKey::from_id_and_code(*real.id(), CodeHash::new([0x66; 32]));
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("gate-stored-key", 1).await;
        *store.lock() = Some((real, WrappedState::new(vec![5; 8])));
        let outcome = cache_contract_locally(
            &op_manager,
            real.id(),
            named,
            WrappedState::new(vec![5; 8]),
            None,
            false,
            crate::ring::HostingCause::Other,
            false,
            crate::ring::DemandOrigin::Other,
        )
        .await;
        assert!(outcome.accepted_remote && outcome.local_copy);
        let hosted = op_manager.ring.hosting_contract_keys();
        assert_eq!(hosted.len(), 1);
        assert_eq!(
            hosted[0].code_hash(),
            real.code_hash(),
            "hosted under the stored key, not the named one"
        );
    }

    /// A rejected reply for a held contract refreshes the entry, charged at the
    /// size of the copy held (4 bytes), not the size the entry had (2) or the
    /// rejected reply's (16).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_rejected_reply_refreshes_a_held_entry_at_the_held_size() {
        let (code, key) = contract(21);
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("gate-held-size", 1).await;
        *store.lock() = Some((key, WrappedState::new(vec![1; 4])));
        op_manager.ring.host_contract(
            key,
            2,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        assert_eq!(op_manager.ring.hosting_contract_size(&key), 2);
        // A second hosted contract, touched after `key`: `key` is the older one.
        let newer = make_contract_key(91);
        op_manager.ring.host_contract(
            newer,
            4,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        let recency = |wanted: &ContractKey| {
            op_manager
                .ring
                .dashboard_hosting_snapshot()
                .contracts
                .iter()
                .find(|row| row.key_full == wanted.to_string())
                .map(|row| row.recency_seq)
                .expect("the contract is hosted")
        };
        assert!(recency(&key) < recency(&newer));
        reject_stores("gate-held-size");
        let held = cache_contract_locally(
            &op_manager,
            key.id(),
            key,
            WrappedState::new(vec![9; 16]),
            Some(code),
            false,
            crate::ring::HostingCause::Other,
            false,
            crate::ring::DemandOrigin::Other,
        )
        .await;
        assert!(held.local_copy && !held.accepted_remote);
        assert_eq!(op_manager.ring.hosting_contract_size(&key), 4);
        assert!(
            recency(&key) > recency(&newer),
            "the read must reset the held entry's recency, not only its size"
        );
    }

    /// The streamed originator path compares the stream header with the id the
    /// GET asked for, before claiming anything.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stream_header_for_another_contract_is_refused_before_the_claim() {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("gate-stream", 1).await;
        let (_, header_key) = contract(19);
        let (_, asked) = contract(18);
        let failure = assemble_and_cache_stream(
            &op_manager,
            SocketAddr::from(([10, 8, 0, 1], 4000)),
            StreamId::next(),
            header_key,
            asked.id(),
            false,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
        )
        .await
        .expect_err("a header for another contract must be refused");
        assert!(failure.peer_caused);
        assert!(
            failure.message.contains("not the requested contract"),
            "refused for the header mismatch, not for a claim timeout: {}",
            failure.message
        );
        assert!(!op_manager.ring.is_hosting_contract(&header_key));
    }
}

#[cfg(test)]
mod code_hash_first_get_tests {
    use super::*;
    use crate::node::CODE_HASH_FIRST_MIN_VERSION;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use crate::operations::test_utils::MockNetworkBridge;

    async fn fetch_remote_code_once(
        op_manager: &OpManager,
        peer_addr: SocketAddr,
        code_hash: CodeHash,
    ) -> Result<Arc<ContractCode<'static>>, AssemblyFailure> {
        fetch_remote_code_once_with_deadline(op_manager, peer_addr, code_hash, None).await
    }

    fn clean_contract(
        param_seed: u8,
    ) -> (ContractContainer, ContractKey, Arc<ContractCode<'static>>) {
        let wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let code = Arc::new(ContractCode::from(wasm));
        let params = Parameters::from(vec![param_seed]);
        let container = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            code.clone(),
            params,
        )));
        let key = container.key();
        (container, key, code)
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_send_found_emits_code_hash_for_capable_peer_and_legacy_for_pre_floor() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-get-gate", 2).await;
        let capable_addr = peers[0].socket_addr().unwrap();
        let legacy_addr = peers[1].socket_addr().unwrap();

        let pre_floor_version = (
            CODE_HASH_FIRST_MIN_VERSION.0,
            CODE_HASH_FIRST_MIN_VERSION.1,
            CODE_HASH_FIRST_MIN_VERSION.2 - 1,
        );
        op_manager
            .ring
            .connection_manager
            .record_remote_version(capable_addr, Some(CODE_HASH_FIRST_MIN_VERSION));
        op_manager
            .ring
            .connection_manager
            .record_remote_version(legacy_addr, Some(pre_floor_version));

        let (container, key, code) = clean_contract(1);
        let tx_new = Transaction::new::<GetMsg>();
        relay_send_found(
            &op_manager,
            &MockNetworkBridge::new(),
            tx_new,
            *key.id(),
            capable_addr,
            false,
            key,
            WrappedState::new(vec![1, 2, 3]),
            Some(container.clone()),
            2,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .expect("capable peer send succeeds");

        assert!(
            op_manager
                .contract_code_cache
                .get(key.code_hash())
                .is_some(),
            "sending ResponseCodeHash must populate contract_code_cache for immediate FetchCode"
        );

        let (_cb, sent_new, target_new) = rx.recv().await.expect("capable msg");
        match (sent_new, target_new) {
            (
                NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHash {
                    id,
                    key: sent_key,
                    params,
                    hop_count,
                    ..
                })),
                Some(t),
            ) => {
                assert_eq!(id, tx_new);
                assert_eq!(t, capable_addr);
                assert_eq!(sent_key, key);
                assert_eq!(params.as_ref(), &[1]);
                assert_eq!(hop_count, 2);
            }
            other => panic!(
                "expected ResponseCodeHash for >= CODE_HASH_FIRST_MIN_VERSION peer, got {other:?}"
            ),
        }

        // Non-WASM synthetic contract must fall back to legacy GetMsg::Response even
        // for a CODE_HASH_FIRST_MIN_VERSION-capable peer so relays never send uncacheable ResponseCodeHash.
        let non_wasm_code = Arc::new(ContractCode::from(vec![0xDE, 0xAD, 0xBE, 0xEF]));
        let non_wasm_container = ContractContainer::Wasm(ContractWasmAPIVersion::V1(
            WrappedContract::new(non_wasm_code, Parameters::from(vec![2])),
        ));
        let non_wasm_key = non_wasm_container.key();
        let tx_non_wasm = Transaction::new::<GetMsg>();
        relay_send_found(
            &op_manager,
            &MockNetworkBridge::new(),
            tx_non_wasm,
            *non_wasm_key.id(),
            capable_addr,
            false,
            non_wasm_key,
            WrappedState::new(vec![4, 5, 6]),
            Some(non_wasm_container),
            2,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .expect("non-wasm legacy fallback succeeds");
        let (_cb, sent_non_wasm, target_non_wasm) = rx.recv().await.expect("non-wasm msg");
        assert_eq!(target_non_wasm, Some(capable_addr));
        assert!(
            matches!(
                sent_non_wasm,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response { id, .. }))
                    if id == tx_non_wasm
            ),
            "non-WASM contract must emit legacy GetMsg::Response, got {sent_non_wasm:?}"
        );

        // Pre-floor peer must receive legacy GetMsg::Response with full contract.
        let tx_old = Transaction::new::<GetMsg>();
        relay_send_found(
            &op_manager,
            &MockNetworkBridge::new(),
            tx_old,
            *key.id(),
            legacy_addr,
            false,
            key,
            WrappedState::new(vec![1, 2, 3]),
            Some(container),
            2,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .expect("legacy peer send succeeds");

        let (_cb, sent_old, target_old) = rx.recv().await.expect("legacy msg");
        match (sent_old, target_old) {
            (
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    id,
                    result:
                        GetMsgResult::Found {
                            key: sent_key,
                            value,
                        },
                    ..
                })),
                Some(t),
            ) => {
                assert_eq!(id, tx_old);
                assert_eq!(t, legacy_addr);
                assert_eq!(sent_key, key);
                assert_eq!(
                    value
                        .contract
                        .expect("legacy peer must get full WASM")
                        .data(),
                    code.data()
                );
            }
            other => panic!("expected legacy GetMsg::Response for pre-floor peer, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn resolve_code_hash_contract_hits_locally_and_fetches_remotely_on_miss() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-get-resolve", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();

        // 1. Local cache hit: resolves without sending any FetchCode over the wire.
        let (_c1, key1, code) = clean_contract(10);
        let (_c2, key2, _) = clean_contract(20);
        op_manager.cache_recent_code(code.clone());
        let resolved = resolve_code_hash_contract(
            &op_manager,
            peer_addr,
            key2,
            Parameters::from(vec![20]),
            crate::contract::Priority::ClientLocal,
        )
        .await
        .expect("shared code hash must hit locally for brand-new instance");
        assert_eq!(resolved.key(), key2);
        assert!(
            rx.try_recv().is_err(),
            "local code hit must send zero network FetchCode messages"
        );

        // 2. Forged params (even for uncached code!) must be rejected with zero FetchCode.
        let forged_err = resolve_code_hash_contract(
            &op_manager,
            peer_addr,
            key1,
            Parameters::from(vec![99]),
            crate::contract::Priority::ClientLocal,
        )
        .await
        .unwrap_err();
        assert!(forged_err.peer_caused);
        assert!(rx.try_recv().is_err());

        // 3. Cache miss triggers single-hop FetchCode -> CodeResponse and caches verified code.
        op_manager.contract_code_cache.invalidate(key2.code_hash());
        let code_bytes = code.data().to_vec();
        let responder = tokio::spawn(async move {
            while let Some((cb, msg, _target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg
                {
                    let reply = NetMessage::from(GetMsg::CodeResponse {
                        id,
                        code_hash,
                        code: Some(code_bytes),
                    });
                    cb.send(crate::node::WaiterReply::Reply(reply))
                        .await
                        .expect("deliver CodeResponse");
                    break;
                }
            }
        });

        let fetched = resolve_code_hash_contract(
            &op_manager,
            peer_addr,
            key2,
            Parameters::from(vec![20]),
            crate::contract::Priority::ClientLocal,
        )
        .await
        .expect("remote FetchCode must reconstruct and verify contract");
        responder.await.unwrap();
        assert_eq!(fetched.key(), key2);
        assert!(
            op_manager
                .contract_code_cache
                .get(key2.code_hash())
                .is_some(),
            "verified fetched code must be cached in contract_code_cache"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn fetch_remote_code_rejects_adversarial_replies_without_poisoning_cache() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-get-adv", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, code) = clean_contract(33);
        let expected_hash = *key.code_hash();

        // 1. Corrupted CodeResponse bytes fail BLAKE3 check and do not enter cache.
        let responder = tokio::spawn(async move {
            let (cb, msg, _) = rx.recv().await.expect("FetchCode #1");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                panic!("expected FetchCode");
            };
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponse {
                    id,
                    code_hash,
                    code: Some(vec![0x00, 0x61, 0x73, 0x6d, 0xFF, 0xFF, 0xFF, 0xFF]),
                },
            )))
            .await
            .unwrap();

            // 2. CodeResponse { code: None } -> peer_caused = true.
            let (cb, msg, _) = rx.recv().await.expect("FetchCode #2");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                panic!("expected FetchCode");
            };
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponse {
                    id,
                    code_hash,
                    code: None,
                },
            )))
            .await
            .unwrap();

            // 3. Oversized CodeResponseStreaming (> MAX_MODULE_BYTES) rejected before claim.
            let (cb, msg, _) = rx.recv().await.expect("FetchCode #3");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                panic!("expected FetchCode");
            };
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponseStreaming {
                    id,
                    code_hash,
                    stream_id: StreamId::next(),
                    total_size: crate::wasm_runtime::MAX_MODULE_BYTES as u64 + 1,
                },
            )))
            .await
            .unwrap();

            // 4. Unexpected reply variant blames nobody (`peer_caused == false`).
            let (cb, msg, _) = rx.recv().await.expect("FetchCode #4");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, .. })) = msg else {
                panic!("expected FetchCode");
            };
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::ForwardingAck {
                    id,
                    instance_id: *key.id(),
                },
            )))
            .await
            .unwrap();

            // 5. Non-WASM bytes with matching hash must fail structural parse and NOT pollute cache.
            let (cb, msg, _) = rx.recv().await.expect("FetchCode #5");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                panic!("expected FetchCode");
            };
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponse {
                    id,
                    code_hash,
                    code: Some(vec![0xDE, 0xAD, 0xBE, 0xEF]),
                },
            )))
            .await
            .unwrap();

            // 6. Dropped callback (`NotificationError`) blames nobody (`peer_caused == false`).
            let (cb, _msg, _) = rx.recv().await.expect("FetchCode #6");
            drop(cb);
            rx
        });

        let err1 = fetch_remote_code_once(&op_manager, peer_addr, expected_hash)
            .await
            .unwrap_err();
        assert!(err1.peer_caused);
        assert!(op_manager.contract_code_cache.get(&expected_hash).is_none());

        let err2 = fetch_remote_code_once(&op_manager, peer_addr, expected_hash)
            .await
            .unwrap_err();
        assert!(err2.peer_caused);

        let err3 = fetch_remote_code_once(&op_manager, peer_addr, expected_hash)
            .await
            .unwrap_err();
        assert!(err3.peer_caused);
        assert!(
            err3.message.contains("MAX_MODULE_BYTES"),
            "got: {}",
            err3.message
        );

        let err4 = fetch_remote_code_once(&op_manager, peer_addr, expected_hash)
            .await
            .unwrap_err();
        assert!(
            !err4.peer_caused,
            "unexpected reply must blame nobody (operations.md)"
        );

        let garbage = ContractCode::from(vec![0xDE, 0xAD, 0xBE, 0xEF]);
        let garbage_params = Parameters::from(vec![7]);
        let garbage_key = ContractKey::from_params_and_code(&garbage_params, &garbage);
        let err5 = resolve_code_hash_contract(
            &op_manager,
            peer_addr,
            garbage_key,
            garbage_params,
            crate::contract::Priority::NetworkRelay,
        )
        .await
        .unwrap_err();
        assert!(err5.peer_caused);
        assert!(
            op_manager
                .contract_code_cache
                .get(garbage_key.code_hash())
                .is_none(),
            "non-WASM bytes must never pollute shared contract_code_cache"
        );

        let err6 = fetch_remote_code_once(&op_manager, peer_addr, expected_hash)
            .await
            .unwrap_err();
        assert!(
            !err6.peer_caused,
            "local NotificationError must blame nobody (operations.md)"
        );

        let _rx = responder.await.unwrap();
        let _ = code;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_code_fetch_responder_inline_streaming_miss_and_dedup() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-responder", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, code) = clean_contract(44);
        let bridge = MockNetworkBridge::new();

        // 1. Miss replies CodeResponse { code: None }.
        let tx_miss = Transaction::new::<GetMsg>();
        start_code_fetch_responder(
            op_manager.clone(),
            bridge.clone(),
            tx_miss,
            *key.code_hash(),
            peer_addr,
        )
        .await
        .unwrap();
        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("miss reply timeout")
            .expect("miss reply");
        assert_eq!(target, Some(peer_addr));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
                id,
                code: None,
                ..
            })) if id == tx_miss
        ));

        // 2. Inline hit replies CodeResponse { code: Some(bytes) }.
        op_manager.cache_recent_code(code.clone());
        let tx_inline = Transaction::new::<GetMsg>();
        start_code_fetch_responder(
            op_manager.clone(),
            bridge.clone(),
            tx_inline,
            *key.code_hash(),
            peer_addr,
        )
        .await
        .unwrap();
        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("inline reply timeout")
            .expect("inline reply");
        assert_eq!(target, Some(peer_addr));
        match msg {
            NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
                id,
                code_hash,
                code: Some(bytes),
            })) => {
                assert_eq!(id, tx_inline);
                assert_eq!(code_hash, *key.code_hash());
                assert_eq!(bytes, code.data());
            }
            other => panic!("expected inline CodeResponse, got {other:?}"),
        }

        // 3. Streaming hit (> streaming_threshold) emits CodeResponseStreaming + raw stream.
        let mut big_wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        // Valid WASM custom section ("pad") pushing total size > streaming_threshold (64 KiB).
        let pad_len = op_manager.streaming_threshold + 1024;
        // Custom section id = 0; payload = name_len(3) + "pad" + pad_len zeros.
        let section_body_len = 1 + 3 + pad_len;
        big_wasm.push(0x00);
        // LEB128 encode section_body_len.
        let mut n = section_body_len;
        loop {
            let mut byte = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                byte |= 0x80;
            }
            big_wasm.push(byte);
            if n == 0 {
                break;
            }
        }
        big_wasm.push(3);
        big_wasm.extend_from_slice(b"pad");
        big_wasm.resize(big_wasm.len() + pad_len, 0u8);
        let big_code = Arc::new(ContractCode::from(big_wasm));
        let big_hash = *big_code.hash();
        op_manager.cache_recent_code(big_code.clone());

        let tx_stream = Transaction::new::<GetMsg>();
        start_code_fetch_responder(
            op_manager.clone(),
            bridge.clone(),
            tx_stream,
            big_hash,
            peer_addr,
        )
        .await
        .unwrap();
        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("streaming header timeout")
            .expect("streaming header");
        assert_eq!(target, Some(peer_addr));
        let sid = match msg {
            NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponseStreaming {
                id,
                code_hash,
                stream_id,
                total_size,
            })) => {
                assert_eq!(id, tx_stream);
                assert_eq!(code_hash, big_hash);
                assert_eq!(total_size, big_code.data().len() as u64);
                stream_id
            }
            other => panic!("expected CodeResponseStreaming, got {other:?}"),
        };
        tokio::task::yield_now().await;
        let streams = bridge.sent_streams();
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].0, peer_addr);
        assert_eq!(streams[0].1, sid);
        assert_eq!(streams[0].2.as_ref(), big_code.data());

        // 4. Duplicate in-flight tx is rejected by active_relay_get_txs without spawning.
        let tx_dup = Transaction::new::<GetMsg>();
        op_manager.active_relay_get_txs.insert(tx_dup);
        start_code_fetch_responder(
            op_manager.clone(),
            bridge.clone(),
            tx_dup,
            *key.code_hash(),
            peer_addr,
        )
        .await
        .unwrap();
        tokio::task::yield_now().await;
        assert!(
            rx.try_recv().is_err(),
            "duplicate FetchCode tx must be dropped without replying"
        );
        op_manager.active_relay_get_txs.remove(&tx_dup);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn assemble_code_hash_stream_payload_rejects_mismatched_code_hash() {
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-stream-mismatch", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(55);
        let mismatched_key = ContractKey::from_id_and_code(*key.id(), CodeHash::new([0xBB; 32]));
        assert_eq!(mismatched_key, key, "ContractKey::Eq ignores code_hash");

        let payload = GetCodeHashStreamingPayload {
            key: mismatched_key,
            state: WrappedState::new(vec![1, 2, 3]),
            params: Parameters::from(vec![55]),
        };
        let bytes = bincode::serialize(&payload).unwrap();
        let total = bytes.len() as u64;
        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, total);
        handle
            .push_fragment(1, bytes::Bytes::from(bytes))
            .expect("fragment accepted");
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle);

        let err = assemble_code_hash_stream_payload(&op_manager, peer_addr, sid, key, key.id())
            .await
            .unwrap_err();
        assert!(err.peer_caused);
        assert!(
            err.message.contains("key mismatch"),
            "mismatched code_hash must be rejected despite ContractKey::Eq ignoring it: {}",
            err.message
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_send_found_code_hash_streaming_and_budget_refusal() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-stream-send", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(CODE_HASH_FIRST_MIN_VERSION));
        let (container, key, _code) = clean_contract(61);
        let big_state = WrappedState::new(vec![0x42u8; op_manager.streaming_threshold + 2048]);
        let bridge = MockNetworkBridge::new();

        // 1. Streaming code-hash response (> streaming_threshold) emits header + payload.
        let tx = Transaction::new::<GetMsg>();
        relay_send_found(
            &op_manager,
            &bridge,
            tx,
            *key.id(),
            peer_addr,
            false,
            key,
            big_state.clone(),
            Some(container.clone()),
            3,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .expect("streaming code-hash send succeeds");

        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("header timeout")
            .expect("header");
        assert_eq!(target, Some(peer_addr));
        let (sid, total_size) = match msg {
            NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHashStreaming {
                id,
                key: sent_key,
                stream_id,
                total_size,
                hop_count,
                ..
            })) => {
                assert_eq!(id, tx);
                assert_eq!(sent_key, key);
                assert_eq!(hop_count, 3);
                (stream_id, total_size)
            }
            other => panic!("expected ResponseCodeHashStreaming, got {other:?}"),
        };
        let streams = bridge.sent_streams();
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].1, sid);
        assert_eq!(streams[0].2.len() as u64, total_size);
        let decoded: GetCodeHashStreamingPayload =
            bincode::deserialize(&streams[0].2).expect("decode code-hash stream payload");
        assert_eq!(decoded.key, key);
        assert_eq!(decoded.state.as_ref(), big_state.as_ref());
        assert_eq!(decoded.params.as_ref(), &[61]);
        drop(streams);
        bridge.clear();

        // 2. Budget precheck refusal returns Err and emits ZERO header and ZERO stream.
        op_manager
            .outbound_payload_budget
            .set_caps_for_test(1024, 256);
        let _busy = op_manager
            .outbound_payload_budget
            .try_reserve_shared(
                peer_addr,
                crate::node::outbound_budget::SharedPayloadKey::for_test(91),
                128,
                || Ok::<_, std::convert::Infallible>(vec![0u8; 128]),
            )
            .expect("mark peer_addr busy");
        let tx_refused = Transaction::new::<GetMsg>();
        let err = relay_send_found(
            &op_manager,
            &bridge,
            tx_refused,
            *key.id(),
            peer_addr,
            false,
            key,
            big_state,
            Some(container),
            3,
            crate::node::OutboundStreamKind::GetServe,
        )
        .await
        .unwrap_err();
        assert!(
            format!("{err}").contains("refused"),
            "budget refusal must return Err: {err}"
        );
        assert!(rx.try_recv().is_err(), "budget refusal must send no header");
        assert!(
            bridge.sent_streams().is_empty(),
            "budget refusal must send no stream"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn fetch_remote_code_streaming_rejects_mismatched_handle_total_bytes_before_assembly() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-stream-len", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(62);
        let expected_hash = *key.code_hash();
        let sid = StreamId::next();
        // Register an incomplete stream whose transport-level total_bytes (4096)
        // disagrees with the control header's advertised total_size (100).
        // Because no fragments are pushed, calling handle.assemble() would hang
        // until stream timeout; early rejection must return immediately.
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, 4096);
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle);

        let responder = tokio::spawn(async move {
            let (cb, msg, _) = rx.recv().await.expect("FetchCode");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                panic!("expected FetchCode");
            };
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponseStreaming {
                    id,
                    code_hash,
                    stream_id: sid,
                    total_size: 100,
                },
            )))
            .await
            .unwrap();
            rx
        });

        let err = fetch_remote_code_once(&op_manager, peer_addr, expected_hash)
            .await
            .unwrap_err();
        assert!(err.peer_caused);
        assert!(
            err.message.contains("mismatches advertised"),
            "got: {}",
            err.message
        );
        let _rx = responder.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn resolve_originator_and_relay_code_hash_streaming_retry_and_exhaustion() {
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store("code-hash-resolve-steps", 2).await;
        let peer0_addr = peers[0].socket_addr().unwrap();
        let (_c, key, code) = clean_contract(63);
        let state = WrappedState::new(vec![7, 8, 9]);
        op_manager.cache_recent_code(code.clone());

        // 1. `resolve_relay_code_hash_outcome` on `StreamingCodeHash` normalizes
        // to `InlineFound` with preserved `hop_count`.
        let payload = GetCodeHashStreamingPayload {
            key,
            state: state.clone(),
            params: Parameters::from(vec![63]),
        };
        let bytes = bincode::serialize(&payload).unwrap();
        let total = bytes.len() as u64;
        let sid_relay = StreamId::next();
        let h_relay =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_relay, total);
        h_relay
            .push_fragment(1, bytes::Bytes::from(bytes.clone()))
            .unwrap();
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer0_addr, sid_relay, h_relay);

        let normalized = resolve_relay_code_hash_outcome(
            &op_manager,
            Transaction::new::<GetMsg>(),
            key.id(),
            peer0_addr,
            AttemptOutcome::Terminal(Terminal::StreamingCodeHash {
                key,
                stream_id: sid_relay,
                total_size: total,
                hop_count: 4,
            }),
            op_manager.ring.time_source.now() + GET_RELAY_TERMINAL_BUDGET,
        )
        .await
        .expect("relay StreamingCodeHash must normalize to InlineFound");
        match normalized {
            AttemptOutcome::Terminal(Terminal::InlineFound {
                key: out_key,
                state: out_state,
                contract: Some(out_c),
                hop_count,
            }) => {
                assert_eq!(out_key, key);
                assert_eq!(out_state.as_ref(), state.as_ref());
                assert_eq!(out_c.key(), key);
                assert_eq!(hop_count, 4);
            }
            AttemptOutcome::Terminal(
                Terminal::InlineFound { contract: None, .. }
                | Terminal::Streaming { .. }
                | Terminal::InlineCodeHash { .. }
                | Terminal::StreamingCodeHash { .. }
                | Terminal::LocalCompletion,
            )
            | AttemptOutcome::Retry
            | AttemptOutcome::Unexpected => panic!("expected InlineFound with contract"),
        }

        // 2. `resolve_originator_code_hash`: StreamingCodeHash happy path caches locally.
        let sid_orig = StreamId::next();
        let h_orig =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_orig, total);
        h_orig.push_fragment(1, bytes::Bytes::from(bytes)).unwrap();
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer0_addr, sid_orig, h_orig);

        let mut attempt_tx = Transaction::new::<GetMsg>();
        let mut driver = GetRetryDriver {
            op_manager: &op_manager,
            instance_id: *key.id(),
            htl: 5,
            tried: vec![peer0_addr],
            retries: 0,
            current_target: peers[0].clone(),
            attempt_visited: VisitedPeers::new(&attempt_tx),
            request_sent_at: None,
            response_received_at: None,
            saw_not_found: false,
            requests_sent: 1,
            exhaustion_reason: None,
            recorder: RouteAttemptRecorder::new(
                op_manager.ring.clone(),
                *key.id(),
                crate::node::network_status::OpType::Get,
                AttemptOrigin::Originator,
            ),
            terminal_hop: Some(peers[0].clone()),
            not_found_hops: Vec::new(),
            last_reply_wrong_key: false,
            asked_hops: Vec::new(),
            guesses_exhausted: false,
            first_hop_pin: None,
            pinned_only: false,
            first_hops: Default::default(),
        };
        let mut assembly = AssemblyOutcome::default();
        let mut failed_header = None;
        let step = resolve_originator_code_hash(
            &op_manager,
            &mut driver,
            &mut assembly,
            &mut failed_header,
            &mut attempt_tx,
            false,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
            CodeHashTerminal::Streaming {
                key,
                stream_id: sid_orig,
                total_size: total,
            },
        )
        .await;
        assert!(matches!(
            step,
            CodeHashOriginatorStep::Done(RetryLoopOutcome::Done(Terminal::Streaming { .. }))
        ));
        assert!(assembly.error.is_none());
        assert!(
            store.lock().is_some(),
            "StreamingCodeHash happy path must store state in local store"
        );

        // 3. Failure with retry budget remaining -> Retry, sets `failed_header`, mints fresh tx.
        let prev_tx = attempt_tx;
        let retry_step = resolve_originator_code_hash(
            &op_manager,
            &mut driver,
            &mut assembly,
            &mut failed_header,
            &mut attempt_tx,
            false,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
            CodeHashTerminal::Inline {
                key,
                state: state.clone(),
                params: Parameters::from(vec![99]), // forged params -> failure
                hop_count: 1,
            },
        )
        .await;
        assert!(matches!(retry_step, CodeHashOriginatorStep::Retry));
        assert!(failed_header.is_some(), "retry must record failed_header");
        assert_ne!(attempt_tx, prev_tx, "retry must mint a fresh attempt_tx");

        // 4. Failure with retry budget exhausted -> Done(Terminal::Streaming) with error set.
        driver.retries = MAX_RETRIES;
        let exhausted_step = resolve_originator_code_hash(
            &op_manager,
            &mut driver,
            &mut assembly,
            &mut failed_header,
            &mut attempt_tx,
            false,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
            CodeHashTerminal::Inline {
                key,
                state,
                params: Parameters::from(vec![99]),
                hop_count: 1,
            },
        )
        .await;
        assert!(matches!(
            exhausted_step,
            CodeHashOriginatorStep::Done(RetryLoopOutcome::Done(Terminal::Streaming { .. }))
        ));
        assert!(
            assembly.error.is_some(),
            "exhausted code-hash failure must carry error message"
        );
        drop(rx);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_code_fetch_responder_budget_refusal_and_overload_return_none() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-resp-edge", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let bridge = MockNetworkBridge::new();

        // Build a valid WASM module larger than streaming_threshold.
        let mut big_wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let pad_len = op_manager.streaming_threshold + 1024;
        let section_body_len = 1 + 3 + pad_len;
        big_wasm.push(0x00);
        let mut n = section_body_len;
        loop {
            let mut byte = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                byte |= 0x80;
            }
            big_wasm.push(byte);
            if n == 0 {
                break;
            }
        }
        big_wasm.push(3);
        big_wasm.extend_from_slice(b"pad");
        big_wasm.resize(big_wasm.len() + pad_len, 0u8);
        let big_code = Arc::new(ContractCode::from(big_wasm));
        let big_hash = *big_code.hash();
        op_manager.cache_recent_code(big_code);

        // Exhaust outbound payload budget so precheck refuses.
        op_manager
            .outbound_payload_budget
            .set_caps_for_test(1024, 256);
        let _busy = op_manager
            .outbound_payload_budget
            .try_reserve_shared(
                peer_addr,
                crate::node::outbound_budget::SharedPayloadKey::for_test(92),
                128,
                || Ok::<_, std::convert::Infallible>(vec![0u8; 128]),
            )
            .expect("mark peer_addr busy");
        let tx_budget = Transaction::new::<GetMsg>();
        start_code_fetch_responder(
            op_manager.clone(),
            bridge.clone(),
            tx_budget,
            big_hash,
            peer_addr,
        )
        .await
        .unwrap();
        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("budget refusal reply timeout")
            .expect("budget refusal reply");
        assert_eq!(target, Some(peer_addr));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
                id,
                code: None,
                ..
            })) if id == tx_budget
        ));
        assert!(bridge.sent_streams().is_empty());

        // Non-vacuous relay_driver_admission overload refusal: even when the
        // requested code IS cached locally, exhausting `peer_addr`'s per-source
        // admission cap forces `CodeResponse { code: None }` without spawning.
        let (_c, cached_key, cached_code) = clean_contract(88);
        op_manager.cache_recent_code(cached_code);
        let mut held_permits = Vec::new();
        while let Ok(p) = op_manager
            .relay_driver_admission
            .try_admit_logged(peer_addr, "fill_test")
        {
            held_permits.push(p);
        }
        let tx_ov = Transaction::new::<GetMsg>();
        start_code_fetch_responder(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_ov,
            *cached_key.code_hash(),
            peer_addr,
        )
        .await
        .unwrap();
        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("admission overload reply timeout")
            .expect("admission overload reply");
        drop(held_permits);
        assert_eq!(target, Some(peer_addr));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
                id,
                code: None,
                ..
            })) if id == tx_ov
        ));
    }

    /// #6606: a relay pipes a code-hash body without holding its code, so the
    /// upstream's `FetchCode` that follows the body may miss locally. The
    /// responder then answers from the relay's own fetch of that code
    /// (`piped_code`): a code stream is piped to the requester as a fork,
    /// under a fresh stream id. It never fetches on the requester's behalf:
    /// with no slot for this requester it answers "no code" at once, and a
    /// slot opened for another upstream answers nobody else.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn fetch_code_miss_is_answered_from_the_relay_s_own_code_fetch() {
        use crate::operations::get::piped_code::PipedCode;
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-resp-piped-6606", 2).await;
        let requester = peers[0].socket_addr().unwrap();
        let other_upstream = peers[1].socket_addr().unwrap();
        let (_c, key, code) = clean_contract(73);
        let code_hash = *key.code_hash();
        op_manager.contract_code_cache.invalidate(&code_hash);
        let bridge = MockNetworkBridge::new();
        let probe = bridge.clone();

        let none_reply_to = |rx: &mut tokio::sync::mpsc::Receiver<_>, tx: Transaction| {
            let (_cb, msg, target): (_, NetMessage, _) = rx.try_recv().expect("an immediate reply");
            assert_eq!(target, Some(requester));
            assert!(
                matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse { id, code: None, .. }))
                        if id == tx
                ),
                "got {msg:?}"
            );
        };

        // No slot: "no code" at once, and no request goes anywhere else.
        let tx = Transaction::new::<GetMsg>();
        start_code_fetch_responder(op_manager.clone(), bridge.clone(), tx, code_hash, requester)
            .await
            .unwrap();
        tokio::task::yield_now().await;
        none_reply_to(&mut rx, tx);
        assert!(
            rx.try_recv().is_err(),
            "the responder fetches nothing itself"
        );

        // A slot for another upstream does not answer this requester.
        let other_slot = op_manager.piped_code.open(code_hash, other_upstream);
        other_slot.publish(PipedCode::Inline(code.clone()));
        let tx = Transaction::new::<GetMsg>();
        start_code_fetch_responder(op_manager.clone(), bridge.clone(), tx, code_hash, requester)
            .await
            .unwrap();
        tokio::task::yield_now().await;
        none_reply_to(&mut rx, tx);
        drop(other_slot);

        // The relay's own fetch is receiving the code as a stream: the
        // requester gets a header naming a fresh stream id, and a fork of that
        // stream is piped to it. The request arrives first and waits.
        let slot = op_manager.piped_code.open(code_hash, requester);
        let tx = Transaction::new::<GetMsg>();
        start_code_fetch_responder(op_manager.clone(), bridge.clone(), tx, code_hash, requester)
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert!(rx.try_recv().is_err(), "it waits for the relay's own fetch");
        let code_sid = StreamId::next();
        let total = code.data().len() as u64;
        let stream = crate::transport::IncomingStream::from(
            crate::transport::peer_connection::streaming::StreamHandle::new_quic(code_sid, total),
        );
        slot.publish(PipedCode::Stream {
            stream,
            total_size: total,
        });
        let (_cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("header timeout")
            .expect("header");
        assert_eq!(target, Some(requester));
        let NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponseStreaming {
            id,
            code_hash: sent_hash,
            stream_id,
            total_size,
        })) = msg
        else {
            panic!("expected CodeResponseStreaming, got {msg:?}");
        };
        assert_eq!((id, sent_hash, total_size), (tx, code_hash, total));
        assert_ne!(stream_id, code_sid, "re-keyed per hop");
        tokio::task::yield_now().await;
        assert_eq!(
            probe.piped_streams(),
            vec![(requester, stream_id)],
            "a fork of the relay's code stream is piped to the requester"
        );
        drop(slot);
        assert_eq!(op_manager.piped_code.len(), 0);
    }

    /// Unit test for #5829: `relay_get_round_trip_timeout` is strictly
    /// increasing with `forwarded_htl` up to `max_hops_to_live - 1`, clamps
    /// oversized wire HTLs, and never reaches `OPERATION_TTL`.
    #[test]
    fn relay_get_round_trip_timeout_strictly_increases_with_htl_and_stays_below_operation_ttl() {
        let max_htl = 10;
        assert_eq!(
            relay_get_round_trip_timeout(0, max_htl),
            GET_RELAY_TERMINAL_BUDGET
        );
        assert_eq!(
            relay_get_round_trip_timeout(1, max_htl),
            GET_RELAY_TERMINAL_BUDGET + GET_RELAY_PER_HOP_BUDGET
        );
        for h in 0..(max_htl - 1) {
            let shorter = relay_get_round_trip_timeout(h, max_htl);
            let longer = relay_get_round_trip_timeout(h + 1, max_htl);
            assert_eq!(
                longer - shorter,
                GET_RELAY_PER_HOP_BUDGET,
                "each hop must grant GET_RELAY_PER_HOP_BUDGET margin over its downstream"
            );
        }
        // Top relay hop stays strictly below originator's OPERATION_TTL.
        let top = relay_get_round_trip_timeout(max_htl - 1, max_htl);
        let cap = OPERATION_TTL.saturating_sub(GET_RELAY_ORIGINATOR_MARGIN);
        assert_eq!(top, cap);
        assert!(top < OPERATION_TTL);
        // Oversized wire HTL is clamped to max_htl - 1.
        assert_eq!(relay_get_round_trip_timeout(100, max_htl), top);
        // Even an unusually large custom max_hops_to_live or usize::MAX is capped below OPERATION_TTL.
        assert_eq!(relay_get_round_trip_timeout(100, 100), cap);
        assert_eq!(relay_get_round_trip_timeout(usize::MAX, usize::MAX), cap);
        assert!(cap < OPERATION_TTL);
        // Edge cases: max_htl 0 or 1 always yield terminal budget.
        assert_eq!(
            relay_get_round_trip_timeout(0, 0),
            GET_RELAY_TERMINAL_BUDGET
        );
        assert_eq!(
            relay_get_round_trip_timeout(5, 1),
            GET_RELAY_TERMINAL_BUDGET
        );
        // `max_affordable_forward_htl` preserves normal single-step decrements
        // when local dwell is < 3 s, and trims HTL when dwell/retries consume
        // the per-hop margin so downstream always finishes before our deadline.
        assert_eq!(
            max_affordable_forward_htl(std::time::Duration::from_millis(21_999)),
            2
        );
        assert_eq!(
            max_affordable_forward_htl(std::time::Duration::from_secs(16)),
            1
        );
        assert_eq!(
            max_affordable_forward_htl(std::time::Duration::from_secs(14)),
            1
        );
        assert_eq!(
            max_affordable_forward_htl(std::time::Duration::from_millis(13_999)),
            0
        );
        assert_eq!(
            max_affordable_forward_htl(std::time::Duration::from_millis(56_999)),
            9
        );
    }

    /// Regression test for #5829: a GET relay forwarding at `htl = 1`
    /// (`new_htl = 0`) to a silent downstream peer must time out in
    /// `GET_RELAY_TERMINAL_BUDGET` (12 s) and bubble `NotFound` upstream, while
    /// an upstream relay at `htl = 2` (`new_htl = 1`) waits strictly longer
    /// (`GET_RELAY_TERMINAL_BUDGET + GET_RELAY_PER_HOP_BUDGET` = 17 s),
    /// well below `OPERATION_TTL` (60 s).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_get_times_out_before_upstream_by_htl_when_downstream_is_silent() {
        use crate::message::MessageStats;

        // Reuse one `op_manager` across both `htl` probes so the first
        // `op_manager`'s background tasks are never left spinning on a dropped
        // `rx` while the second probe runs on the same current-thread runtime.
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-hop-timeout", 1).await;
        let upstream_addr: SocketAddr = "127.0.0.1:25310".parse().unwrap();
        let downstream_addr = peers[0].socket_addr().unwrap();
        let mut held_open = Vec::new();

        async fn run_silent_relay(
            op_manager: &Arc<OpManager>,
            rx: &mut tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
            held_open: &mut Vec<tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
            upstream_addr: SocketAddr,
            downstream_addr: SocketAddr,
            incoming_htl: usize,
        ) -> std::time::Duration {
            let bridge = MockNetworkBridge::new();
            let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                op_manager,
                upstream_addr,
            );
            let instance_id = ContractInstanceId::new([0x7a; 32]);
            let om_for_task = op_manager.clone();
            let driver = tokio::spawn(async move {
                drive_relay_get_inner(
                    &om_for_task,
                    &bridge,
                    tx,
                    instance_id,
                    incoming_htl,
                    upstream_addr,
                    false,
                    VisitedPeers::new(&tx),
                    false,
                    false,
                )
                .await
            });

            // Downstream receives the forwarded GetMsg::Request and stays silent
            // (keep the callback alive so the driver waits on its timeout).
            // Hold non-matching callbacks open (same as `serve_attempts`) so
            // background ring CONNECT tasks stay parked and paused time advances.
            let (downstream_cb, fwd_msg, fwd_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("forwarded GET arrives");
            assert_eq!(fwd_target, Some(downstream_addr));
            let expected_fwd_htl = incoming_htl - 1;
            assert!(matches!(
                fwd_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, htl, .. }))
                    if id == tx && htl == expected_fwd_htl
            ));

            let wait_start = tokio::time::Instant::now();
            let (_nf_cb, nf_msg, nf_target) =
                tokio::time::timeout(std::time::Duration::from_secs(25), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("relay GET must time out and answer NotFound well before 60 s (#5829)");
            let elapsed = wait_start.elapsed();
            assert_eq!(nf_target, Some(upstream_addr));
            assert!(matches!(
                nf_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    id,
                    result: GetMsgResult::NotFound,
                    ..
                })) if id == tx
            ));
            drop(downstream_cb);
            driver.await.expect("driver join").expect("driver ok");
            elapsed
        }

        let elapsed_htl1 = run_silent_relay(
            &op_manager,
            &mut rx,
            &mut held_open,
            upstream_addr,
            downstream_addr,
            1,
        )
        .await;
        let elapsed_htl2 = run_silent_relay(
            &op_manager,
            &mut rx,
            &mut held_open,
            upstream_addr,
            downstream_addr,
            2,
        )
        .await;

        assert!(
            elapsed_htl1 >= GET_RELAY_TERMINAL_BUDGET
                && elapsed_htl1 < GET_RELAY_TERMINAL_BUDGET + std::time::Duration::from_secs(1),
            "htl=1 relay should time out at ~12 s, got {elapsed_htl1:?}"
        );
        let expected_htl2 = GET_RELAY_TERMINAL_BUDGET + GET_RELAY_PER_HOP_BUDGET;
        assert!(
            elapsed_htl2 >= expected_htl2
                && elapsed_htl2 < expected_htl2 + std::time::Duration::from_secs(1),
            "htl=2 relay should time out at ~17 s, got {elapsed_htl2:?}"
        );
        assert!(
            elapsed_htl1 + GET_RELAY_PER_HOP_BUDGET
                <= elapsed_htl2 + std::time::Duration::from_millis(250),
            "deeper hop must time out before upstream by GET_RELAY_PER_HOP_BUDGET"
        );
    }

    /// Regression test for #5829: terminal consult runs with a clamped HTL and
    /// shares the relay's remaining deadline when at least
    /// `GET_RELAY_MIN_FORWARD_BUDGET` remains (positive counterfactual), and is
    /// skipped when less than `GET_RELAY_MIN_FORWARD_BUDGET` remains.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_get_terminal_consult_respects_budget_and_shared_deadline() {
        use crate::message::MessageStats;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-consult-budget", 2).await;
        let upstream_addr: SocketAddr = "127.0.0.1:25311".parse().unwrap();
        let instance_id = ContractInstanceId::new([0x7c; 32]);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let greedy = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own, upstream_addr].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .expect("greedy peer");
        let greedy_addr = greedy.socket_addr().unwrap();
        let consult_peer = peers
            .iter()
            .find(|p| p.socket_addr() != Some(greedy_addr))
            .expect("second peer")
            .clone();
        let consult_addr = consult_peer.socket_addr().unwrap();
        op_manager.neighbor_hosting.handle_message(
            consult_peer.pub_key(),
            crate::message::NeighborHostingMessage::HostingAnnounce {
                added: vec![instance_id],
                removed: vec![],
                is_response: true,
            },
        );
        let mut held_open = Vec::new();

        // 1. Positive counterfactual + shared-deadline bound: on htl=2 (17 s
        //    budget), greedy answers NotFound after 4 s (leaving 13 s >= 5 s
        //    min forward budget, < 14 s needed for a forwarding child).
        //    The relay must consult `consult_addr` with clamped htl=0 and time
        //    out in the remaining ~13 s.
        {
            let bridge = MockNetworkBridge::new();
            let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                &op_manager,
                upstream_addr,
            );
            let om_for_task = op_manager.clone();
            let driver = tokio::spawn(async move {
                drive_relay_get_inner(
                    &om_for_task,
                    &bridge,
                    tx,
                    instance_id,
                    2, // 17 s budget
                    upstream_addr,
                    false,
                    VisitedPeers::new(&tx),
                    false,
                    false,
                )
                .await
            });
            let started = tokio::time::Instant::now();
            let (cb, _fwd_msg, fwd_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("greedy forward arrives");
            assert_eq!(fwd_target, Some(greedy_addr));

            // Consume 4 s (leaving 13 s >= 5 s min forward budget, < 14 s needed
            // for a forwarding child, so consult clamps HTL to 0).
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::Response {
                    id: tx,
                    instance_id,
                    result: GetMsgResult::NotFound,
                    hop_count: 1,
                },
            )))
            .await
            .expect("send NotFound reply");

            let (consult_cb, consult_msg, consult_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("consult forward must fire when >= GET_RELAY_MIN_FORWARD_BUDGET remains");
            assert_eq!(consult_target, Some(consult_addr));
            assert!(matches!(
                consult_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, htl: 0, .. })) if id == tx
            ));

            // Keep consult silent; it must time out at the shared 17 s deadline
            // (~14 s remaining), not a fresh 17 s.
            let (_nf_cb, nf_msg, nf_target) =
                tokio::time::timeout(std::time::Duration::from_secs(16), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("silent consult must share the relay's 17 s deadline");
            let total_elapsed = started.elapsed();
            let expected_total = GET_RELAY_TERMINAL_BUDGET + GET_RELAY_PER_HOP_BUDGET;
            assert!(
                total_elapsed >= expected_total
                    && total_elapsed < expected_total + std::time::Duration::from_secs(1),
                "shared consult deadline should finish at ~17 s total, got {total_elapsed:?}"
            );
            assert_eq!(nf_target, Some(upstream_addr));
            assert!(matches!(
                nf_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    id,
                    result: GetMsgResult::NotFound,
                    ..
                })) if id == tx
            ));
            drop(consult_cb);
            driver.await.expect("driver join").expect("driver ok");
        }

        // 2. Negative case: on htl=1 (12 s budget), greedy answers NotFound
        //    after 8 s (leaving 4 s < GET_RELAY_MIN_FORWARD_BUDGET = 5 s).
        //    Consult must be skipped and NotFound sent straight upstream.
        {
            let bridge = MockNetworkBridge::new();
            let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                &op_manager,
                upstream_addr,
            );
            let om_for_task = op_manager.clone();
            let driver = tokio::spawn(async move {
                drive_relay_get_inner(
                    &om_for_task,
                    &bridge,
                    tx,
                    instance_id,
                    1, // 12 s budget
                    upstream_addr,
                    false,
                    VisitedPeers::new(&tx),
                    false,
                    false,
                )
                .await
            });

            let (cb, _fwd_msg, fwd_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("greedy forward arrives");
            assert_eq!(fwd_target, Some(greedy_addr));

            tokio::time::sleep(std::time::Duration::from_secs(8)).await;
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::Response {
                    id: tx,
                    instance_id,
                    result: GetMsgResult::NotFound,
                    hop_count: 1,
                },
            )))
            .await
            .expect("send NotFound reply");

            let (_nf_cb, nf_msg, nf_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("relay answers NotFound immediately without consulting");
            assert_ne!(
                nf_target,
                Some(consult_addr),
                "must not forward terminal consult when remaining budget is below GET_RELAY_MIN_FORWARD_BUDGET"
            );
            assert_eq!(nf_target, Some(upstream_addr));
            assert!(matches!(
                nf_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    id,
                    result: GetMsgResult::NotFound,
                    ..
                })) if id == tx
            ));
            driver.await.expect("driver join").expect("driver ok");
        }
    }

    /// Regression test for #5829: a single-hop `FetchCode` to a silent peer
    /// must time out in `FETCH_CODE_TIMEOUT` (10 s) rather than stalling the
    /// relay for the full `OPERATION_TTL` (60 s).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn fetch_remote_code_once_times_out_promptly_instead_of_waiting_full_operation_ttl() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("fetch-code-timeout", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let expected_hash = CodeHash::new([0x7b; 32]);

        // Hold the callback open without replying (silent peer), and keep
        // draining `rx` into `_held_open` so background ring tasks stay parked.
        let _responder = tokio::spawn(async move {
            let mut _held_open = Vec::new();
            loop {
                let (cb, msg, _target) = rx.recv().await.expect("FetchCode arrives");
                _held_open.push(cb);
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                ) {
                    break;
                }
            }
            while let Some((cb, _, _)) = rx.recv().await {
                _held_open.push(cb);
            }
        });

        let started = tokio::time::Instant::now();
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            fetch_remote_code_once(&op_manager, peer_addr, expected_hash),
        )
        .await
        .expect("single-hop FetchCode must time out well before 60 s OPERATION_TTL (#5829)");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= FETCH_CODE_TIMEOUT
                && elapsed < FETCH_CODE_TIMEOUT + std::time::Duration::from_secs(1),
            "FetchCode should time out at ~10 s, got {elapsed:?}"
        );
        let err = res.expect_err("silent FetchCode must return Err");
        assert!(err.peer_caused);
        assert!(matches!(err.cause, StreamAbortCause::ClaimTimeout));
        assert!(err.message.contains("timed out"));
    }

    /// Regression test for #5829: when a peer answers `FetchCode` with
    /// `CodeResponseStreaming` but never delivers the stream, `claim_or_wait`
    /// shares the single `FETCH_CODE_TIMEOUT` (10 s) budget rather than waiting
    /// the full `STREAM_CLAIM_TIMEOUT` (60 s).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn fetch_remote_code_once_streaming_claim_times_out_in_fetch_code_timeout() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("fetch-code-stream-claim-timeout", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let expected_hash = CodeHash::new([0x7d; 32]);

        let _responder = tokio::spawn(async move {
            let mut _held_open = Vec::new();
            loop {
                let (cb, msg, _target) = rx.recv().await.expect("FetchCode arrives");
                if let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg
                {
                    // Take 3 s to reply; the remaining 7 s of the shared 10 s
                    // budget must govern `claim_or_wait`.
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                    cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                        GetMsg::CodeResponseStreaming {
                            id,
                            code_hash,
                            stream_id: StreamId::next(),
                            total_size: 4096,
                        },
                    )))
                    .await
                    .expect("send CodeResponseStreaming reply");
                    break;
                }
                _held_open.push(cb);
            }
            // Keep `rx` and `_held_open` alive while paused time advances so
            // background ring maintenance tasks stay parked.
            while let Some((cb, _, _)) = rx.recv().await {
                _held_open.push(cb);
            }
        });

        let started = tokio::time::Instant::now();
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            fetch_remote_code_once(&op_manager, peer_addr, expected_hash),
        )
        .await
        .expect("CodeResponseStreaming claim must share FETCH_CODE_TIMEOUT (#5829)");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= FETCH_CODE_TIMEOUT
                && elapsed < FETCH_CODE_TIMEOUT + std::time::Duration::from_secs(1),
            "shared FetchCode reply+claim budget should time out at ~10 s total, got {elapsed:?}"
        );
        let err = res.expect_err("missing code stream must return Err");
        assert!(err.peer_caused);
        assert!(matches!(err.cause, StreamAbortCause::ClaimTimeout));
    }

    /// Regression test for #5829: under real wall-clock time (non-paused
    /// runtime), an `htl == 1` relay whose local `GetQuery` takes nonzero wall
    /// time must still forward `htl = 0` downstream instead of skipping it due
    /// to a strict `remaining < GET_RELAY_TERMINAL_BUDGET` check.
    #[tokio::test(flavor = "current_thread")]
    async fn relay_get_htl_one_forwards_under_real_wall_clock_after_local_lookup() {
        use crate::message::MessageStats;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-real-clock-htl1", 1).await;
        let upstream_addr: SocketAddr = "127.0.0.1:25313".parse().unwrap();
        let downstream_addr = peers[0].socket_addr().unwrap();
        let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
            &op_manager,
            upstream_addr,
        );
        let instance_id = ContractInstanceId::new([0x7e; 32]);
        let bridge = MockNetworkBridge::new();
        let om_for_task = op_manager.clone();
        let driver = tokio::spawn(async move {
            drive_relay_get_inner(
                &om_for_task,
                &bridge,
                tx,
                instance_id,
                1,
                upstream_addr,
                false,
                VisitedPeers::new(&tx),
                false,
                false,
            )
            .await
        });

        let mut held_open = Vec::new();
        let (fwd_cb, fwd_msg, fwd_target) =
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if item.1.id() == &tx {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("htl=1 relay must forward under real wall clock");
        assert_eq!(
            fwd_target,
            Some(downstream_addr),
            "htl=1 relay must forward downstream after nonzero local lookup time, not short-circuit to upstream"
        );
        assert!(matches!(
            fwd_msg,
            NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, htl: 0, .. })) if id == tx
        ));

        fwd_cb
            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::Response {
                    id: tx,
                    instance_id,
                    result: GetMsgResult::NotFound,
                    hop_count: 1,
                },
            )))
            .await
            .expect("send NotFound reply");

        let (_nf_cb, nf_msg, nf_target) =
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if item.1.id() == &tx {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("upstream NotFound arrives");
        assert_eq!(nf_target, Some(upstream_addr));
        assert!(matches!(
            nf_msg,
            NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                id,
                result: GetMsgResult::NotFound,
                ..
            })) if id == tx
        ));
        driver.await.expect("driver join").expect("driver ok");
    }

    /// Builds a QUIC stream handle for `payload` with only its first half
    /// delivered, registered as an orphan from `from`, so a relay's claim
    /// succeeds at once while the rest of the body is still in flight.
    fn register_half_delivered_stream(
        op_manager: &OpManager,
        from: SocketAddr,
        payload: &[u8],
    ) -> (
        StreamId,
        crate::transport::peer_connection::streaming::StreamHandle,
    ) {
        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new_quic(
            sid,
            payload.len() as u64,
        );
        handle.quic_source().expect("quic source").set_path(
            crate::transport::peer_connection::streaming::QuicSourcePath {
                rtt: Arc::new(crate::transport::peer_connection::streaming::PathRtt::new(
                    std::time::Duration::from_millis(800),
                )),
                idle: std::time::Duration::from_secs(300),
                throttle: None,
            },
        );
        let half = payload.len() / 2;
        handle
            .push_fragment(1, bytes::Bytes::copy_from_slice(&payload[..half]))
            .expect("push first half");
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(from, sid, handle.clone());
        (sid, handle)
    }

    /// Regression test for #6606: a relay whose upstream takes code-hash
    /// replies must PIPE a downstream `ResponseCodeHashStreaming` body
    /// upstream as it arrives, not assemble all of it first. Assembling first
    /// had to finish inside the hop's `relay_deadline` (12 s here, at most
    /// 57 s), so a 50 MB state at about 1 MB/s failed every relay on the path
    /// and the GET ended as NotFound for a contract that existed (release soak
    /// step 4b, 0.2.172 and 0.2.174).
    ///
    /// The body here is half delivered when the header arrives and the rest
    /// only after the relay's whole budget has passed. The relay must send the
    /// header upstream and start the pipe promptly, keep going past its
    /// deadline, and never answer NotFound.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_pipes_code_hash_stream_without_assembling_within_relay_deadline() {
        use crate::message::MessageStats;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-codehash-pipe-6606", 1).await;
        let upstream_addr: SocketAddr = "127.0.0.1:25321".parse().unwrap();
        op_manager.ring.connection_manager.record_remote_version(
            upstream_addr,
            Some(crate::node::CODE_HASH_FIRST_MIN_VERSION),
        );
        let downstream_addr = peers[0].socket_addr().unwrap();
        let (_container, key, code) = clean_contract(66);
        let instance_id = *key.id();
        // The relay holds the code, so no FetchCode round trip is needed.
        op_manager.cache_recent_code(code.clone());
        let payload = bincode::serialize(&GetCodeHashStreamingPayload {
            key,
            // Enough for more than 25 transport fragments.
            state: WrappedState::new(vec![
                7u8;
                26 * crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE
            ]),
            params: Parameters::from(vec![66]),
        })
        .unwrap();

        let bridge = MockNetworkBridge::new();
        let bridge_probe = bridge.clone();
        let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
            &op_manager,
            upstream_addr,
        );
        let om_for_task = op_manager.clone();
        let driver = tokio::spawn(async move {
            drive_relay_get_inner(
                &om_for_task,
                &bridge,
                tx,
                instance_id,
                1, // 12 s relay budget
                upstream_addr,
                false,
                VisitedPeers::new(&tx),
                true,
                false,
            )
            .await
        });

        let mut held_open = Vec::new();
        let (fwd_cb, _fwd_msg, fwd_target) =
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if item.1.id() == &tx {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("forwarded GET arrives");
        assert_eq!(fwd_target, Some(downstream_addr));

        // The body arrives one fragment a second, so the whole of it takes
        // about twice the relay's 12 s budget: a slow but live transfer,
        // like the 50 MB soak GET at about 1 MB/s.
        // Chunks are transport fragments: the buffer numbers fragments by
        // `FRAGMENT_PAYLOAD_SIZE`.
        let chunks: Vec<&[u8]> = payload
            .chunks(crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE)
            .collect();
        let chunk_count = chunks.len();
        assert!(
            chunk_count > 25,
            "the body must take more than 25 s to arrive"
        );
        let in_sid = StreamId::next();
        let in_handle = crate::transport::peer_connection::streaming::StreamHandle::new_quic(
            in_sid,
            payload.len() as u64,
        );
        in_handle.quic_source().expect("quic source").set_path(
            crate::transport::peer_connection::streaming::QuicSourcePath {
                rtt: Arc::new(crate::transport::peer_connection::streaming::PathRtt::new(
                    std::time::Duration::from_millis(100),
                )),
                idle: std::time::Duration::from_secs(30),
                throttle: None,
            },
        );
        in_handle
            .push_fragment(1, bytes::Bytes::copy_from_slice(chunks[0]))
            .expect("push first chunk");
        op_manager.orphan_stream_registry().register_test_orphan(
            downstream_addr,
            in_sid,
            in_handle.clone(),
        );
        let started = tokio::time::Instant::now();
        fwd_cb
            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::ResponseCodeHashStreaming {
                    id: tx,
                    instance_id,
                    key,
                    stream_id: in_sid,
                    total_size: payload.len() as u64,
                    hop_count: 3,
                },
            )))
            .await
            .expect("send downstream header");

        // The header must go upstream promptly, with the body still half
        // missing: the relay does not wait for the body.
        let (_hdr_cb, hdr_msg, hdr_target) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if item.1.id() == &tx {
                        return item;
                    }
                    held_open.push(item.0);
                }
            },
        )
        .await
        .expect(
            "relay must forward the code-hash header upstream before the body completes (#6606)",
        );
        assert_eq!(hdr_target, Some(upstream_addr));
        let out_sid = match hdr_msg {
            NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHashStreaming {
                id,
                instance_id: hdr_instance,
                key: hdr_key,
                stream_id,
                total_size,
                hop_count,
            })) => {
                assert_eq!(id, tx);
                assert_eq!(hdr_instance, instance_id);
                assert_eq!(hdr_key, key);
                assert_eq!(total_size, payload.len() as u64);
                assert_eq!(hop_count, 3, "the storer's hop count is carried upstream");
                assert_ne!(stream_id, in_sid, "each hop re-keys the stream (#4307)");
                stream_id
            }
            other => panic!("expected ResponseCodeHashStreaming upstream, got {other:?}"),
        };
        assert_eq!(
            bridge_probe.piped_streams(),
            vec![(upstream_addr, out_sid)],
            "the body must be piped upstream under the header's stream id"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "header and pipe must not wait for the body"
        );
        // Fragment #1 carries the header for an upstream that sees fragments
        // before the header (#2757). It must be THIS hop's header.
        let piped = bridge_probe.piped_stream_records().remove(0);
        let embedded: NetMessage = bincode::deserialize(
            piped
                .metadata
                .as_ref()
                .expect("the pipe embeds the header in fragment #1"),
        )
        .expect("embedded header decodes");
        assert!(
            matches!(
                embedded,
                NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHashStreaming {
                    id,
                    stream_id,
                    total_size,
                    key: embedded_key,
                    ..
                })) if id == tx
                    && stream_id == out_sid
                    && total_size == payload.len() as u64
                    && embedded_key == key
            ),
            "embedded header must name this hop's stream, got {embedded:?}"
        );

        // Deliver all but the last chunk, one a second, so the transfer runs
        // well past the relay's budget: the pipe must survive it (no cancel,
        // nothing more upstream, in particular no NotFound).
        for (i, chunk) in chunks.iter().enumerate().take(chunk_count - 1).skip(1) {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            in_handle
                .push_fragment(i as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                .expect("push chunk");
        }
        assert!(
            started.elapsed() > GET_RELAY_TERMINAL_BUDGET + std::time::Duration::from_secs(8),
            "the transfer must outlast the relay budget for this test to mean anything"
        );
        assert!(
            !in_handle.is_cancelled(),
            "relay_deadline must not cancel a stream that is being piped"
        );
        while let Ok(item) = rx.try_recv() {
            assert!(
                item.1.id() != &tx,
                "nothing more may go upstream for this GET, got {:?}",
                item.1
            );
            held_open.push(item.0);
        }

        // The relay is still waiting on the body for its local copy: it
        // neither gave up at its deadline nor skipped the copy.
        assert!(
            !driver.is_finished(),
            "the relay must keep running past its deadline while the body arrives"
        );

        // The last chunk arrives; the relay finishes its local copy.
        in_handle
            .push_fragment(
                chunk_count as u32,
                bytes::Bytes::copy_from_slice(chunks[chunk_count - 1]),
            )
            .expect("push last chunk");
        tokio::time::timeout(std::time::Duration::from_secs(5), driver)
            .await
            .expect("relay finishes once the body is complete")
            .expect("driver join")
            .expect("driver ok");
        while let Ok(item) = rx.try_recv() {
            assert!(
                !matches!(
                    &item.1,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                        result: GetMsgResult::NotFound,
                        ..
                    }))
                ),
                "a piped GET must never also answer NotFound"
            );
        }
        // What the pipe carries upstream is the downstream body, unchanged.
        let carried = piped
            .inbound
            .assemble()
            .await
            .expect("piped body assembles");
        assert_eq!(carried, payload, "the upstream must receive the exact body");
        // And the relay kept its own copy once the body was in.
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "the relay caches the piped contract locally"
        );
        drop(held_open);
    }

    /// #6606: an upstream that predates code-hash-first replies cannot decode
    /// a piped code-hash body, so the relay must NOT pipe it. It keeps the
    /// assemble-then-forward path and answers with a legacy Found.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_does_not_pipe_code_hash_stream_to_an_older_upstream() {
        use crate::message::MessageStats;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-codehash-legacy-up-6606", 1).await;
        let downstream_addr = peers[0].socket_addr().unwrap();
        let legacy_upstream: SocketAddr = "127.0.0.1:25323".parse().unwrap();
        let (_container, key, code) = clean_contract(67);
        let instance_id = *key.id();
        op_manager.cache_recent_code(code.clone());
        let payload = bincode::serialize(&GetCodeHashStreamingPayload {
            key,
            state: WrappedState::new(vec![5u8; 4096]),
            params: Parameters::from(vec![67]),
        })
        .unwrap();

        let bridge = MockNetworkBridge::new();
        let bridge_probe = bridge.clone();
        let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
            &op_manager,
            legacy_upstream,
        );
        let om_for_task = op_manager.clone();
        let driver = tokio::spawn(async move {
            drive_relay_get_inner(
                &om_for_task,
                &bridge,
                tx,
                instance_id,
                1,
                legacy_upstream,
                false,
                VisitedPeers::new(&tx),
                true,
                false,
            )
            .await
        });
        let mut held_open = Vec::new();
        let (fwd_cb, _fwd_msg, _) =
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if item.1.id() == &tx {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("forwarded GET arrives");

        let in_sid = StreamId::next();
        let in_handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            in_sid,
            payload.len() as u64,
        );
        in_handle
            .push_fragment(1, bytes::Bytes::from(payload.clone()))
            .unwrap();
        op_manager.orphan_stream_registry().register_test_orphan(
            downstream_addr,
            in_sid,
            in_handle.clone(),
        );
        fwd_cb
            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::ResponseCodeHashStreaming {
                    id: tx,
                    instance_id,
                    key,
                    stream_id: in_sid,
                    total_size: payload.len() as u64,
                    hop_count: 1,
                },
            )))
            .await
            .expect("send downstream header");

        let (_cb, up_msg, up_target) =
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                loop {
                    let (cb, msg, target) = rx.recv().await.expect("channel open");
                    assert!(
                        !matches!(
                            msg,
                            NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                        ),
                        "a relay holding the code must not fetch it"
                    );
                    if msg.id() == &tx {
                        return (cb, msg, target);
                    }
                    held_open.push(cb);
                }
            })
            .await
            .expect("relay answers upstream");
        assert_eq!(up_target, Some(legacy_upstream));
        assert!(
            bridge_probe.piped_streams().is_empty(),
            "no pipe may start toward an older upstream"
        );
        assert!(
            matches!(
                up_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    result: GetMsgResult::Found { .. },
                    ..
                }))
            ),
            "a legacy upstream gets the assembled legacy Found, got {up_msg:?}"
        );
        driver.await.expect("driver join").expect("driver ok");
        drop(held_open);
    }

    /// Starts a relay for a fresh GET toward `upstream` (which takes code-hash
    /// replies), waits for its forwarded request, and answers it with a
    /// `ResponseCodeHashStreaming` header for `in_sid`. Returns the driver,
    /// its bridge, the GET's transaction, and waiter callbacks to keep alive.
    #[allow(clippy::too_many_arguments)]
    async fn start_relay_with_code_hash_stream(
        op_manager: &Arc<OpManager>,
        rx: &mut tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        bridge: MockNetworkBridge,
        upstream: SocketAddr,
        key: ContractKey,
        in_sid: StreamId,
        total_size: u64,
        subscribe: bool,
    ) -> (
        tokio::task::JoinHandle<Result<(), OpError>>,
        Transaction,
        Vec<tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
    ) {
        use crate::message::MessageStats;
        op_manager
            .ring
            .connection_manager
            .record_remote_version(upstream, Some(crate::node::CODE_HASH_FIRST_MIN_VERSION));
        let instance_id = *key.id();
        let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
            op_manager, upstream,
        );
        let om = op_manager.clone();
        let driver = tokio::spawn(async move {
            drive_relay_get_inner(
                &om,
                &bridge,
                tx,
                instance_id,
                1,
                upstream,
                false,
                VisitedPeers::new(&tx),
                true,
                subscribe,
            )
            .await
        });
        let mut held_open = Vec::new();
        let fwd_cb = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let (cb, msg, _) = rx.recv().await.expect("channel open");
                if msg.id() == &tx {
                    return cb;
                }
                held_open.push(cb);
            }
        })
        .await
        .expect("forwarded GET arrives");
        fwd_cb
            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::ResponseCodeHashStreaming {
                    id: tx,
                    instance_id,
                    key,
                    stream_id: in_sid,
                    total_size,
                    hop_count: 1,
                },
            )))
            .await
            .expect("send downstream header");
        held_open.push(fwd_cb);
        (driver, tx, held_open)
    }

    /// #6606 pipe path, beyond the happy path:
    /// - the relay lacks the code: the header goes upstream at once, with no
    ///   `FetchCode` while the body streams (asking then would be refused by
    ///   a holder whose body is over its per-source cap). It asks the
    ///   downstream for the code once the body is in, for its own copy, and
    ///   the upstream's `FetchCode` is answered from that same fetch;
    /// - `pipe_stream` fails after the header went upstream: no contradictory
    ///   NotFound follows, and the relay stops without waiting for the body;
    /// - the body fails verification (params that do not derive the key): the
    ///   downstream is labelled `WrongReply`, never credited, and nothing is
    ///   cached.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_code_hash_pipe_without_code_and_failure_paths() {
        use crate::message::MessageStats;

        // Case 1: no code at the relay; pipe first, fetch after the body.
        {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("relay-codehash-pipe-nocode-6606", 2).await;
            let downstream = peers[0].socket_addr().unwrap();
            // A connected upstream, so its subscription can be registered.
            let upstream = peers[1].socket_addr().unwrap();
            let (_c, key, code) = clean_contract(68);
            op_manager.contract_code_cache.invalidate(key.code_hash());
            let payload = bincode::serialize(&GetCodeHashStreamingPayload {
                key,
                state: WrappedState::new(vec![3u8; 4096]),
                params: Parameters::from(vec![68]),
            })
            .unwrap();
            let (in_sid, in_handle) =
                register_half_delivered_stream(&op_manager, downstream, &payload);
            let bridge = MockNetworkBridge::new();
            let probe = bridge.clone();
            // The downstream's header overstates the size; the relay forwards
            // the size of the stream it actually pipes.
            let (driver, tx, mut held_open) = start_relay_with_code_hash_stream(
                &op_manager,
                &mut rx,
                bridge,
                upstream,
                key,
                in_sid,
                payload.len() as u64 + 1000,
                true,
            )
            .await;
            let (header, target) =
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    loop {
                        let (cb, msg, target) = rx.recv().await.expect("channel open");
                        assert!(
                            !matches!(
                                msg,
                                NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                            ),
                            "no FetchCode may go out before the header"
                        );
                        if msg.id() == &tx {
                            return (msg, target);
                        }
                        held_open.push(cb);
                    }
                })
                .await
                .expect("header goes upstream while the body is half in");
            assert_eq!(target, Some(upstream));
            assert!(
                matches!(
                    header,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHashStreaming {
                        total_size,
                        ..
                    })) if total_size == payload.len() as u64
                ),
                "the header carries the piped stream's size: {header:?}"
            );
            assert_eq!(probe.piped_streams().len(), 1);

            // Nothing asks for the code while the body is half in.
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            while let Ok((cb, msg, _)) = rx.try_recv() {
                assert!(
                    !matches!(
                        msg,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                    ),
                    "no FetchCode while the body streams: {msg:?}"
                );
                held_open.push(cb);
            }

            // The rest of the body arrives; only now does the relay ask the
            // downstream for the code, for its own copy.
            let half = payload.len() / 2;
            in_handle
                .push_fragment(2, bytes::Bytes::copy_from_slice(&payload[half..]))
                .unwrap();
            let (cb, msg, target) =
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if matches!(
                            item.1,
                            NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                        ) {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("the relay fetches the code after the body");
            assert_eq!(target, Some(downstream));
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                unreachable!()
            };
            // The upstream's own FetchCode arrives while the relay's fetch is
            // still unanswered: it waits for that fetch and sends none of its
            // own.
            let upstream_tx = Transaction::new::<GetMsg>();
            start_code_fetch_responder(
                op_manager.clone(),
                MockNetworkBridge::new(),
                upstream_tx,
                code_hash,
                upstream,
            )
            .await
            .unwrap();
            tokio::task::yield_now().await;
            assert!(
                rx.try_recv().is_err(),
                "the upstream's FetchCode waits and starts no fetch"
            );
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponse {
                    id,
                    code_hash,
                    code: Some(code.data().to_vec()),
                },
            )))
            .await
            .expect("deliver CodeResponse");
            let (_cb, reply, target) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &upstream_tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("the upstream is answered");
            assert_eq!(target, Some(upstream));
            assert!(
                matches!(
                    reply,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse { code: Some(ref c), .. }))
                        if c.as_slice() == code.data()
                ),
                "the upstream gets the code from the relay's own fetch: {reply:?}"
            );
            driver.await.expect("join").expect("driver ok");
            assert_eq!(
                op_manager.piped_code.len(),
                0,
                "the slot ends with the driver"
            );
            assert!(
                op_manager.ring.is_hosting_contract(&key),
                "the relay keeps a verified copy"
            );
            assert!(
                matches!(
                    op_manager
                        .lookup_local_code(
                            *key.code_hash(),
                            crate::contract::Priority::NetworkRelay
                        )
                        .await,
                    crate::node::LocalCodeLookup::Hit(_)
                ),
                "the fetched code is cached once its contract verifies"
            );
            assert!(
                op_manager.ring.has_downstream_subscribers(&key),
                "a subscribing upstream is registered once the relay holds the state"
            );
            assert!(
                crate::operations::route_attempt::driver_test_support::failure_window(&op_manager)
                    .contains(&(Some(downstream), 0.0)),
                "the downstream that sent a usable body is credited: {:?}",
                crate::operations::route_attempt::driver_test_support::failure_window(&op_manager)
            );
            drop(held_open);
        }

        // Case 2: the pipe fails after the header went upstream.
        {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("relay-codehash-pipe-fail-6606", 1).await;
            let downstream = peers[0].socket_addr().unwrap();
            let upstream: SocketAddr = "127.0.0.1:25332".parse().unwrap();
            let (_c, key, code) = clean_contract(69);
            op_manager.cache_recent_code(code);
            let payload = bincode::serialize(&GetCodeHashStreamingPayload {
                key,
                state: WrappedState::new(vec![4u8; 4096]),
                params: Parameters::from(vec![69]),
            })
            .unwrap();
            let (in_sid, in_handle) =
                register_half_delivered_stream(&op_manager, downstream, &payload);
            let bridge = MockNetworkBridge::new();
            bridge.fail_pipe_to(upstream);
            let (driver, tx, mut held_open) = start_relay_with_code_hash_stream(
                &op_manager,
                &mut rx,
                bridge,
                upstream,
                key,
                in_sid,
                payload.len() as u64,
                false,
            )
            .await;
            tokio::time::timeout(std::time::Duration::from_secs(2), driver)
                .await
                .expect("a failed pipe ends the relay without waiting for the body")
                .expect("join")
                .expect("driver ok");
            let mut upstream_msgs = Vec::new();
            while let Ok((cb, msg, target)) = rx.try_recv() {
                if msg.id() == &tx {
                    upstream_msgs.push((msg, target));
                }
                held_open.push(cb);
            }
            assert_eq!(upstream_msgs.len(), 1, "only the header: {upstream_msgs:?}");
            assert!(
                matches!(
                    upstream_msgs[0].0,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseCodeHashStreaming { .. }))
                ),
                "a failed pipe must not be followed by a contradictory NotFound"
            );
            assert!(
                in_handle.is_cancelled(),
                "nothing reads the claimed stream after a failed pipe, so it is cancelled"
            );
            drop((in_handle, held_open));
        }

        // Case 3: an unusable body blames the downstream and is not cached:
        // params that do not derive the key, bytes that do not decode, and a
        // body for another contract.
        let (_c, key, code) = clean_contract(70);
        let (_c2, other_key, _) = clean_contract(72);
        let bodies: [(&str, Vec<u8>); 3] = [
            (
                "params mismatch",
                bincode::serialize(&GetCodeHashStreamingPayload {
                    key,
                    state: WrappedState::new(vec![5u8; 4096]),
                    // Not the params `key` was derived from.
                    params: Parameters::from(vec![71]),
                })
                .unwrap(),
            ),
            ("undecodable", vec![0xFFu8; 4096]),
            (
                "another contract",
                bincode::serialize(&GetCodeHashStreamingPayload {
                    key: other_key,
                    state: WrappedState::new(vec![5u8; 4096]),
                    params: Parameters::from(vec![72]),
                })
                .unwrap(),
            ),
        ];
        for (what, payload) in bodies {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("relay-codehash-pipe-badbody-6606", 2).await;
            let downstream = peers[0].socket_addr().unwrap();
            // A connected, subscribing upstream: it must not be registered
            // as a subscriber of a contract the relay does not hold.
            let upstream = peers[1].socket_addr().unwrap();
            op_manager.cache_recent_code(code.clone());
            let in_sid = StreamId::next();
            let in_handle = crate::transport::peer_connection::streaming::StreamHandle::new(
                in_sid,
                payload.len() as u64,
            );
            in_handle
                .push_fragment(1, bytes::Bytes::from(payload.clone()))
                .unwrap();
            op_manager.orphan_stream_registry().register_test_orphan(
                downstream,
                in_sid,
                in_handle.clone(),
            );
            let before = op_manager
                .ring
                .wrong_reply_route_failure_count(crate::node::network_status::OpType::Get);
            let (driver, _tx, held_open) = start_relay_with_code_hash_stream(
                &op_manager,
                &mut rx,
                MockNetworkBridge::new(),
                upstream,
                key,
                in_sid,
                payload.len() as u64,
                true,
            )
            .await;
            tokio::time::timeout(std::time::Duration::from_secs(5), driver)
                .await
                .expect("relay finishes")
                .expect("join")
                .expect("driver ok");
            assert!(
                !op_manager.ring.has_downstream_subscribers(&key)
                    && !op_manager.ring.has_downstream_subscribers(&other_key),
                "{what}: no subscriber is registered for an unusable body"
            );
            assert_eq!(
                op_manager
                    .ring
                    .wrong_reply_route_failure_count(crate::node::network_status::OpType::Get),
                before + 1,
                "{what}: the downstream is labelled WrongReply"
            );
            assert!(
                !op_manager.ring.is_hosting_contract(&key)
                    && !op_manager.ring.is_hosting_contract(&other_key),
                "{what}: an unusable body is not cached"
            );
            let window =
                crate::operations::route_attempt::driver_test_support::failure_window(&op_manager);
            assert!(
                !window.contains(&(Some(downstream), 0.0)),
                "{what}: the downstream is never credited a success: {window:?}"
            );
            drop(held_open);
        }
    }

    /// #6606: the relay's code fetch publishes the code stream to its slot
    /// before assembling it. When the assembled bytes turn out not to match
    /// the hash, the slot must stop offering that stream at once, while the
    /// driver (and so the slot) is still alive: a `FetchCode` arriving then
    /// would otherwise get a success header over a stream that fails.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_code_stream_that_fails_the_hash_check_is_withdrawn_from_its_slot() {
        use crate::message::MessageStats;
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("piped-code-withdrawn-6606", 2).await;
        let downstream = peers[0].socket_addr().unwrap();
        let upstream = peers[1].socket_addr().unwrap();
        let (_c, _key, code) = clean_contract(78);
        let code_hash = *code.hash();
        let slot = op_manager.piped_code.open(code_hash, upstream);
        let om = op_manager.clone();
        let fetch = tokio::spawn(async move {
            let result =
                fetch_remote_code_publishing(&om, downstream, code_hash, None, Some(&slot)).await;
            (result, slot)
        });
        let mut held_open = Vec::new();
        let (cb, msg, _) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let item = rx.recv().await.expect("channel open");
                if matches!(
                    item.1,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                ) {
                    return item;
                }
                held_open.push(item.0);
            }
        })
        .await
        .expect("FetchCode dispatched");
        let wrong = vec![0x5Au8; 2048];
        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid,
            wrong.len() as u64,
        );
        handle
            .push_fragment(1, bytes::Bytes::from(wrong.clone()))
            .unwrap();
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(downstream, sid, handle);
        cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
            GetMsg::CodeResponseStreaming {
                id: *msg.id(),
                code_hash,
                stream_id: sid,
                total_size: wrong.len() as u64,
            },
        )))
        .await
        .expect("deliver CodeResponseStreaming");
        let (result, slot) = tokio::time::timeout(std::time::Duration::from_secs(5), fetch)
            .await
            .expect("the fetch ends")
            .expect("join");
        assert!(result.is_err(), "the bytes do not match the hash");
        assert!(
            op_manager
                .piped_code
                .wait_for_code(code_hash, upstream, std::time::Duration::from_millis(10))
                .await
                .is_none(),
            "a stream that failed its hash check is not offered, though its slot is open"
        );
        drop((slot, held_open));
    }

    /// #6606: the relay's own code fetch fails after it piped the body (the
    /// downstream refuses the code, or sends bytes that do not match the
    /// hash). The upstream's `FetchCode`, waiting on that fetch, is answered
    /// "no code" at once rather than at the end of `PIPED_CODE_WAIT`; the
    /// relay caches neither the code nor the contract, and registers no
    /// subscriber for a contract it does not hold.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_code_hash_pipe_whose_code_fetch_fails_releases_the_upstream() {
        use crate::message::MessageStats;
        let cases: [(&str, Option<Vec<u8>>); 2] = [
            ("refused", None),
            ("wrong bytes", Some(vec![0u8, 97, 115, 109, 9, 9, 9, 9])),
        ];
        for (what, answer) in cases {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("relay-codehash-pipe-codefail-6606", 2).await;
            let downstream = peers[0].socket_addr().unwrap();
            let upstream = peers[1].socket_addr().unwrap();
            let (_c, key, _code) = clean_contract(77);
            op_manager.contract_code_cache.invalidate(key.code_hash());
            let payload = bincode::serialize(&GetCodeHashStreamingPayload {
                key,
                state: WrappedState::new(vec![8u8; 4096]),
                params: Parameters::from(vec![77]),
            })
            .unwrap();
            let (in_sid, in_handle) =
                register_half_delivered_stream(&op_manager, downstream, &payload);
            let (driver, _tx, mut held_open) = start_relay_with_code_hash_stream(
                &op_manager,
                &mut rx,
                MockNetworkBridge::new(),
                upstream,
                key,
                in_sid,
                payload.len() as u64,
                true,
            )
            .await;
            let half = payload.len() / 2;
            in_handle
                .push_fragment(2, bytes::Bytes::copy_from_slice(&payload[half..]))
                .unwrap();
            let (cb, msg, _) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if matches!(
                        item.1,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                    ) {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("the relay fetches the code after the body");
            let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
                unreachable!()
            };
            let upstream_tx = Transaction::new::<GetMsg>();
            start_code_fetch_responder(
                op_manager.clone(),
                MockNetworkBridge::new(),
                upstream_tx,
                code_hash,
                upstream,
            )
            .await
            .unwrap();
            tokio::task::yield_now().await;
            let wrong_before = op_manager
                .ring
                .wrong_reply_route_failure_count(crate::node::network_status::OpType::Get);
            let asked = tokio::time::Instant::now();
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponse {
                    id,
                    code_hash,
                    code: answer,
                },
            )))
            .await
            .expect("deliver CodeResponse");
            let (_cb, reply, target) =
                tokio::time::timeout(std::time::Duration::from_secs(20), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &upstream_tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("the upstream is answered");
            assert_eq!(target, Some(upstream));
            assert!(
                matches!(
                    reply,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse { code: None, .. }))
                ),
                "{what}: the upstream is told there is no code: {reply:?}"
            );
            assert!(
                asked.elapsed() < std::time::Duration::from_secs(1),
                "{what}: answered when the relay's fetch failed, not at the end of the wait: {:?}",
                asked.elapsed()
            );
            driver.await.expect("join").expect("driver ok");
            assert!(
                matches!(
                    op_manager
                        .lookup_local_code(
                            *key.code_hash(),
                            crate::contract::Priority::NetworkRelay
                        )
                        .await,
                    crate::node::LocalCodeLookup::Miss
                ),
                "{what}: no code is cached"
            );
            assert!(
                !op_manager.ring.is_hosting_contract(&key),
                "{what}: no copy is kept"
            );
            assert!(
                !op_manager.ring.has_downstream_subscribers(&key),
                "{what}: no subscriber for a contract the relay does not hold"
            );
            assert_eq!(op_manager.piped_code.len(), 0);
            let window =
                crate::operations::route_attempt::driver_test_support::failure_window(&op_manager);
            assert!(
                !window.contains(&(Some(downstream), 0.0)),
                "{what}: a downstream that did not supply the code is not credited: {window:?}"
            );
            assert_eq!(
                op_manager
                    .ring
                    .wrong_reply_route_failure_count(crate::node::network_status::OpType::Get),
                wrong_before,
                "{what}: a failed code fetch blames nobody"
            );
            drop(held_open);
        }
    }

    /// #6606: the originator's own loopback relay never pipes a code-hash
    /// stream, even to a code-hash-capable address: the client driver
    /// resolves the code itself, and piping to itself would leave nothing to
    /// answer its `FetchCode`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_originator_loopback_never_pipes_a_code_hash_stream() {
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-codehash-pipe-loopback-6606", 1).await;
        let upstream = peers[0].socket_addr().unwrap();
        op_manager
            .ring
            .connection_manager
            .record_remote_version(upstream, Some(CODE_HASH_FIRST_MIN_VERSION));
        assert!(relay_pipes_code_hash_stream(&op_manager, false, upstream));
        assert!(!relay_pipes_code_hash_stream(&op_manager, true, upstream));
    }

    /// #6606: when the relay's own code fetch is answered with a code STREAM,
    /// the upstream's `FetchCode` is answered by piping a fork of that stream
    /// (under a fresh id) while it is still arriving, not after the relay has
    /// assembled it. No second fetch goes to the downstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_code_hash_pipe_serves_its_code_stream_to_the_upstream() {
        use crate::message::MessageStats;
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-codehash-pipe-codestream-6606", 2).await;
        let downstream = peers[0].socket_addr().unwrap();
        let upstream = peers[1].socket_addr().unwrap();
        let (_c, key, code) = clean_contract(76);
        op_manager.contract_code_cache.invalidate(key.code_hash());
        let payload = bincode::serialize(&GetCodeHashStreamingPayload {
            key,
            state: WrappedState::new(vec![7u8; 4096]),
            params: Parameters::from(vec![76]),
        })
        .unwrap();
        let (in_sid, in_handle) = register_half_delivered_stream(&op_manager, downstream, &payload);
        let bridge = MockNetworkBridge::new();
        let probe = bridge.clone();
        let (driver, _tx, mut held_open) = start_relay_with_code_hash_stream(
            &op_manager,
            &mut rx,
            bridge,
            upstream,
            key,
            in_sid,
            payload.len() as u64,
            false,
        )
        .await;
        let half = payload.len() / 2;
        in_handle
            .push_fragment(2, bytes::Bytes::copy_from_slice(&payload[half..]))
            .unwrap();
        let (cb, msg, target) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let item = rx.recv().await.expect("channel open");
                if matches!(
                    item.1,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                ) {
                    return item;
                }
                held_open.push(item.0);
            }
        })
        .await
        .expect("the relay fetches the code after the body");
        assert_eq!(target, Some(downstream));
        let NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { id, code_hash })) = msg else {
            unreachable!()
        };

        // The downstream answers with a code stream that has not fully
        // arrived yet.
        let code_bytes = code.data().to_vec();
        let code_sid = StreamId::next();
        let code_handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            code_sid,
            code_bytes.len() as u64,
        );
        op_manager.orphan_stream_registry().register_test_orphan(
            downstream,
            code_sid,
            code_handle.clone(),
        );
        cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
            GetMsg::CodeResponseStreaming {
                id,
                code_hash,
                stream_id: code_sid,
                total_size: code_bytes.len() as u64,
            },
        )))
        .await
        .expect("deliver CodeResponseStreaming");
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }

        // The upstream asks while the code is still arriving.
        let upstream_tx = Transaction::new::<GetMsg>();
        start_code_fetch_responder(
            op_manager.clone(),
            probe.clone(),
            upstream_tx,
            code_hash,
            upstream,
        )
        .await
        .unwrap();
        let (_cb, reply, target) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let item = rx.recv().await.expect("channel open");
                assert!(
                    !matches!(
                        item.1,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                    ),
                    "no second fetch goes to the downstream"
                );
                if item.1.id() == &upstream_tx {
                    return item;
                }
                held_open.push(item.0);
            }
        })
        .await
        .expect("the upstream is answered before the code has arrived");
        assert_eq!(target, Some(upstream));
        let NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponseStreaming {
            stream_id,
            total_size,
            ..
        })) = reply
        else {
            panic!("expected CodeResponseStreaming, got {reply:?}");
        };
        assert_eq!(total_size, code_bytes.len() as u64);
        assert_ne!(stream_id, code_sid);
        tokio::task::yield_now().await;
        assert!(
            probe.piped_streams().contains(&(upstream, stream_id)),
            "a fork of the relay's code stream is piped upstream: {:?}",
            probe.piped_streams()
        );

        // The code finishes arriving; the relay keeps a verified copy.
        code_handle
            .push_fragment(1, bytes::Bytes::from(code_bytes))
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), driver)
            .await
            .expect("relay finishes")
            .expect("join")
            .expect("driver ok");
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert_eq!(op_manager.piped_code.len(), 0);
        drop(held_open);
    }

    /// #6606 pipe path, before anything is piped:
    /// - the downstream's header arrives but its stream never does: the claim
    ///   is bounded by `relay_deadline` (12 s at `htl = 1`), not by
    ///   `STREAM_CLAIM_TIMEOUT` (60 s), and the relay then answers NotFound;
    /// - the header cannot be sent upstream: the claimed stream is cancelled,
    ///   since nothing will read it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_code_hash_pipe_claim_is_bounded_and_a_failed_header_cancels_it() {
        use crate::message::MessageStats;

        // Missing stream.
        {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("relay-codehash-pipe-noclaim-6606", 1).await;
            let upstream: SocketAddr = "127.0.0.1:25334".parse().unwrap();
            let (_c, key, _code) = clean_contract(74);
            let started = tokio::time::Instant::now();
            let (driver, tx, mut held_open) = start_relay_with_code_hash_stream(
                &op_manager,
                &mut rx,
                MockNetworkBridge::new(),
                upstream,
                key,
                StreamId::next(),
                4096,
                false,
            )
            .await;
            let reply = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                loop {
                    let (cb, msg, target) = rx.recv().await.expect("channel open");
                    if msg.id() == &tx && target == Some(upstream) {
                        return msg;
                    }
                    held_open.push(cb);
                }
            })
            .await
            .expect("the relay answers within its deadline");
            let elapsed = started.elapsed();
            assert!(
                matches!(
                    reply,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                        result: GetMsgResult::NotFound,
                        ..
                    }))
                ),
                "got {reply:?}"
            );
            assert!(
                elapsed >= std::time::Duration::from_secs(11)
                    && elapsed <= std::time::Duration::from_secs(13),
                "the claim ends at relay_deadline, not at STREAM_CLAIM_TIMEOUT: {elapsed:?}"
            );
            driver.await.expect("join").expect("driver ok");
            let _ = peers;
            drop(held_open);
        }

        // Header send fails.
        {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("relay-codehash-pipe-nohdr-6606", 1).await;
            let downstream = peers[0].socket_addr().unwrap();
            let upstream: SocketAddr = "127.0.0.1:25335".parse().unwrap();
            let (_c, key, _code) = clean_contract(75);
            let payload = bincode::serialize(&GetCodeHashStreamingPayload {
                key,
                state: WrappedState::new(vec![6u8; 4096]),
                params: Parameters::from(vec![75]),
            })
            .unwrap();
            let (in_sid, in_handle) =
                register_half_delivered_stream(&op_manager, downstream, &payload);
            let bridge = MockNetworkBridge::new();
            let probe = bridge.clone();
            let (driver, _tx, held_open) = start_relay_with_code_hash_stream(
                &op_manager,
                &mut rx,
                bridge,
                upstream,
                key,
                in_sid,
                payload.len() as u64,
                false,
            )
            .await;
            // Nothing can be sent any more.
            drop(rx);
            let result = tokio::time::timeout(std::time::Duration::from_secs(5), driver)
                .await
                .expect("the relay stops")
                .expect("join");
            assert!(
                result.is_err(),
                "a failed header send is an error: {result:?}"
            );
            assert!(in_handle.is_cancelled(), "the claimed stream is cancelled");
            assert!(probe.piped_streams().is_empty(), "nothing is piped");
            assert_eq!(op_manager.piped_code.len(), 0);
            drop(held_open);
        }
    }

    /// Regression test for #5829: on a relay hop, missing streams on
    /// `ResponseStreaming`, `ResponseCodeHashStreaming`, mid-assembly slow-loris
    /// stalls on `ResponseCodeHashStreaming`, and silent `FetchCode` after
    /// `ResponseCodeHash` must all terminate at `relay_deadline` (12 s at
    /// `htl = 1`) rather than stalling 60 s (`STREAM_CLAIM_TIMEOUT`) or
    /// 300 s (`max_inbound_stream_age`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_get_post_header_stream_and_fetch_code_respect_relay_deadline() {
        use crate::message::MessageStats;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-post-header-deadline", 1).await;
        let upstream_addr: SocketAddr = "127.0.0.1:25312".parse().unwrap();
        let downstream_addr = peers[0].socket_addr().unwrap();
        let mut held_open = Vec::new();
        let code = ContractCode::from(b"relay-deadline-wasm".to_vec());
        let params = Parameters::from(vec![1u8, 2, 3]);
        let key = ContractKey::from_params_and_code(params.clone(), &code);
        let instance_id = *key.id();

        enum PostHeaderCase {
            StreamingMissingStream,
            CodeHashStreamingMissingStream,
            CodeHashStreamingSlowLorisAssembly,
            CodeHashSilentFetchCode,
        }

        for case in [
            PostHeaderCase::StreamingMissingStream,
            PostHeaderCase::CodeHashStreamingMissingStream,
            PostHeaderCase::CodeHashStreamingSlowLorisAssembly,
            PostHeaderCase::CodeHashSilentFetchCode,
        ] {
            let bridge = MockNetworkBridge::new();
            let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                &op_manager,
                upstream_addr,
            );
            let om_for_task = op_manager.clone();
            let driver = tokio::spawn(async move {
                drive_relay_get_inner(
                    &om_for_task,
                    &bridge,
                    tx,
                    instance_id,
                    1, // 12 s budget
                    upstream_addr,
                    false,
                    VisitedPeers::new(&tx),
                    true,
                    false,
                )
                .await
            });
            let started = tokio::time::Instant::now();

            let (fwd_cb, _fwd_msg, fwd_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("forwarded GET arrives");
            assert_eq!(fwd_target, Some(downstream_addr));

            let expect_fetch_code = matches!(case, PostHeaderCase::CodeHashSilentFetchCode);
            let (reply_delay_secs, reply_msg, partial_handle) = match case {
                PostHeaderCase::StreamingMissingStream => (
                    4,
                    NetMessage::from(GetMsg::ResponseStreaming {
                        id: tx,
                        instance_id,
                        key,
                        stream_id: StreamId::next(),
                        total_size: 4096,
                        includes_contract: true,
                    }),
                    None,
                ),
                PostHeaderCase::CodeHashStreamingMissingStream => (
                    4,
                    NetMessage::from(GetMsg::ResponseCodeHashStreaming {
                        id: tx,
                        instance_id,
                        key,
                        stream_id: StreamId::next(),
                        total_size: 4096,
                        hop_count: 1,
                    }),
                    None,
                ),
                PostHeaderCase::CodeHashStreamingSlowLorisAssembly => {
                    // Register a stream with 1 of 2 fragments delivered so
                    // `claim_or_wait` succeeds immediately, then stall assembly
                    // past `relay_deadline` (using a long fragment gap limit so
                    // `relay_deadline`, not fragment inactivity, must cancel it).
                    let sid = StreamId::next();
                    let handle =
                        crate::transport::peer_connection::streaming::StreamHandle::new_quic(
                            sid, 4096,
                        );
                    handle.quic_source().expect("quic source").set_path(
                        crate::transport::peer_connection::streaming::QuicSourcePath {
                            rtt: Arc::new(
                                crate::transport::peer_connection::streaming::PathRtt::new(
                                    std::time::Duration::from_millis(800),
                                ),
                            ),
                            idle: std::time::Duration::from_secs(30),
                            throttle: None,
                        },
                    );
                    handle
                        .push_fragment(1, bytes::Bytes::from(vec![0u8; 2048]))
                        .expect("push fragment 1");
                    let handle_ref = handle.clone();
                    op_manager.orphan_stream_registry().register_test_orphan(
                        downstream_addr,
                        sid,
                        handle,
                    );
                    (
                        4,
                        NetMessage::from(GetMsg::ResponseCodeHashStreaming {
                            id: tx,
                            instance_id,
                            key,
                            stream_id: sid,
                            total_size: 4096,
                            hop_count: 1,
                        }),
                        Some(handle_ref),
                    )
                }
                PostHeaderCase::CodeHashSilentFetchCode => (
                    8,
                    NetMessage::from(GetMsg::ResponseCodeHash {
                        id: tx,
                        instance_id,
                        key,
                        state: WrappedState::new(vec![9u8; 16]),
                        params: params.clone(),
                        hop_count: 1,
                    }),
                    None,
                ),
            };
            tokio::time::sleep(std::time::Duration::from_secs(reply_delay_secs)).await;
            fwd_cb
                .send(crate::node::WaiterReply::Reply(reply_msg))
                .await
                .expect("send downstream reply");

            // Must finish at the shared 12 s relay_deadline and answer NotFound
            // upstream (holding any silent FetchCode callback open meanwhile).
            let mut saw_fetch_code = false;
            let (_nf_cb, nf_msg, nf_target) =
                tokio::time::timeout(std::time::Duration::from_secs(15), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        if matches!(
                            item.1,
                            NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                        ) {
                            saw_fetch_code = true;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("post-header stall must finish within relay_deadline (#5829)");
            if expect_fetch_code {
                assert!(
                    saw_fetch_code,
                    "ResponseCodeHash case must have dispatched FetchCode before relay_deadline"
                );
            }
            if let Some(handle_ref) = partial_handle {
                assert!(
                    handle_ref.is_cancelled(),
                    "slow-loris stream assembly exceeding relay_deadline must cancel the handle"
                );
            }
            let elapsed = started.elapsed();
            assert!(
                elapsed >= GET_RELAY_TERMINAL_BUDGET
                    && elapsed < GET_RELAY_TERMINAL_BUDGET + std::time::Duration::from_secs(1),
                "post-header resolution should end at ~12 s relay_deadline, got {elapsed:?}"
            );
            assert_eq!(nf_target, Some(upstream_addr));
            assert!(matches!(
                nf_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    id,
                    result: GetMsgResult::NotFound,
                    ..
                })) if id == tx
            ));
            driver.await.expect("driver join").expect("driver ok");
        }
    }

    /// Edge-case and blame-suppression regression tests for #5829:
    /// verifies zero-budget early skips, relay-capped `peer_caused == false`
    /// blame suppression (with `peer_caused == true` counterfactuals when the
    /// peer actually got its full budget), and the pre-forward
    /// `GET_RELAY_MIN_FORWARD_BUDGET` guard on regular retries.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_budget_edge_cases_suppress_peer_blame_and_skip_exhausted_forwards() {
        use crate::message::MessageStats;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-get-budget-edges", 2).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let peer2_addr = peers[1].socket_addr().unwrap();
        let (_container, key, code) = clean_contract(0x88);
        let code_hash = *code.hash();
        let instance_id = *key.id();
        let mut held_open = Vec::new();

        // 1. `fetch_remote_code_once_with_deadline`: expired relay_deadline skips dispatch
        //    without blaming the peer (`reply_timeout.is_zero()`).
        {
            let now = op_manager.ring.time_source.now();
            let err =
                fetch_remote_code_once_with_deadline(&op_manager, peer_addr, code_hash, Some(now))
                    .await
                    .expect_err("zero remaining budget must return skipped error");
            assert_eq!(err.cause, StreamAbortCause::ClaimTimeout);
            assert!(
                !err.peer_caused,
                "zero remaining budget must not blame peer"
            );
            while let Ok(item) = rx.try_recv() {
                assert!(
                    !matches!(
                        item.1,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                    ),
                    "expired relay_deadline must not dispatch FetchCode on the wire"
                );
                held_open.push(item.0);
            }
        }

        // 2. `fetch_remote_code_once_with_deadline`: relay-capped reply timeout
        //    suppresses peer blame (`capped_by_relay == true`), while uncapped
        //    `FETCH_CODE_TIMEOUT` blames the silent peer (`peer_caused == true`).
        {
            let now = op_manager.ring.time_source.now();
            let om = op_manager.clone();
            let fetch_task = tokio::spawn(async move {
                fetch_remote_code_once_with_deadline(
                    &om,
                    peer_addr,
                    code_hash,
                    Some(now + std::time::Duration::from_secs(3)),
                )
                .await
            });
            let (cb, _msg, target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if matches!(
                            item.1,
                            NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                        ) {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("FetchCode dispatched");
            assert_eq!(target, Some(peer_addr));
            held_open.push(cb);

            let err = tokio::time::timeout(std::time::Duration::from_secs(5), fetch_task)
                .await
                .expect("capped FetchCode finishes at 3 s")
                .expect("join")
                .expect_err("must time out");
            assert_eq!(err.cause, StreamAbortCause::ClaimTimeout);
            assert!(
                !err.peer_caused,
                "relay-capped FetchCode timeout must suppress peer blame"
            );

            // Counterfactual: uncapped (`relay_deadline = None`) blames peer.
            let om = op_manager.clone();
            let uncapped_task = tokio::spawn(async move {
                fetch_remote_code_once_with_deadline(&om, peer_addr, code_hash, None).await
            });
            let (cb, _msg, _) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if matches!(
                        item.1,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                    ) {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("uncapped FetchCode dispatched");
            held_open.push(cb);
            let err = tokio::time::timeout(
                FETCH_CODE_TIMEOUT + std::time::Duration::from_secs(2),
                uncapped_task,
            )
            .await
            .expect("uncapped FetchCode finishes at FETCH_CODE_TIMEOUT")
            .expect("join")
            .expect_err("must time out");
            assert!(
                err.peer_caused,
                "uncapped silent FetchCode peer must still be blamed"
            );
        }

        // 3. `fetch_remote_code_once_with_deadline`: streaming claim timeout when
        //    capped by `relay_deadline` suppresses peer blame (`claim_or_wait`
        //    runs and fails with `peer_caused == false`).
        {
            let now = op_manager.ring.time_source.now();
            let om = op_manager.clone();
            let fetch_task = tokio::spawn(async move {
                fetch_remote_code_once_with_deadline(
                    &om,
                    peer_addr,
                    code_hash,
                    Some(now + std::time::Duration::from_secs(3)),
                )
                .await
            });
            let (cb, msg, _) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let item = rx.recv().await.expect("channel open");
                    if matches!(
                        item.1,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                    ) {
                        return item;
                    }
                    held_open.push(item.0);
                }
            })
            .await
            .expect("FetchCode dispatched");
            let code_tx = *msg.id();
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponseStreaming {
                    id: code_tx,
                    code_hash,
                    stream_id: StreamId::next(),
                    total_size: 2048,
                },
            )))
            .await
            .expect("send CodeResponseStreaming before relay_deadline");
            let err = tokio::time::timeout(std::time::Duration::from_secs(5), fetch_task)
                .await
                .expect("streaming claim finishes within 3 s deadline")
                .expect("join")
                .expect_err("must fail claim");
            assert_eq!(err.cause, StreamAbortCause::ClaimTimeout);
            assert!(
                !err.message.contains("skipped:"),
                "must reach claim_or_wait rather than early skip: {}",
                err.message
            );
            assert!(
                !err.peer_caused,
                "relay-capped CodeResponseStreaming claim must not blame peer"
            );
        }

        // 4. `assemble_code_hash_stream_payload_with_deadline`: zero claim budget
        //    hits the early-skip guard without calling `claim_or_wait`, shortened
        //    claim budget (< GET_RELAY_MIN_FORWARD_BUDGET) suppresses peer blame,
        //    and a full claim window (>= GET_RELAY_MIN_FORWARD_BUDGET) still
        //    blames the peer.
        {
            let now = op_manager.ring.time_source.now();
            let err_zero = assemble_code_hash_stream_payload_with_deadline(
                &op_manager,
                peer_addr,
                StreamId::next(),
                key,
                &instance_id,
                Some(now),
            )
            .await
            .expect_err("zero claim budget must fail immediately");
            assert_eq!(err_zero.cause, StreamAbortCause::ClaimTimeout);
            assert!(
                err_zero.message.contains("skipped: relay budget exhausted"),
                "zero claim budget must take early-skip path: {}",
                err_zero.message
            );
            assert!(!err_zero.peer_caused);

            let err_short = assemble_code_hash_stream_payload_with_deadline(
                &op_manager,
                peer_addr,
                StreamId::next(),
                key,
                &instance_id,
                Some(now + std::time::Duration::from_secs(2)),
            )
            .await
            .expect_err("2 s claim timeout must fail");
            assert_eq!(err_short.cause, StreamAbortCause::ClaimTimeout);
            assert!(
                !err_short.message.contains("skipped:"),
                "2 s claim budget must execute claim_or_wait: {}",
                err_short.message
            );
            assert!(
                !err_short.peer_caused,
                "claim_timeout < GET_RELAY_MIN_FORWARD_BUDGET must not blame peer"
            );

            let now2 = op_manager.ring.time_source.now();
            let err_full = assemble_code_hash_stream_payload_with_deadline(
                &op_manager,
                peer_addr,
                StreamId::next(),
                key,
                &instance_id,
                Some(now2 + GET_RELAY_MIN_FORWARD_BUDGET),
            )
            .await
            .expect_err("5 s claim timeout must fail");
            assert_eq!(err_full.cause, StreamAbortCause::ClaimTimeout);
            assert!(
                err_full.peer_caused,
                "claim_timeout >= GET_RELAY_MIN_FORWARD_BUDGET must still blame peer"
            );
        }

        // 5. Pre-forward guard on iteration 1: on htl=1 (12 s budget), if local
        //    `GetQuery` dwell consumes 8 s (leaving 4 s < 5 s), the relay must
        //    skip forwarding entirely and answer NotFound upstream. Counterfactual:
        //    with 6 s dwell (leaving 6 s >= 5 s), the forward fires normally.
        {
            let upstream_addr: SocketAddr = "127.0.0.1:25313".parse().unwrap();
            crate::operations::route_attempt::driver_test_support::slow_gets(
                "relay-get-budget-edges",
                std::time::Duration::from_secs(8),
            );
            let bridge = MockNetworkBridge::new();
            let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                &op_manager,
                upstream_addr,
            );
            let om_for_task = op_manager.clone();
            let driver = tokio::spawn(async move {
                drive_relay_get_inner(
                    &om_for_task,
                    &bridge,
                    tx,
                    instance_id,
                    1, // 12 s budget
                    upstream_addr,
                    false,
                    VisitedPeers::new(&tx),
                    false,
                    false,
                )
                .await
            });

            let (_nf_cb, nf_msg, nf_target) =
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("pre-forward guard answers NotFound upstream without forwarding");
            assert_eq!(
                nf_target,
                Some(upstream_addr),
                "must not forward to any peer when local dwell leaves < GET_RELAY_MIN_FORWARD_BUDGET"
            );
            assert!(matches!(
                nf_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                    id,
                    result: GetMsgResult::NotFound,
                    ..
                })) if id == tx
            ));
            driver.await.expect("driver join").expect("driver ok");

            // Counterfactual: 6 s dwell leaves 6 s (>= 5 s) -> forward DOES fire.
            crate::operations::route_attempt::driver_test_support::slow_gets(
                "relay-get-budget-edges",
                std::time::Duration::from_secs(6),
            );
            let bridge2 = MockNetworkBridge::new();
            let tx2 = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                &op_manager,
                upstream_addr,
            );
            let om_for_task = op_manager.clone();
            let driver2 = tokio::spawn(async move {
                drive_relay_get_inner(
                    &om_for_task,
                    &bridge2,
                    tx2,
                    instance_id,
                    1, // 12 s budget
                    upstream_addr,
                    false,
                    VisitedPeers::new(&tx2),
                    false,
                    false,
                )
                .await
            });
            let (cb, fwd_msg, fwd_target) =
                tokio::time::timeout(std::time::Duration::from_secs(8), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx2 {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("6 s dwell leaving 6 s >= 5 s must still forward");
            assert!(fwd_target == Some(peer_addr) || fwd_target == Some(peer2_addr));
            assert!(matches!(
                fwd_msg,
                NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, htl: 0, .. })) if id == tx2
            ));
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::Response {
                    id: tx2,
                    instance_id,
                    result: GetMsgResult::NotFound,
                    hop_count: 1,
                },
            )))
            .await
            .expect("send NotFound reply");
            let (_nf2_cb, _nf2_msg, nf2_target) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let item = rx.recv().await.expect("channel open");
                        if item.1.id() == &tx2 {
                            return item;
                        }
                        held_open.push(item.0);
                    }
                })
                .await
                .expect("upstream NotFound sent");
            assert_eq!(nf2_target, Some(upstream_addr));
            driver2.await.expect("driver2 join").expect("driver2 ok");
        }

        // 6. Ordinary forward HTL clamping after slow local lookup: on htl=3
        //    (22 s budget), a 6 s local `GetQuery` leaves 16 s (< 17 s budget
        //    a downstream htl=2 relay would grant itself), so iteration 1 must
        //    clamp `new_htl` down to 1 (12 s downstream budget, 4 s margin).
        //    Counterfactual: a 2 s local lookup leaves 20 s (>= 19 s), keeping
        //    the normal single-step decrement `new_htl = 2`.
        {
            let upstream_addr: SocketAddr = "127.0.0.1:25314".parse().unwrap();
            for (dwell_secs, expected_htl) in [(6u64, 1usize), (2u64, 2usize)] {
                crate::operations::route_attempt::driver_test_support::slow_gets(
                    "relay-get-budget-edges",
                    std::time::Duration::from_secs(dwell_secs),
                );
                let bridge = MockNetworkBridge::new();
                let tx = super::route_attempt_driver_tests::tx_without_bloom_false_positive(
                    &op_manager,
                    upstream_addr,
                );
                let om_for_task = op_manager.clone();
                let driver = tokio::spawn(async move {
                    drive_relay_get_inner(
                        &om_for_task,
                        &bridge,
                        tx,
                        instance_id,
                        3, // 22 s budget
                        upstream_addr,
                        false,
                        VisitedPeers::new(&tx),
                        false,
                        false,
                    )
                    .await
                });

                let (cb, fwd_msg, fwd_target) =
                    tokio::time::timeout(std::time::Duration::from_secs(8), async {
                        loop {
                            let item = rx.recv().await.expect("channel open");
                            if item.1.id() == &tx {
                                return item;
                            }
                            held_open.push(item.0);
                        }
                    })
                    .await
                    .expect("ordinary forward arrives");
                assert!(fwd_target == Some(peer_addr) || fwd_target == Some(peer2_addr));
                assert!(
                    matches!(
                        fwd_msg,
                        NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, htl, .. }))
                            if id == tx && htl == expected_htl
                    ),
                    "dwell={dwell_secs}s on htl=3 must forward htl={expected_htl}, got {fwd_msg:?}"
                );
                cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                    GetMsg::Response {
                        id: tx,
                        instance_id,
                        result: GetMsgResult::NotFound,
                        hop_count: 1,
                    },
                )))
                .await
                .expect("send NotFound reply");
                let (_nf_cb, _nf_msg, nf_target) =
                    tokio::time::timeout(std::time::Duration::from_secs(2), async {
                        loop {
                            let item = rx.recv().await.expect("channel open");
                            if item.1.id() == &tx {
                                return item;
                            }
                            held_open.push(item.0);
                        }
                    })
                    .await
                    .expect("upstream NotFound sent");
                assert_eq!(nf_target, Some(upstream_addr));
                driver.await.expect("driver join").expect("driver ok");
            }
            crate::operations::route_attempt::driver_test_support::clear_slow_gets(
                "relay-get-budget-edges",
            );
        }
    }

    /// Regression test: after a zero-subscriber contract is evicted by
    /// `evict_cost_pressure`, a `TransitGet` passing through this node must
    /// NOT immediately re-admit it to the hosting cache (which drove ~9x/hr
    /// cost-eviction churn on production gateways). Local client demand
    /// (`ClientGet`) must still bypass and clear the quarantine.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn cache_contract_locally_declines_transit_get_via_post_eviction_cost_history_but_allows_unconditional()
     {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("cost-evict-transit-history", 1).await;
        let (contract, key, _code) = clean_contract(91);
        let state = WrappedState::new(vec![1u8, 2, 3, 4]);

        let _ = op_manager.ring.host_contract(
            key,
            state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::TransitGet,
        );
        assert!(op_manager.ring.is_hosting_contract(&key));

        let evicted = op_manager.ring.trigger_cost_eviction_for_test(&key);
        assert_eq!(evicted, 1, "precondition: contract evicted on cost axis");
        assert!(!op_manager.ring.is_hosting_contract(&key));

        // 1. Passive TransitGet (for_subscription=false, !contract_in_use) must
        //    decline via unified post-eviction cost history and record an offer decline.
        let before_declines = op_manager
            .ring
            .hosting_observation_snapshot()
            .offer_declined_total;
        let transit_outcome = cache_contract_locally(
            &op_manager,
            key.id(),
            key,
            state.clone(),
            Some(contract.clone()),
            false,
            crate::ring::HostingCause::TransitGet,
            false,
            crate::ring::DemandOrigin::TransitGet,
        )
        .await;
        assert!(
            !transit_outcome.local_copy,
            "TransitGet must decline local caching for a recently cost-evicted storm contract"
        );
        assert!(
            !op_manager.ring.is_hosting_contract(&key),
            "cost-evicted storm contract must stay unhosted on TransitGet"
        );
        assert_eq!(
            op_manager
                .ring
                .hosting_observation_snapshot()
                .offer_declined_total,
            before_declines + 1,
            "declined TransitGet must increment offer_declined_total"
        );

        // 2. SubOpGet admits unconditionally and clears post-eviction cost history.
        let sub_op_outcome = cache_contract_locally(
            &op_manager,
            key.id(),
            key,
            state.clone(),
            Some(contract.clone()),
            false,
            crate::ring::HostingCause::SubOpGet,
            false,
            crate::ring::DemandOrigin::RepairSubOp,
        )
        .await;
        assert!(sub_op_outcome.local_copy);
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            0,
            "unconditional SubOpGet re-admission must consume the post-eviction cost entry"
        );

        // 3. Re-evict and verify subscribe=true TransitGet admits unconditionally.
        assert_eq!(op_manager.ring.trigger_cost_eviction_for_test(&key), 1);
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            1
        );
        let sub_transit_outcome = cache_contract_locally(
            &op_manager,
            key.id(),
            key,
            state.clone(),
            Some(contract.clone()),
            false,
            crate::ring::HostingCause::TransitGet,
            true,
            crate::ring::DemandOrigin::TransitGet,
        )
        .await;
        assert!(sub_transit_outcome.local_copy);
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            0
        );

        // 4. Re-evict, mark contract_in_use, and verify TransitGet admits unconditionally.
        assert_eq!(op_manager.ring.trigger_cost_eviction_for_test(&key), 1);
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            1
        );
        let sub_client = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(key.id(), sub_client);
        let in_use_outcome = cache_contract_locally(
            &op_manager,
            key.id(),
            key,
            state.clone(),
            Some(contract.clone()),
            false,
            crate::ring::HostingCause::TransitGet,
            false,
            crate::ring::DemandOrigin::TransitGet,
        )
        .await;
        assert!(in_use_outcome.local_copy);
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            0
        );
        op_manager
            .ring
            .remove_client_from_all_subscriptions(sub_client);

        // 5. Re-evict and verify ClientGet admits unconditionally.
        assert_eq!(op_manager.ring.trigger_cost_eviction_for_test(&key), 1);
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            1
        );
        let client_outcome = cache_contract_locally(
            &op_manager,
            key.id(),
            key,
            state,
            Some(contract),
            true,
            crate::ring::HostingCause::ClientGet,
            false,
            crate::ring::DemandOrigin::ClientGet,
        )
        .await;
        assert!(client_outcome.local_copy);
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert_eq!(
            op_manager
                .ring
                .unified_hosting_diagnostics()
                .post_eviction_cost_entries,
            0
        );
    }

    /// Regression test: when `assemble_and_cache_stream` fails assembly
    /// (inactivity timeout), it must cancel the stream handle so inbound
    /// transport buffers are released immediately.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn assemble_and_cache_stream_cancels_handle_on_assembly_error() {
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-stream-cancel-on-err", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(93);

        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, 4096);
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle.clone());

        let res = assemble_and_cache_stream(
            &op_manager,
            peer_addr,
            sid,
            key,
            key.id(),
            false,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
        )
        .await;
        assert!(res.is_err(), "inactivity timeout must return Err");
        assert!(
            handle.is_cancelled(),
            "assemble_and_cache_stream must cancel handle on assembly error"
        );
    }

    /// The real GET driver reports a streamed assembly's progress to the
    /// gateway fetch's cell (#6639). This is the link the gateway's wait
    /// depends on; a broken one silently reverts it to a fixed 30 s with every
    /// other test green.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_scoped_get_stream_advances_the_gateway_fetchs_cell() {
        use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use crate::util::get_progress::{NodeKey, ProgressRegistration, with_progress_scope};
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-progress-wiring", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(93);
        let client = crate::client_events::ClientId::next();
        let node = NodeKey::of(&op_manager);
        let registration = ProgressRegistration::register(node, client).unwrap();

        let payload = GetCodeHashStreamingPayload {
            key,
            state: WrappedState::new(vec![7u8; FRAGMENT_PAYLOAD_SIZE * 3]),
            params: Parameters::from(vec![93]),
        };
        let bytes = bincode::serialize(&payload).unwrap();
        let chunks: Vec<bytes::Bytes> = bytes
            .chunks(FRAGMENT_PAYLOAD_SIZE)
            .map(bytes::Bytes::copy_from_slice)
            .collect();
        assert!(chunks.len() >= 3);
        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid,
            bytes.len() as u64,
        );
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle.clone());

        let assembly = {
            let op_manager = op_manager.clone();
            tokio::spawn(with_progress_scope(node, client, async move {
                assemble_code_hash_stream_payload(&op_manager, peer_addr, sid, key, key.id())
                    .await
                    .map(|(payload, _)| payload.key)
            }))
        };

        // Idle before the first fragment: nothing moves the cell.
        let begun = registration.cell().last_progress();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert_eq!(registration.cell().last_progress(), begun);

        let mut last = begun;
        for (n, chunk) in chunks.iter().enumerate() {
            handle.push_fragment(n as u32 + 1, chunk.clone()).unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            // The final fragment completes the assembly before the next
            // once-a-second sample, so only the earlier ones are observed.
            if n + 1 < chunks.len() {
                let now = registration.cell().last_progress();
                assert!(now > last, "fragment {} must advance the cell", n + 1);
                last = now;
            }
        }
        let done = assembly.await.unwrap();
        assert!(done.is_ok(), "{done:?}");
    }

    /// Pushes `count` fragments into `handle` two seconds apart and asserts each
    /// one moves the gateway fetch's cell. The caller keeps the stream short of
    /// complete, so none of these is the final fragment.
    async fn fragments_advance_the_cell(
        registration: &crate::util::get_progress::ProgressRegistration,
        handle: &crate::transport::peer_connection::streaming::StreamHandle,
        count: u32,
    ) {
        use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        let begun = registration.cell().last_progress();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert_eq!(
            registration.cell().last_progress(),
            begun,
            "nothing before the first fragment"
        );
        let mut last = begun;
        for n in 1..=count {
            handle
                .push_fragment(n, bytes::Bytes::from(vec![5u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            let now = registration.cell().last_progress();
            assert!(now > last, "fragment {n} must advance the cell");
            last = now;
        }
    }

    /// The main state stream (`assemble_and_cache_stream`, the originator's
    /// GET of a contract's state) reports to the gateway fetch's cell. Without
    /// this report a web contract's state transfer is judged by the 30 s stall
    /// timer alone.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_scoped_state_stream_advances_the_gateway_fetchs_cell() {
        use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use crate::util::get_progress::{NodeKey, ProgressRegistration, with_progress_scope};
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-progress-state-stream", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(95);
        let client = crate::client_events::ClientId::next();
        let node = NodeKey::of(&op_manager);
        let registration = ProgressRegistration::register(node, client).unwrap();

        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid,
            (FRAGMENT_PAYLOAD_SIZE * 8) as u64,
        );
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle.clone());
        let assembly = {
            let op_manager = op_manager.clone();
            tokio::spawn(with_progress_scope(node, client, async move {
                assemble_and_cache_stream(
                    &op_manager,
                    peer_addr,
                    sid,
                    key,
                    key.id(),
                    false,
                    crate::ring::HostingCause::ClientGet,
                    crate::ring::DemandOrigin::ClientGet,
                )
                .await
                .map(|_| ())
            }))
        };

        fragments_advance_the_cell(&registration, &handle, 4).await;

        handle.cancel();
        let ended = tokio::time::timeout(std::time::Duration::from_secs(120), assembly)
            .await
            .expect("a cancelled stream ends the assembly")
            .unwrap();
        assert!(ended.is_err(), "the stream never completed: {ended:?}");
    }

    /// The remote WASM download of a cold GET (`FetchCode`, answered with a
    /// `CodeResponseStreaming`) reports to the gateway fetch's cell too: it is
    /// the largest single transfer of a web contract's fetch.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_scoped_remote_code_stream_advances_the_gateway_fetchs_cell() {
        use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use crate::util::get_progress::{NodeKey, ProgressRegistration, with_progress_scope};
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-progress-code-stream", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(96);
        let code_hash = *key.code_hash();
        let client = crate::client_events::ClientId::next();
        let node = NodeKey::of(&op_manager);
        let registration = ProgressRegistration::register(node, client).unwrap();

        let fetch = {
            let op_manager = op_manager.clone();
            tokio::spawn(with_progress_scope(node, client, async move {
                fetch_remote_code_once_with_deadline(&op_manager, peer_addr, code_hash, None)
                    .await
                    .map(|_| ())
            }))
        };
        // Answer the FetchCode with a streaming header for a stream that stays
        // incomplete.
        let mut held_open = Vec::new();
        let (callback, msg, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let item = rx.recv().await.expect("channel open");
                if matches!(
                    item.1,
                    NetMessage::V1(NetMessageV1::Get(GetMsg::FetchCode { .. }))
                ) {
                    return item;
                }
                held_open.push(item.0);
            }
        })
        .await
        .expect("FetchCode dispatched");
        let sid = StreamId::next();
        let total = (FRAGMENT_PAYLOAD_SIZE * 8) as u64;
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, total);
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle.clone());
        callback
            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                GetMsg::CodeResponseStreaming {
                    id: *crate::message::MessageStats::id(&msg),
                    code_hash,
                    stream_id: sid,
                    total_size: total,
                },
            )))
            .await
            .expect("deliver the streaming header");

        fragments_advance_the_cell(&registration, &handle, 4).await;

        handle.cancel();
        let ended = tokio::time::timeout(std::time::Duration::from_secs(120), fetch)
            .await
            .expect("a cancelled stream ends the download")
            .unwrap();
        assert!(ended.is_err(), "the stream never completed: {ended:?}");
    }

    /// A relay, a sub-operation or another client's GET runs without a scope and
    /// must not move a gateway fetch's cell.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_unscoped_get_stream_does_not_move_a_gateway_fetchs_cell() {
        use crate::util::get_progress::{NodeKey, ProgressRegistration};
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("get-progress-no-scope", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(94);
        let registration = ProgressRegistration::register(
            NodeKey::of(&op_manager),
            crate::client_events::ClientId::next(),
        )
        .unwrap();
        let begun = registration.cell().last_progress();
        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, 4096);
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle.clone());
        handle
            .push_fragment(1, bytes::Bytes::from(vec![1u8; 1024]))
            .unwrap();
        let _inactive =
            assemble_code_hash_stream_payload(&op_manager, peer_addr, sid, key, key.id()).await;
        assert_eq!(registration.cell().last_progress(), begun);
    }

    /// Regression test: when code-hash stream assembly fails (e.g., inactivity
    /// timeout), `assemble_code_hash_stream_payload_with_deadline` must cancel
    /// the stream handle so inbound transport buffers are released immediately.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn assemble_code_hash_stream_payload_cancels_handle_on_assembly_error() {
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-cancel-on-err", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let (_c, key, _code) = clean_contract(92);

        let sid = StreamId::next();
        let handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, 4096);
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(peer_addr, sid, handle.clone());

        let res =
            assemble_code_hash_stream_payload(&op_manager, peer_addr, sid, key, key.id()).await;
        assert!(res.is_err(), "inactivity timeout must return Err");
        assert!(
            handle.is_cancelled(),
            "code-hash stream handle must be cancelled when assembly fails"
        );
    }

    /// #4735 / #6636: a passive transit GET offer (`is_client_requester=false`,
    /// `for_subscription=false`, `!contract_in_use`) must decline BEFORE
    /// running `PutQuery` when the cache is filled by subscribed incumbents,
    /// preserving the subscribed incumbent and recording `offer_declined_total`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn passive_transit_get_offer_declines_without_evicting_subscribed_incumbent() {
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("transit-get-offer-decline", 1).await;
        op_manager.ring.set_hosting_budget_for_test(16);

        let (_sub_c, sub_key, _sub_code) = clean_contract(94);
        let (offer_c, offer_key, _offer_code) = clean_contract(95);

        let client_id = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let _ = op_manager.ring.host_contract(
            sub_key,
            16,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        assert!(op_manager.ring.is_hosting_contract(&sub_key));

        let outcome = cache_contract_locally(
            &op_manager,
            offer_key.id(),
            offer_key,
            WrappedState::new(vec![7u8; 16]),
            Some(offer_c),
            false,
            crate::ring::HostingCause::TransitGet,
            false,
            crate::ring::DemandOrigin::TransitGet,
        )
        .await;
        assert_eq!(
            outcome,
            CacheOutcome::default(),
            "declined passive transit GET offer must return CacheOutcome::default()"
        );
        assert!(
            op_manager.ring.is_hosting_contract(&sub_key),
            "subscribed incumbent must NOT be evicted by a passive transit GET offer"
        );
        assert!(
            !op_manager.ring.is_hosting_contract(&offer_key),
            "declined offer must not enter HostingCache"
        );
        assert!(
            store.lock().is_none(),
            "declined offer must short-circuit BEFORE PutQuery writes to disk"
        );
        assert_eq!(
            op_manager
                .ring
                .hosting_observation_snapshot()
                .offer_declined_total,
            1
        );
    }

    /// #6636: a code-less passive transit GET (`contract: None`) cannot be
    /// cached regardless of budget (#2306), so it must NOT inflate
    /// `offer_declined_total`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn codeless_passive_transit_get_does_not_inflate_offer_declined() {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("transit-get-codeless-no-decline", 1).await;
        op_manager.ring.set_hosting_budget_for_test(16);

        let (_sub_c, sub_key, _sub_code) = clean_contract(96);
        let (_offer_c, offer_key, _offer_code) = clean_contract(97);

        let client_id = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let _ = op_manager.ring.host_contract(
            sub_key,
            16,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );

        let outcome = cache_contract_locally(
            &op_manager,
            offer_key.id(),
            offer_key,
            WrappedState::new(vec![7u8; 16]),
            None,
            false,
            crate::ring::HostingCause::TransitGet,
            false,
            crate::ring::DemandOrigin::TransitGet,
        )
        .await;
        assert_eq!(outcome, CacheOutcome::default());
        assert_eq!(
            op_manager
                .ring
                .hosting_observation_snapshot()
                .offer_declined_total,
            0,
            "code-less transit GET must not inflate offer_declined_total"
        );
    }

    /// #6636: `drive_sub_op_get` credits `client_read_count` for `DelegateGet`
    /// but keeps `RepairSubOp` out of `client_read_count` and `read_count`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn sub_op_get_distinguishes_delegate_get_from_repair_sub_op() {
        use crate::operations::route_attempt::driver_test_support::{Answer, Step, serve_attempts};

        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("subop-demand-origin-split", 2).await;
        let (delegate_c, delegate_key, _code1) = clean_contract(98);
        let (repair_c, repair_key, _code2) = clean_contract(99);
        let del_id = *delegate_key.id();
        let rep_id = *repair_key.id();
        let del_c_clone = delegate_c.clone();
        let rep_c_clone = repair_c.clone();
        let hops = peers.clone();

        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                if let NetMessage::V1(NetMessageV1::Get(GetMsg::Request {
                    id, instance_id, ..
                })) = msg
                {
                    let (key, contract) = if instance_id == &del_id {
                        (delegate_key, del_c_clone.clone())
                    } else if instance_id == &rep_id {
                        (repair_key, rep_c_clone.clone())
                    } else {
                        return Step {
                            hop: Some(hops[0].clone()),
                            answer: Answer::DropWaiter,
                        };
                    };
                    return Step {
                        hop: Some(hops[0].clone()),
                        answer: Answer::Reply(NetMessage::from(GetMsg::Response {
                            id: *id,
                            instance_id: *key.id(),
                            result: GetMsgResult::Found {
                                key,
                                value: StoreResponse {
                                    state: Some(WrappedState::new(vec![5u8; 32])),
                                    contract: Some(contract),
                                },
                            },
                            hop_count: 1,
                        })),
                    };
                }
                Step {
                    hop: None,
                    answer: Answer::DropWaiter,
                }
            },
        );

        let _ = drive_sub_op_get(
            &op_manager,
            Transaction::new::<GetMsg>(),
            del_id,
            true,
            Some(peers[0].clone()),
            false,
            crate::ring::DemandOrigin::DelegateGet,
        )
        .await;
        let _ = drive_sub_op_get(
            &op_manager,
            Transaction::new::<GetMsg>(),
            rep_id,
            true,
            Some(peers[0].clone()),
            false,
            crate::ring::DemandOrigin::RepairSubOp,
        )
        .await;

        let del_entry = op_manager
            .ring
            .hosted_entry_for_test(&delegate_key)
            .expect("delegate-fetched contract hosted");
        assert_eq!(del_entry.client_read_count, 1);
        assert_eq!(del_entry.transit_read_count, 0);

        let rep_entry = op_manager
            .ring
            .hosted_entry_for_test(&repair_key)
            .expect("repair-fetched contract hosted");
        assert_eq!(rep_entry.client_read_count, 0);
        assert_eq!(rep_entry.transit_read_count, 0);
        assert_eq!(rep_entry.read_count, 0);
    }

    /// #6636: forwarded-GET observations exclude unforwarded exhaustions
    /// (`did_send_forward == false`), mark already-hosted contracts with
    /// `was_hosted == true` (excluding them from `unhosted_forwarded_get_buckets`),
    /// and classify streaming assembly failure as `SendFailure` (not `Found`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn forwarded_get_observations_exclude_unforwarded_hosted_and_stream_errors() {
        use crate::operations::route_attempt::driver_test_support::{Answer, Step, serve_attempts};

        // 1. Zero peers: no downstream forward is sent -> 0 observations.
        let (iso_op, _iso_rx, _iso_peers, _iso_guards, _iso_store) =
            op_manager_with_peers_and_store("fwd-get-zero-peers", 0).await;
        let (_c0, key0, _) = clean_contract(100);
        let upstream_addr: SocketAddr = "127.0.0.1:42100".parse().unwrap();
        let tx0 = Transaction::new::<GetMsg>();
        let _iso_res = drive_relay_get_inner(
            &iso_op,
            &crate::operations::test_utils::MockNetworkBridge::new(),
            tx0,
            *key0.id(),
            3,
            upstream_addr,
            false,
            VisitedPeers::new(&tx0),
            false,
            false,
        )
        .await;
        assert!(
            iso_op
                .ring
                .hosting_observation_snapshot()
                .recent_forwarded_gets
                .is_empty(),
            "zero-peer exhaustion with no forward sent must record 0 forwarded-GET observations"
        );

        // 2. Hosted contract forwarded downstream (e.g. Hosted in cache without
        //    local store bytes): recorded with `was_hosted == true` and excluded
        //    from `unhosted_forwarded_get_buckets`.
        // 3. Unhosted contract whose downstream sends `ResponseStreaming` that
        //    fails assembly: recorded as `SendFailure`, NOT `Found`.
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("fwd-get-hosted-and-stream", 2).await;
        let (_c1, hosted_key, _) = clean_contract(101);
        let (_c2, stream_key, _) = clean_contract(102);
        let hosted_id = *hosted_key.id();
        let stream_id_key = *stream_key.id();

        op_manager.ring.admit_contract(
            hosted_key,
            64,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::ClientPut,
            crate::ring::DemandOrigin::ClientPut,
            crate::ring::AdmissionPolicy::Unconditional,
        );

        let upstream = peers[0].socket_addr().unwrap();
        let downstream = peers[1].socket_addr().unwrap();
        let sid = StreamId::next();
        // Register a stream handle that will fail assembly via inactivity timeout.
        let bad_handle = crate::transport::peer_connection::streaming::StreamHandle::new(sid, 4096);
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(downstream, sid, bad_handle);

        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                if let NetMessage::V1(NetMessageV1::Get(GetMsg::Request {
                    id, instance_id, ..
                })) = msg
                {
                    if instance_id == &hosted_id {
                        return Step {
                            hop: None,
                            answer: Answer::Reply(NetMessage::from(GetMsg::Response {
                                id: *id,
                                instance_id: hosted_id,
                                result: GetMsgResult::NotFound,
                                hop_count: 1,
                            })),
                        };
                    }
                    if instance_id == &stream_id_key {
                        return Step {
                            hop: None,
                            answer: Answer::Reply(NetMessage::from(GetMsg::ResponseStreaming {
                                id: *id,
                                instance_id: stream_id_key,
                                stream_id: sid,
                                key: stream_key,
                                total_size: 4096,
                                includes_contract: false,
                            })),
                        };
                    }
                }
                Step {
                    hop: None,
                    answer: Answer::DropWaiter,
                }
            },
        );

        let tx1 = Transaction::new::<GetMsg>();
        let _hosted_res = drive_relay_get_inner(
            &op_manager,
            &crate::operations::test_utils::MockNetworkBridge::new(),
            tx1,
            hosted_id,
            3,
            upstream,
            false,
            VisitedPeers::new(&tx1),
            false,
            false,
        )
        .await;
        let tx2 = Transaction::new::<GetMsg>();
        let _stream_res = drive_relay_get_inner(
            &op_manager,
            &crate::operations::test_utils::MockNetworkBridge::new(),
            tx2,
            stream_id_key,
            3,
            upstream,
            false,
            VisitedPeers::new(&tx2),
            false,
            false,
        )
        .await;

        let snap = op_manager.ring.hosting_observation_snapshot();
        assert_eq!(snap.recent_forwarded_gets.len(), 2);
        assert!(
            snap.recent_forwarded_gets[0].was_hosted,
            "already-hosted contract must be marked was_hosted=true even when local store lookup missed"
        );
        assert!(!snap.recent_forwarded_gets[1].was_hosted);
        assert_eq!(
            snap.recent_forwarded_gets[1].outcome,
            crate::ring::ForwardedGetOutcome::SendFailure,
            "failed stream assembly must be recorded as SendFailure, not Found"
        );
        let total_unhosted_found: u64 = snap
            .unhosted_forwarded_get_buckets
            .iter()
            .map(|b| b.found)
            .sum();
        let total_unhosted_not_found: u64 = snap
            .unhosted_forwarded_get_buckets
            .iter()
            .map(|b| b.not_found)
            .sum();
        let total_unhosted_send_fail: u64 = snap
            .unhosted_forwarded_get_buckets
            .iter()
            .map(|b| b.send_failure)
            .sum();
        assert_eq!(total_unhosted_found, 0);
        assert_eq!(
            total_unhosted_not_found, 0,
            "was_hosted=true NotFound must not pollute unhosted_forwarded_get_buckets"
        );
        assert_eq!(total_unhosted_send_fail, 1);
    }

    /// #6636: concurrent post-write offer decline in `cache_contract_locally`
    /// reclaims `pre_write_gen + 1` ONLY when `PutResponse.state_changed` is
    /// `true`, and queues no `EvictContract` when `state_changed` is `false`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn concurrent_get_offer_decline_reclaims_only_when_state_changed() {
        use crate::operations::route_attempt::driver_test_support::{
            recorded_evict_contracts, set_put_state_changed, slow_stores,
        };
        use std::time::Duration;

        // Case 1: state_changed == true -> reclaims `pre_write_gen + 1`.
        let node_changed = "get-concurrent-decline-changed";
        let (op_changed, _rx1, _peers1, _guards1, _store1) =
            op_manager_with_peers_and_store(node_changed, 1).await;
        op_changed.ring.set_hosting_budget_for_test(32);
        slow_stores(node_changed, Duration::from_secs(1));
        set_put_state_changed(node_changed, true);

        let (_sub_c, sub_key, _) = clean_contract(103);
        let (offer_c, offer_key, _) = clean_contract(104);
        let pre_gen = op_changed.ring.state_generation(&offer_key);

        let op_clone = op_changed.clone();
        let offer_task = tokio::spawn(async move {
            cache_contract_locally(
                &op_clone,
                offer_key.id(),
                offer_key,
                WrappedState::new(vec![1u8; 32]),
                Some(offer_c),
                false,
                crate::ring::HostingCause::TransitGet,
                false,
                crate::ring::DemandOrigin::TransitGet,
            )
            .await
        });
        // Let the offer pass `would_admit_offer` and enter the delayed PutQuery.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // Fill the cache with a subscribed incumbent while PutQuery is in flight.
        let client_id = crate::client_events::ClientId::next();
        op_changed
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let _ = op_changed.ring.host_contract(
            sub_key,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );

        tokio::time::advance(Duration::from_secs(2)).await;
        let outcome = offer_task.await.unwrap();
        assert!(!outcome.local_copy);
        assert!(op_changed.ring.is_hosting_contract(&sub_key));
        assert!(!op_changed.ring.is_hosting_contract(&offer_key));
        tokio::task::yield_now().await;
        assert_eq!(
            recorded_evict_contracts(node_changed),
            vec![(offer_key, pre_gen.saturating_add(1))],
            "state_changed=true post-write decline must reclaim pre_write_gen + 1"
        );

        // Case 2: state_changed == false -> must NOT queue EvictContract.
        let node_unchanged = "get-concurrent-decline-unchanged";
        let (op_unchanged, _rx2, _peers2, _guards2, _store2) =
            op_manager_with_peers_and_store(node_unchanged, 1).await;
        op_unchanged.ring.set_hosting_budget_for_test(32);
        slow_stores(node_unchanged, Duration::from_secs(1));
        set_put_state_changed(node_unchanged, false);

        let (_sub_c2, sub_key2, _) = clean_contract(105);
        let (offer_c2, offer_key2, _) = clean_contract(106);

        let op_clone2 = op_unchanged.clone();
        let offer_task2 = tokio::spawn(async move {
            cache_contract_locally(
                &op_clone2,
                offer_key2.id(),
                offer_key2,
                WrappedState::new(vec![2u8; 32]),
                Some(offer_c2),
                false,
                crate::ring::HostingCause::TransitGet,
                false,
                crate::ring::DemandOrigin::TransitGet,
            )
            .await
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        let client_id2 = crate::client_events::ClientId::next();
        op_unchanged
            .ring
            .add_client_subscription(sub_key2.id(), client_id2);
        let _ = op_unchanged.ring.host_contract(
            sub_key2,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );

        tokio::time::advance(Duration::from_secs(2)).await;
        let outcome2 = offer_task2.await.unwrap();
        assert!(!outcome2.local_copy);
        tokio::task::yield_now().await;
        assert!(
            recorded_evict_contracts(node_unchanged).is_empty(),
            "state_changed=false post-write decline must not queue EvictContract"
        );
    }
}

/// [`fetch_remote_code_publishing`] with nothing to publish.
#[cfg(test)]
async fn fetch_remote_code_once_with_deadline(
    op_manager: &OpManager,
    peer_addr: SocketAddr,
    code_hash: CodeHash,
    relay_deadline: Option<tokio::time::Instant>,
) -> Result<Arc<ContractCode<'static>>, AssemblyFailure> {
    fetch_remote_code_publishing(op_manager, peer_addr, code_hash, relay_deadline, None).await
}
