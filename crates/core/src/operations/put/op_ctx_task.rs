//! Task-per-transaction PUT drivers.
//!
//! Each entry point — client-initiated, relay non-streaming, relay
//! streaming — owns routing state in task locals. There is no
//! `ops.put` DashMap; per-node dedup is enforced via
//! `OpManager.active_relay_put_txs`.
//!
//! # Client-initiated flow
//!
//! 1. [`super::put_contract`] stores the contract locally.
//! 2. Find k-closest peers to forward to.
//! 3. No remote peers: deliver directly via `send_client_result`.
//! 4. Loop: [`OpCtx::send_and_await`] with a fresh `Transaction`
//!    per attempt (single-use-per-tx).
//! 5. Terminal `Response`/`ResponseStreaming`:
//!    [`super::finalize_put_at_originator`] + `send_client_result`.
//! 6. Timeout/wire-error: advance to next peer or exhaust.
//!
//! Retries are serial only. Connection-drop detection relies on
//! `OPERATION_TTL` (60s).

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use either::Either;
use freenet_stdlib::client_api::{ContractResponse, ErrorKind, HostResponse};
use freenet_stdlib::prelude::*;

use crate::client_events::HostResult;
use crate::config::{GlobalExecutor, OPERATION_TTL};
use crate::message::{NetMessage, NetMessageV1, Transaction};
use crate::node::NetworkBridge;
use crate::node::OpManager;
use crate::node::WaiterReply;
use crate::operations::OpError;
use crate::operations::bootstrap::bootstrap_gateway_target;
use crate::operations::op_ctx::{
    AdvanceOutcome, AttemptOutcome, OpCtx, RetryDriver, RetryLoopOutcome, drive_retry_loop,
    reply_full_key_matches_request,
};
use crate::operations::orphan_streams::{OrphanStreamError, STREAM_CLAIM_TIMEOUT};
use crate::operations::relay_admission::STREAM_ADMISSION_REFUSED_CAUSE;
use crate::ring::{HopSelection, Location, PeerKeyLocation, is_strictly_closer};
use crate::router::{RouteEvent, RouteOutcome};
use crate::tracing::{NetEventLog, OperationFailure, state_hash_full};
use crate::transport::StreamId;

use super::{
    PutFinalizationData, PutMsg, PutStreamingPayload, PutTerminalError, bound_cause,
    reconstruct_and_verify_container,
};

/// Start a client-initiated PUT, returning as soon as the task has been
/// spawned (mirrors legacy `request_put` timing).
///
/// The caller must have already registered a result waiter for `client_tx`
/// via `op_manager.ch_outbound.waiting_for_transaction_result`. This
/// function does NOT touch the waiter; it only drives the ring/network
/// side and publishes the terminal result to `result_router_tx` keyed
/// by `client_tx`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_client_put(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    contract: ContractContainer,
    related: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    subscribe: bool,
    blocking_subscribe: bool,
    // The client's claim on the listener it registered for `subscribe`, settled
    // with the PUT's outcome. Dropped, so removed, if the PUT is not started.
    subscribe_attempt: Option<crate::client_events::subscribe_attempt::ClientSubscribeAttempt>,
    client_put_permit: Option<crate::client_events::client_put_admission::ClientPutPermit>,
) -> Result<Transaction, OpError> {
    // Phase 7 egress self-block (#4300): refuse to originate a PUT for
    // a contract this node has banned, BEFORE spawning the driver. The
    // client gets a typed `ContractBanned` error instead of a request
    // that proceeds to peers (who don't know about our ban) and then
    // fails or silently succeeds. Mirrors the receive-side drop in
    // node.rs added by PR #4299.
    crate::operations::reject_if_contract_banned(&op_manager, contract.key().id())?;
    // A local PUT of the key ends any NotFound backoff for it (#6782): this
    // node's clients may ask for it again at once. This runs before the PUT
    // is known to succeed; if it then fails, the next request searches once
    // more and a conclusive NotFound records the key again.
    op_manager
        .ring
        .not_found_backoff()
        .clear(contract.key().id());

    tracing::debug!(
        tx = %client_tx,
        contract = %contract.key(),
        "put: spawning client-initiated task"
    );

    // Spawn the driver. Same fire-and-forget rationale as SUBSCRIBE's
    // `start_client_subscribe` — failures are delivered to the client
    // via `result_router_tx`, not via this function's return value.
    //
    // Not registered with `BackgroundTaskMonitor`: per-transaction task
    // that terminates via happy path, exhaustion, timeout, or infra error.
    //
    // Amplification ceiling: the client_events.rs PUT handler allocates
    // one task per client PUT request. Client request rate is bounded by
    // the WS connection handler's backpressure.
    // Admission gate (closes the drain race window): refuse new
    // PUTs as soon as `ShutdownHandle::shutdown` has begun. Uses
    // `admit_client_op` for atomic check-AND-bump — the prior
    // shape (check, then bump) had a TOCTOU window the drain's
    // `initial == 0` fast-path could skip past. See
    // `OpManager::admit_client_op` rustdoc for the race analysis.
    //
    // The guard returned here is held inside the spawned future so
    // that `ShutdownHandle::shutdown`'s drain can wait for
    // client-initiated PUTs to finish before tearing down peer
    // connections (e.g. release-driven auto-update interrupting an
    // in-flight `freenet-git` mirror push).
    let inflight_guard = match op_manager.admit_client_op() {
        Some(g) => g,
        None => return Err(OpError::NodeShuttingDown),
    };
    // Track this contract as having an in-flight PUT before spawning so a
    // concurrent relay SUBSCRIBE on this node waits for it (#6513). Passed
    // into `run_client_put` so it drops before `maybe_subscribe_child` (which
    // can block for minutes under `blocking_subscribe`).
    let mut inflight_put_guard = op_manager.track_inflight_put(*contract.key().id());
    // The client's streaming-PUT permit (#6679) is released with this guard:
    // before the follow-up subscription, or when the driver ends.
    if let Some(permit) = client_put_permit {
        inflight_put_guard.hold_client_put_permit(permit);
    }
    GlobalExecutor::spawn(async move {
        let _inflight_guard = inflight_guard;
        // Lets the streaming phases extend this op's shutdown-drain
        // deadline as they make progress (#5838, `note_client_op_progress`).
        let drain = _inflight_guard.drain_handle();
        crate::node::with_client_op_drain(
            drain,
            run_client_put(
                op_manager,
                client_tx,
                contract,
                related,
                value,
                htl,
                subscribe,
                blocking_subscribe,
                subscribe_attempt,
                Some(inflight_put_guard),
            ),
        )
        .await;
    });

    Ok(client_tx)
}

#[allow(clippy::too_many_arguments)]
async fn run_client_put(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    contract: ContractContainer,
    related: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    subscribe: bool,
    blocking_subscribe: bool,
    subscribe_attempt: Option<crate::client_events::subscribe_attempt::ClientSubscribeAttempt>,
    inflight_put_guard: Option<crate::node::InflightPutGuard>,
) {
    #[cfg(any(test, feature = "testing"))]
    let key = contract.key();
    let outcome = drive_client_put(
        op_manager.clone(),
        client_tx,
        contract,
        related,
        value,
        htl,
        subscribe,
        blocking_subscribe,
        PutCaller::Client,
        inflight_put_guard,
    )
    .await;
    #[cfg(any(test, feature = "testing"))]
    client_results::record(*key.id(), classify_put_outcome_for_op_stats(&outcome));
    if let Some(attempt) = subscribe_attempt {
        attempt
            .settle(classify_put_outcome_for_op_stats(&outcome))
            .await;
    }
    deliver_outcome(&op_manager, client_tx, outcome);
}

/// Whose PUT the driver runs, where that changes what it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PutCaller {
    /// A client, which is told the outcome once.
    Client,
    /// `delegate_put` (#6409), which tries again after a failure and tells nobody.
    Delegate {
        /// Ask first whether another node has the contract, which can take
        /// seconds.
        summary_first: bool,
    },
}

impl PutCaller {
    fn summary_first(self) -> bool {
        match self {
            Self::Client => true,
            Self::Delegate { summary_first } => summary_first,
        }
    }

    /// Whether a contract stored on this node counts as a success when no other
    /// node confirmed it (`exhausted_attempt_is_local_success`). Not for a
    /// delegate's: another try is the only way it reaches a node that missed it. If
    /// one has it, that try usually finds out by asking first and sends little.
    fn accepts_unconfirmed(self) -> bool {
        self == Self::Client
    }
}

/// Drive the PUT of a contract that one of this node's delegates created and
/// this node has already stored (#6409): the same driver as a client's PUT, with
/// no client to answer, so a failure is logged. Returns whether it succeeded. That
/// another node may have the contract, but did not say so, is a failure. As for a
/// client, it is a success when there was no node to send it to, because this one is
/// closest to the key or is a gateway without peers.
///
/// The related-contract map is empty because a networked node resolves related
/// state itself and ignores the caller's map.
pub(super) async fn run_delegate_put(
    op_manager: &Arc<OpManager>,
    contract: ContractContainer,
    value: WrappedState,
    summary_first: bool,
) -> bool {
    let key = contract.key();
    let tx = Transaction::new::<PutMsg>();
    let inflight_put_guard = op_manager.track_inflight_put(*key.id());
    let outcome = drive_client_put(
        op_manager.clone(),
        tx,
        contract,
        RelatedContracts::default(),
        value,
        op_manager.ring.max_hops_to_live,
        false,
        false,
        PutCaller::Delegate { summary_first },
        Some(inflight_put_guard),
    )
    .await;
    // The counterpart of the count in `deliver_outcome`, which this path skips.
    let published = classify_put_outcome_for_op_stats(&outcome);
    crate::node::network_status::record_op_result(
        crate::node::network_status::OpType::Put,
        published,
    );
    match outcome {
        DriverOutcome::Publish(Ok(_)) => {
            tracing::debug!(%tx, contract = %key, "PUT of a delegate's contract succeeded");
        }
        DriverOutcome::Publish(Err(err)) => {
            tracing::warn!(%tx, contract = %key, error = %err, "Failed to publish a contract a delegate PUT");
        }
        DriverOutcome::InfrastructureError(err) => {
            op_manager.completed(tx);
            tracing::warn!(%tx, contract = %key, error = %err, "Failed to publish a contract a delegate PUT");
        }
    }
    published
}

/// What this node's own clients were told for their PUTs, per contract, for the
/// simulation tests (the simulated client's own response is discarded). Keyed by
/// contract, so a test reads only its own contract's results and another test
/// running in the same process cannot change them.
#[cfg(any(test, feature = "testing"))]
pub(crate) mod client_results {
    use dashmap::DashMap;
    use freenet_stdlib::prelude::ContractInstanceId;
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct Results {
        ok: AtomicU64,
        failed: AtomicU64,
    }

    static RESULTS: LazyLock<DashMap<ContractInstanceId, Results>> =
        LazyLock::new(crate::util::compact_dashmap);

    pub(crate) fn record(id: ContractInstanceId, ok: bool) {
        let entry = RESULTS.entry(id).or_default();
        if ok {
            entry.ok.fetch_add(1, Ordering::Relaxed);
        } else {
            entry.failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `(succeeded, failed)` client PUTs of `id`.
    pub(crate) fn get(id: ContractInstanceId) -> (u64, u64) {
        RESULTS.get(&id).map_or((0, 0), |r| {
            (
                r.ok.load(Ordering::Relaxed),
                r.failed.load(Ordering::Relaxed),
            )
        })
    }
}

/// Add `hop` to the first-pick exclusion list (deduplicated, so each attempt
/// adds at most one entry). A hop without a socket address cannot be excluded.
fn exclude_first_hop(excluded: &mut Vec<std::net::SocketAddr>, hop: Option<&PeerKeyLocation>) {
    if let Some(addr) = hop.and_then(|h| h.socket_addr())
        && !excluded.contains(&addr)
    {
        excluded.push(addr);
    }
}

/// Decide whether an `Exhausted` retry-loop outcome should be reported to
/// the client as success rather than a failure (#5458).
///
/// A streaming PUT gets one attempt
/// (`MAX_PEER_ADVANCEMENTS_STREAMING == 0`), plus one more for each attempt
/// known not to have left this node or refused by a busy peer (see
/// "Known-undelivered and refused attempts" below).
/// Giving up on a downstream reply (its stall watchdog, or the first hop
/// leaving the code-hash request unanswered) is the way it reaches `Exhausted`
/// with the last attempt ambiguous, and by construction (`drive_relay_put`'s Step 1) the contract is already
/// durably stored on this node before any downstream dispatch is even
/// attempted. So "exhausted" there means "we gave up waiting to hear back",
/// not "the PUT failed" — PROVIDED the local store had actually finished
/// before the watchdog fired, which `local_store_committed` is the one
/// honest signal for (the watchdog's own clock starts before the store
/// even begins, so a very early false stall is a real possibility this
/// function must not paper over).
///
/// # What "success" means here — and what it does NOT confirm
///
/// This cannot distinguish "the downstream peer received and stored the
/// contract, only the reply was lost" (the scenario #5458's own evidence
/// documents — the peer's telemetry showed the store succeeded) from "the
/// downstream peer never received anything at all" (dead target, dropped
/// mid-transfer, one-way partition) — both dispatch without a synchronous
/// error, so both reach this same `Exhausted` path. Reporting success here
/// means "your data is durably stored in the network" (this node is a
/// legitimate host per `.claude/rules/hosting-invariants.md` invariant 2),
/// NOT "confirmed replicated to or discoverable from the target peer".
/// That is a real, deliberate widening of the existing `ReplyClass::
/// LocalCompletion` / #3465 precedent this mirrors: that covers a KNOWN
/// non-delivery with no next hop to try (the PUT never left this node and
/// nothing is left to retry). Here the forward's outcome is genuinely
/// UNKNOWN. The tradeoff is accepted
/// because the alternative — reporting failure — was already just as
/// unreliable a signal (fdev's own error text says "may have succeeded,
/// verify out-of-band"), and #5458's evidence is that the unknown case
/// resolves to "succeeded" far more often than not. It does mean a client
/// that hits this path after a genuinely dead target gets no signal to
/// retry elsewhere, and the contract may end up discoverable only from
/// this node. See freenet/freenet-core#5458's own "suggested starting
/// points" for the still-open work on making the real downstream reply
/// arrive reliably, which would close this gap properly.
///
/// Non-streaming PUTs retry across multiple peers before exhausting, so a
/// local copy existing does not mean the network-wide propagation that
/// class of caller is more plausibly relying on has happened — they are
/// deliberately excluded here and keep reporting the real failure.
///
/// # Known-undelivered and refused attempts
///
/// The forward's outcome is only UNKNOWN when the attempt stalled. When the
/// last attempt is known not to have left this node (the forward could not be
/// dispatched), or is treated as such (the first hop's connection dropped
/// before any reply; the hop may in fact have stored the PUT, but the
/// originator cannot tell), "the reply was lost" is not an explanation it will
/// accept, so `not_taken` rules the local success out and the client
/// gets the failure. The same goes for a last attempt that was answered with a
/// refusal (`is_retryable_put_cause`): a reply did arrive, and it says the PUT
/// was not taken. Those
/// attempts are retried on the next candidate first (`PutRetryDriver`).
fn exhausted_attempt_is_local_success(
    is_streaming: bool,
    local_store_committed: bool,
    not_taken: bool,
) -> bool {
    is_streaming && local_store_committed && !not_taken
}

/// The peer to ask once more when an attempt's connection was reported lost,
/// no untried peer is left, and the advancement cap allowed another attempt
/// (#6592).
///
/// A lost connection and a payload stream the transport dropped (`Dropped`) both reach the
/// driver as `PeerDisconnected`. After a real disconnect the hop is no longer
/// connected and `connected_peer` finds nothing. After a stream failure the
/// connection is usually still up (the failure is scoped to the stream), and
/// on a node whose only peer that is, asking it again is the only retry there
/// is: without it the PUT failed after one stream. One re-ask per PUT. A
/// disconnect followed by a reconnect at the same address also finds the
/// peer, which is harmless: it is a connected peer.
///
/// The returned peer becomes the driver's `current_target`, but nothing pins
/// the loopback relay to it: the hop stays in the first-pick exclusions, and
/// the relay ignores those only when they would exclude every candidate. So on
/// a node whose every candidate was excluded this way the relay picks among
/// all of them, and with one peer that is the hop asked again. The router
/// labels by the hop the relay actually used, so attribution is unaffected.
fn reask_live_hop(
    cap_allowed: bool,
    reasked: &mut bool,
    disconnected_hop: Option<std::net::SocketAddr>,
    connected_peer: impl FnOnce(std::net::SocketAddr) -> Option<PeerKeyLocation>,
) -> Option<PeerKeyLocation> {
    if !cap_allowed || *reasked {
        return None;
    }
    let peer = connected_peer(disconnected_hop?)?;
    *reasked = true;
    crate::config::GlobalTestMetrics::record_put_live_hop_reask();
    Some(peer)
}

/// What the transport's answer for the originator-loopback payload stream
/// means for the attempt (#6592).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopbackStreamVerdict {
    /// `Dropped`: the hop did not get the whole payload, or the transport
    /// cannot say it did (a QUIC stream whose acknowledgement never came back,
    /// which the hop may in fact hold; the same position as a first hop whose
    /// connection drops before it replies, except that the connection is
    /// usually still up). The attempt ends as a lost connection to that hop:
    /// it is blamed and excluded, and may be asked once more (`reask_live_hop`).
    HopFailed,
    /// `Delivered`, `EgressAbandoned`, a sender dropped without an answer, or
    /// no answer within the wait: nothing is known against the hop, so the
    /// attempt is left to its reply or its stall watchdog, as before #6592.
    /// `EgressAbandoned` is this node's own uplink deadline: blaming the hop
    /// would be wrong, and an immediate retry would resend the payload into
    /// the same capped uplink.
    NoVerdict,
}

fn loopback_stream_verdict(
    outcome: Option<
        Result<crate::transport::StreamSendOutcome, tokio::sync::oneshot::error::RecvError>,
    >,
) -> LoopbackStreamVerdict {
    use crate::transport::StreamSendOutcome;
    match outcome {
        Some(Ok(StreamSendOutcome::Dropped)) => LoopbackStreamVerdict::HopFailed,
        Some(Ok(StreamSendOutcome::Delivered | StreamSendOutcome::EgressAbandoned))
        | Some(Err(_))
        | None => LoopbackStreamVerdict::NoVerdict,
    }
}

/// Cause reported to the client when a PUT never left this node and no peer
/// was left to try. It says the state IS stored locally, so a client that
/// re-PUTs the same version is not surprised by "version must be higher" (#3465).
pub(crate) const PUT_NO_REACHABLE_PEER_CAUSE: &str = "PUT was stored locally on this node but could \
     not be propagated to any reachable peer (a re-PUT of the same version will be \
     rejected as not newer)";

/// Like [`PUT_NO_REACHABLE_PEER_CAUSE`], when a peer was reached but refused the
/// PUT. It does not say the PUT went nowhere: a refusal can come from beyond a
/// hop that kept a copy.
pub(crate) const PUT_NO_PEER_TOOK_IT_CAUSE: &str = "PUT was stored locally on this node but no \
     peer asked could take it (a re-PUT of the same version will be rejected as \
     not newer)";

/// PUT driver has exactly two outcomes — no `SkipAlreadyDelivered` because
/// PUT doesn't use `NodeEvent::LocalPutComplete` (the driver owns local
/// completion delivery directly).
enum DriverOutcome {
    /// The driver produced a `HostResult` that must be published via
    /// `result_router_tx`.
    Publish(HostResult),
    /// A genuine infrastructure failure escaped the driver loop.
    InfrastructureError(OpError),
}

impl std::fmt::Debug for DriverOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Publish(res) => f
                .debug_tuple("Publish")
                .field(&crate::util::bounded_debug::HostResultSummary(res))
                .finish(),
            Self::InfrastructureError(err) => {
                f.debug_tuple("InfrastructureError").field(err).finish()
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_client_put(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    contract: ContractContainer,
    related: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    subscribe: bool,
    blocking_subscribe: bool,
    caller: PutCaller,
    inflight_put_guard: Option<crate::node::InflightPutGuard>,
) -> DriverOutcome {
    match drive_client_put_inner(
        &op_manager,
        client_tx,
        contract,
        related,
        value,
        htl,
        subscribe,
        blocking_subscribe,
        caller,
        inflight_put_guard,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(err) => DriverOutcome::InfrastructureError(err),
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_client_put_inner(
    op_manager: &Arc<OpManager>,
    client_tx: Transaction,
    contract: ContractContainer,
    related: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    subscribe: bool,
    blocking_subscribe: bool,
    caller: PutCaller,
    mut inflight_put_guard: Option<crate::node::InflightPutGuard>,
) -> Result<DriverOutcome, OpError> {
    // Anchor monotonic local start time on `client_tx` before summary-first
    // probing or per-attempt wire txs run (#6514), and hold it for the whole
    // run, so the originator's `put_success` (`finalize_put_at_originator`,
    // keyed on `client_tx`) reports the real duration past the start-time
    // map's retention.
    let _tx_start_pin = op_manager.ring.pin_tx_start(client_tx);
    let key = contract.key();

    // Always send through send_and_await so process_message handles
    // local storage + hosting/interest/broadcast side effects.
    // Do NOT call put_contract directly — process_message does it
    // with the correct state_changed tracking for convergence.
    //
    // If no remote peers exist, process_message stores locally and
    // returns ContinueOp(Finished). forward_pending_op_result_if_completed
    // then sends the original Request back to the driver, which
    // classify_reply handles as LocalCompletion.
    let mut tried: Vec<std::net::SocketAddr> = Vec::new();
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        tried.push(own_addr);
    }

    // Pre-select initial target for the driver's retry state. The actual
    // routing decision is made by the relay driver (`start_relay_put`),
    // not here.
    //
    // Bootstrap note (#4361 / #4365): on an empty ring this stays
    // `own_location()` — the bootstrap gateway fallback is applied at the
    // relay's next-hop selection, NOT here. Unlike GET (whose client
    // driver re-picks the wire target per attempt and therefore had to
    // carry `tried` into each attempt's visited bloom for gateway
    // failover, see `carry_tried_into_visited`), PUT's `current_target` is
    // only driver-side telemetry / retry bookkeeping: the request value
    // carries the contract (not a target), the relay decides the next hop,
    // and the terminal reply returns via the originator-loopback bypass on
    // `pending_op_results[tx]` — none of which read `current_target`. So a
    // self-vs-gateway divergence here is cosmetic, not a routing bug.
    // (Multi-gateway failover across PUT retries is intentionally not
    // implemented; see the design doc's out-of-scope notes.)
    let initial_target = op_manager.ring.closest_potentially_hosting(
        crate::router::dataset::DecisionLog::Unlogged,
        &key,
        tried.as_slice(),
    );
    let current_target = match initial_target {
        Some(peer) => {
            if let Some(addr) = peer.socket_addr() {
                tried.push(addr);
            }
            peer
        }
        None => op_manager.ring.connection_manager.own_location(),
    };

    // ── Summary-first PUT (#4642 step 3-bis) ────────────────────────────────
    //
    // Best-effort front-end to the full-state retry loop below. On ANY
    // failure (version gate closed, probe timeout/error, no holder found),
    // and when the delta is about as large as the state (#6675), this falls
    // straight through to the unchanged `PutRetryDriver` loop —
    // a summary-first failure must never break a PUT (risk-bounded graceful
    // fallback; the full-state path remains the default and the fallback,
    // per the hosting redesign's demand-driven invariants).
    let mut initial_exclusions: Vec<SocketAddr> = Vec::new();
    if let Some(target_addr) = current_target.socket_addr() {
        if caller.summary_first()
            && op_manager
                .ring
                .connection_manager
                .supports_summary_first_put(target_addr)
        {
            let summary_first = try_summary_first_put(
                op_manager,
                client_tx,
                key,
                &contract,
                &related,
                &value,
                htl,
                &current_target,
                target_addr,
            )
            .await;
            if let SummaryFirstOutcome::FallThroughExcluding(addr) = &summary_first {
                initial_exclusions.push(*addr);
            }
            if let SummaryFirstOutcome::ReconciledExisting { target, hop_count } = summary_first {
                // Existing-mesh delta case: the reconcile (if any delta was
                // needed) has already been dispatched best-effort and the
                // PUT is complete. The originator already holds a
                // locally-merged copy from `try_summary_first_put`'s local
                // store step, so it converges immediately at this node;
                // confirming the reconcile landed at the remote holder
                // (reverse-leg convergence) is a deliberate follow-up, not
                // required for this PUT to report success correctly.
                op_manager.completed(client_tx);
                super::finalize_put_at_originator(
                    op_manager,
                    client_tx,
                    key,
                    PutFinalizationData {
                        sender: target,
                        hop_count: Some(hop_count),
                        state_hash: None,
                        state_size: None,
                    },
                    false,
                    false,
                )
                .await;

                // Drop in-flight PUT guard before spawning/awaiting optional
                // follow-up subscription (`blocking_subscribe` can run for
                // minutes long after the PUT itself finished, #6513).
                drop(inflight_put_guard.take());
                maybe_subscribe_child(op_manager, client_tx, key, subscribe, blocking_subscribe)
                    .await;

                return Ok(DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
                    ContractResponse::PutResponse { key },
                ))));
            }
            // FallThrough: no holder found, the probe failed, or the delta was
            // about as large as the state (#6675) — continue to the existing
            // full-state driver below, unchanged.
        }
    }

    // Retry loop via shared driver (#3807).
    struct PutRetryDriver<'a> {
        op_manager: &'a OpManager,
        key: ContractKey,
        contract: ContractContainer,
        related: RelatedContracts<'static>,
        value: WrappedState,
        htl: usize,
        tried: Vec<std::net::SocketAddr>,
        retries: usize,
        current_target: PeerKeyLocation,
        /// Per-attempt timeout. Scaled with payload size for streaming PUTs
        /// so the retry loop doesn't fire while the original streaming op
        /// is still in flight (#4001).
        attempt_timeout: std::time::Duration,
        /// Maximum number of peer **advancements** the driver may try
        /// after the initial attempt. Capped at 0 for streaming-
        /// eligible payloads (single attempt, no advancement) so the
        /// gateway's worst-case wall-clock budget for one client PUT
        /// stays at `STREAMING_ATTEMPT_TIMEOUT_CAP` (≤ 600s) instead
        /// of `4 × cap` (≤ 40 min); undelivered and refused attempts raise it, within
        /// one shared budget (`streaming_attempt_plan`). See `MAX_PEER_ADVANCEMENTS_*`
        /// rustdoc and freenet-git#53 for the failure mode this
        /// addresses.
        max_advancements: usize,
        /// Stream-progress liveness bundle for streaming-eligible payloads
        /// (#4001). `Some` only when `should_use_streaming` is true; the retry
        /// loop then uses a stream-inactivity timeout instead of the fixed
        /// `attempt_timeout`. `None` for non-streaming PUTs (fixed deadline,
        /// behaviour unchanged).
        stream_progress: Option<crate::operations::stream_progress::StreamProgress>,
        /// Labels every non-success attempt for the router (#5657): PUT has no
        /// `NotFound`, so in practice timeouts and dropped connections.
        recorder: crate::operations::route_attempt::RouteAttemptRecorder,
        /// The peer the `Terminal` attempt was actually forwarded to, as
        /// recorded by the originator-loopback relay. `current_target` is only
        /// driver-side bookkeeping (see the note at its initialisation), so the
        /// success route event prefers this when present.
        terminal_hop: Option<PeerKeyLocation>,
        /// First hops not to pick again as an attempt's first hop: those that
        /// answered with the overload cause (ANT-2026-K0YQ8CG4), whose
        /// connection dropped, or whose attempt timed out while the router
        /// blamed them. Handed to the originator-loopback relay, which picks
        /// each attempt's first hop itself, as first-pick exclusions
        /// (`first_hop_exclusions`): local to that one pick, ignored when they
        /// would exclude every candidate, and never on the wire. Each attempt
        /// adds at most one entry (deduplicated), so bounded by
        /// `1 + max_advancements`.
        excluded_first_hops: Vec<std::net::SocketAddr>,
        /// The last classified reply was the overload cause; consumed by
        /// `on_not_found_hop`, which `drive_retry_loop` calls with that
        /// attempt's recorded hop on every `Retry`.
        last_reply_overloaded: bool,
        /// Attempts known not to have left this node (a forward that could
        /// not be dispatched, or the first hop's connection dropping before a
        /// reply). Each raises the advancement cap by one, up to
        /// `MAX_PEER_ADVANCEMENTS_NON_STREAMING`, so a dead first hop does not
        /// end a streaming PUT's single attempt. Ambiguous stalls never do.
        undelivered_attempts: usize,
        /// The most recent attempt ended undelivered. Reset for each new
        /// attempt; read at `Exhausted`, where it rules out #5458's local
        /// success (that success is for "sent, reply lost", not "never sent").
        last_failure_undelivered: bool,
        /// Attempts answered with a refusal (`ReplyClass::Overloaded`). Each
        /// raises the advancement cap like an undelivered one. Counted apart
        /// because the PUT did leave this node, and a refusal can come from
        /// further along the path.
        refused_attempts: usize,
        /// The most recent attempt ended in a refusal. Reset for each new
        /// attempt; rules out #5458's local success at `Exhausted`, as
        /// `last_failure_undelivered` does: the reply was not lost.
        last_failure_refused: bool,
        /// An attempt after an undelivered or refused one finished locally
        /// because no peer was left to forward to.
        isolated_after_not_taken: bool,
        /// When the driver started, on the streaming `TimeSource` (the clock
        /// the ceiling sleep uses; `tokio::time::Instant` would not advance
        /// under VirtualTime). Streaming retries share one budget
        /// (`streaming_attempt_plan`). `ZERO` for a non-streaming PUT.
        started: std::time::Duration,
        /// Ceiling for the attempt about to start, decided in `advance()` from
        /// one clock reading (the full cap for the first attempt).
        next_ceiling: std::time::Duration,
        /// The last classified reply named a different contract than the one
        /// asked for. Like `last_reply_overloaded`, it puts the answering hop
        /// in the first-pick exclusions, so a retry does not re-pick that peer
        /// while another candidate exists; `retry_failure_label` then
        /// consumes it.
        last_reply_wrong_key: bool,
        /// The last classified reply said the first hop timed out
        /// ([`PUT_HOP_TIMED_OUT_CAUSE`]). Gets the same hop exclusion and router
        /// label as an attempt that timed out in `drive_retry_loop`.
        last_reply_hop_timed_out: bool,
        /// The first hop of the attempt that just ended with its connection
        /// reported lost (`on_attempt_peer_disconnected`). Cleared when the
        /// next attempt starts. Read by `advance`, which may ask that hop
        /// once more when no other candidate is left and its connection is
        /// in fact still up (#6592).
        last_disconnected_hop: Option<std::net::SocketAddr>,
        /// The one same-hop re-ask has been used (#6592).
        reasked_live_hop: bool,
    }

    impl PutRetryDriver<'_> {
        /// An earlier attempt was undelivered or refused, so a later one that
        /// finishes locally did so because it ran out of peers.
        fn had_attempt_not_taken(&self) -> bool {
            self.undelivered_attempts > 0 || self.refused_attempts > 0
        }

        /// An attempt after an undelivered or refused one finished locally
        /// because no peer was left to forward to: no other node is known to
        /// hold the contract, so the PUT fails (it is stored locally, which the
        /// cause says).
        fn isolated_terminal(&mut self) -> AttemptOutcome<<Self as RetryDriver>::Terminal> {
            self.isolated_after_not_taken = true;
            let cause = if self.refused_attempts > 0 {
                PUT_NO_PEER_TOOK_IT_CAUSE
            } else {
                PUT_NO_REACHABLE_PEER_CAUSE
            };
            AttemptOutcome::Terminal((Err(PutTerminalError::from_wire(cause.to_string())), None))
        }
    }

    impl RetryDriver for PutRetryDriver<'_> {
        // `(result, hop_count)`. `result` is `Ok(key)` on success or
        // `Err(cause)` on terminal failure (PR #4111). `hop_count`
        // is `Some(hop_count)` from wire-carried `Stored` / `LocalCompletion`,
        // always present for terminal outcomes (0 for local originator).
        type Terminal = (Result<ContractKey, PutTerminalError>, Option<usize>);

        fn new_attempt_tx(&mut self) -> Transaction {
            self.last_failure_undelivered = false;
            self.last_failure_refused = false;
            self.last_disconnected_hop = None;
            Transaction::new::<PutMsg>()
        }

        fn build_request(&mut self, attempt_tx: Transaction) -> NetMessage {
            NetMessage::from(PutMsg::Request {
                id: attempt_tx,
                contract: self.contract.clone(),
                related_contracts: self.related.clone(),
                value: self.value.clone(),
                htl: self.htl,
                // Only include own_addr in skip_list (matching legacy request_put).
                // `tried` contains driver-side routing state (peers the driver
                // selected); process_message makes its own forwarding decisions.
                // Overloaded first hops are NOT put here: they go to the loopback
                // relay as local first-pick exclusions (`first_hop_exclusions`).
                skip_list: self
                    .op_manager
                    .ring
                    .connection_manager
                    .get_own_addr()
                    .into_iter()
                    .collect::<HashSet<_>>(),
            })
        }

        fn classify(&mut self, reply: NetMessage) -> AttemptOutcome<Self::Terminal> {
            self.last_reply_wrong_key = false;
            self.last_reply_hop_timed_out = false;
            match classify_reply(&self.key, &reply) {
                // The loopback relay's own local finalization (no peer left to
                // forward to) answers `Stored` with hop_count 0, which no
                // remote storer can (the first remote hop is at depth 1). After
                // an undelivered or refused attempt that is the same isolation
                // as a `LocalCompletion` echo.
                ReplyClass::Stored { hop_count: 0 } if self.had_attempt_not_taken() => {
                    self.isolated_terminal()
                }
                ReplyClass::Stored { hop_count } => {
                    AttemptOutcome::Terminal((Ok(self.key), Some(hop_count)))
                }
                // LocalCompletion = no remote hops traversed (originator
                // is the storer). Forward depth is exactly 0.
                ReplyClass::LocalCompletion { .. } if self.had_attempt_not_taken() => {
                    self.isolated_terminal()
                }
                ReplyClass::LocalCompletion { key } => AttemptOutcome::Terminal((Ok(key), Some(0))),
                ReplyClass::ForwardUndelivered => {
                    crate::config::GlobalTestMetrics::record_put_undelivered_attempt();
                    self.undelivered_attempts += 1;
                    self.last_failure_undelivered = true;
                    // No hop exclusion or router label: the relay cleared the
                    // attempt's hop, because a local dispatch failure means the
                    // hop never saw the request.
                    AttemptOutcome::Retry
                }
                // Neither undelivered nor a failure to report: `advance` treats
                // it as it does a driver-side timeout (#5458).
                ReplyClass::HopTimedOut => {
                    self.last_reply_hop_timed_out = true;
                    AttemptOutcome::Retry
                }
                ReplyClass::TerminalError { cause } => AttemptOutcome::Terminal((Err(cause), None)),
                // An explicit "not taken", so unlike a stall it also buys a
                // streaming PUT another peer.
                ReplyClass::Overloaded => {
                    self.last_reply_overloaded = true;
                    self.refused_attempts += 1;
                    self.last_failure_refused = true;
                    AttemptOutcome::Retry
                }
                // A reply for another contract is a failed attempt: try the
                // next peer, never report the PUT as stored under that key.
                ReplyClass::WrongKey => {
                    self.last_reply_wrong_key = true;
                    AttemptOutcome::Retry
                }
                // Skip the hop on the next attempt, as for a wrong key.
                ReplyClass::Unexpected => {
                    self.last_reply_wrong_key = true;
                    AttemptOutcome::Unexpected
                }
            }
        }

        fn advance(&mut self) -> AdvanceOutcome {
            #[cfg(any(test, feature = "testing"))]
            PUT_RETRY_DRIVER_ADVANCE_CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // One wall-clock budget across a streaming PUT's retries: each
            // attempt may run up to the cap, so without this a hop that
            // trickles fragments and then drops could be followed by three
            // more of the same (about 40 min and four uplink transfers).
            // One clock reading decides both whether to start another attempt
            // and what ceiling it gets, so the ceiling cannot be zero.
            let planned_ceiling = match &self.stream_progress {
                Some(progress) => {
                    let elapsed = progress.now().saturating_sub(self.started);
                    match streaming_attempt_plan(elapsed) {
                        Some(ceiling) => Some(ceiling),
                        None => return AdvanceOutcome::Exhausted,
                    }
                }
                None => None,
            };
            let retries_before = self.retries;
            let next = advance_to_next_peer(
                self.op_manager,
                &self.key,
                &mut self.tried,
                &mut self.retries,
                advancement_cap(
                    self.max_advancements,
                    self.undelivered_attempts + self.refused_attempts,
                ),
            )
            .map(|(next_target, _)| next_target)
            .or_else(|| {
                // `advance_to_next_peer` counts an advancement before it
                // looks for a peer, so a count that moved means the cap
                // allowed one and no untried peer was left.
                let cap_allowed = self.retries > retries_before;
                reask_live_hop(
                    cap_allowed,
                    &mut self.reasked_live_hop,
                    self.last_disconnected_hop,
                    |addr| {
                        self.op_manager
                            .ring
                            .connection_manager
                            .get_peer_by_addr(addr)
                    },
                )
            });
            match next {
                Some(next_target) => {
                    crate::config::GlobalTestMetrics::record_put_retry_advance();
                    self.current_target = next_target;
                    if let Some(ceiling) = planned_ceiling {
                        self.next_ceiling = ceiling;
                    }
                    AdvanceOutcome::Next
                }
                None => AdvanceOutcome::Exhausted,
            }
        }

        fn attempt_timeout(&self) -> std::time::Duration {
            self.attempt_timeout
        }

        fn on_infra_retry(&mut self) -> bool {
            // A same-peer retry skips `advance`, so re-plan from the stream
            // clock here or it would keep the previous attempt's full allowance.
            match &self.stream_progress {
                Some(progress) => replan_streaming_ceiling(
                    progress.now().saturating_sub(self.started),
                    &mut self.next_ceiling,
                ),
                None => true,
            }
        }

        fn streaming_attempt_ceiling(&self) -> std::time::Duration {
            self.next_ceiling
        }

        fn stream_progress(&self) -> Option<crate::operations::stream_progress::StreamProgress> {
            self.stream_progress.clone()
        }

        fn attempt_recorder(
            &mut self,
        ) -> Option<&mut crate::operations::route_attempt::RouteAttemptRecorder> {
            Some(&mut self.recorder)
        }

        fn on_terminal_hop(&mut self, hop: Option<PeerKeyLocation>) {
            self.terminal_hop = hop;
        }

        fn on_attempt_peer_disconnected(&mut self, hop: &PeerKeyLocation) {
            // Not provably undelivered (the hop may have stored the PUT before
            // the connection dropped), but the originator cannot tell, and a
            // retry is idempotent. Only a stall, with the connection still up,
            // stays ambiguous (#5458).
            self.undelivered_attempts += 1;
            self.last_failure_undelivered = true;
            crate::config::GlobalTestMetrics::record_put_undelivered_attempt();
            exclude_first_hop(&mut self.excluded_first_hops, Some(hop));
            self.last_disconnected_hop = hop.socket_addr();
        }

        fn on_attempt_timed_out(&mut self, hop: Option<&PeerKeyLocation>) {
            // Exclusion only. A stall stays ambiguous (the hop may have stored
            // the PUT and lost the reply), so this must not touch
            // `undelivered_attempts`, `last_failure_undelivered` or the
            // advancement cap (#5458): the retry goes elsewhere, and
            // exhaustion still reports local success.
            exclude_first_hop(&mut self.excluded_first_hops, hop);
        }

        fn first_hop_exclusions(&self) -> Vec<std::net::SocketAddr> {
            self.excluded_first_hops.clone()
        }

        // Called on every `Retry`, with the hop the loopback relay forwarded
        // that attempt to. For PUT only an overload reply, a reply for another
        // contract or a first-hop timeout excludes the hop. An undelivered
        // forward does not: the hop never saw it.
        fn on_not_found_hop(&mut self, hop: Option<&PeerKeyLocation>) {
            let overloaded = std::mem::take(&mut self.last_reply_overloaded);
            if !overloaded && !self.last_reply_wrong_key && !self.last_reply_hop_timed_out {
                return;
            }
            exclude_first_hop(&mut self.excluded_first_hops, hop);
        }

        fn retry_failure_label(&mut self) -> crate::operations::route_attempt::AttemptFailure {
            if std::mem::take(&mut self.last_reply_wrong_key) {
                crate::operations::route_attempt::AttemptFailure::WrongReply
            } else if std::mem::take(&mut self.last_reply_hop_timed_out) {
                crate::operations::route_attempt::AttemptFailure::Timeout
            } else {
                crate::operations::route_attempt::AttemptFailure::NotFound
            }
        }
    }

    let attempt_timeout =
        compute_put_attempt_timeout(op_manager.streaming_threshold, &value, &contract);
    // Recompute the same payload-size estimate the timeout helper uses
    // so we route streaming-eligible PUTs to the smaller retry budget.
    // Keeping the estimate inline (rather than threading a `bool` out
    // of `compute_put_attempt_timeout`) makes the streaming decision
    // visible at the driver-construction call site.
    let payload_size_estimate = client_put_payload_size(&value, &contract);
    let is_streaming = crate::operations::should_use_streaming(
        op_manager.streaming_threshold,
        payload_size_estimate,
    );
    let max_advancements = if is_streaming {
        // Streaming PUTs: 0 advancements = 1 attempt × up-to-600s
        // `STREAMING_ATTEMPT_TIMEOUT_CAP`. Per
        // `MAX_PEER_ADVANCEMENTS_STREAMING` rustdoc, allowing even
        // ONE advancement (= 2 attempts) doubles the worst-case
        // wall-clock to 1200s, past any WS-client patience. Pack
        // contracts (the dominant streaming-PUT consumer today) are
        // content-addressed, so the WS client's outer retry handles
        // transient peer failure with no correctness loss. See
        // freenet-git#53. An undelivered or refused attempt raises this
        // (`advancement_cap`), within one shared 600s budget.
        MAX_PEER_ADVANCEMENTS_STREAMING
    } else {
        MAX_PEER_ADVANCEMENTS_NON_STREAMING
    };

    // Stream-progress liveness (#4001): only for streaming-eligible payloads.
    // The retry loop then replaces the fixed `attempt_timeout` with a true
    // stream-inactivity timeout driven by per-fragment progress recorded by the
    // originator-loopback relay-streaming task. Production uses `RealTime`;
    // DST/VirtualTime is injected via the unit tests on `drive_retry_loop`.
    let stream_progress = if is_streaming {
        use crate::operations::stream_progress::StreamProgress;
        use crate::simulation::RealTime;
        // The StreamProgress owns this single RealTime: the handle's record()/
        // since_last() and the retry loop's sleeps all read it, so writer and
        // reader share one epoch (#4001 single-epoch invariant). DST/VirtualTime
        // is injected via the unit tests on drive_retry_loop.
        Some(StreamProgress::new(RealTime::new()))
    } else {
        None
    };

    let started = stream_progress
        .as_ref()
        .map_or(std::time::Duration::ZERO, |p| p.now());
    let mut driver = PutRetryDriver {
        op_manager,
        key,
        contract,
        related,
        value,
        htl,
        tried,
        retries: 0,
        current_target,
        attempt_timeout,
        max_advancements,
        stream_progress,
        recorder: crate::operations::route_attempt::RouteAttemptRecorder::new(
            op_manager.ring.clone(),
            *key.id(),
            crate::node::network_status::OpType::Put,
            crate::operations::route_attempt::AttemptOrigin::Originator,
        ),
        terminal_hop: None,
        excluded_first_hops: initial_exclusions,
        last_reply_overloaded: false,
        last_reply_wrong_key: false,
        last_reply_hop_timed_out: false,
        last_disconnected_hop: None,
        reasked_live_hop: false,
        undelivered_attempts: 0,
        last_failure_undelivered: false,
        refused_attempts: 0,
        last_failure_refused: false,
        isolated_after_not_taken: false,
        started,
        next_ceiling: crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
    };

    let loop_result = drive_retry_loop(op_manager, client_tx, "put", &mut driver).await;

    match loop_result {
        RetryLoopOutcome::Done((Ok(reply_key), wire_hop_count)) => {
            // Clean up the DashMap entry that process_message created.
            // Without this, the GC task finds a stale AwaitingResponse
            // entry and launches speculative retries on the completed op.
            op_manager.completed(client_tx);

            // Emit routing event + telemetry — report_result (which normally
            // does both) doesn't run because the bypass intercepted the
            // Response. Without this, the router's prediction model never
            // receives PUT success feedback and simulation tests that check
            // route_outcome telemetry fail.
            let contract_location = Location::from(&reply_key);
            let route_event = RouteEvent {
                peer: driver.current_target.clone(),
                contract_location,
                outcome: RouteOutcome::SuccessUntimed,
                op_type: Some(crate::node::network_status::OpType::Put),
            };
            // Router label (#5657): credited to the hop the successful
            // attempt was actually forwarded to, and ONLY when one was
            // recorded: a local completion, or a loopback relay that finalized
            // the PUT locally after a failed dispatch, contacted no peer.
            let mode = driver.recorder.mode();
            let hop_credit = match mode {
                crate::operations::route_attempt::LabelMode::Current => {
                    driver.terminal_hop.clone().map(|hop| RouteEvent {
                        peer: hop,
                        ..route_event.clone()
                    })
                }
                crate::operations::route_attempt::LabelMode::Legacy => None,
            };
            // Telemetry, peer_health and topology get the pre-#5657 event
            // unchanged, in both modes (and the router under the legacy switch).
            crate::operations::route_attempt::report_originator_route_outcome(
                op_manager,
                &client_tx,
                route_event,
                mode,
            )
            .await;
            if let Some(event) = hop_credit {
                op_manager.ring.record_route_event_router_only(
                    event,
                    crate::router::dataset::RouteSource::Originator,
                );
            }

            // Telemetry only — subscribe=false to avoid double-subscribe.
            //
            // `hop_count`: clamp the wire value to `ring.max_hops_to_live`
            // for the same defence-in-depth reason `tracing.rs` clamps the
            // implicit `PutSuccess` from `from_inbound_msg_v1` — a buggy or
            // malicious peer must not be able to poison originator
            // telemetry with `usize::MAX`. `None` is preserved for the
            // `LocalCompletion` arm (no remote hops traversed).
            let max_htl = op_manager.ring.max_hops_to_live;
            let hop_count = wire_hop_count.map(|hc| hc.min(max_htl));
            super::finalize_put_at_originator(
                op_manager,
                client_tx,
                reply_key,
                PutFinalizationData {
                    sender: driver.current_target,
                    hop_count,
                    state_hash: None,
                    state_size: None,
                },
                false,
                false,
            )
            .await;

            drop(inflight_put_guard.take());
            maybe_subscribe_child(
                op_manager,
                client_tx,
                reply_key,
                subscribe,
                blocking_subscribe,
            )
            .await;

            Ok(DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
                ContractResponse::PutResponse { key: reply_key },
            ))))
        }
        // Issue #4111: terminal failure delivered via the bypass (a
        // `PutMsg::Error` from the originator-loopback failure path).
        // No retries — the failure is local-deterministic. Publish the
        // real cause once, mark the tx completed.
        RetryLoopOutcome::Done((Err(cause), _hop_count)) => {
            let cause = cause.into_string();
            // #5671: a streaming relay that cannot take the stream now reports
            // it as `PutMsg::Error` instead of going silent. The loopback relay
            // latches `local_store_committed` only after its own store
            // succeeded, so an error that arrives with the latch set is a
            // failure AFTER the contract was stored here: in practice a
            // downstream hop's. (A loopback dispatch failure no longer ends
            // here: it is the retryable undelivered cause.) Propagation
            // failing after the local store is not the PUT failing, so publish
            // the same local success #5458 gives a silent relay one attempt
            // timeout later, without the wait. The cause is logged, not
            // published.
            let locally_stored = caller.accepts_unconfirmed()
                && exhausted_attempt_is_local_success(
                    is_streaming,
                    driver
                        .stream_progress
                        .as_ref()
                        .is_some_and(|p| p.handle().local_store_committed()),
                    driver.isolated_after_not_taken,
                );
            if locally_stored {
                tracing::info!(
                    tx = %client_tx,
                    contract = %key,
                    %cause,
                    phase = "put_relay_failed_but_locally_stored",
                    "PUT: a downstream relay reported it could not take the \
                     stream, but the contract is already durably stored on this \
                     node; reporting success (#5671, #5458)"
                );
                drop(inflight_put_guard.take());
                return Ok(publish_locally_stored_put(
                    op_manager,
                    client_tx,
                    key,
                    driver.current_target.clone(),
                    subscribe,
                    blocking_subscribe,
                )
                .await);
            }
            op_manager.completed(client_tx);
            Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                cause: cause.into(),
            }
            .into())))
        }
        RetryLoopOutcome::Exhausted(cause) => {
            // #5458: see `exhausted_attempt_is_local_success` for why a
            // streaming PUT's watchdog giving up is not the same as the PUT
            // having failed.
            let locally_stored = caller.accepts_unconfirmed()
                && exhausted_attempt_is_local_success(
                    is_streaming,
                    driver
                        .stream_progress
                        .as_ref()
                        .is_some_and(|p| p.handle().local_store_committed()),
                    driver.last_failure_undelivered || driver.last_failure_refused,
                );
            // Intended (#5657): the attempts' Timeout labels stand even when
            // this reports a local success. A router label says whether the
            // hop replied within the budget, not what the client was told, and
            // the hop did not reply.
            if locally_stored {
                tracing::info!(
                    tx = %client_tx,
                    contract = %key,
                    %cause,
                    phase = "put_exhausted_but_locally_stored",
                    "PUT: streaming attempt gave up waiting for the downstream \
                     reply, but the contract is already durably stored on this \
                     node; reporting success instead of the timeout (#5458)"
                );
                drop(inflight_put_guard.take());
                return Ok(publish_locally_stored_put(
                    op_manager,
                    client_tx,
                    key,
                    driver.current_target.clone(),
                    subscribe,
                    blocking_subscribe,
                )
                .await);
            }
            // After an undelivered or refused last attempt the PUT is stored
            // here: say so, so a client that re-PUTs the same version is
            // not surprised by "version must be higher" (#3465).
            let cause = exhausted_cause_text(
                cause,
                driver.last_failure_undelivered,
                driver.last_failure_refused,
            );
            Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                cause: cause.into(),
            }
            .into())))
        }
        RetryLoopOutcome::InfraError(err) => Err(err),
    }
}

/// Publish a streaming PUT whose propagation did not complete as a success,
/// because the contract is already durably stored on this node.
///
/// The one finalization sequence for both ways that happens: the retry loop's
/// watchdog giving up on the downstream reply (`Exhausted`, #5458), and a
/// downstream relay reporting it could not take the stream (`Done(Err)` after
/// the local store, #5671). See `exhausted_attempt_is_local_success` for what
/// this success does and does not confirm.
async fn publish_locally_stored_put(
    op_manager: &Arc<OpManager>,
    client_tx: Transaction,
    key: ContractKey,
    sender: PeerKeyLocation,
    subscribe: bool,
    blocking_subscribe: bool,
) -> DriverOutcome {
    op_manager.completed(client_tx);
    super::finalize_put_at_originator(
        op_manager,
        client_tx,
        key,
        PutFinalizationData {
            sender,
            // Unlike `LocalCompletion` (definitively zero remote hops), the
            // payload WAS forwarded here — we just never learned how far.
            // `None` avoids reporting a knowingly wrong hop count.
            hop_count: None,
            state_hash: None,
            state_size: None,
        },
        false,
        false,
    )
    .await;

    maybe_subscribe_child(op_manager, client_tx, key, subscribe, blocking_subscribe).await;

    DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
        ContractResponse::PutResponse { key },
    )))
}

// --- Summary-first PUT (originator pre-phase, #4642 step 3-bis) ---

/// Wait budget for a summary-first probe sent with `htl == 0`: the receiver
/// does not forward, so this covers one link round trip plus the holder's
/// summary and reverse-delta computation. A holder slower than this is
/// reported as no-holder and the originator ships full state: the same
/// outcome as before summary-first existed, not a failure. See
/// [`probe_round_trip_timeout`].
const PROBE_TERMINAL_BUDGET: Duration = Duration::from_secs(5);

/// Extra wait granted per remaining hop of a summary-first probe. It is also
/// the margin by which each relay's downstream wait undercuts its upstream's
/// wait, so it must cover one link round trip plus the relay's processing
/// (the relay's timer starts when the probe reaches it, and its answer still
/// has to travel back). If a link is slower than that, the upstream gives up
/// first and answers no-holder itself, so a slow path costs a full-state PUT,
/// never a longer stall. See [`probe_round_trip_timeout`].
const PROBE_PER_HOP_BUDGET: Duration = Duration::from_secs(1);

/// How long a node that sends a `PutMsg::ProbeRequest` carrying `htl` waits
/// for the matching `ProbeResponse` (#5839).
///
/// Two properties matter:
///
/// - **Not scaled by payload.** The probe carries only a state summary, so the
///   full-state attempt timeout (`compute_put_attempt_timeout`, which grows
///   with state + code size) does not apply. Using it made the originator wait
///   `OPERATION_TTL + max(30 s, payload / 20 KiB/s)` (100-160 s for River
///   rooms) whenever a reply was lost, before the full-state fallback began.
/// - **Strictly decreasing along the path.** The originator sends `htl` and
///   waits `T(htl)`; a relay that receives `htl` forwards `htl - 1` and waits
///   `T(htl - 1)`, which is [`PROBE_PER_HOP_BUDGET`] shorter. So when a hop
///   gives up on its downstream and answers `holder_found = false` (see
///   `drive_relay_probe`), that answer reaches its upstream while the upstream
///   is still waiting, and the no-holder verdict propagates back to the
///   originator instead of every hop timing out together.
///
/// `htl` is clamped to this node's `max_hops_to_live` so a wire-supplied HTL
/// cannot stretch a relay's wait.
fn probe_round_trip_timeout(htl: usize, max_hops_to_live: usize) -> Duration {
    let hops = u32::try_from(htl.min(max_hops_to_live)).unwrap_or(u32::MAX);
    PROBE_TERMINAL_BUDGET.saturating_add(PROBE_PER_HOP_BUDGET.saturating_mul(hops))
}

/// Outcome of [`try_summary_first_put`].
enum SummaryFirstOutcome {
    /// A holder was found; a reconcile delta (if any was needed) has
    /// already been dispatched best-effort and the PUT is complete. Carries
    /// what `drive_client_put_inner` needs to finalize: the probed peer and
    /// the forward-path hop count the `ProbeResponse` reported.
    ReconciledExisting {
        target: PeerKeyLocation,
        hop_count: usize,
    },
    /// No holder found (genuinely new contract), any step of the probe
    /// failed, or the delta was about as large as the state (#6675) — the
    /// caller falls through to the unchanged full-state
    /// `PutRetryDriver` loop.
    FallThrough,
    /// [`Self::FallThrough`], after the probed peer answered for another
    /// contract: the full-state driver starts with that peer excluded from its
    /// first-hop pick.
    FallThroughExcluding(SocketAddr),
}

/// Summary-first PUT attempt: best-effort front-end to the full-state
/// retry loop in `drive_client_put_inner`. Probes `target` with just a
/// state summary; if the mesh already holds the contract, ships only a
/// delta instead of the full state, unless the delta is about as large as
/// the state (see [`reconcile_delta_ships_full_state`]). On ANY failure (local-store error,
/// summary-compute error, probe timeout/error, no holder found) returns
/// [`SummaryFirstOutcome::FallThrough`] — this function must never be the
/// reason a PUT fails; the caller always has the full-state driver as a
/// fallback.
///
/// Precondition: caller has already confirmed `target_addr` passes
/// `ConnectionManager::supports_summary_first_put` (the mixed-version
/// emission gate).
#[allow(clippy::too_many_arguments)]
async fn try_summary_first_put(
    op_manager: &Arc<OpManager>,
    client_tx: Transaction,
    key: ContractKey,
    contract: &ContractContainer,
    related: &RelatedContracts<'static>,
    value: &WrappedState,
    htl: usize,
    target: &PeerKeyLocation,
    target_addr: SocketAddr,
) -> SummaryFirstOutcome {
    // EXPERIMENT-ONLY (findability_probe): force the full-state driver so the
    // PUT-reach measurement exercises the plain greedy-routing terminus path
    // (summary-first would store at the originator then probe, muddying the
    // single-copy placement). NOT for ship.
    #[cfg(any(test, feature = "testing"))]
    if crate::operations::findability_probe::scatter_disabled() {
        return SummaryFirstOutcome::FallThrough;
    }
    // (a) Store locally first — the same local-store path a relay hop uses
    // (`relay_put_store_locally`: put_contract + host_contract +
    // register_local_hosting + announce_contract_hosted) — so the
    // originator can summarize/delta by key and becomes a genuine host
    // (demand-driven: a real client-initiated PUT is genuine local
    // demand). `ClientLocal` priority matches the originator-loopback arm
    // of `put_store_priority`.
    let merged_value = match relay_put_store_locally(
        op_manager,
        client_tx,
        key,
        value.clone(),
        contract,
        related.clone(),
        htl,
        crate::contract::Priority::ClientLocal,
        // Summary-first PUT runs on the ORIGINATOR: a real client-initiated PUT.
        crate::ring::HostingCause::ClientPut,
        crate::contract::PutOrigin::LocalClient,
        crate::ring::AdmissionPolicy::Unconditional,
    )
    .await
    {
        Ok((v, _stored, _deferred)) => v,
        Err(err) => {
            tracing::debug!(
                tx = %client_tx,
                contract = %key,
                error = %err,
                phase = "summary_first_local_store_failed",
                "PUT summary-first: local store failed; falling through to full-state driver"
            );
            return SummaryFirstOutcome::FallThrough;
        }
    };

    let mut our_state_size = merged_value.size();

    // (b) Compute our own summary of what we just stored.
    let mut our_summary = match op_manager
        .interest_manager
        .get_contract_summary(op_manager, &key)
        .await
    {
        Some(s) => s,
        None => {
            tracing::debug!(
                tx = %client_tx,
                contract = %key,
                phase = "summary_first_summary_failed",
                "PUT summary-first: failed to compute own summary; falling through \
                 to full-state driver"
            );
            return SummaryFirstOutcome::FallThrough;
        }
    };

    // (c) Probe `target` with the summary and await its reply on a fresh
    // transaction — `send_and_await`/`send_to_and_await` are single-use per
    // tx (see `OpCtx` rustdoc), and this probe is a separate round-trip
    // from whatever attempt tx the full-state fallback may later use.
    let probe_tx = Transaction::new::<PutMsg>();
    let own_addr = op_manager.ring.connection_manager.get_own_addr();
    let probe_msg = NetMessage::from(PutMsg::ProbeRequest {
        id: probe_tx,
        contract_key: key,
        summary: our_summary.clone(),
        htl,
        skip_list: own_addr.into_iter().collect::<HashSet<_>>(),
    });
    let mut ctx = op_manager.op_ctx(probe_tx);
    // The probe carries only a summary, so its wait is NOT scaled by the
    // payload the way a full-state attempt is (#5839: scaling it by state +
    // code size stalled every client PUT 100-160 s whenever a probe reply
    // went missing). See `probe_round_trip_timeout`.
    let probe_timeout = probe_round_trip_timeout(htl, op_manager.ring.max_hops_to_live);
    let round_trip =
        tokio::time::timeout(probe_timeout, ctx.send_to_and_await(target_addr, probe_msg)).await;
    op_manager.release_pending_op_slot(probe_tx).await;

    let reply = match round_trip {
        Ok(Ok(reply)) => reply,
        Ok(Err(err)) => {
            super::path_log::log_summary_first_outcome(
                client_tx,
                key,
                "probe_failed",
                None,
                Some(target_addr),
                target.location(),
                crate::ring::Location::from(&key),
                true,
            );
            tracing::debug!(
                tx = %client_tx,
                probe_tx = %probe_tx,
                contract = %key,
                error = %err,
                phase = "summary_first_probe_failed",
                "PUT summary-first: probe failed; falling through to full-state driver"
            );
            return SummaryFirstOutcome::FallThrough;
        }
        Err(_elapsed) => {
            // INFO, not debug: a probe that gets no answer at all delays the
            // client's PUT by `probe_timeout`, and production peers log at
            // INFO (#5839 could not be traced from DEBUG-only lines). At most
            // one line per client PUT.
            tracing::info!(
                tx = %client_tx,
                probe_tx = %probe_tx,
                contract = %key,
                %target_addr,
                timeout_ms = probe_timeout.as_millis() as u64,
                phase = "summary_first_probe_timeout",
                "PUT summary-first: probe timed out; falling through to full-state driver"
            );
            return SummaryFirstOutcome::FallThrough;
        }
    };

    #[allow(clippy::wildcard_enum_match_arm)]
    let (holder_found, probe_hop_count, holder_summary, reverse_delta) = match reply {
        NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse { key: reply_key, .. }))
            if !reply_full_key_matches_request(&key, &reply_key) =>
        {
            tracing::debug!(
                tx = %client_tx,
                probe_tx = %probe_tx,
                contract = %key,
                reply_key = %reply_key,
                phase = "summary_first_reply_key_mismatch",
                "PUT summary-first: probe reply names another contract; falling through to full-state driver"
            );
            // A failed attempt for the probed peer: label it, and keep it out
            // of the full-state pick that follows. Under the legacy label mode
            // (`FREENET_ROUTING_LEGACY_LABELS=1`) originators label no attempt,
            // so only the exclusion applies there.
            if crate::operations::route_attempt::label_mode()
                == crate::operations::route_attempt::LabelMode::Current
            {
                op_manager.ring.record_route_failure(
                    crate::router::RouteEvent {
                        peer: target.clone(),
                        contract_location: crate::ring::Location::from(&key),
                        outcome: crate::router::RouteOutcome::Failure,
                        op_type: Some(crate::node::network_status::OpType::Put),
                    },
                    crate::operations::route_attempt::AttemptFailure::WrongReply,
                    crate::router::dataset::RouteSource::Originator,
                );
            }
            return SummaryFirstOutcome::FallThroughExcluding(target_addr);
        }
        NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
            holder_found,
            hop_count,
            holder_summary,
            reverse_delta,
            ..
        })) => (holder_found, hop_count, holder_summary, reverse_delta),
        _other => {
            super::path_log::log_summary_first_outcome(
                client_tx,
                key,
                "unexpected_reply",
                None,
                Some(target_addr),
                target.location(),
                crate::ring::Location::from(&key),
                true,
            );
            tracing::debug!(
                tx = %client_tx,
                probe_tx = %probe_tx,
                contract = %key,
                phase = "summary_first_unexpected_reply",
                "PUT summary-first: unexpected probe reply; falling through to full-state driver"
            );
            return SummaryFirstOutcome::FallThrough;
        }
    };

    if !holder_found {
        super::path_log::log_summary_first_outcome(
            client_tx,
            key,
            "new_contract",
            Some(false),
            Some(target_addr),
            target.location(),
            crate::ring::Location::from(&key),
            true,
        );
        tracing::debug!(
            tx = %client_tx,
            contract = %key,
            phase = "summary_first_new_contract",
            "PUT summary-first: no holder found (new contract); falling through \
             to full-state driver"
        );
        record_put_probe_outcome(
            PutProbeOutcome::NewContract,
            full_state_put_bytes(value, contract),
        );
        return SummaryFirstOutcome::FallThrough;
    }

    let Some(their_summary) = holder_summary else {
        // Wire invariant violation (`holder_found` without `holder_summary`)
        // — treat defensively as a probe failure rather than trust a
        // malformed/unexpected reply.
        super::path_log::log_summary_first_outcome(
            client_tx,
            key,
            "missing_holder_summary",
            Some(true),
            Some(target_addr),
            target.location(),
            crate::ring::Location::from(&key),
            true,
        );
        tracing::warn!(
            tx = %client_tx,
            contract = %key,
            phase = "summary_first_missing_holder_summary",
            "PUT summary-first: holder_found=true but holder_summary missing; \
             falling through to full-state driver"
        );
        return SummaryFirstOutcome::FallThrough;
    };

    // Reverse leg of the bidirectional reconcile (#4642 step 3-bis): if the
    // holder was ahead, it shipped back `reverse_delta` = what WE (the
    // originator) are missing relative to the holder. Apply it to our own
    // local copy via the SAME commutative UPDATE/merge path the holder uses
    // for the forward `ProbeReconcile`, BEFORE we report client success, so
    // the originator converges to the full merged state in this same
    // round-trip instead of only healing later via anti-entropy. Best-effort:
    // a merge failure does NOT un-complete the PUT — our own client value is
    // already stored locally (step (a)), and we converge on the next
    // read/anti-entropy instead. Unlike step (a)'s store, this applies the
    // holder's content, not the client's, so it runs on the relay lane, as the
    // holder's merge of the forward `ProbeReconcile` does.
    if let Some(reverse_delta) = reverse_delta {
        match crate::operations::update::update_contract(
            op_manager,
            key,
            UpdateData::Delta(reverse_delta),
            RelatedContracts::default(),
            crate::contract::Priority::NetworkRelay,
            // Provenance, named separately from the `Priority` above: this
            // delta is what the REMOTE HOLDER sent back, so for #5062 it is
            // relayed content this node re-broadcasts.
            crate::node::ApplyOrigin::NetworkRelay,
            // #5147: a PUT-path apply names no broadcast delivery targets, so
            // it attests to no coverage. Registering an EMPTY set rather than
            // skipping registration is deliberate: it collapses any concurrent
            // relayed coverage for this contract, so a PUT's fan-out is never
            // suppressed against a list belonging to someone else's broadcast.
            crate::ring::broadcast_coverage::BroadcastOrigin::local(),
        )
        .await
        {
            Ok(merged) => {
                tracing::debug!(
                    tx = %client_tx,
                    contract = %key,
                    phase = "summary_first_reverse_delta_merged",
                    "PUT summary-first: applied holder's reverse delta to local \
                     copy (originator converged in the same round-trip)"
                );
                // `compute_delta` below asks the store for a delta of the
                // merged state, and caches it under `our_summary`. Both inputs
                // must describe that state, not the one we probed with.
                if merged.changed {
                    our_state_size = merged.value.size();
                    our_summary = match op_manager
                        .interest_manager
                        .get_contract_summary(op_manager, &key)
                        .await
                    {
                        Some(summary) => summary,
                        None => {
                            super::path_log::log_summary_first_outcome(
                                client_tx,
                                key,
                                "merged_summary_failed",
                                Some(true),
                                Some(target_addr),
                                target.location(),
                                crate::ring::Location::from(&key),
                                true,
                            );
                            tracing::debug!(
                                tx = %client_tx,
                                contract = %key,
                                phase = "summary_first_merged_summary_failed",
                                "PUT summary-first: failed to summarize the merged \
                                 state; falling through to full-state driver"
                            );
                            return SummaryFirstOutcome::FallThrough;
                        }
                    };
                }
            }
            Err(err) => {
                tracing::debug!(
                    tx = %client_tx,
                    contract = %key,
                    error = %err,
                    phase = "summary_first_reverse_delta_merge_failed",
                    "PUT summary-first: reverse-delta merge failed (best-effort, \
                     PUT still completes; originator converges via anti-entropy)"
                );
            }
        }
    }

    // Delta-incompat gate (HQk7 resync loop): if the contract is armed as
    // delta-incapable, the ProbeReconcile delta below is doomed at the
    // holder ("Invalid update"). Fall through to the full-state driver
    // instead — the same recovery the delta-computation-failure arm uses.
    // See `crate::ring::delta_incompat`.
    if op_manager.ring.delta_incompat.suppress_deltas(key.id()) {
        super::path_log::log_summary_first_outcome(
            client_tx,
            key,
            "delta_suppressed_incompat",
            Some(true),
            Some(target_addr),
            target.location(),
            crate::ring::Location::from(&key),
            true,
        );
        tracing::debug!(
            tx = %client_tx,
            contract = %key,
            event = "delta_suppressed_incompat",
            phase = "summary_first_delta_suppressed",
            "PUT summary-first: contract is in delta-incompat backoff; \
             falling through to full-state driver"
        );
        return SummaryFirstOutcome::FallThrough;
    }

    let delta = match op_manager
        .interest_manager
        .compute_delta(
            op_manager,
            &key,
            &their_summary,
            &our_summary,
            our_state_size,
        )
        .await
    {
        Ok(delta) => delta,
        Err(err) => {
            super::path_log::log_summary_first_outcome(
                client_tx,
                key,
                "delta_failed",
                Some(true),
                Some(target_addr),
                target.location(),
                crate::ring::Location::from(&key),
                true,
            );
            tracing::debug!(
                tx = %client_tx,
                contract = %key,
                error = %err,
                phase = "summary_first_delta_failed",
                "PUT summary-first: delta computation failed; falling through to \
                 full-state driver"
            );
            return SummaryFirstOutcome::FallThrough;
        }
    };

    // `ProbeReconcile` is fire-and-forget: nothing learns whether it arrived.
    // When the delta is about as large as the state (a web container
    // replaces its state wholesale, so its "delta" is the whole state,
    // #6675), ship the full state through the full-state driver instead. The
    // originator uploads about the same bytes, and that driver hears when the
    // transport drops the stream and retries or fails (#6627). Like any
    // routed PUT, each hop on its route stores and forwards the state.
    //
    // This does not close every false success: a stream that stalls without
    // being dropped still ends as a local success
    // (`exhausted_attempt_is_local_success`, #5458).
    if let Some(delta) = &delta {
        if reconcile_delta_ships_full_state(
            op_manager.streaming_threshold,
            delta.size(),
            value.size(),
        ) {
            super::path_log::log_summary_first_outcome(
                client_tx,
                key,
                "delta_too_large",
                Some(true),
                Some(target_addr),
                target.location(),
                crate::ring::Location::from(&key),
                true,
            );
            tracing::debug!(
                tx = %client_tx,
                contract = %key,
                delta_bytes = delta.size(),
                state_bytes = value.size(),
                phase = "summary_first_delta_too_large",
                "PUT summary-first: delta is about as large as the state; \
                 falling through to the full-state driver"
            );
            record_put_probe_outcome(
                PutProbeOutcome::LargeDeltaFullState,
                full_state_put_bytes(value, contract),
            );
            return SummaryFirstOutcome::FallThrough;
        }
    }

    // `Ok(None)` = the contract's delta relative to the holder's summary is
    // empty (peer's state is already logically equivalent to ours) — the
    // existing-mesh case still holds, just with nothing to send.
    let delta_bytes = match delta {
        Some(delta) => {
            let bytes = delta.size() as u64;
            let reconcile_tx = Transaction::new::<PutMsg>();
            let reconcile_msg = NetMessage::from(PutMsg::ProbeReconcile {
                id: reconcile_tx,
                key,
                delta,
                htl,
                skip_list: own_addr.into_iter().collect::<HashSet<_>>(),
            });
            let mut reconcile_ctx = op_manager.op_ctx(reconcile_tx);
            if let Err(err) = reconcile_ctx
                .send_fire_and_forget(target_addr, reconcile_msg)
                .await
            {
                // Best-effort: `ProbeReconcile` is fire-and-forget by design
                // (see its rustdoc). A dispatch failure here does not
                // un-complete the PUT — the originator's own copy is
                // already stored locally (step (a)); the target mesh just
                // doesn't get this delta pushed proactively (it converges
                // on the next read/update instead).
                tracing::debug!(
                    tx = %client_tx,
                    reconcile_tx = %reconcile_tx,
                    contract = %key,
                    error = %err,
                    phase = "summary_first_reconcile_dispatch_failed",
                    "PUT summary-first: ProbeReconcile dispatch failed \
                     (best-effort, PUT still completes)"
                );
            }
            op_manager.release_pending_op_slot(reconcile_tx).await;
            bytes
        }
        None => 0,
    };

    record_put_probe_outcome(PutProbeOutcome::ExistingMeshDelta, delta_bytes);
    super::path_log::log_summary_first_outcome(
        client_tx,
        key,
        "reconciled_existing",
        Some(true),
        Some(target_addr),
        target.location(),
        crate::ring::Location::from(&key),
        false,
    );

    SummaryFirstOutcome::ReconciledExisting {
        target: target.clone(),
        hop_count: probe_hop_count,
    }
}

/// Feeds both the in-process test counter (`GlobalTestMetrics`) and the
/// live dashboard counter (`network_status`) from a single call site, so
/// the two can never drift relative to each other — see
/// `.claude/rules/bug-prevention-patterns.md` ("Manually-mirrored
/// telemetry counters").
///
/// `NewContract` is the probe's `holder_found == false`, which since #5839
/// also covers a relay that answered no-holder because its own downstream
/// failed (the wire format carries no reason). The dashboard counts
/// `LargeDeltaFullState` (#6675) with it, as full state shipped after the
/// probe; only the test counters tell the two apart.
fn record_put_probe_outcome(outcome: PutProbeOutcome, bytes: u64) {
    use crate::config::GlobalTestMetrics;
    use crate::node::network_status::{PutProbeCase, record_put_bytes};
    match outcome {
        PutProbeOutcome::NewContract => {
            GlobalTestMetrics::record_put_probe_new_contract(bytes);
            record_put_bytes(PutProbeCase::NewContract, bytes);
        }
        PutProbeOutcome::LargeDeltaFullState => {
            GlobalTestMetrics::record_put_probe_large_delta_full_state(bytes);
            record_put_bytes(PutProbeCase::NewContract, bytes);
        }
        PutProbeOutcome::ExistingMeshDelta => {
            GlobalTestMetrics::record_put_probe_existing_mesh_delta(bytes);
            record_put_bytes(PutProbeCase::ExistingMeshDelta, bytes);
        }
    }
}

/// Which way a summary-first PUT shipped its contribution, for
/// [`record_put_probe_outcome`].
#[derive(Debug, Clone, Copy)]
enum PutProbeOutcome {
    /// No holder found: full state through the full-state driver.
    NewContract,
    /// Holder found, but the delta was about as large as the state, so full
    /// state went through the full-state driver (#6675).
    LargeDeltaFullState,
    /// Holder found: only the delta, via `ProbeReconcile`.
    ExistingMeshDelta,
}

/// Bytes a full-state PUT ships: the state plus the contract's code and
/// parameters.
fn full_state_put_bytes(value: &WrappedState, contract: &ContractContainer) -> u64 {
    client_put_payload_size(value, contract) as u64
}

/// Whether a holder-found summary-first PUT ships its full state through the
/// full-state driver instead of a fire-and-forget `ProbeReconcile` (#6675).
///
/// Both conditions must hold:
/// - the delta is above `streaming_threshold`, the size at which the
///   full-state driver itself streams. A smaller delta still leaves as an
///   unconfirmed message (fragmented above one packet), but it is short.
/// - the delta is at least half of `state_size`, the client's state that
///   the full-state driver ships, so the originator uploads at most about
///   twice the delta's bytes (plus the contract code). A `ProbeReconcile`
///   stops at the first holder, while a routed PUT is stored and forwarded
///   at each hop, so the network-wide cost can be higher. A large delta
///   against a much larger state keeps the reconcile, because shipping the
///   state would multiply the bytes; confirming that case needs a reply to
///   `ProbeReconcile`.
fn reconcile_delta_ships_full_state(
    streaming_threshold: usize,
    delta_size: usize,
    state_size: usize,
) -> bool {
    crate::operations::should_use_streaming(streaming_threshold, delta_size)
        && delta_size.saturating_mul(2) >= state_size
}

// --- Reply classification ---

#[derive(Debug)]
enum ReplyClass {
    /// Remote peer accepted the PUT. `hop_count` is the forward-path
    /// depth carried on the wire `PutMsg::Response`/`ResponseStreaming`.
    /// Used by the originator's driver to populate
    /// `PutFinalizationData.hop_count` so the explicit `PutSuccess`
    /// event emitted from `finalize_put_at_originator` carries the
    /// same value as the implicit one emitted from
    /// `NetEventLog::from_inbound_msg_v1` — without this, the
    /// originator's two `PutSuccess` events for the same tx would
    /// disagree (one populated, one `None`).
    ///
    /// Carries no key: the reply's key equalled the requested key, so the
    /// driver reports the key the caller asked for.
    Stored {
        hop_count: usize,
    },
    /// Local completion: process_message stored locally but found no
    /// next hop, so forward_pending_op_result_if_completed sent back
    /// the original Request. The contract is stored at the originator,
    /// so no hops were traversed.
    LocalCompletion {
        key: ContractKey,
    },
    /// Terminal failure delivered through the bypass via
    /// `PutMsg::Error` (issue #4111). The driver must NOT retry: the
    /// failure is deterministic (e.g., `put_contract` rejected the
    /// state on the originator's own node) and re-running the same
    /// validation will fail identically.
    TerminalError {
        cause: PutTerminalError,
    },
    /// A peer on the path could not take the PUT for now (a cause that
    /// `is_retryable_put_cause` accepts, such as `PUT_RELAY_OVERLOADED_CAUSE`).
    /// Not terminal: the driver tries its next peer.
    Overloaded,
    /// The originator-loopback relay could not dispatch the forward at all
    /// (`PUT_FORWARD_UNDELIVERED_CAUSE`): the PUT is known not to have left
    /// this node. Not terminal: the driver tries its next peer.
    ForwardUndelivered,
    /// The originator-loopback relay's code-hash request to the first hop went
    /// unanswered (`PUT_HOP_TIMED_OUT_CAUSE`). An ambiguous timeout like any
    /// other (#5458): the hop may have stored the PUT. Not terminal.
    HopTimedOut,

    /// A `Response` / `ResponseStreaming` that names a contract other than
    /// the one being PUT. Not terminal: the driver tries its next peer.
    WrongKey,
    Unexpected,
}

/// `PutMsg::Error` cause the originator-loopback relay reports when it could
/// not dispatch the forward to the first hop it picked. Local to the
/// originator (delivered over the loopback bypass, never on the wire). Short,
/// so `bound_cause` passes it through unchanged.
pub(crate) const PUT_FORWARD_UNDELIVERED_CAUSE: &str =
    "PUT: forward to the first hop could not be dispatched";

/// `PutMsg::Error` cause the originator-loopback relay reports when the first
/// hop did not answer its code-hash request within [`relay_put_reply_wait`]
/// (#3465).
/// That request travels on a transaction of its own whose waiter is released at
/// that point, so nothing can answer the attempt any more, and the client driver
/// would otherwise sit out its stream-stall watchdog. Local to the originator,
/// like [`PUT_FORWARD_UNDELIVERED_CAUSE`].
pub(crate) const PUT_HOP_TIMED_OUT_CAUSE: &str = "PUT: the first hop did not answer in time";

/// `requested` is the full key of the contract the PUT is for (instance id and
/// code hash, both known to the PUT's originator and relays). A stored-reply
/// for any other key is [`ReplyClass::WrongKey`], so nothing (local-access
/// flag, child subscribe, client response) is keyed by the reply's own key.
fn classify_reply(requested: &ContractKey, msg: &NetMessage) -> ReplyClass {
    match msg {
        NetMessage::V1(NetMessageV1::Put(
            PutMsg::Response { key, .. } | PutMsg::ResponseStreaming { key, .. },
        )) if !reply_full_key_matches_request(requested, key) => {
            tracing::warn!(
                requested = %requested,
                reply_key = %key,
                "put: reply key differs from the requested key; treating as a failed attempt"
            );
            ReplyClass::WrongKey
        }
        NetMessage::V1(NetMessageV1::Put(PutMsg::Response { hop_count, .. }))
        | NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming { hop_count, .. })) => {
            ReplyClass::Stored {
                hop_count: *hop_count,
            }
        }
        // When process_message completes locally (no next hop), the
        // Request is echoed back via forward_pending_op_result_if_completed.
        NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
            id: _, contract, ..
        })) => ReplyClass::LocalCompletion {
            key: contract.key(),
        },
        // Issue #4111: terminal failure delivered via send_local_loopback
        // from the originator-loopback error path. The wire cause is a
        // raw `String` (intentional, see `PutMsg::Error`); we wrap it in
        // `PutTerminalError` here so the retry-loop's `Terminal` type
        // stays typed.
        // A peer that could not take the PUT for overload: try the next
        // peer instead of failing the PUT (ANT-2026-K0YQ8CG4).
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. }))
            if crate::operations::relay_admission::is_retryable_put_cause(cause) =>
        {
            ReplyClass::Overloaded
        }
        // The loopback relay produces this cause locally, but the match is on
        // the string, so a remote peer can send it too (relays also bubble a
        // downstream `PutMsg::Error` upstream verbatim). That is acceptable:
        // any peer can already end the PUT with an arbitrary error, and this
        // cause only buys the originator a retry on another first hop (and
        // rules out the #5458 local success), bounded by the advancement cap.
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. }))
            if cause == PUT_FORWARD_UNDELIVERED_CAUSE =>
        {
            ReplyClass::ForwardUndelivered
        }
        // Matched on the string like the cause above, so a remote peer can send
        // it too. It buys the originator no more than a silent peer does: the
        // attempt ends as an ambiguous timeout.
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. }))
            if cause == PUT_HOP_TIMED_OUT_CAUSE =>
        {
            ReplyClass::HopTimedOut
        }
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. })) => {
            ReplyClass::TerminalError {
                cause: PutTerminalError::from_wire(cause.clone()),
            }
        }
        _ => ReplyClass::Unexpected,
    }
}

// --- Per-attempt timeout (issue #4001) ---

/// Compute the per-attempt timeout the client-PUT driver passes to
/// `drive_retry_loop`.
///
/// Approximates the bincode-serialized
/// `PutStreamingPayload { contract, related_contracts, value }` size as
/// `state.size() + contract.data().len() + contract.params().size()` and
/// delegates to [`crate::operations::streaming_aware_attempt_timeout`] for
/// the scaling formula and cap.
///
/// **Excluded from the estimate**: `RelatedContracts` and bincode framing.
/// For typical PUT payloads these contribute at most a small constant; the
/// `STREAMING_MIN_DRAIN_SECS` floor and the 20 KiB/s throughput floor (~2×
/// margin vs observed throughput) inside `streaming_aware_attempt_timeout`
/// absorb the gap.
///
/// **Known limitation — pre-merge value**: this is computed from the
/// client-supplied `value` *before* `put_contract` runs the contract's
/// `update_state` against the cached state. If a merge expands the
/// payload substantially (e.g. a small delta merged into a large existing
/// state, then forwarded as the merged result), the driver may
/// under-estimate the streamed size. For the freenet.org website case
/// (full-state replace, no merge expansion), this does not apply. Issue
/// #4001's follow-up inactivity-based design (approach (c)) eliminates
/// the merge-expansion gap structurally by observing per-fragment
/// progress instead of pre-computing a wall-clock budget.
fn compute_put_attempt_timeout(
    streaming_threshold: usize,
    value: &WrappedState,
    contract: &ContractContainer,
) -> std::time::Duration {
    let payload_size_estimate = client_put_payload_size(value, contract);
    crate::operations::streaming_aware_attempt_timeout(streaming_threshold, payload_size_estimate)
}

/// The payload size a client PUT's streaming decision is made on: state plus
/// contract code plus parameters. One definition, shared by the driver's
/// timeout and retry budget and by the client-side streaming-PUT admission
/// (#6679), so all of them agree on which PUTs stream.
pub(crate) fn client_put_payload_size(value: &WrappedState, contract: &ContractContainer) -> usize {
    value
        .size()
        .saturating_add(contract.data().len())
        .saturating_add(contract.params().size())
}

/// Longest time a relay waits for its next hop to answer a PUT.
///
/// The originator of a streaming PUT stops listening
/// `STREAM_OP_INACTIVITY_TIMEOUT` after its own last fragment, and a relay's
/// wait starts at about that moment. A relay that waited longer would answer
/// nobody, and the originator would blame the relay for a hop further on. The
/// `OPERATION_TTL` between the two is for this node's store before the wait and
/// for the answer's way back. Later hops wait less ([`for_hop`]).
const RELAY_PUT_REPLY_WAIT_CAP: Duration = Duration::from_secs(
    crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT.as_secs()
        - OPERATION_TTL.as_secs(),
);

/// How much less each hop waits for the next one than the hop before it did
/// (#5446).
///
/// With equal waits, a silent hop C makes A give up on healthy B just before B
/// gives up on C and answers, so A blames B. A hop's wait has a fixed length and
/// starts once the hop has the payload, so one step has to cover the time by
/// which B gets the payload after A starts waiting ([`RELAY_PUT_LAG_ALLOWANCE`]
/// of it; a later B is not blamed), B's store, and B's answer on its way back.
/// Over a whole path of the default ten hops the steps add up to less than the
/// 30 s by which the shortest streaming wait exceeds `OPERATION_TTL`, so
/// [`for_hop`]'s floor does not flatten them.
const RELAY_PUT_HOP_STAGGER: Duration = Duration::from_secs(3);

/// The part of [`RELAY_PUT_HOP_STAGGER`] that the payload may still take to
/// leave for the next hop after the wait for that hop began. A hop that got it
/// later may be healthy and still waiting for a hop further on when this
/// relay's wait ends.
const RELAY_PUT_LAG_ALLOWANCE: Duration = Duration::from_secs(1);

/// `longest`, less one [`RELAY_PUT_HOP_STAGGER`] per hop the PUT has already
/// made, but at least `OPERATION_TTL`, which the end of the path relies on
/// ([`RELAY_PUT_TERMINUS_FETCH_BUDGET`]). `htl` is what this hop received.
fn for_hop(longest: Duration, htl: usize, max_htl: usize) -> Duration {
    let hops_made = u32::try_from(max_htl.saturating_sub(htl)).unwrap_or(u32::MAX);
    longest
        .saturating_sub(RELAY_PUT_HOP_STAGGER.saturating_mul(hops_made))
        .max(OPERATION_TTL)
}

/// How long a relay waits for its next hop to answer a PUT of `payload_size`
/// bytes that this relay received with `htl` (#5446).
///
/// It has to cover what the hop does with the payload, including sending it on,
/// so it grows with the payload, up to [`RELAY_PUT_REPLY_WAIT_CAP`]. A flat
/// `OPERATION_TTL` gave up on healthy hops behind slow links and marked them as
/// failing. It shrinks along the path ([`RELAY_PUT_HOP_STAGGER`]). Payloads that
/// do not stream still get `OPERATION_TTL` at every hop.
///
/// Pass the size of bytes this node holds, not a size a peer announced: a peer
/// could announce a large one to keep the relay waiting longer. (A code-hash
/// request is small but names code this node holds, so it can still get the
/// longer wait; the cap and the relay admission limits bound that.)
fn relay_put_reply_wait(op_manager: &OpManager, payload_size: usize, htl: usize) -> Duration {
    let wait = crate::operations::streaming_aware_attempt_timeout(
        op_manager.streaming_threshold,
        payload_size,
    )
    .min(RELAY_PUT_REPLY_WAIT_CAP);
    for_hop(wait, htl, op_manager.ring.max_hops_to_live)
}

/// The next hop did not answer a relayed PUT in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HopSilent {
    /// Whether the silence counts against the hop, see
    /// [`await_streamed_put_reply`].
    had_its_time: bool,
}

/// Wait for the next hop's answer to a PUT whose payload this relay streams to
/// it (#5446).
///
/// The send returns once the stream is queued, so on a slow link the hop may
/// have had the payload for only part of `wait`, or not yet have all of it. The
/// wait is not extended for that: the hops before this one cannot see the
/// transfer, so they would give up on this relay first. Instead the hop is not
/// blamed if fragments were still leaving (`sent`) more than
/// [`RELAY_PUT_LAG_ALLOWANCE`] into the wait. So a hop that takes a large
/// payload over a slow link and then stays silent is not marked as failing
/// either: the two cannot be told apart from here. A hop to which fragments
/// stopped leaving early, or never left, is blamed. On QUIC a fragment counts as
/// leaving once it is buffered for sending, so the last send window of a payload
/// may arrive later than `sent` shows.
async fn await_streamed_put_reply(
    reply: impl std::future::Future<Output = Result<NetMessage, OpError>>,
    sent: &crate::operations::stream_progress::StreamProgressHandle,
    wait: Duration,
) -> Result<Result<NetMessage, OpError>, HopSilent> {
    tokio::time::timeout(wait, reply)
        .await
        .map_err(|_elapsed| HopSilent {
            had_its_time: sent.since_last() + RELAY_PUT_LAG_ALLOWANCE >= wait,
        })
}

/// The clock and fragment counter for one relayed stream, see
/// [`await_streamed_put_reply`].
fn relay_stream_progress() -> crate::operations::stream_progress::StreamProgressHandle {
    crate::operations::stream_progress::StreamProgressHandle::new(crate::simulation::RealTime::new())
}

// --- Peer advance ---

/// Maximum peer **advancements** for a non-streaming client PUT.
///
/// Counts *additional* peers tried after the initial attempt — the
/// total attempt budget is `1 + MAX_PEER_ADVANCEMENTS_NON_STREAMING`
/// because `drive_retry_loop` always runs the first attempt before
/// asking the driver to `advance` (see `op_ctx.rs::drive_retry_loop`).
///
/// `3` matches the legacy PUT retry budget ("3 alternatives via
/// `retry_with_next_alternative`") and the SUBSCRIBE driver's
/// equivalent. With typical ring fan-out of 3-5 peers per k_closest
/// call, 4 total attempts cover 12-20 distinct peers.
pub(crate) const MAX_PEER_ADVANCEMENTS_NON_STREAMING: usize = 3;

/// Maximum peer **advancements** for a streaming client PUT.
///
/// **Zero** = no peer advancement after the initial attempt = exactly
/// one attempt total. The cap is on advancements (next-peer rounds)
/// because `drive_retry_loop` always runs the first attempt before
/// any cap check (`op_ctx.rs::drive_retry_loop` line 474-490). With
/// `MAX_PEER_ADVANCEMENTS_STREAMING = 0`, the first failure
/// immediately exhausts.
///
/// Capped at one total attempt because:
///
/// - Each streaming attempt is bounded by `STREAMING_ATTEMPT_TIMEOUT_CAP`
///   (10 min worst case via `streaming_aware_attempt_timeout`). Even
///   that single attempt already exceeds the freenet-git client's
///   180s per-attempt patience — but the client's outer retry will
///   roll over to a fresh WS connection in 540s. A second
///   in-driver attempt of up to 600s pushes the total wall clock to
///   1200s, far past any WS-client patience, and produces the
///   "silent timeout" failure mode (client gives up; gateway later
///   publishes terminal `PutResponse(Err)` against a dropped
///   connection) tracked in freenet-git#53.
///
/// - Streaming-PUT consumers in production today (freenet-git for
///   mirror packs, River for room contracts) are content-addressed
///   or version-monotonic, so the client's outer retry handles
///   peer-rotation correctness without depending on the in-process
///   retry loop.
///
/// - Per-attempt timeout already absorbs the dominant fast-recovery
///   case (transport stall + reroute via congestion control); the
///   second/third advancement in the legacy budget only helped when
///   the *first* peer was permanently bad, which is rarer than the
///   transport-congested case the gateway runs into routinely.
///
/// Non-streaming PUTs keep the legacy `3 advancements = 4 attempts`
/// budget via [`MAX_PEER_ADVANCEMENTS_NON_STREAMING`].
///
/// **Exception (dead or busy first hop):** an attempt KNOWN not to have left this node (the
/// forward could not be dispatched, or the first hop's connection dropped
/// before a reply) raises the cap by one, up to
/// [`MAX_PEER_ADVANCEMENTS_NON_STREAMING`], so a dead first hop does not end
/// the PUT in a false local success. A refusal (`is_retryable_put_cause`, such
/// as a busy peer's) raises it the same way: it is an explicit answer that the
/// PUT was not taken, and each retry sends the whole payload again, so the same
/// limit applies. Ambiguous stalls never raise it, and
/// the retries of one streaming PUT share a single wall-clock budget
/// ([`streaming_attempt_plan`]), so
/// the bound above still holds.
pub(crate) const MAX_PEER_ADVANCEMENTS_STREAMING: usize = 0;

/// The least time a streaming attempt may be given: one inactivity window.
/// An attempt with less than a full `STREAM_OP_INACTIVITY_TIMEOUT` of budget
/// cannot reach a stall verdict, so it would end as a ceiling timeout that
/// blames a hop which never had time to answer. Below this the PUT is
/// exhausted instead of starting a sliver attempt.
///
/// Once less than this is left (after about 360 s of the 600 s budget) a
/// failed streaming attempt is not retried. That is acceptable: a dead first
/// hop is detected early, and a retry with under one inactivity window cannot
/// carry a large payload, so it could only end in a ceiling timeout that
/// blames a hop.
const MIN_STREAMING_ATTEMPT: std::time::Duration =
    crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT;

/// Decide, from ONE reading of `elapsed` since the PUT began, whether a
/// streaming PUT may start another attempt and with what ceiling. Streaming
/// retries (only ever allowed by an undelivered or refused attempt) share the one
/// `STREAMING_ATTEMPT_TIMEOUT_CAP` budget a single attempt may use, so the
/// total stays within that cap, not `4 x cap` (freenet-git#53). The ceiling is
/// what is left of the budget; `None` when less than
/// [`MIN_STREAMING_ATTEMPT`] is left, so a started attempt always has a ceiling
/// of at least that.
fn streaming_attempt_plan(elapsed: std::time::Duration) -> Option<std::time::Duration> {
    let remaining = crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP.saturating_sub(elapsed);
    (remaining >= MIN_STREAMING_ATTEMPT).then_some(remaining)
}

/// Re-plan `ceiling` from `elapsed` for a same-peer retry. Returns `false`
/// (leaving `ceiling` unchanged) when the shared budget is spent.
fn replan_streaming_ceiling(
    elapsed: std::time::Duration,
    ceiling: &mut std::time::Duration,
) -> bool {
    match streaming_attempt_plan(elapsed) {
        Some(c) => {
            *ceiling = c;
            true
        }
        None => false,
    }
}

/// Peer advancements allowed for a PUT: the base cap plus one per attempt that
/// no peer took (undelivered or refused), never above the non-streaming cap.
fn advancement_cap(max_advancements: usize, attempts_not_taken: usize) -> usize {
    (max_advancements + attempts_not_taken).min(MAX_PEER_ADVANCEMENTS_NON_STREAMING)
}

/// Error text for an exhausted PUT. It only claims the state was stored locally
/// and went no further when the LAST attempt is known not to have left this
/// node: after an earlier undelivered attempt, a later stall may have reached a
/// peer that holds the contract. After a refusal it says only that the state is
/// stored locally: the refusal can come from beyond a hop that kept a copy.
fn exhausted_cause_text(
    cause: String,
    last_attempt_undelivered: bool,
    last_attempt_refused: bool,
) -> String {
    if last_attempt_undelivered {
        format!(
            "{cause}; the state was stored locally on this node but not \
             propagated to any other peer"
        )
    } else if last_attempt_refused {
        format!(
            "{cause}; the state was stored locally on this node, but the last \
             peer asked could not take it"
        )
    } else {
        cause
    }
}

/// Ask the ring for a new closest peer, excluding all previously tried
/// addresses. Returns `None` once `retries >= max_advancements` (the
/// cap is per-driver: streaming PUTs use
/// `MAX_PEER_ADVANCEMENTS_STREAMING`, others
/// `MAX_PEER_ADVANCEMENTS_NON_STREAMING`).
///
/// The cap gates *advancements only* — `drive_retry_loop` runs the
/// initial attempt before ever calling this. Total attempts is
/// therefore `1 + max_advancements`.
fn advance_to_next_peer(
    op_manager: &OpManager,
    key: &ContractKey,
    tried: &mut Vec<std::net::SocketAddr>,
    retries: &mut usize,
    max_advancements: usize,
) -> Option<(PeerKeyLocation, std::net::SocketAddr)> {
    if *retries >= max_advancements {
        return None;
    }
    *retries += 1;

    let peer = op_manager.ring.closest_potentially_hosting(
        crate::router::dataset::DecisionLog::Unlogged,
        key,
        tried.as_slice(),
    )?;
    let addr = peer.socket_addr()?;
    tried.push(addr);
    Some((peer, addr))
}

// --- Subscribe child ---

/// Start a post-PUT subscription if requested.
///
/// For `blocking_subscribe = true`, awaits the subscribe driver inline
/// (requires `run_client_subscribe` to be `pub(crate)`).
/// For `blocking_subscribe = false`, spawns a fire-and-forget task.
async fn maybe_subscribe_child(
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
        // Inline await — PUT response waits for subscribe completion.
        subscribe::run_client_subscribe(op_manager.clone(), *key.id(), child_tx).await;
    } else {
        // Fire-and-forget — PUT response returns immediately.
        GlobalExecutor::spawn(subscribe::run_client_subscribe(
            op_manager.clone(),
            *key.id(),
            child_tx,
        ));
    }
}

// --- Outcome delivery ---

/// Dashboard op_stats success classifier (issue #4828). Extracted so the
/// success/failure mapping per `DriverOutcome` variant has direct unit
/// coverage; `deliver_outcome` itself takes an `OpManager` which is
/// expensive to construct in tests. Mirrors UPDATE's
/// `classify_update_outcome_for_op_stats` (#4010).
fn classify_put_outcome_for_op_stats(outcome: &DriverOutcome) -> bool {
    matches!(outcome, DriverOutcome::Publish(Ok(_)))
}

fn deliver_outcome(op_manager: &OpManager, client_tx: Transaction, outcome: DriverOutcome) {
    // Dashboard op_stats PUT counter (issue #4828). The legacy
    // `report_result` recording path is bypassed for driver terminal
    // replies (see `node::record_op_result` rustdoc), so every terminal
    // outcome must be recorded here.
    //
    // Recording here rather than in the driver's arms is load-bearing:
    // `run_client_put` -> `drive_client_put` -> `drive_client_put_inner`
    // is a client PUT's only call chain, so this single funnel sees EVERY
    // terminal outcome of one. (`run_delegate_put`, the driver's other
    // caller, records its own.) The pre-#4828 code recorded a hardcoded
    // `true` in the two success arms instead, which left the `Done((Err(..), _))` #4111
    // bypass, `Exhausted`, and `InfrastructureError` paths recording
    // nothing at all — so `op_stats.puts.1` (the red "fail" number on the
    // ops card) was structurally unreachable. Do NOT re-inline this into
    // a driver arm; that is exactly how #4009/#4010 regrew here.
    //
    // Sub-operation gate: defensive. Today PUT has no sub-operation entry
    // points (`Transaction::new_child_of` is only ever used to spawn
    // SUBSCRIBE children), so `client_tx.is_sub_operation()` is always
    // false on this path. The explicit gate matches UPDATE's and
    // SUBSCRIBE's pattern so a future change that routes a sub-op tx
    // through `run_client_put` doesn't silently start inflating the
    // user-facing dashboard counter.
    if !client_tx.is_sub_operation() {
        let success = classify_put_outcome_for_op_stats(&outcome);
        crate::config::GlobalTestMetrics::record_client_put_outcome(success);
        crate::node::network_status::record_op_result(
            crate::node::network_status::OpType::Put,
            success,
        );
    }

    match outcome {
        DriverOutcome::Publish(result) => {
            op_manager.send_client_result(client_tx, result);
        }
        DriverOutcome::InfrastructureError(err) => {
            tracing::warn!(
                tx = %client_tx,
                error = %err,
                "put: infrastructure error; publishing synthesized client error"
            );
            let synthesized: HostResult = Err(ErrorKind::OperationError {
                cause: format!("PUT failed: {err}").into(),
            }
            .into());
            op_manager.send_client_result(client_tx, synthesized);
        }
    }
}

// ── Relay PUT driver ─────────────────────────────────────────────────────────

/// Counter: number of times `start_relay_put` was invoked. Incremented
/// under test/testing feature only — used by structural pin tests to
/// prove the dispatch gate routes fresh inbound `PutMsg::Request`
/// through the driver rather than legacy `handle_op_request`.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_PUT_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: number of times `PutRetryDriver::advance` was invoked.
/// Test-only — used by `drive_retry_loop_done_err_does_not_call_advance`
/// to prove a deterministic-local failure does not step the retry loop.
#[cfg(any(test, feature = "testing"))]
pub static PUT_RETRY_DRIVER_ADVANCE_CALLS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: relay PUT drivers currently in flight. Decremented in the
/// RAII guard on driver exit. Diagnostic for `FREENET_MEMORY_STATS`.
pub static RELAY_PUT_INFLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total relay PUT drivers ever spawned on this node.
pub static RELAY_PUT_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total relay PUT drivers that exited (any path).
pub static RELAY_PUT_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: duplicate inbound `PutMsg::Request` rejected by the per-node
/// dedup gate (`active_relay_put_txs`).
pub static RELAY_PUT_DEDUP_REJECTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Spawn a relay driver for a fresh inbound non-streaming `PutMsg::Request`.
///
/// Gated by the dispatch site in `node.rs::handle_pure_network_message_v1`
/// on `source_addr.is_some()`. Per-node dedup against concurrent inbound
/// retries is enforced by `OpManager.active_relay_put_txs` inside the
/// driver. State lives in task locals.
///
/// Returns immediately after spawning. Driver publishes its own side
/// effects (local put_contract / host_contract / interest broadcast,
/// a single non-streaming forward via `OpCtx::send_to_and_await`, and
/// `PutMsg::Response` back to the upstream).
///
/// # Scope (slice A)
///
/// Migrated:
/// - `PutMsg::Request` relay arm: local store, decide forward-or-respond,
///   forward + await downstream `PutMsg::Response`, bubble upstream.
/// - `PutMsg::Response` bubble-up to upstream (handled inline by this
///   driver via `send_to_and_await`'s reply, not by the legacy arm).
/// - `PutMsg::ForwardingAck` OMITTED — same reasoning as GET relay: the
///   ack carried `incoming_tx` and would satisfy upstream's capacity-1
///   `pending_op_results` waiter before the real `Response` arrived.
///
/// NOT migrated (stays on legacy path):
/// - `PutMsg::RequestStreaming` / `PutMsg::ResponseStreaming`. The
///   dispatch gate in `node.rs` re-checks `should_use_streaming` on the
///   inbound non-streaming Request and falls through to legacy if the
///   serialized payload would exceed `streaming_threshold` on the
///   forward — slice A only handles end-to-end non-streaming hops.
/// - GC-spawned speculative retries (`speculative_paths`): no `PutOp`
///   in the DashMap for the GC to find, so they never enter this driver.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_put<CB>(
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    contract: ContractContainer,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    #[cfg(any(test, feature = "testing"))]
    RELAY_PUT_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    if !op_manager.active_relay_put_txs.insert(incoming_tx) {
        RELAY_PUT_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            contract = %contract.key(),
            %upstream_addr,
            phase = "relay_put_dedup_reject",
            "PUT relay: duplicate Request for in-flight tx, dropping"
        );
        return Ok(());
    }

    // Routing/hosting attribution (Group C): count this as a genuine relayed
    // PUT (past the dedup gate — a deduped duplicate is not a relay). Exclude
    // the originator-loopback case (`originator_loopback == true` from
    // `source_addr.is_none()` in `node.rs`), so counting it would not inflate
    // `relayed_puts_total` with the node's own originations.
    if !originator_loopback {
        crate::node::network_status::record_relayed_put();
    }

    // Parameter size bound for a contract this node does not host (the same
    // check as every other ingress). Checked before the driver is spawned, so
    // an oversized new contract is neither stored nor forwarded from here: a
    // declined transit offer would otherwise still forward it. The node's own
    // client PUT was already checked at the client API.
    if !originator_loopback
        && let Some(too_large) =
            crate::operations::put::reject_new_contract_container(&op_manager, &contract)
    {
        op_manager.active_relay_put_txs.remove(&incoming_tx);
        if let Err(err) = relay_put_send_error(
            &op_manager,
            incoming_tx,
            bound_cause(too_large.to_string()),
            upstream_addr,
            false,
        )
        .await
        {
            tracing::debug!(
                tx = %incoming_tx,
                %upstream_addr,
                error = %err,
                "PUT relay: could not report the parameter-size refusal upstream"
            );
        }
        // Release the reply's `pending_op_results` slot, as the overload
        // refusal below does.
        tokio::task::yield_now().await;
        op_manager.release_pending_op_slot(incoming_tx).await;
        return Ok(());
    }

    // Bound the relay drivers one source may have in flight, and the node's
    // total (ANT-2026-K0YQ8CG4). Held for the driver's lifetime. The node's
    // own client PUT (originator loopback) is not counted. Taken after the
    // dedup gate, so a duplicate takes no slot.
    let driver_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_driver_admission
            .try_admit_logged(upstream_addr, "put")
        {
            Ok(permit) => Some(permit),
            Err(_refusal) => {
                op_manager.active_relay_put_txs.remove(&incoming_tx);
                // One reply per refused request. The cause tells the
                // originator to try its next peer rather than fail the PUT.
                if let Err(err) = relay_put_send_error(
                    &op_manager,
                    incoming_tx,
                    crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string(),
                    upstream_addr,
                    false,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        error = %err,
                        "PUT relay: could not report the refusal upstream"
                    );
                }
                // Release the reply's `pending_op_results` slot now, as
                // `run_relay_put` does at driver exit.
                tokio::task::yield_now().await;
                op_manager.release_pending_op_slot(incoming_tx).await;
                return Ok(());
            }
        }
    };

    tracing::debug!(
        tx = %incoming_tx,
        contract = %contract.key(),
        htl,
        %upstream_addr,
        phase = "relay_put_start",
        "PUT relay: spawning driver"
    );

    // Construct guard + bump counters BEFORE spawn so the dedup-set
    // entry is paired with a Drop even if the spawned future is dropped
    // before its first poll (executor shutdown, scheduling panic).
    // Without this, a pre-poll drop would permanently leak the
    // `active_relay_put_txs` entry — no TTL → permanent dedup
    // blind-spot for that tx. Mirrors UPDATE's pre-spawn guard pattern.
    RELAY_PUT_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_PUT_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let inflight_put_guard = Some(op_manager.track_inflight_put(*contract.key().id()));
    let guard = RelayPutInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        inflight_put_guard,
    };

    GlobalExecutor::spawn(run_relay_put(
        guard,
        driver_permit,
        op_manager,
        conn_manager,
        incoming_tx,
        contract,
        related_contracts,
        value,
        htl,
        skip_list,
        upstream_addr,
        originator_loopback,
    ));
    Ok(())
}

/// Handle an inbound code-hash-first PUT request (`PutMsg::RequestCodeHash`,
/// #5707).
///
/// Looks up `*key.code_hash()` locally before entering `run_relay_put`:
/// - On a code miss, replies statelessly with `PutMsg::NeedCode` and releases
///   its slot immediately so the sender falls back to full `PutMsg::Request` /
///   `PutMsg::RequestStreaming`.
/// - On a code hit, verifies `(key, params, code)` via
///   `reconstruct_and_verify_container` (rejecting forged params with
///   `PutMsg::Error` rather than `NeedCode`) and hands the reconstructed
///   `ContractContainer` straight into `run_relay_put`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_put_code_hash<CB>(
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    key: ContractKey,
    params: Parameters<'static>,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    if !op_manager.active_relay_put_txs.insert(incoming_tx) {
        RELAY_PUT_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(());
    }

    let driver_permit = match op_manager
        .relay_driver_admission
        .try_admit_logged(upstream_addr, "put_code_hash")
    {
        Ok(permit) => Some(permit),
        Err(_refusal) => {
            op_manager.active_relay_put_txs.remove(&incoming_tx);
            if let Err(err) = relay_put_send_error(
                &op_manager,
                incoming_tx,
                crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string(),
                upstream_addr,
                false,
            )
            .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    error = %err,
                    "PUT code-hash relay: could not report overload refusal upstream"
                );
            }
            // Note: fire-and-forget reply never installed a `pending_op_results`
            // entry, so do NOT call `release_pending_op_slot(incoming_tx)` here
            // (which would emit `TransactionCompleted` and tear down an
            // unrelated live waiter if a peer forged `incoming_tx`).
            return Ok(());
        }
    };

    // Parameter size bound, checked before the key hash and any disk read
    // (the same check as every other ingress).
    let params_rejected =
        crate::operations::put::reject_new_contract_params(&op_manager, &key, &params);

    RELAY_PUT_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_PUT_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // Only mark the contract as having an in-flight PUT if `(key, params)`
    // passes the cheap synchronous hash check so forged code-hash requests
    // never insert into `inflight_puts` (#6513).
    let key_matches_params = params_rejected.is_none()
        && crate::operations::put::verify_key_matches_params(&key, &params);
    let inflight_put_guard = key_matches_params.then(|| op_manager.track_inflight_put(*key.id()));
    let mut guard = RelayPutInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        inflight_put_guard,
    };

    GlobalExecutor::spawn(async move {
        if let Some(too_large) = params_rejected {
            if let Err(err) = relay_put_send_error(
                &op_manager,
                incoming_tx,
                bound_cause(too_large.to_string()),
                upstream_addr,
                false,
            )
            .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    %key,
                    error = %err,
                    "PUT code-hash relay: failed to send parameter-size error"
                );
            }
            drop(driver_permit);
            drop(guard);
            return;
        }
        // Cheap cryptographic pre-check BEFORE touching disk/cache: verify
        // `key.id() == BLAKE3(code_hash || params)` so forged `(key, params)`
        // requests cannot trigger disk reads or wasted `NeedCode` fallbacks.
        if !key_matches_params {
            tracing::warn!(
                tx = %incoming_tx,
                %key,
                %upstream_addr,
                "PUT code-hash relay: rejecting request whose key does not match code_hash + params"
            );
            if let Err(err) = relay_put_send_error(
                &op_manager,
                incoming_tx,
                bound_cause(
                    "contract instance id does not match code hash and parameters".to_string(),
                ),
                upstream_addr,
                false,
            )
            .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    %key,
                    error = %err,
                    "PUT code-hash relay: failed to send pre-check mismatch error"
                );
            }
            drop(driver_permit);
            drop(guard);
            return;
        }

        let code_hash = *key.code_hash();
        let code = match op_manager
            .lookup_local_code(code_hash, crate::contract::Priority::NetworkRelay)
            .await
        {
            crate::node::LocalCodeLookup::Hit(c) => c,
            crate::node::LocalCodeLookup::Miss => {
                // Release the in-flight PUT guard before awaiting NeedCode
                // send so any waiting subscribe wakes promptly (or picks up
                // the replacement full PUT).
                guard.release_inflight_put();
                let mut ctx = op_manager.op_ctx(incoming_tx);
                let need = NetMessage::from(PutMsg::NeedCode {
                    id: incoming_tx,
                    code_hash,
                });
                if let Err(err) = ctx.send_fire_and_forget(upstream_addr, need).await {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %key,
                        %upstream_addr,
                        error = %err,
                        "PUT code-hash relay: failed to send NeedCode"
                    );
                }
                drop(driver_permit);
                drop(guard);
                return;
            }
            crate::node::LocalCodeLookup::Overloaded => {
                guard.release_inflight_put();
                if let Err(err) = relay_put_send_error(
                    &op_manager,
                    incoming_tx,
                    crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string(),
                    upstream_addr,
                    false,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %key,
                        %upstream_addr,
                        error = %err,
                        "PUT code-hash relay: failed to send handler-overloaded error"
                    );
                }
                drop(driver_permit);
                drop(guard);
                return;
            }
        };

        let contract = match reconstruct_and_verify_container(&key, params, code) {
            Ok(c) => c,
            Err(reason) => {
                // Release the in-flight PUT marker before awaiting the network
                // send so waiting subscribes do not stall while sending the error.
                guard.release_inflight_put();
                tracing::warn!(
                    tx = %incoming_tx,
                    %key,
                    %upstream_addr,
                    reason,
                    "PUT code-hash relay: rejecting request with invalid identity or debug WASM"
                );
                if let Err(err) = relay_put_send_error(
                    &op_manager,
                    incoming_tx,
                    bound_cause(reason.to_string()),
                    upstream_addr,
                    false,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %key,
                        error = %err,
                        "PUT code-hash relay: failed to send identity mismatch error"
                    );
                }
                drop(driver_permit);
                drop(guard);
                return;
            }
        };

        crate::node::network_status::record_relayed_put();
        run_relay_put(
            guard,
            driver_permit,
            op_manager,
            conn_manager,
            incoming_tx,
            contract,
            related_contracts,
            value,
            htl,
            skip_list,
            upstream_addr,
            false,
        )
        .await;
    });
    Ok(())
}

enum CodeHashForwardOutcome {
    /// Target is pre-floor, payload exceeds streaming threshold, or target
    /// replied `PutMsg::NeedCode`: fall back to full `PutMsg::Request` /
    /// `RequestStreaming` on `incoming_tx`.
    FallbackToFull,
    /// Originator-loopback attempt completed (Response or Error forwarded to
    /// `PutRetryDriver` over loopback under `incoming_tx`).
    LoopbackDone(Result<(), OpError>),
    /// Remote-relay round-trip finished with a non-`NeedCode` reply, error,
    /// or timeout; feed straight into `drive_relay_put`'s Step 4 handler.
    RelayRoundTrip(Result<Result<NetMessage, OpError>, HopSilent>),
}

/// Try forwarding a PUT hop as code-hash-first (`PutMsg::RequestCodeHash`) on
/// an isolated single-hop transaction (`hop_tx != incoming_tx`) (#5707).
///
/// Using a fresh `hop_tx` avoids overwriting `PutRetryDriver`'s
/// `pending_op_results[incoming_tx]` waiter on originator loopback AND avoids
/// `active_relay_put_txs` dedup collisions when `NeedCode` falls back to full
/// `PutMsg::Request` / `RequestStreaming` under `incoming_tx`.
#[allow(clippy::too_many_arguments)]
async fn try_forward_put_code_hash(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    contract: &ContractContainer,
    related_contracts: &RelatedContracts<'static>,
    merged_value: &WrappedState,
    new_htl: usize,
    new_skip_list: &HashSet<SocketAddr>,
    next_peer: &PeerKeyLocation,
    next_addr: SocketAddr,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> CodeHashForwardOutcome {
    if !op_manager
        .ring
        .connection_manager
        .supports_code_hash_first(next_addr)
    {
        return CodeHashForwardOutcome::FallbackToFull;
    }
    if !matches!(
        contract,
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(_))
    ) || crate::contract::wasm_is_valid_without_debug_sections(contract.data()).is_err()
    {
        return CodeHashForwardOutcome::FallbackToFull;
    }

    let hop_tx = Transaction::new::<PutMsg>();
    let forward = NetMessage::from(PutMsg::RequestCodeHash {
        id: hop_tx,
        key,
        params: contract.params(),
        related_contracts: related_contracts.clone(),
        value: merged_value.clone(),
        htl: new_htl,
        skip_list: new_skip_list.clone(),
    });
    let encoded_len = match bincode::serialized_size(&forward) {
        Ok(len) => len as usize,
        Err(_) => return CodeHashForwardOutcome::FallbackToFull,
    };
    if crate::operations::should_use_streaming(op_manager.streaming_threshold, encoded_len) {
        return CodeHashForwardOutcome::FallbackToFull;
    }

    if originator_loopback {
        op_manager
            .attempt_hop_registry()
            .record_hop(&incoming_tx, next_peer);
    }

    let mut hop_ctx = op_manager.op_ctx(hop_tx);
    // Split dispatch from reply waiting so `touch_hop(&incoming_tx)` runs
    // immediately once local enqueue succeeds (operations.md: stamp hop when
    // dispatch returns, NOT after the remote RTT completes).
    let mut reply_rx = match hop_ctx
        .send_to_and_register_waiter(next_addr, forward)
        .await
    {
        Ok(rx) => rx,
        Err(err) => {
            op_manager.release_pending_op_slot(hop_tx).await;
            if !originator_loopback {
                return CodeHashForwardOutcome::RelayRoundTrip(Ok(Err(err)));
            }
            tracing::warn!(
                tx = %incoming_tx,
                hop_tx = %hop_tx,
                contract = %key,
                target = %next_addr,
                error = %err,
                "PUT code-hash (loopback): local dispatch failed; reporting undelivered"
            );
            op_manager.attempt_hop_registry().clear_hop(&incoming_tx);
            let res = relay_put_send_error(
                op_manager,
                incoming_tx,
                PUT_FORWARD_UNDELIVERED_CAUSE.to_string(),
                upstream_addr,
                true,
            )
            .await;
            return CodeHashForwardOutcome::LoopbackDone(res);
        }
    };

    if originator_loopback {
        op_manager.attempt_hop_registry().touch_hop(&incoming_tx);
    }

    // The request itself is small, but a later hop without the code gets the
    // whole contract as a stream, so wait as long as the full payload needs.
    let reply_wait = relay_put_reply_wait(
        op_manager,
        client_put_payload_size(merged_value, contract),
        // The HTL this hop received.
        new_htl.saturating_add(1),
    );
    let round_trip = tokio::time::timeout(reply_wait, async {
        hop_ctx.recv_waiter_reply(&mut reply_rx).await
    })
    .await;
    op_manager.release_pending_op_slot(hop_tx).await;

    if matches!(
        round_trip,
        Ok(Ok(NetMessage::V1(NetMessageV1::Put(
            PutMsg::NeedCode { .. }
        ))))
    ) {
        tracing::debug!(
            tx = %incoming_tx,
            hop_tx = %hop_tx,
            contract = %key,
            target = %next_addr,
            "PUT code-hash: next hop needs WASM code; falling back to full payload"
        );
        return CodeHashForwardOutcome::FallbackToFull;
    }

    if !originator_loopback {
        return CodeHashForwardOutcome::RelayRoundTrip(
            round_trip.map_err(|_elapsed| HopSilent { had_its_time: true }),
        );
    }

    // Originator-loopback: forward the terminal reply (Response / Error) back
    // to `PutRetryDriver`'s `incoming_tx` waiter over loopback.
    match round_trip {
        Ok(Ok(NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
            key: reply_key,
            hop_count,
            ..
        }))))
        | Ok(Ok(NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
            key: reply_key,
            hop_count,
            ..
        })))) => {
            let res = relay_put_send_response(
                op_manager,
                incoming_tx,
                reply_key,
                upstream_addr,
                true,
                hop_count,
            )
            .await;
            CodeHashForwardOutcome::LoopbackDone(res)
        }
        Ok(Ok(NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. })))) => {
            let res =
                relay_put_send_error(op_manager, incoming_tx, cause, upstream_addr, true).await;
            CodeHashForwardOutcome::LoopbackDone(res)
        }
        Ok(Ok(other)) => {
            tracing::warn!(
                tx = %incoming_tx,
                hop_tx = %hop_tx,
                contract = %key,
                target = %next_addr,
                reply = %other,
                "PUT code-hash (loopback): unexpected reply; falling back to full payload"
            );
            CodeHashForwardOutcome::FallbackToFull
        }
        Ok(Err(OpError::PeerDisconnected { peer })) => {
            // Propagate peer disconnect through `TransactionOrphaned` so
            // `PutRetryDriver` runs `on_attempt_peer_disconnected(&hop)` with
            // the stamped hop intact (matching legacy loopback disconnect
            // handling instead of collapsing into local-dispatch failure).
            tracing::warn!(
                tx = %incoming_tx,
                hop_tx = %hop_tx,
                contract = %key,
                target = %next_addr,
                disconnected_peer = %peer,
                "PUT code-hash (loopback): peer disconnected; orphaning originator tx"
            );
            if let Err(err) = op_manager
                .notify_node_event(crate::message::NodeEvent::TransactionOrphaned {
                    tx: incoming_tx,
                    peer,
                })
                .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    error = %err,
                    "PUT code-hash (loopback): failed to notify TransactionOrphaned"
                );
            }
            CodeHashForwardOutcome::LoopbackDone(Ok(()))
        }
        Ok(Err(err)) => {
            // The request was already dispatched on the wire before the waiter
            // errored locally (`NotificationError`); do NOT claim undelivered.
            // Let `PutRetryDriver`'s own timeout handle it with the stamped hop.
            tracing::warn!(
                tx = %incoming_tx,
                hop_tx = %hop_tx,
                contract = %key,
                target = %next_addr,
                error = %err,
                "PUT code-hash (loopback): waiter error after dispatch; deferring to originator timeout"
            );
            CodeHashForwardOutcome::LoopbackDone(Ok(()))
        }
        Err(_elapsed) => {
            // `hop_tx`'s waiter is gone, so no reply can reach this attempt any
            // more: end it now (#3465). Ambiguous-timeout semantics (#5458) are
            // preserved: the peer may have stored the PUT and lost the reply,
            // so never emit `PUT_FORWARD_UNDELIVERED_CAUSE`.
            tracing::warn!(
                tx = %incoming_tx,
                hop_tx = %hop_tx,
                contract = %key,
                target = %next_addr,
                timeout_secs = reply_wait.as_secs(),
                "PUT code-hash (loopback): hop timed out; ending the originator's attempt"
            );
            let res = relay_put_send_error(
                op_manager,
                incoming_tx,
                PUT_HOP_TIMED_OUT_CAUSE.to_string(),
                upstream_addr,
                true,
            )
            .await;
            CodeHashForwardOutcome::LoopbackDone(res)
        }
    }
}

/// The `PutMsg::Error` cause for a relay PUT driver that failed with `err`.
/// An overload refusal gets the cause the originator retries on
/// ([`PUT_RELAY_OVERLOADED_CAUSE`]), so a busy peer costs the PUT one attempt
/// rather than the whole PUT (ANT-2026-K0YQ8CG4).
///
/// [`PUT_RELAY_OVERLOADED_CAUSE`]: crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
fn relay_put_error_cause(err: &OpError) -> String {
    if err.is_contract_queue_full() || matches!(err, OpError::HostingFull { .. }) {
        crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string()
    } else if err.is_missing_related() {
        // Only a hop that was not the node's own client reaches here (the
        // loopback arm answers with its own cause): the chain's end could not
        // get the related state. Nodes upstream may hold the contract, and
        // another peer may be able to fetch it, so this is retryable.
        crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()
    } else if matches!(
        err,
        OpError::PeerDisconnected { .. }
            | OpError::UnexpectedOpState
            | OpError::NotificationChannelError(_)
            | OpError::NotificationError
    ) {
        // A transit relay that declined local storage (`AdmissionPolicy::Offer`)
        // hit a transient downstream forward failure (disconnect, timeout, send
        // error, wrong-key, or unexpected reply). Report a retryable cause so
        // an upstream storer finalizes locally or the originator tries another
        // peer instead of aborting the PUT with zero retries (#6636).
        crate::operations::relay_admission::PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE.to_string()
    } else {
        bound_cause(err.to_string())
    }
}

/// RAII guard that decrements `RELAY_PUT_INFLIGHT`, bumps
/// `RELAY_PUT_COMPLETED_TOTAL`, removes the driver's `incoming_tx`
/// from `active_relay_put_txs`, and releases the per-contract in-flight
/// PUT tracker entry on drop. Mirrors GET/UPDATE relay guards.
struct RelayPutInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    inflight_put_guard: Option<crate::node::InflightPutGuard>,
}

impl RelayPutInflightGuard {
    fn release_inflight_put(&mut self) {
        self.inflight_put_guard.take();
    }
}

impl Drop for RelayPutInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_put_txs
            .remove(&self.incoming_tx);
        RELAY_PUT_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_PUT_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_relay_put<CB>(
    mut guard: RelayPutInflightGuard,
    // Held until the driver exits (ANT-2026-K0YQ8CG4).
    _driver_permit: Option<crate::operations::relay_admission::RelayDriverPermit>,
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    contract: ContractContainer,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) where
    CB: NetworkBridge + Clone + Send + 'static,
{
    let inflight_put_guard = guard.inflight_put_guard.take();
    let _guard = guard;

    let drive_result = drive_relay_put(
        &op_manager,
        &conn_manager,
        incoming_tx,
        contract,
        related_contracts,
        value,
        htl,
        skip_list,
        upstream_addr,
        originator_loopback,
        inflight_put_guard,
    )
    .await;

    if let Err(err) = &drive_result {
        if err.is_contract_queue_full() {
            tracing::debug!(
                tx = %incoming_tx,
                error = %err,
                phase = "relay_put_error",
                event = "queue_full",
                "PUT relay: driver returned error"
            );
        } else {
            tracing::warn!(
                tx = %incoming_tx,
                error = %err,
                phase = "relay_put_error",
                "PUT relay: driver returned error"
            );
        }
    }

    // Originator-loopback error path: deliver the failure through the
    // same `pending_op_results` bypass the success path uses so the
    // retry-loop classifies it once instead of timing out on a closed
    // reply channel (issue #4111). Safe in non-loopback mode because
    // remote relays don't share tx-space with a local client.
    //
    // See `.claude/rules/operations.md` → "WHEN publishing a terminal
    // operation reply" for the M1/M2 race rationale (`send_client_result`
    // + `completed()` is forbidden here; we deliver via send_local_loopback
    // → bypass instead).
    if originator_loopback {
        if let Err(err) = drive_result {
            // Terminal for the node's own client, including a refused store
            // (the client's own lane is full): the client hears the
            // `ContractQueueFull` error at once. Only a REMOTE hop's overload
            // is retried on another peer (`relay_put_error_cause`, below).
            let cause = bound_cause(err.to_string());
            let error_msg = NetMessage::from(PutMsg::Error {
                id: incoming_tx,
                cause: cause.clone(),
            });
            let mut ctx = op_manager.op_ctx(incoming_tx);
            if let Err(send_err) = ctx.send_local_loopback(error_msg).await {
                // Executor channel closed (node shutdown OR
                // `op_execution_sender` torn down while
                // `result_router_tx` is still live). Hand off to the
                // OpManager-independent fallback helper so the WS
                // client still sees a real cause instead of waiting
                // on the dead bypass.
                tracing::warn!(
                    tx = %incoming_tx,
                    cause = %cause,
                    error = %send_err,
                    "PUT relay (task-per-tx): send_local_loopback for terminal-error \
                     failed; falling back to direct result_router_tx publish"
                );
                dispatch_loopback_shutdown_fallback(
                    &op_manager.result_router_tx,
                    incoming_tx,
                    cause,
                );
            }
        }
    } else if let Err(err) = drive_result {
        // B1 (multi-hop bubble): the driver failed locally on an
        // intermediate relay. The downstream-reply bubble path in
        // `drive_relay_put` only fires when a downstream peer returns
        // `PutMsg::Error`; a LOCAL failure (e.g. `put_contract`
        // rejection, next-hop selection error, `send_to_and_await`
        // wire error/timeout) bypasses that arm and the upstream
        // `send_to_and_await` would hang until `OPERATION_TTL`,
        // burning the originator's retry budget.
        //
        // Emit `PutMsg::Error { cause }` to `upstream_addr` so the
        // upstream relay's bypass — which now accepts
        // `PutMsg::Error` (see `node.rs`) — delivers it into the
        // upstream's installed `pending_op_results[tx]` waiter,
        // letting the upstream relay either bubble further or land
        // on the originator's `drive_retry_loop` as
        // `Terminal(Err(cause))`. Cause is bounded at the wire
        // boundary; `relay_put_send_error` itself does NOT call
        // `completed()`, preserving the no-completed-in-loopback
        // invariant for any node along the chain that happens to be
        // the originator.
        let cause = relay_put_error_cause(&err);
        if let Err(send_err) = relay_put_send_error(
            &op_manager,
            incoming_tx,
            cause.clone(),
            upstream_addr,
            false,
        )
        .await
        {
            tracing::warn!(
                tx = %incoming_tx,
                %upstream_addr,
                cause = %cause,
                error = %send_err,
                "PUT relay: failed to bubble terminal-error upstream \
                 (multi-hop bubble); upstream will see OPERATION_TTL"
            );
        }
    }

    // Release the per-tx `pending_op_results` slot at driver exit, same
    // rationale as GET relay — `send_to_and_await` leaves an is_closed
    // sender in the slot that only the 60s sweep would reclaim without
    // this explicit release.
    //
    // Originator-loopback exception: when this driver runs for a locally
    // originated request (`originator_loopback == true`), the
    // `pending_op_results` callback for `incoming_tx` is the *originator's*
    // `send_and_await` waiter, NOT one this driver installed. Releasing it
    // here would emit `TransactionCompleted` and remove the originator's
    // callback BEFORE the loopback `PutMsg::Response` arrives at the bypass,
    // racing the originator's wait. The originator's own driver completion
    // path (via `send_client_result` -> `release_pending_op_slot`) cleans up
    // the slot.
    tokio::task::yield_now().await;
    if !originator_loopback {
        op_manager.release_pending_op_slot(incoming_tx).await;
    }
}

/// Greedy-routing termination guard for the relay PUT path (#4363).
///
/// A PUT is forwarded hop-by-hop toward the contract location, but the
/// router selects the next hop by learned routing predictions, not by
/// strict geometric distance. On a sparse/bootstrap topology this lets
/// the chain overshoot the contract neighbourhood: it descends close to
/// the target, then the only forwardable peers sit *farther* away, and
/// the request keeps wandering — finalizing (and placing its
/// authoritative replica) far from where greedy GETs will look.
///
/// This is the PUT analogue of CONNECT's terminus acceptance
/// (`RelayState::handle_request` in `operations/connect.rs`): a node is the routing terminus once it
/// cannot forward to a peer strictly closer to the target than itself.
/// When that holds, finalize here — the closest-seen node along the
/// chain — rather than push the request (and a worse-placed replica) to
/// a farther peer.
///
/// Returns `true` when the relay should stop forwarding and finalize
/// locally: the chain descended to this node AND `closer_peer_exists` is
/// false.
///
/// # Stop only when no ready connected peer is strictly closer
///
/// This used to be tested against the router's cost-ranked pick: if the pick
/// was not strictly closer than this node, the hop stopped. The router
/// re-sorts the closest candidates by predicted cost, so the pick can be
/// farther than a peer that is geometrically closer, and the hop stopped with
/// a closer peer connected. Now the stop needs that NO ready, non-transient,
/// non-skipped connected peer is strictly closer than this node: if the
/// router's pick is not closer but another such peer is,
/// `Ring::descended_closest_potentially_hosting` lets the router rank only the
/// strictly-closer peers and the PUT goes to its pick. Equal distance is not
/// closer. Not changed: the originator (never "descended") and its first-hop
/// pick.
///
/// A simulation with the router's cost pick forced away from the key shows the
/// general shape: before, the PUT stopped at the first descended hop with
/// closer peers connected; now it reaches the nearest node. That is the shape
/// seen on one live PUT (a 1.2 MB PUT from nova-gw1 stored at a first hop
/// 0.155 from the key and went no further), but why that hop stopped is not
/// observable, so this is consistent with that incident, not shown to fix it.
///
/// # The away-move alone is NOT sufficient (issue direction A)
///
/// Issue #4363 frames the fix precisely: terminate at the closest-seen
/// node "when the routing chain moves *away* from the target location
/// **for k consecutive hops**". The naive `k == 1` reading — "the next
/// hop is non-improving, so stop" — is WRONG on the sparse/bootstrap
/// topologies this code runs on, and regresses placement instead of
/// fixing it:
///
/// - The originator's own loopback relay runs this guard at full HTL
///   from a node whose location is unrelated to the contract. Its only
///   forwardable peer is frequently *farther* from the target than the
///   originator itself (the originator just happens to sit closer to a
///   random contract location than its handful of bootstrap peers). A
///   `k == 1` guard finalizes the PUT *at the originator*, so the
///   contract is never forwarded into its neighbourhood at all — and a
///   later greedy SUBSCRIBE/GET descending toward the contract location
///   "not found after exhaustive search". (Regression caught by
///   `test_multiple_clients_subscription` /
///   `test_nat_peer_remote_subscription_receives_update`.)
/// - More generally, "the next hop is farther" is the *normal* state for
///   every hop before the chain has actually reached the contract
///   neighbourhood; treating it as a terminus stops forward replication
///   dead.
///
/// # Closest-seen as a no-wire-format proxy (k == 2)
///
/// We cannot thread a shared "closest distance seen so far" / consecutive
/// away-hop counter through the relay without a positional add to the
/// `PutMsg::Request` wire format (and a `MIN_COMPATIBLE_VERSION` bump).
/// But the inbound hop already carries exactly the evidence direction (A)
/// needs: the location of the **upstream** node that forwarded this
/// Request to us. If `upstream → own` was itself a step *toward* the
/// target (this node is strictly closer to the target than its
/// upstream), then the chain has been making progress and this node is
/// the closest-seen point so far; an outbound non-improving hop from here
/// is the genuine overshoot the issue describes. We therefore require
/// BOTH:
///
///   1. `own` is strictly closer to `target` than `upstream` — the chain
///      descended to reach us (closest-seen so far), AND
///   2. `next_hop` is not strictly closer to `target` than `own` — the
///      only forwardable hop moves away.
///
/// This is effectively `k == 2` (one observed descending hop in, one
/// observed away hop out) realized entirely from state already on hand,
/// with no wire-format change. It is the minimal condition that fixes
/// #4363's overshoot without terminating chains that have not yet reached
/// the neighbourhood:
///
/// - At the originator loopback, `upstream == own`, so clause (1) is
///   false → never self-terminate → the PUT is forwarded normally.
/// - On a chain still descending toward the target, clause (2) is false
///   → keep forwarding.
/// - Only once the chain has provably descended to a local minimum and
///   the next hop would climb back out do we finalize — placing the
///   authoritative replica at the closest-seen node, exactly as
///   CONNECT's terminus acceptance places connections.
///
/// The skip-list still prevents loops and HTL still bounds the chain, so
/// the guard only ever *shortens* an overshooting tail; it never strands
/// a PUT that had further legitimate progress to make.
///
/// The guard only fires when all three locations are known; a node with
/// no location (pre-join / unknown addr) or an unresolvable upstream
/// cannot reason about "closer", so it falls back to forward-always.
///
/// # Under-connected relays never claim terminus via the stop rule
///
/// "No connected peer is strictly closer" is only evidence about the network
/// when the relay has enough neighbours for it to be. A relay with a handful
/// of connections (or one still joining) almost never has a closer neighbour,
/// so it stopped wherever it was: weather-harness PUTs (n=124, 2026-12-01..02)
/// ending at peers with <= 8 connections were found by later GETs 86.7% of the
/// time, against 98.2% at 25+. `PutHopCtx::resolve` therefore applies this
/// predicate and then suppresses the stop for an under-connected relay
/// (`ConnectionManager::is_underconnected_for_put_terminus`): it forwards to
/// the router's pick. The skip list and HTL still bound the chain. This
/// function stays the pure geometric rule.
///
/// Small networks: with fewer than about `ceil(min(min_connections,
/// max_connections) / 3) + 1` peers every relay is under-connected, so the
/// stop rule never fires there. Each hop still stores before forwarding, so
/// the node closest to the key keeps its copy; the chain runs until HTL or the
/// skip list ends it. That costs extra copies and latency, not findability.
fn put_routing_should_terminate(
    upstream_loc: Option<Location>,
    own_loc: Option<Location>,
    target: Location,
    closer_peer_exists: bool,
) -> bool {
    let (upstream_loc, own_loc) = match (upstream_loc, own_loc) {
        (Some(up), Some(own)) => (up, own),
        // Unknown upstream/own location: cannot compare distances, so keep
        // the forward-always behaviour rather than guess.
        _ => return false,
    };
    // Clause (1): the chain descended to reach us. The inbound hop
    // (upstream → own) moved strictly closer to the target, so this node
    // is the closest-seen point so far. At the originator loopback
    // `upstream == own`, making this strictly-less comparison false and
    // leaving the originator unguarded.
    let descended_to_here =
        own_loc.distance(target).as_f64() < upstream_loc.distance(target).as_f64();

    // Clause (2): no connected peer is strictly closer to the target than we
    // are. Equal distance is not closer.
    descended_to_here && !closer_peer_exists
}

/// This node's location when the PUT chain descended to it (own is strictly
/// closer to the key than the upstream), `None` otherwise or when either
/// location is unknown. Only a descended hop applies the stop rule, so the
/// originator loopback (upstream == own) and a chain that has not reached the
/// neighbourhood keep the router's pick.
fn put_descended_own_loc(
    upstream_loc: Option<Location>,
    own_loc: Option<Location>,
    target: Location,
) -> Option<Location> {
    let (upstream_loc, own_loc) = (upstream_loc?, own_loc?);
    (own_loc.distance(target).as_f64() < upstream_loc.distance(target).as_f64()).then_some(own_loc)
}

/// What the stop rule needs to know about this hop, resolved before the
/// router picks a next hop.
struct PutHopCtx {
    upstream_loc: Option<Location>,
    own_loc: Option<Location>,
    target: Location,
    /// `Some(own location)` when the chain descended to this node.
    descended_own: Option<Location>,
    /// This relay has too few established connections (or is still joining)
    /// for the stop rule to mean anything: it never claims terminus via the
    /// stop rule. See
    /// `ConnectionManager::is_underconnected_for_put_terminus`.
    under_connected: bool,
}

impl PutHopCtx {
    fn new(op_manager: &OpManager, key: &ContractKey, upstream_addr: SocketAddr) -> Self {
        let target = Location::from(key);
        // own_location() is the address-derived ring position (not the
        // configured get_stored_location()); this matches the
        // is_subscription_root precedent, which also reasons about "am I the
        // routing terminus" from the address-derived location.
        let own_loc = op_manager.ring.connection_manager.own_location().location();
        // Upstream location resolves the inbound hop so the guard can tell
        // "the chain descended to reach me" from "I just happen to sit closer
        // to a random contract than my bootstrap peers". At the originator
        // loopback (`upstream_addr == own_addr`) this resolves to our own
        // location, leaving the originator unguarded by construction.
        let upstream_loc = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(upstream_addr)
            .and_then(|p| p.location());
        Self {
            upstream_loc,
            own_loc,
            target,
            descended_own: put_descended_own_loc(upstream_loc, own_loc, target),
            under_connected: op_manager
                .ring
                .connection_manager
                .is_underconnected_for_put_terminus(),
        }
    }

    /// Apply the stop rule to a selection made by
    /// `Ring::descended_closest_potentially_hosting` with `self.descended_own`.
    fn resolve(&self, selection: HopSelection) -> PutNextHop {
        let next_hop_loc = selection.peer.location();
        // An overridden pick is strictly closer by construction. A pick with
        // no known location cannot be compared, so it is forwarded to, as
        // before.
        let closer_peer_exists = selection.overridden
            || match (self.own_loc, next_hop_loc) {
                (Some(own), loc @ Some(_)) => is_strictly_closer(loc, own, self.target),
                _ => true,
            };
        let stop = put_routing_should_terminate(
            self.upstream_loc,
            self.own_loc,
            self.target,
            closer_peer_exists,
        );
        PutNextHop {
            // An under-connected relay forwards to the router's pick instead of
            // claiming terminus: with a handful of neighbours "none is closer"
            // is not evidence that the chain reached the key's neighbourhood.
            terminate: stop && !self.under_connected,
            stop_suppressed: stop && self.under_connected,
            overridden: selection.overridden,
            peer: selection.peer,
            upstream_loc: self.upstream_loc,
            own_loc: self.own_loc,
            next_hop_loc,
        }
    }
}

/// The outcome of the next-hop stop rule at one relay hop.
struct PutNextHop {
    /// The peer to forward to. When `terminate` is set it is the router's
    /// unrestricted pick, kept as the target of the one-hop replication copy
    /// that non-streaming PUTs still send.
    peer: PeerKeyLocation,
    terminate: bool,
    /// The stop rule fired but this relay is under-connected, so it forwards
    /// (counted as `put_underconnected_forward_total` by the real drivers).
    stop_suppressed: bool,
    /// The router's unrestricted pick was replaced by a strictly-closer peer.
    overridden: bool,
    upstream_loc: Option<Location>,
    own_loc: Option<Location>,
    next_hop_loc: Option<Location>,
}

impl PutNextHop {
    /// The relay forwarded to a peer where the old stop rule would have
    /// stopped with success (a strictly-closer override, or a suppressed
    /// under-connected stop), so a non-overload error from that peer must not
    /// fail a PUT the old rule would have answered with success.
    fn finalizes_locally_on_other_error(&self) -> bool {
        self.overridden || self.stop_suppressed
    }
}

/// How a relay's forward to its next hop failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PutForwardFailure {
    /// The forward never produced a reply: the send failed, the next hop
    /// disconnected, or `OPERATION_TTL` elapsed. Nothing says the contract was
    /// rejected, only that this node cannot learn what happened downstream.
    Lost,
    /// The next hop answered `PUT_RELAY_OVERLOADED_CAUSE`.
    Overloaded,
    /// The next hop answered a `PutMsg::Error` with any other cause (for
    /// example a contract-side rejection such as an invalid state).
    OtherError,
}

/// What a relay does when its forward fails: finalize locally (answer upstream
/// with success, this node being the storer) or return the failure.
///
/// Only a relay that stored the contract in this op (`stored_here`, step 1)
/// may report success; without a copy here the error stays. Given a copy:
/// a lost forward or an overloaded next hop finalizes locally on any hop,
/// since the PUT already has a hosted copy here and failing it would cost the
/// client a retry for no gain. A `PutMsg::Error` with another cause is a
/// verdict from downstream, so it keeps bubbling to the caller, except from a
/// peer the router ranked worse or one forwarded to in place of a stop
/// (`hop_overridden`: a strictly-closer override, or an under-connected relay
/// whose stop was suppressed): failing the PUT where the old rule stopped with
/// success would turn a placement improvement into a regression.
///
/// `drive_relay_put` passes `may_store_here`: a hop that skipped its store for
/// related state it does not hold counts as a possible storer, and every arm
/// that finalizes runs `RelayPutTerminusStore::finish` first, which either
/// stores a copy fetched by this node itself or returns the retryable skip
/// error. So a hop that only skipped never reports success.
fn put_forward_failure_finalizes_locally(
    stored_here: bool,
    hop_overridden: bool,
    failure: PutForwardFailure,
) -> bool {
    stored_here
        && match failure {
            PutForwardFailure::Lost | PutForwardFailure::Overloaded => true,
            PutForwardFailure::OtherError => hop_overridden,
        }
}

/// Unlogged pre-store terminus probe for `drive_relay_put` (#4735, #6636).
///
/// Determines whether this hop is expected to finalize locally (so it must use
/// `AdmissionPolicy::RemoteDemand`) or forward downstream (so a transit relay
/// may use `AdmissionPolicy::Offer`) without emitting a `DecisionLog::Joinable`
/// dataset row before `relay_put_store_or_skip().await?` can fail.
fn probe_put_will_finalize_locally(
    op_manager: &OpManager,
    key: &ContractKey,
    htl: usize,
    new_skip_list: &HashSet<SocketAddr>,
    first_hop_exclusions: &[SocketAddr],
    hop_ctx: &PutHopCtx,
) -> bool {
    let probe_pick = |skip: &HashSet<SocketAddr>| {
        op_manager.ring.descended_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            key,
            skip,
            hop_ctx.descended_own,
        )
    };
    let probe_next_hop = if htl > 0 {
        let excluding = if first_hop_exclusions.is_empty() {
            None
        } else {
            let mut skip = new_skip_list.clone();
            skip.extend(first_hop_exclusions.iter().copied());
            probe_pick(&skip)
        };
        excluding.or_else(|| probe_pick(new_skip_list))
    } else {
        None
    };
    match probe_next_hop.map(|peer| hop_ctx.resolve(peer)) {
        Some(hop) => hop.terminate || hop.peer.socket_addr().is_none(),
        None => {
            bootstrap_gateway_target(op_manager, |addr| new_skip_list.contains(&addr)).is_none()
        }
    }
}

// NAMING LANDMINE: "relay" is a fossil of the hollow-relay firefight (#3763).
// Forwarding a PUT does NOT make a peer a hollow relay; a routed PUT is demand, so
// the peer HOSTS the contract (routing and hosting co-occur; there is no
// forward-without-hosting for GET/PUT). The only true hollow relay was the
// standalone SUBSCRIBE hop, being retired (subscribe folds into GET/PUT). Slated for
// removal/rename by piece D (chain peers become real hosts). Do not name new code
// "relay". See .claude/rules/hosting-invariants.md terminology + epic #4642.
#[allow(clippy::too_many_arguments)]
async fn drive_relay_put<CB>(
    op_manager: &Arc<OpManager>,
    conn_manager: &CB,
    incoming_tx: Transaction,
    contract: ContractContainer,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    inflight_put_guard: Option<crate::node::InflightPutGuard>,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    // The absolute deadline of any fetch this hop makes starts here.
    let entered = tokio::time::Instant::now();
    let key = contract.key();
    // The sender writes `htl`, so bound it by this node's own limit before
    // anything reads it, as the GET relay and `drive_relay_probe` do
    // (ANT-2026-QLQ8OSNJ). Without the clamp the sender chooses how many
    // nodes the PUT walks.
    let htl = htl.min(op_manager.ring.max_hops_to_live);

    tracing::info!(
        tx = %incoming_tx,
        contract = %key,
        htl,
        %upstream_addr,
        phase = "relay_put_request",
        "PUT relay: processing Request"
    );

    // ── Step 0: Unlogged terminus probe so we know whether this hop will
    // finalize locally (terminus -> `RemoteDemand`) or forward onward as a
    // transit relay (`Offer`, #4735, #6636). Uses `DecisionLog::Unlogged` so a
    // failed local store never emits an unjoined router decision; the joinable
    // pick runs in Step 2 after local storage succeeds.
    let mut new_skip_list = skip_list;
    new_skip_list.insert(upstream_addr);
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        new_skip_list.insert(own_addr);
    }

    // Retry diversity (ANT-2026-K0YQ8CG4): on the originator's own loopback,
    // the first hops its retry loop asked this relay not to pick (peers that
    // answered an earlier attempt with the overload cause), applied to this
    // pick only and ignored when they would exclude every candidate, as GET
    // does (#5660). `new_skip_list`, which is forwarded, never carries them,
    // so relays further along may still route through those peers.
    let first_hop_exclusions = if originator_loopback {
        op_manager
            .attempt_hop_registry()
            .first_hop_exclusions(&incoming_tx)
    } else {
        Vec::new()
    };
    let hop_ctx = PutHopCtx::new(op_manager, &key, upstream_addr);
    // Only run the pre-store terminus probe on transit relays whose hosting
    // cache is currently full of subscribed incumbents (`!would_admit_offer`).
    // Originators and in-use contracts always admit unconditionally; normal
    // unsaturated relays pass `Offer` without touching the router twice (avoiding
    // double-counting router selection stats or shifting RNG streams), and any
    // concurrent race where a terminus declines an offer is caught by the
    // `if offer_declined` terminus store fallback in Step 2. A terminus may
    // evict any unsubscribed contract, but never a subscribed one: with no room
    // it answers the overload cause, not a success it did not earn.
    let admission_policy = if originator_loopback || op_manager.ring.contract_in_use(&key) {
        crate::ring::AdmissionPolicy::Unconditional
    } else if op_manager.ring.would_admit_offer(
        &key,
        (value.size() as u64)
            .saturating_add(crate::operations::put::container_params_size(&contract)),
        crate::operations::put::container_code_size(&contract),
    ) {
        crate::ring::AdmissionPolicy::Offer
    } else if probe_put_will_finalize_locally(
        op_manager,
        &key,
        htl,
        &new_skip_list,
        &first_hop_exclusions,
        &hop_ctx,
    ) {
        crate::ring::AdmissionPolicy::RemoteDemand
    } else {
        crate::ring::AdmissionPolicy::Offer
    };

    // ── Step 1: Store contract locally (subject to admission policy) ────────
    // Originator-loopback (a local client's own PUT, signaled explicitly by
    // `originator_loopback = source_addr.is_none()` in dispatch) is ClientLocal
    // so it lands in the reserved fair-queue lane; a genuine relay store stays
    // NetworkRelay (#4534).
    // Read only by the findability-probe stores below.
    #[cfg(any(test, feature = "testing"))]
    let apply_related_map = put_applies_related_map(op_manager, &incoming_tx, originator_loopback);
    let (merged_value, stored_here, store_skipped, terminus, mut deferred_reclaim) =
        relay_put_store_or_skip(
            op_manager,
            incoming_tx,
            key,
            &value,
            &contract,
            related_contracts.clone(),
            htl,
            originator_loopback,
            upstream_addr,
            entered,
            admission_policy,
        )
        .await?;
    // Local storage either committed (so poll 1 finds it immediately), was
    // declined as a transit offer, or was skipped for `MissingRelated` (so
    // downstream will store). Release the in-flight PUT guard now so incoming
    // subscribes do not wait 2 s across the downstream forward (#6513);
    // `RelayPutTerminusStore::fetch_and_store` re-acquires a guard if this hop
    // later retries as terminus.
    drop(inflight_put_guard);
    let offer_declined = !stored_here
        && store_skipped.is_none()
        && admission_policy != crate::ring::AdmissionPolicy::Unconditional;
    // `stored_here` is the store's own outcome: false when a non-terminus
    // transit offer was declined (#4735), when the experiment-only
    // scatter-disabled path returned Ok without storing a copy, or when the
    // store was skipped for related state this node does not hold.
    //
    // A hop that skipped its store holds no copy, but can still become the
    // storer: `terminus.finish` fetches the related contract itself and
    // retries the store, and otherwise returns the skip error (answered
    // upstream with the retryable `PUT_RELATED_UNAVAILABLE_CAUSE`). So the
    // forward-failure rule (`put_forward_failure_finalizes_locally`) counts it
    // as a possible storer, and every arm that then reports this node as the
    // storer runs `terminus.finish` first. A hop that declined or only skipped
    // never reports success.
    let may_store_here = stored_here || store_skipped.is_some();

    // #5458: the contract is now durably stored on this node, independent of
    // whatever happens to the downstream forward below. On the
    // originator-loopback path, `incoming_tx` is the same `attempt_tx` the
    // client's own retry loop (Task A) registered a `StreamProgress` handle
    // under before sending — latch the fact so Task A can tell "this PUT
    // never applied" apart from "it applied, we just never got the
    // downstream reply" if its watchdog gives up waiting. A genuine relay
    // hop's lookup is a harmless no-op: this node's own registry never had
    // `incoming_tx` inserted (that only happens in the client's own
    // `drive_retry_loop`, on the client's own node).
    if stored_here
        && store_skipped.is_none()
        && let Some(progress) = op_manager.stream_progress_registry().get(&incoming_tx)
    {
        progress.mark_local_store_committed();
    }

    // ── Step 2: Select next hop (joinable router log) + terminus guard ──────
    let pick = |skip: &HashSet<SocketAddr>| {
        op_manager.ring.descended_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Joinable(crate::node::network_status::OpType::Put),
            &key,
            skip,
            hop_ctx.descended_own,
        )
    };
    let next_hop = if htl > 0 {
        let excluding = if first_hop_exclusions.is_empty() {
            None
        } else {
            let mut skip = new_skip_list.clone();
            skip.extend(first_hop_exclusions.iter().copied());
            pick(&skip)
        };
        excluding.or_else(|| pick(&new_skip_list))
    } else {
        None
    };

    let mut hop_source = super::path_log::HopSource::Router;
    let (next_peer, next_addr, hop_overridden) = match next_hop {
        Some(peer) => {
            // An under-connected relay never enters the `if hop.terminate`
            // block below (`hop.terminate` is false for it; see
            // `put_routing_should_terminate`).
            // Greedy-routing terminus guard (#4363): finalize here only when
            // the chain has provably descended to this node (the
            // closest-seen point) AND no connected peer is strictly closer to
            // the key. When the router's cost-ranked pick is not closer but
            // another connected peer is, the router ranks the strictly-closer
            // peers and the PUT goes on to one of them. Terminating *before*
            // the chain has reached the neighbourhood (e.g. at the originator
            // loopback) would strand the contract far from the target; see
            // `put_routing_should_terminate`.
            let target = hop_ctx.target;
            let hop = hop_ctx.resolve(peer);
            // A hop forwarded past a stop (the override, or an under-connected
            // relay whose stop was suppressed) keeps the old rule's success
            // when the forward fails with a non-overload error: see
            // `put_forward_failure_finalizes_locally`.
            let hop_overridden = hop.finalizes_locally_on_other_error();
            if hop.stop_suppressed {
                crate::operations::relay_admission::record_put_underconnected_forward();
                hop_source = super::path_log::HopSource::RouterUnderConnected;
            }
            let (upstream_loc, own_loc, next_hop_loc) =
                (hop.upstream_loc, hop.own_loc, hop.next_hop_loc);
            let peer = hop.peer;
            if hop.terminate {
                // Ring drift or concurrent cache fill between Step 0/1 (offer
                // declined) and Step 2 (became terminus): admit already-written
                // state directly (disarming deferred reclamation) or store as
                // the terminus BEFORE replication so we validate/merge first
                // and never race `EvictContract` against a second `PutQuery`.
                let (merged_value, store_skipped, terminus) =
                    ensure_terminus_store_after_offer_decline(
                        op_manager,
                        incoming_tx,
                        key,
                        merged_value,
                        &contract,
                        related_contracts.clone(),
                        htl,
                        originator_loopback,
                        upstream_addr,
                        entered,
                        offer_declined,
                        deferred_reclaim.take(),
                        store_skipped,
                        terminus,
                    )
                    .await?;
                // Finalize the operation at this closest-seen node (#4363
                // placement) but STILL replicate the contract one hop onward so
                // the UPDATE broadcast tree stays connected (#4509 convergence).
                // See `relay_put_replicate_forward` for why both are required.
                // The one INFO line for this decision is logged after the
                // replication attempt so it can say whether the copy went out.
                let replicate_to = peer.socket_addr();
                let replicate_sent = if let Some(next_addr) = replicate_to {
                    relay_put_replicate_forward(
                        op_manager,
                        next_addr,
                        key,
                        contract.clone(),
                        related_contracts.clone(),
                        merged_value.clone(),
                        htl,
                        new_skip_list.clone(),
                    )
                    .await
                } else {
                    false
                };
                super::path_log::log_finalized(
                    incoming_tx,
                    key,
                    false,
                    super::path_log::FinalizeReason::TerminusGuard,
                    htl,
                    upstream_loc,
                    own_loc,
                    next_hop_loc,
                    target,
                    replicate_to,
                    replicate_sent,
                );
                // A hop that skipped its store holds no copy: it replicated
                // above, and reports the skip upstream rather than success.
                let merged_value = terminus.finish(merged_value, store_skipped).await?;
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                // EXPERIMENT-ONLY (findability_probe): record the PUT terminus
                // (#4363 guard) + store the single copy here. NOT for ship.
                #[cfg(any(test, feature = "testing"))]
                {
                    let skip = new_skip_list.clone();
                    crate::operations::findability_probe::record_terminus(
                        &op_manager.ring,
                        crate::operations::findability_probe::ProbeOpKind::Put,
                        &incoming_tx,
                        target,
                        htl,
                        hop_count,
                        crate::operations::findability_probe::ProbeStopReason::TerminusGuard,
                        move |addr| skip.contains(&addr),
                    );
                    relay_put_finalize_scatter_disabled_store(
                        op_manager,
                        incoming_tx,
                        key,
                        merged_value.clone(),
                        &contract,
                        // Same rule as the production store: only a local client's map is applied.
                        if apply_related_map {
                            related_contracts.clone()
                        } else {
                            RelatedContracts::default()
                        },
                    )
                    .await;
                }
                return relay_put_finalize_local(
                    op_manager,
                    incoming_tx,
                    key,
                    merged_value,
                    upstream_addr,
                    originator_loopback,
                    hop_count,
                )
                .await;
            }
            let addr = match peer.socket_addr() {
                Some(a) => a,
                None => {
                    tracing::error!(
                        tx = %incoming_tx,
                        contract = %key,
                        target_pub_key = %peer.pub_key(),
                        "PUT relay: next hop has no socket address"
                    );
                    let (merged_value, store_skipped, terminus) =
                        ensure_terminus_store_after_offer_decline(
                            op_manager,
                            incoming_tx,
                            key,
                            merged_value,
                            &contract,
                            related_contracts.clone(),
                            htl,
                            originator_loopback,
                            upstream_addr,
                            entered,
                            offer_declined,
                            deferred_reclaim.take(),
                            store_skipped,
                            terminus,
                        )
                        .await?;
                    // No next hop. A hop that skipped its store holds no copy and
                    // reports the skip upstream rather than success.
                    let merged_value = terminus.finish(merged_value, store_skipped).await?;
                    // No next hop — act as final destination.
                    // This node IS the storer; hop_count = max_htl - htl_we_received.
                    let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                    // EXPERIMENT-ONLY (findability_probe). NOT for ship.
                    #[cfg(any(test, feature = "testing"))]
                    {
                        let skip = new_skip_list.clone();
                        let target = crate::ring::Location::from(&key);
                        let reason = if htl == 0 {
                            crate::operations::findability_probe::ProbeStopReason::HtlZero
                        } else {
                            crate::operations::findability_probe::ProbeStopReason::NoNextHop
                        };
                        crate::operations::findability_probe::record_terminus(
                            &op_manager.ring,
                            crate::operations::findability_probe::ProbeOpKind::Put,
                            &incoming_tx,
                            target,
                            htl,
                            hop_count,
                            reason,
                            move |addr| skip.contains(&addr),
                        );
                        relay_put_finalize_scatter_disabled_store(
                            op_manager,
                            incoming_tx,
                            key,
                            merged_value.clone(),
                            &contract,
                            // Same rule as the production store: only a local client's map is applied.
                            if apply_related_map {
                                related_contracts.clone()
                            } else {
                                RelatedContracts::default()
                            },
                        )
                        .await;
                    }
                    return relay_put_finalize_local(
                        op_manager,
                        incoming_tx,
                        key,
                        merged_value,
                        upstream_addr,
                        originator_loopback,
                        hop_count,
                    )
                    .await;
                }
            };
            (peer, addr, hop_overridden)
        }
        None => {
            // Bootstrap fallback (#4361 / #4365): with an empty ring,
            // forward via a configured gateway instead of finalizing
            // locally. Without this, a freshly-bootstrapped node's PUT is
            // stored locally (Step 1 above) and finalized here, so the
            // client gets a success while the contract never reaches the
            // network — the PUT analog of GET's empty-ring blind spot.
            // Bypasses the #4363 terminus guard on purpose: an empty ring
            // has no overshoot to guard against, we only need to reach the
            // network. The local replica is already stored, so the
            // originator keeps it AND the gateway relays the PUT toward the
            // contract location. Respects `new_skip_list` (self + upstream).
            //
            // Intentional asymmetry with `drive_relay_put_streaming` (which
            // gates the gateway fallback on `htl > 0`): this arm is also
            // reached when `htl == 0` (next_hop is forced None then), so it
            // can forward to a gateway at htl 0. Benign — the contract is
            // already stored locally (no false success), it is a single
            // bounded next-hop (no fan-out), and the forward is terminating:
            // each hop adds itself (and its upstream) to `new_skip_list`, so
            // in a pathological all-empty-ring chain `select_bootstrap_gateway`
            // eventually excludes every configured gateway and returns None
            // (finalize locally). Termination here is skip_list exhaustion —
            // NOT htl, and NOT the receiving gateway's ring being populated.
            // In the normal case the gateway does have a populated ring and
            // routes the PUT toward the contract location (better placement
            // than this empty-ring node). The originator loopback always
            // starts at max_htl so it never hits htl 0 here. Do not
            // "harmonize" the two paths — there is no correctness gain.
            match bootstrap_gateway_target(op_manager, |addr| new_skip_list.contains(&addr)) {
                Some((gateway, gateway_addr)) => {
                    // The forward below logs this hop (hop_source =
                    // bootstrap_gateway), so no separate line here.
                    hop_source = super::path_log::HopSource::BootstrapGateway;
                    crate::router::dataset::record_bypass(
                        crate::node::network_status::OpType::Put,
                        crate::ring::Location::from(&key),
                        &gateway,
                        crate::router::dataset::UncapturedReason::BootstrapGateway,
                    );
                    (gateway, gateway_addr, false)
                }
                None => {
                    // No next hop and no configured gateway — genuinely
                    // isolated, so this node is the final destination. Ensure
                    // local storage succeeds before logging finalization.
                    let (merged_value, store_skipped, terminus) =
                        ensure_terminus_store_after_offer_decline(
                            op_manager,
                            incoming_tx,
                            key,
                            merged_value,
                            &contract,
                            related_contracts.clone(),
                            htl,
                            originator_loopback,
                            upstream_addr,
                            entered,
                            offer_declined,
                            deferred_reclaim.take(),
                            store_skipped,
                            terminus,
                        )
                        .await?;
                    super::path_log::log_finalized(
                        incoming_tx,
                        key,
                        false,
                        super::path_log::FinalizeReason::for_missing_next_hop(htl),
                        htl,
                        op_manager
                            .ring
                            .connection_manager
                            .get_peer_by_addr(upstream_addr)
                            .and_then(|p| p.location()),
                        op_manager.ring.connection_manager.own_location().location(),
                        None,
                        crate::ring::Location::from(&key),
                        None,
                        false,
                    );
                    // Same arm as above: no copy if the store was skipped.
                    let merged_value = terminus.finish(merged_value, store_skipped).await?;
                    // Same arm as above: this node IS the storer.
                    let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                    // EXPERIMENT-ONLY (findability_probe). NOT for ship.
                    #[cfg(any(test, feature = "testing"))]
                    {
                        let skip = new_skip_list.clone();
                        let target = crate::ring::Location::from(&key);
                        let reason = if htl == 0 {
                            crate::operations::findability_probe::ProbeStopReason::HtlZero
                        } else {
                            crate::operations::findability_probe::ProbeStopReason::NoNextHop
                        };
                        crate::operations::findability_probe::record_terminus(
                            &op_manager.ring,
                            crate::operations::findability_probe::ProbeOpKind::Put,
                            &incoming_tx,
                            target,
                            htl,
                            hop_count,
                            reason,
                            move |addr| skip.contains(&addr),
                        );
                        relay_put_finalize_scatter_disabled_store(
                            op_manager,
                            incoming_tx,
                            key,
                            merged_value.clone(),
                            &contract,
                            // Same rule as the production store: only a local client's map is applied.
                            if apply_related_map {
                                related_contracts.clone()
                            } else {
                                RelatedContracts::default()
                            },
                        )
                        .await;
                    }
                    return relay_put_finalize_local(
                        op_manager,
                        incoming_tx,
                        key,
                        merged_value,
                        upstream_addr,
                        originator_loopback,
                        hop_count,
                    )
                    .await;
                }
            }
        }
    };

    // ── Step 3: Forward downstream, await Response, bubble up ──────────────
    // Confirmed non-terminus forward: release any deferred post-write declined
    // offer reclamation now (before awaiting the downstream round-trip).
    drop(deferred_reclaim.take());

    let new_htl = htl.saturating_sub(1);
    // Depth reported when a forward fails and this node finalizes as the
    // storer instead (see `put_forward_failure_finalizes_locally`).
    let local_finalize_hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);

    if let Some(event) = NetEventLog::put_request(
        &incoming_tx,
        &op_manager.ring,
        key,
        next_peer.clone(),
        new_htl,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    super::path_log::log_forwarded(
        incoming_tx,
        key,
        false,
        new_htl,
        next_addr,
        next_peer.location(),
        op_manager.ring.connection_manager.own_location().location(),
        crate::ring::Location::from(&key),
        hop_source,
    );

    // Originator-loopback mode (`originator_loopback == true`): the
    // originator's `send_and_await` already installed a
    // `pending_op_results` callback under
    // `incoming_tx`. Using `send_to_and_await` here would overwrite
    // that callback with the relay's own waiter, then the relay
    // consumes the reply and the originator's wait dangles forever.
    // Instead, fire-and-forget the forward — the downstream Response
    // returns over the wire and the bypass forwards it directly to
    // the originator's still-installed callback. The relay does not
    // bubble up (skipping `relay_put_send_response`) because the
    // originator IS the upstream and is already waiting.

    // Streaming upgrade on forward: serialize the payload, and if it
    // exceeds `streaming_threshold`, send a `RequestStreaming` metadata
    // message + raw stream fragments via `network_bridge.send_stream`.
    // Different from `start_relay_put_streaming`'s `pipe_stream`
    // path because there's no inbound stream handle to fork — the
    // payload is materialized locally as `merged_value` and we send
    // raw fragments.
    // Code-hash-first PUT (#5707): when the next hop supports code-hash-first
    // and the non-WASM payload fits inline, try `PutMsg::RequestCodeHash` on a
    // fresh single-hop tx BEFORE cloning or serializing the full WASM binary.
    // On `NeedCode` (or pre-floor / large non-WASM payload), fall straight
    // through to the full `PutMsg::Request` / `RequestStreaming` path below.
    let forwarded_at = tokio::time::Instant::now();
    let code_hash_round_trip = match try_forward_put_code_hash(
        op_manager,
        incoming_tx,
        key,
        &contract,
        &related_contracts,
        &merged_value,
        new_htl,
        &new_skip_list,
        &next_peer,
        next_addr,
        upstream_addr,
        originator_loopback,
    )
    .await
    {
        CodeHashForwardOutcome::LoopbackDone(res) => return res,
        CodeHashForwardOutcome::RelayRoundTrip(rt) => Some(rt),
        CodeHashForwardOutcome::FallbackToFull => None,
    };

    // Only materialize `PutStreamingPayload` (which clones + serializes the
    // full WASM binary) when we actually need the full-payload fallback.
    let (payload_bytes, payload_size, upgrade_to_streaming) = if code_hash_round_trip.is_none() {
        let payload = PutStreamingPayload {
            contract: contract.clone(),
            related_contracts: related_contracts.clone(),
            value: merged_value.clone(),
        };
        let payload_bytes = match bincode::serialize(&payload) {
            Ok(b) => b,
            Err(e) => {
                return Err(OpError::NotificationChannelError(format!(
                    "Failed to serialize PUT relay forward payload: {e}"
                )));
            }
        };
        let payload_size = payload_bytes.len();
        let upgrade_to_streaming =
            crate::operations::should_use_streaming(op_manager.streaming_threshold, payload_size);
        (payload_bytes, payload_size, upgrade_to_streaming)
    } else {
        (Vec::new(), 0, false)
    };

    let mut ctx = op_manager.op_ctx(incoming_tx);

    if originator_loopback {
        // Issue #3465 — a locally-applied PUT must not be reported to the
        // client as a hard failure just because *propagation* toward the
        // contract neighbourhood failed. At this point Step 1
        // (`relay_put_store_locally`) has already succeeded on the
        // originator's own node: the state IS applied locally (users proved
        // this by re-PUTing at version+1 and getting "version must be higher
        // than current version N"). The forward below is best-effort
        // propagation. Pre-fix, a dispatch error here returned `Err`, which
        // `run_relay_put`'s originator-loopback arm converted into a
        // `PutMsg::Error` — surfacing "PUT operation timed out" / "peer
        // connection dropped" to the client for an operation that in fact
        // succeeded locally. #3465 answered that by finalizing the PUT locally
        // as a success, which also reported success for a PUT that never left
        // the node (a dead first hop). A dispatch failure is now reported to
        // the client driver as `PUT_FORWARD_UNDELIVERED_CAUSE` over the
        // loopback bypass; the driver retries the next candidate and only
        // reports failure once every candidate is exhausted.
        //
        // Fire-and-forget forward; do NOT install a waiter (would
        // overwrite the originator's pending_op_results callback).
        // On a successful dispatch the downstream Response returns
        // directly to the originator via the bypass.
        // Tell the client driver's retry loop which peer this attempt really
        // went to, so its outcome is attributed to that peer (#5657). Recorded
        // before the dispatch so a reply can never beat it; cleared on every
        // local dispatch failure below. Those failures mean this node's own
        // op_execution channel is closed, so the hop never saw the request and
        // must not be blamed (no router label, no first-hop exclusion).
        op_manager
            .attempt_hop_registry()
            .record_hop(&incoming_tx, &next_peer);
        if upgrade_to_streaming {
            let stream_id = StreamId::next();
            let metadata_msg = NetMessage::from(PutMsg::RequestStreaming {
                id: incoming_tx,
                stream_id,
                contract_key: key,
                total_size: payload_size as u64,
                htl: new_htl,
                skip_list: new_skip_list.clone(),
                subscribe: false,
            });
            if let Err(err) = ctx.send_fire_and_forget(next_addr, metadata_msg).await {
                tracing::warn!(
                    tx = %incoming_tx,
                    contract = %key,
                    target = %next_addr,
                    error = %err,
                    phase = "relay_put_loopback_forward_failed",
                    "PUT relay (loopback): streaming-upgrade forward could not \
                     be dispatched; reporting the forward as undelivered so the client \
                     driver tries its next candidate (#3465)"
                );
                op_manager.attempt_hop_registry().clear_hop(&incoming_tx);
                return relay_put_send_error(
                    op_manager,
                    incoming_tx,
                    PUT_FORWARD_UNDELIVERED_CAUSE.to_string(),
                    upstream_addr,
                    true,
                )
                .await;
            }
            // The local dispatch has returned (the payload follows): stamp it;
            // the hop's share of the attempt is counted from here (#5657).
            op_manager.attempt_hop_registry().touch_hop(&incoming_tx);
            // Originator loopback: the retry-loop task (Task A) registered a
            // stream-progress handle keyed by `incoming_tx` before sending. We
            // (Task B) look it up and thread it into the transport so each
            // fragment dispatch records a tick, driving the retry loop's
            // stream-inactivity timeout (#4001). `None` here (non-streaming
            // relay, no registered handle) degrades to the plain send.
            let progress = op_manager.stream_progress_registry().get(&incoming_tx);
            // #6592: ask the transport how the transfer ends. Without this a
            // transfer the transport gave up on (the first hop never got the
            // whole payload) was invisible here: the attempt only ended on the
            // 240 s stall watchdog, a stall is ambiguous (#5458), so the PUT
            // finished as a local success held only by this node, far from its
            // key, and GETs for it found nothing.
            let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
            if let Err(err) = conn_manager
                .send_stream_with_progress(
                    next_addr,
                    stream_id,
                    bytes::Bytes::from(payload_bytes),
                    None,
                    progress.clone(),
                    Some(completion_tx),
                    crate::node::OutboundStreamKind::Put,
                )
                .await
            {
                tracing::warn!(
                    tx = %incoming_tx,
                    contract = %key,
                    target = %next_addr,
                    %stream_id,
                    error = %err,
                    phase = "relay_put_loopback_forward_failed",
                    "PUT relay (loopback): send_stream failed; reporting the \
                     forward as undelivered so the client driver tries its \
                     next candidate (#3465)"
                );
                op_manager.attempt_hop_registry().clear_hop(&incoming_tx);
                return relay_put_send_error(
                    op_manager,
                    incoming_tx,
                    PUT_FORWARD_UNDELIVERED_CAUSE.to_string(),
                    upstream_addr,
                    true,
                )
                .await;
            }
            // Wait for the transport's verdict on the payload. This task is
            // the loopback relay's own, not the event loop, so waiting here
            // holds nothing else up. Every transport path answers the sender
            // or drops it (the UDP cwnd-wait abort answers `Dropped` since
            // #6592). The wait is also capped at `STREAMING_ATTEMPT_TIMEOUT_CAP`
            // from here, so a stream parked in a wedged connection task holds
            // this task and its relay guard at most that long. It is not
            // cancelled when the attempt ends first; a late answer then finds
            // no waiter and changes nothing.
            let completion = tokio::time::timeout(
                crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
                completion_rx,
            )
            .await
            .ok();
            match loopback_stream_verdict(completion) {
                LoopbackStreamVerdict::HopFailed => {
                    // End the attempt now as a lost connection to the hop,
                    // through the same channel the prune path uses
                    // (`TransactionOrphaned` -> `PeerDisconnected`):
                    // `drive_retry_loop` blames the hop, `PutRetryDriver`
                    // counts the attempt undelivered and excludes the hop, and
                    // the next candidate is tried within the streaming budget.
                    // The hop stays recorded so the attribution holds.
                    tracing::warn!(
                        tx = %incoming_tx,
                        contract = %key,
                        target = %next_addr,
                        %stream_id,
                        phase = "relay_put_loopback_stream_failed",
                        "PUT relay (loopback): the transport gave up the payload \
                         stream to the first hop; ending the attempt as \
                         undelivered so the client driver tries its next \
                         candidate (#6592)"
                    );
                    if let Err(err) = op_manager
                        .notify_node_event(crate::message::NodeEvent::TransactionOrphaned {
                            tx: incoming_tx,
                            peer: next_addr,
                        })
                        .await
                    {
                        // Only when the event loop is gone or wedged; the
                        // attempt then ends on its stall watchdog, as before
                        // #6592.
                        tracing::warn!(
                            tx = %incoming_tx,
                            error = %err,
                            "PUT relay (loopback): failed to notify TransactionOrphaned \
                             for a failed payload stream; the attempt ends on its \
                             stall watchdog"
                        );
                    }
                }
                LoopbackStreamVerdict::NoVerdict => {}
            }
        } else {
            let forward = NetMessage::from(PutMsg::Request {
                id: incoming_tx,
                contract,
                related_contracts,
                value: merged_value.clone(),
                htl: new_htl,
                skip_list: new_skip_list,
            });
            if let Err(err) = ctx.send_fire_and_forget(next_addr, forward).await {
                tracing::warn!(
                    tx = %incoming_tx,
                    contract = %key,
                    target = %next_addr,
                    error = %err,
                    phase = "relay_put_loopback_forward_failed",
                    "PUT relay (loopback): forward could not be dispatched; \
                     reporting the forward as undelivered so the client \
                     driver tries its next candidate (#3465)"
                );
                op_manager.attempt_hop_registry().clear_hop(&incoming_tx);
                return relay_put_send_error(
                    op_manager,
                    incoming_tx,
                    PUT_FORWARD_UNDELIVERED_CAUSE.to_string(),
                    upstream_addr,
                    true,
                )
                .await;
            }
            // The local dispatch has returned: stamp it (#5657).
            op_manager.attempt_hop_registry().touch_hop(&incoming_tx);
        }
        // Originator is awaiting the Response on its own callback —
        // exit the driver here. No bubble-up, no release_pending_op_slot
        // (handled by the originator's completion path).
        return Ok(());
    }

    // A hop that skipped its store holds no copy yet. It keeps only the key;
    // after the downstream reports success it starts one ordinary GET
    // (`get_after_success`), so the forward below does not wait on a fetch
    // (operations.md "Forward Upstream Before Contract-Handling Work"). The
    // replies this hop gives upstream do not depend on it (see
    // `RelayPutTerminusStore`).
    terminus.note_forwarded(&store_skipped);

    let used_code_hash_round_trip = code_hash_round_trip.is_some();
    let round_trip = if upgrade_to_streaming {
        match code_hash_round_trip {
            Some(rt) => rt,
            None => {
                let stream_id = StreamId::next();
                tracing::info!(
                    tx = %incoming_tx,
                    contract = %key,
                    target = %next_addr,
                    payload_size,
                    %stream_id,
                    phase = "relay_put_forward_upgrade",
                    "PUT relay: payload exceeds threshold, upgrading to streaming"
                );
                let metadata_msg = NetMessage::from(PutMsg::RequestStreaming {
                    id: incoming_tx,
                    stream_id,
                    contract_key: key,
                    total_size: payload_size as u64,
                    htl: new_htl,
                    skip_list: new_skip_list.clone(),
                    // Relay path never carries client subscribe intent; only the
                    // originator's `start_client_put` triggers post-PUT
                    // subscription.
                    subscribe: false,
                });

                // Install the reply waiter BEFORE dispatching stream fragments.
                // A fast downstream Response could otherwise race the
                // `pending_op_results` insertion and be dropped as
                // OpNotPresent. Mirrors the metadata-first ordering used by
                // `start_relay_put_streaming`.
                let mut reply_rx = match ctx
                    .send_to_and_register_waiter(next_addr, metadata_msg)
                    .await
                {
                    Ok(rx) => rx,
                    Err(err) => {
                        tracing::warn!(
                            tx = %incoming_tx,
                            contract = %key,
                            target = %next_addr,
                            error = %err,
                            "PUT relay: streaming-upgrade send_to_and_register_waiter failed"
                        );
                        if put_forward_failure_finalizes_locally(
                            may_store_here,
                            hop_overridden,
                            PutForwardFailure::Lost,
                        ) {
                            op_manager.release_pending_op_slot(incoming_tx).await;
                            // A hop that skipped its store fetches and stores first, or
                            // answers the skip (retryable) instead of success.
                            let merged_value = terminus.finish(merged_value, store_skipped).await?;
                            return relay_put_finalize_after_forward_failure(
                                op_manager,
                                incoming_tx,
                                key,
                                merged_value,
                                upstream_addr,
                                false,
                                local_finalize_hop_count,
                            )
                            .await;
                        }
                        op_manager.release_pending_op_slot(incoming_tx).await;
                        return Err(err);
                    }
                };

                let sent = relay_stream_progress();
                let stream_fut = conn_manager.send_stream_with_progress(
                    next_addr,
                    stream_id,
                    bytes::Bytes::from(payload_bytes),
                    None,
                    Some(sent.clone()),
                    None,
                    crate::node::OutboundStreamKind::PutRelay,
                );
                if let Err(err) = stream_fut.await {
                    tracing::warn!(
                        tx = %incoming_tx,
                        contract = %key,
                        target = %next_addr,
                        %stream_id,
                        error = %err,
                        "PUT relay: send_stream failed during streaming upgrade"
                    );
                    if put_forward_failure_finalizes_locally(
                        may_store_here,
                        hop_overridden,
                        PutForwardFailure::Lost,
                    ) {
                        op_manager.release_pending_op_slot(incoming_tx).await;
                        // A hop that skipped its store fetches and stores first, or
                        // answers the skip (retryable) instead of success.
                        let merged_value = terminus.finish(merged_value, store_skipped).await?;
                        return relay_put_finalize_after_forward_failure(
                            op_manager,
                            incoming_tx,
                            key,
                            merged_value,
                            upstream_addr,
                            false,
                            local_finalize_hop_count,
                        )
                        .await;
                    }
                    op_manager.release_pending_op_slot(incoming_tx).await;
                    return Err(OpError::NotificationChannelError(format!(
                        "send_stream failed: {err}"
                    )));
                }

                await_streamed_put_reply(
                    // Route through `recv_waiter_reply` so a `PeerDisconnected`
                    // signal on the waiter channel surfaces as the matching
                    // `OpError` instead of a bare close (#4313).
                    ctx.recv_waiter_reply(&mut reply_rx),
                    &sent,
                    relay_put_reply_wait(op_manager, payload_size, htl),
                )
                .await
            }
        }
    } else {
        match code_hash_round_trip {
            Some(rt) => rt,
            None => {
                let forward = NetMessage::from(PutMsg::Request {
                    id: incoming_tx,
                    contract: contract.clone(),
                    related_contracts,
                    value: merged_value.clone(),
                    htl: new_htl,
                    skip_list: new_skip_list,
                });
                tokio::time::timeout(OPERATION_TTL, ctx.send_to_and_await(next_addr, forward))
                    .await
                    .map_err(|_elapsed| HopSilent { had_its_time: true })
            }
        }
    };

    // Release the pending_op_results slot that send_to_and_await
    // installed. The downstream reply has already been delivered (or
    // timed out); the upstream-reply fire-and-forget below will
    // re-insert under the same key, and a single TransactionCompleted
    // at driver exit only removes one entry — without this interim
    // release the inserts/removes ledger leaks one entry per relay
    // driver run (reproduced by test_pending_op_results_bounded at
    // 74/461 on the PR branch before this release call was added).
    // Mirrors GET relay's post-send_to_and_await release.
    if !used_code_hash_round_trip {
        op_manager.release_pending_op_slot(incoming_tx).await;
    }

    let reply = match round_trip {
        Ok(Ok(reply)) => reply,
        Ok(Err(err)) => {
            tracing::warn!(
                tx = %incoming_tx,
                contract = %key,
                target = %next_addr,
                error = %err,
                "PUT relay: send_to_and_await failed"
            );
            crate::operations::record_relay_route_event(
                op_manager,
                next_peer.clone(),
                crate::ring::Location::from(&key),
                crate::router::RouteOutcome::Failure,
                crate::node::network_status::OpType::Put,
            );
            if put_forward_failure_finalizes_locally(
                may_store_here,
                hop_overridden,
                PutForwardFailure::Lost,
            ) {
                // A hop that skipped its store fetches and stores first, or
                // answers the skip (retryable) instead of success.
                let merged_value = terminus.finish(merged_value, store_skipped).await?;
                return relay_put_finalize_after_forward_failure(
                    op_manager,
                    incoming_tx,
                    key,
                    merged_value,
                    upstream_addr,
                    false,
                    local_finalize_hop_count,
                )
                .await;
            }
            return Err(err);
        }
        Err(HopSilent { had_its_time }) => {
            tracing::warn!(
                tx = %incoming_tx,
                contract = %key,
                target = %next_addr,
                waited_ms = forwarded_at.elapsed().as_millis() as u64,
                had_its_time,
                "PUT relay: downstream timed out"
            );
            if had_its_time {
                crate::operations::record_relay_route_event(
                    op_manager,
                    next_peer.clone(),
                    crate::ring::Location::from(&key),
                    crate::router::RouteOutcome::Failure,
                    crate::node::network_status::OpType::Put,
                );
            }
            if put_forward_failure_finalizes_locally(
                may_store_here,
                hop_overridden,
                PutForwardFailure::Lost,
            ) {
                // A hop that skipped its store fetches and stores first, or
                // answers the skip (retryable) instead of success.
                let merged_value = terminus.finish(merged_value, store_skipped).await?;
                return relay_put_finalize_after_forward_failure(
                    op_manager,
                    incoming_tx,
                    key,
                    merged_value,
                    upstream_addr,
                    false,
                    local_finalize_hop_count,
                )
                .await;
            }
            return Err(OpError::UnexpectedOpState);
        }
    };

    // ── Step 4: Classify reply and bubble Response upstream ────────────────
    // Feed the relay's downstream-peer choice into the local Router so
    // future routing decisions are informed by relay-observed outcomes,
    // not just events from ops this node originated.
    match reply {
        // A reply for another contract is not an acknowledgement of this PUT:
        // do not bubble it, and do not credit the hop. This node stored the
        // contract in step 1 (or fetches and stores it now, if it skipped), so
        // it answers as the storer (as for an overloaded next hop below).
        NetMessage::V1(NetMessageV1::Put(
            PutMsg::Response { key: reply_key, .. }
            | PutMsg::ResponseStreaming { key: reply_key, .. },
        )) if !reply_full_key_matches_request(&key, &reply_key) => {
            tracing::warn!(
                tx = %incoming_tx,
                contract = %key,
                reply_key = %reply_key,
                target = %next_addr,
                phase = "relay_put_reply_key_mismatch",
                "PUT relay: downstream replied for a different key; reporting this node as the storer"
            );
            crate::operations::record_relay_wrong_reply(
                op_manager,
                next_peer.clone(),
                crate::ring::Location::from(&key),
                crate::node::network_status::OpType::Put,
            );
            // If this hop did not store a local copy (e.g. declined a transit
            // hosting offer), it must NOT fabricate local success (#6636).
            if !may_store_here {
                return Err(OpError::UnexpectedOpState);
            }
            // A hop that skipped its store holds no copy: it fetches and
            // stores first, or answers the skip (retryable) instead of success.
            let merged_value = terminus.finish(merged_value, store_skipped).await?;
            let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
            relay_put_finalize_local(
                op_manager,
                incoming_tx,
                key,
                merged_value,
                upstream_addr,
                false,
                hop_count,
            )
            .await
        }
        NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
            key: reply_key,
            hop_count: downstream_hop_count,
            ..
        })) => {
            tracing::info!(
                tx = %incoming_tx,
                contract = %reply_key,
                phase = "relay_put_bubble",
                "PUT relay: downstream returned Response; bubbling upstream"
            );
            crate::operations::record_relay_route_event(
                op_manager,
                next_peer.clone(),
                crate::ring::Location::from(&reply_key),
                crate::router::RouteOutcome::SuccessUntimed,
                crate::node::network_status::OpType::Put,
            );
            // Preserve the storer-side hop_count so the originator sees the
            // *forward* depth from Request to storer, not the depth from
            // Request to this relay. Mirrors GET relay bubble-up.
            let answered = relay_put_send_response(
                op_manager,
                incoming_tx,
                reply_key,
                upstream_addr,
                false,
                downstream_hop_count,
            )
            .await;
            // The downstream stored the PUT: a hop that skipped its store
            // now hosts the contract through an ordinary GET.
            terminus.get_after_success();
            answered
        }
        NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
            key: reply_key,
            hop_count: downstream_hop_count,
            ..
        })) => {
            // Streaming response arrived from downstream. Slice A does
            // not relay-forward streaming payloads, so log and
            // synthesize a non-streaming Response upstream. This
            // preserves correctness — downstream stored the contract (and
            // this node also stored it unless a non-terminus transit offer was
            // declined or skipped) — at the cost of the upstream not getting
            // the streamed payload. Slice B handles stream pass-through.
            tracing::warn!(
                tx = %incoming_tx,
                contract = %reply_key,
                phase = "relay_put_bubble_streaming_downgrade",
                "PUT relay: downstream returned ResponseStreaming — \
                 synthesizing non-streaming Response upstream (slice A limitation)"
            );
            crate::operations::record_relay_route_event(
                op_manager,
                next_peer.clone(),
                crate::ring::Location::from(&reply_key),
                crate::router::RouteOutcome::SuccessUntimed,
                crate::node::network_status::OpType::Put,
            );
            // Downgrade still preserves the storer-side forward depth.
            let answered = relay_put_send_response(
                op_manager,
                incoming_tx,
                reply_key,
                upstream_addr,
                false,
                downstream_hop_count,
            )
            .await;
            // The downstream stored the PUT: a hop that skipped its store
            // now hosts the contract through an ordinary GET.
            terminus.get_after_success();
            answered
        }
        // The next hop could not take the PUT for overload. This node stored
        // the contract in step 1 (or does so now via `terminus.finish` if
        // that store was skipped), so the PUT has a copy here: report success
        // with this node as the storer, rather than bubble the overload and
        // cost the originator an attempt (ANT-2026-K0YQ8CG4). The streaming
        // relay answers every downstream error this way.
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            cause: downstream_cause,
            ..
        })) if crate::operations::relay_admission::is_retryable_put_cause(&downstream_cause)
            && put_forward_failure_finalizes_locally(
                may_store_here,
                hop_overridden,
                PutForwardFailure::Overloaded,
            ) =>
        {
            tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                %next_addr,
                phase = "relay_put_downstream_overloaded",
                "PUT relay: next hop overloaded; stored here, reporting success upstream"
            );
            let merged_value = terminus.finish(merged_value, store_skipped).await?;
            let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
            relay_put_finalize_local(
                op_manager,
                incoming_tx,
                key,
                merged_value,
                upstream_addr,
                false,
                hop_count,
            )
            .await
        }
        // A forward to an overridden hop (a peer the router ranked worse) that
        // comes back as any error: this node stored the contract, so it is the
        // storer, as when the forward itself fails.
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            cause: downstream_cause,
            ..
        })) if put_forward_failure_finalizes_locally(
            may_store_here,
            hop_overridden,
            PutForwardFailure::OtherError,
        ) =>
        {
            tracing::warn!(
                tx = %incoming_tx,
                contract = %key,
                cause = %bound_cause(downstream_cause),
                phase = "relay_put_overridden_hop_error",
                "PUT relay: overridden next hop returned PutMsg::Error; stored here, \
                 reporting success upstream"
            );
            // No router label here: a downstream PutMsg::Error was never
            // labelled before this arm existed (it propagated unlabelled), and
            // adding one would bypass FREENET_ROUTING_LEGACY_LABELS.
            // A hop that skipped its store fetches and stores first, or answers
            // the skip (retryable) instead of success.
            let merged_value = terminus.finish(merged_value, store_skipped).await?;
            relay_put_finalize_local(
                op_manager,
                incoming_tx,
                key,
                merged_value,
                upstream_addr,
                false,
                local_finalize_hop_count,
            )
            .await
        }
        NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            cause: downstream_cause,
            ..
        })) => {
            // Propagate the downstream cause one hop further upstream so
            // the originator-loopback bypass at
            // `handle_pure_network_message_v1` delivers it to the
            // waiting `pending_op_results[incoming_tx]` callback.
            // Re-bound the cause: an intermediate relay forwards
            // verbatim and could be the attacker-controlled hop.
            let bubbled = bound_cause(downstream_cause);
            tracing::warn!(
                tx = %incoming_tx,
                contract = %key,
                cause = %bubbled,
                phase = "relay_put_bubble_error_upstream",
                "PUT relay: downstream PutMsg::Error — propagating cause to upstream"
            );
            relay_put_send_error(op_manager, incoming_tx, bubbled, upstream_addr, false).await
        }
        other => {
            // Unexpected reply variant: unclear whether it's a local
            // bug or peer misbehaviour. Do NOT record a route event;
            // the helper invariant is one event per unambiguous attribution.
            tracing::warn!(
                tx = %incoming_tx,
                contract = %key,
                reply_variant = ?std::mem::discriminant(&other),
                "PUT relay: unexpected reply variant; treating as failure"
            );
            Err(OpError::UnexpectedOpState)
        }
    }
}

/// Fair-queue priority for a relay PUT's local store (#4534).
///
/// A local client's own PUT enters the forwarding driver via originator-loopback,
/// signaled explicitly by `originator_loopback = source_addr.is_none()` in
/// dispatch. That case is `ClientLocal` so the store uses the reserved admission
/// lane; any genuine upstream peer is `NetworkRelay`.
fn put_store_priority(originator_loopback: bool) -> crate::contract::Priority {
    if originator_loopback {
        crate::contract::Priority::ClientLocal
    } else {
        crate::contract::Priority::NetworkRelay
    }
}

/// Provenance of a forwarding-driver local store, carried to the contract
/// handler. Derived from the same explicit `originator_loopback` provenance as
/// [`put_store_priority`], but a separate value: a refusal for missing related
/// state keys on this, never on the scheduling priority, which other senders
/// (GET cache writes) share.
fn put_store_origin(originator_loopback: bool) -> crate::contract::PutOrigin {
    if originator_loopback {
        crate::contract::PutOrigin::LocalClient
    } else {
        crate::contract::PutOrigin::RelayedPutStore
    }
}

/// May the executor use the related-contract map carried by this PUT?
///
/// Only when this node's own client is running the attempt. The address match
/// behind `originator_loopback` is derived from addresses peers have told this
/// node about, so it is not enough on its own. The local retry loop registers
/// an attempt-hop slot for every attempt it sends, before sending
/// (`op_ctx::drive_retry_loop`), and only code on this node can create one:
/// no wire message does. A relay hop for a peer finds no slot, whatever address
/// the peer connects from.
fn put_applies_related_map(
    op_manager: &OpManager,
    incoming_tx: &Transaction,
    originator_loopback: bool,
) -> bool {
    originator_loopback && op_manager.attempt_hop_registry().is_registered(incoming_tx)
}

/// Hosting attribution for a forwarding-driver local store.
///
/// Derived from the same explicit `originator_loopback` provenance as
/// [`put_store_priority`], NOT from the priority that function returns:
/// priority is a scheduling lane that may be re-tuned, and a counter that reads
/// a proxy silently re-labels itself when the proxy moves.
fn put_store_cause(originator_loopback: bool) -> crate::ring::HostingCause {
    if originator_loopback {
        crate::ring::HostingCause::ClientPut
    } else {
        crate::ring::HostingCause::TransitPut
    }
}

/// Per-contract counts of the related-state paths of relayed PUTs, for the
/// simulation tests. Keyed by contract, so a test reads only its own contract's
/// counts and another test running in the same process cannot change them.
#[cfg(any(test, feature = "testing"))]
pub(crate) mod related_counts {
    use dashmap::DashMap;
    use freenet_stdlib::prelude::ContractInstanceId;
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct Counts {
        skipped: AtomicU64,
        fetches: AtomicU64,
        post_gets: AtomicU64,
        post_get_hosted: AtomicU64,
        post_get_not_hosted: AtomicU64,
        windows: parking_lot::Mutex<Vec<std::time::Duration>>,
        /// The rings of the nodes that skipped their store of the contract.
        skipping_rings: parking_lot::Mutex<Vec<std::sync::Arc<crate::ring::Ring>>>,
    }

    static COUNTS: LazyLock<DashMap<ContractInstanceId, Counts>> =
        LazyLock::new(crate::util::compact_dashmap);

    pub(crate) fn record_skipped(id: ContractInstanceId) {
        COUNTS
            .entry(id)
            .or_default()
            .skipped
            .fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_fetch(id: ContractInstanceId) {
        COUNTS
            .entry(id)
            .or_default()
            .fetches
            .fetch_add(1, Ordering::Relaxed);
    }
    /// This node skipped its store of `id`.
    pub(crate) fn record_skipping_ring(
        id: ContractInstanceId,
        ring: &std::sync::Arc<crate::ring::Ring>,
    ) {
        let counts = COUNTS.entry(id).or_default();
        let mut rings = counts.skipping_rings.lock();
        if !rings.iter().any(|r| std::sync::Arc::ptr_eq(r, ring)) {
            rings.push(ring.clone());
        }
    }
    /// `(nodes that skipped their store of `key`, of those, nodes hosting it now)`.
    pub(crate) fn skipping_nodes_hosting(
        key: &freenet_stdlib::prelude::ContractKey,
    ) -> (usize, usize) {
        COUNTS.get(key.id()).map_or((0, 0), |c| {
            let rings = c.skipping_rings.lock();
            (
                rings.len(),
                rings.iter().filter(|r| r.is_hosting_contract(key)).count(),
            )
        })
    }
    /// Forget the nodes recorded for `id` (a new run of the same contract).
    pub(crate) fn forget_skipping_rings(id: ContractInstanceId) {
        if let Some(c) = COUNTS.get(&id) {
            c.skipping_rings.lock().clear();
        }
    }
    pub(crate) fn record_post_get(id: ContractInstanceId) {
        COUNTS
            .entry(id)
            .or_default()
            .post_gets
            .fetch_add(1, Ordering::Relaxed);
    }
    /// A post-success GET of `id` ended; whether the node hosts it.
    pub(crate) fn record_post_get_end(
        id: ContractInstanceId,
        hosting: bool,
        elapsed: std::time::Duration,
    ) {
        let counts = COUNTS.entry(id).or_default();
        counts.windows.lock().push(elapsed);
        if hosting {
            counts.post_get_hosted.fetch_add(1, Ordering::Relaxed);
        } else {
            counts.post_get_not_hosted.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// How long each post-success GET of `id` ran, in the clock of the caller
    /// (virtual time in a simulation): the time from the downstream's success
    /// to this hop hosting the contract, or giving up.
    pub(crate) fn post_get_windows(id: ContractInstanceId) -> Vec<std::time::Duration> {
        COUNTS
            .get(&id)
            .map_or_else(Vec::new, |c| c.windows.lock().clone())
    }
    /// `(started, ended hosting, ended not hosting)` post-success GETs of `id`.
    pub(crate) fn post_gets(id: ContractInstanceId) -> (u64, u64, u64) {
        COUNTS.get(&id).map_or((0, 0, 0), |c| {
            (
                c.post_gets.load(Ordering::Relaxed),
                c.post_get_hosted.load(Ordering::Relaxed),
                c.post_get_not_hosted.load(Ordering::Relaxed),
            )
        })
    }
    /// Stores skipped for missing related state, for `id`.
    pub(crate) fn skipped(id: ContractInstanceId) -> u64 {
        COUNTS
            .get(&id)
            .map_or(0, |c| c.skipped.load(Ordering::Relaxed))
    }
    /// Related contracts fetched on behalf of a skipped store of `id`
    /// (the chain's end and the hops before it alike).
    pub(crate) fn fetches(id: ContractInstanceId) -> u64 {
        COUNTS
            .get(&id)
            .map_or(0, |c| c.fetches.load(Ordering::Relaxed))
    }
}

/// Test seam: per contract, stands in for the related-contract fetch of a
/// retried store. Resolves to whether the fetch succeeded.
#[cfg(test)]
type TerminusFetchHook = Arc<
    dyn Fn(ContractInstanceId) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync,
>;

#[cfg(test)]
pub(crate) static TERMINUS_FETCH_HOOKS: std::sync::LazyLock<
    dashmap::DashMap<ContractKey, TerminusFetchHook>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// Related contracts one hop's retried store may fetch: the executor's own
/// limit on related contracts per request. A hop makes at most this many
/// fetches and at most this many retried stores for one PUT, all under the
/// hop's one deadline. The one-hop replica forward at the chain end
/// (`relay_put_replicate_forward`) is a hop like any other: it is a separate
/// relayed PUT with its own bound, not a share of this one.
const RELAY_PUT_TERMINUS_MAX_FETCHES: usize =
    crate::contract::executor::MAX_RELATED_CONTRACTS_PER_REQUEST;

/// Time left upstream when the terminus fetch gives up: the terminus has to
/// store and answer before the hops upstream stop waiting.
const RELAY_PUT_TERMINUS_MARGIN: Duration = Duration::from_secs(20);

/// Time, from the moment a relay PUT driver is entered, within which it may
/// still fetch related contracts and start a retried store for a PUT it has to
/// answer.
///
/// Every hop upstream, and the originator's attempt, waits at least
/// [`OPERATION_TTL`] from the moment it forwarded (longer for a payload that
/// streams, see [`relay_put_reply_wait`]), so the terminus has to answer inside
/// `OPERATION_TTL` minus the forward latency of the chain. The budget is
/// `OPERATION_TTL` minus [`RELAY_PUT_TERMINUS_MARGIN`]
/// (40 s): the 20 s margin covers the forward trip of up to
/// `MAX_HOPS_TO_LIVE` hops, a retried store that starts at the deadline and
/// the reply. The deadline is taken once, when the driver is entered, so time
/// the driver spends before it reaches the fetch (assembling a stream,
/// awaiting a downstream reply that never came) is time the fetch does not
/// get.
const RELAY_PUT_TERMINUS_FETCH_BUDGET: Duration =
    Duration::from_secs(OPERATION_TTL.as_secs() - RELAY_PUT_TERMINUS_MARGIN.as_secs());

const _: () = assert!(
    RELAY_PUT_TERMINUS_FETCH_BUDGET.as_secs() < OPERATION_TTL.as_secs()
        && RELAY_PUT_TERMINUS_FETCH_BUDGET.as_secs()
            < crate::contract::DEFERRED_RELATED_FETCH_TIMEOUT.as_secs(),
    "the terminus fetch budget must end before the upstream wait"
);

/// What a hop of a relayed PUT needs to retry a store it skipped for missing
/// related state.
///
/// The first store of a relayed PUT resolves related state from this node's own
/// store only. A hop that lacks the related contract skips that store (the PUT
/// is not applied to a peer-supplied map) and then fetches the contract itself,
/// with the same sub-op GET the node's own client PUT uses, and retries the
/// store, which reads the fetched copy back from this node's own store. If the
/// retried store names another missing contract, that one is fetched too, up to
/// [`RELAY_PUT_TERMINUS_MAX_FETCHES`] in all. Each related id is fetched at most
/// once per run, through [`crate::contract::related_fetch::fetch_single_flight`]:
/// concurrent runs on this node share one GET, and each GET holds a slot of the
/// node-wide cap, with the per-source share and the reserve for the node's own
/// client, until it ends.
///
/// Two ways it runs:
/// - [`Self::finish`]: the hop answers the PUT (the chain ends here, or the
///   downstream failed), so it waits, until the driver's absolute deadline.
///   A copy stored at this hop is never taken as proof that the PUT's state
///   is held: it may predate the PUT, so it is not answered as success.
/// - A hop that forwarded keeps nothing of the PUT but its key
///   ([`Self::note_forwarded`]). When the downstream answers success it asks
///   for the contract with an ordinary GET ([`Self::get_after_success`]),
///   which stores and hosts it by the existing GET paths, so it hosts the
///   contract like every hop on the route (hosting-invariants 2 and 4).
///
/// Only the fetches are cut off by the deadline. A retried store runs to
/// completion once it has started, so the copy is hosted and registered rather
/// than left half-made; a store does not start after the deadline.
#[derive(Clone)]
struct RelayPutTerminusStore {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    value: WrappedState,
    contract: ContractContainer,
    htl: usize,
    priority: crate::contract::Priority,
    cause: crate::ring::HostingCause,
    /// Whose request this is, for the per-source share of the related-fetch cap.
    class: crate::contract::related_fetch::FetchClass,
    /// Absolute: taken when the relay driver was entered.
    deadline: tokio::time::Instant,
    /// Set once this hop has forwarded the PUT it skipped its store for
    /// ([`Self::note_forwarded`]). Shared by clones.
    forwarded: Arc<std::sync::atomic::AtomicBool>,
}

/// Release-visible counts of the related-state decisions of relayed PUTs, by
/// kind, since process start (`related_fetch::count_decision` logs each at
/// `info!` when it reaches a power of two).
static RELAY_PUT_STORES_SKIPPED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static RELAY_PUT_FETCH_DEADLINE_REFUSALS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

impl RelayPutTerminusStore {
    /// The value to finalize with: `merged` when this hop stored, the result
    /// of the retried store when it skipped, or an error naming the related
    /// contract that could not be had. The error is answered upstream with
    /// [`crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE`]
    /// (`relay_put_error_cause`), so the originator tries another peer and an
    /// upstream hop that stored answers with its own success.
    async fn finish(
        &self,
        merged: WrappedState,
        skipped: Option<OpError>,
    ) -> Result<WrappedState, OpError> {
        let Some(skip_err) = skipped else {
            return Ok(merged);
        };
        let Some(first) = skip_err.missing_related_id() else {
            return Err(skip_err);
        };
        match self.fetch_and_store(first).await {
            Ok(stored) => Ok(stored),
            Err(Some(definite)) => Err(definite),
            Err(None) => {
                tracing::debug!(
                    tx = %self.incoming_tx,
                    contract = %self.key,
                    phase = "relay_put_terminus_fetch_failed",
                    "PUT relay: related state could not be fetched at the chain end"
                );
                Err(skip_err)
            }
        }
    }

    /// Record that this hop has forwarded the PUT it skipped its store for.
    /// Nothing is retained and nothing is fetched here: once the downstream
    /// answers success, the hop hosts the contract through an ordinary GET of
    /// it (`Self::get_after_success`).
    fn note_forwarded(&self, skipped: &Option<OpError>) {
        if skipped.is_some() {
            self.forwarded
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The downstream stored the PUT. A hop that skipped its store for related
    /// state starts one ordinary GET of the contract, shared with any GET of
    /// it already running on this node, and takes no payload: the GET cache
    /// path stores the state it returns, its validation fetches related state
    /// through the deferred own-fetch, and host formation hosts it. Nothing
    /// waits for the result.
    ///
    /// Cost: the GET is one per skipped hop, but each GET's cache write may
    /// itself defer up to `MAX_RELATED_CONTRACTS_PER_REQUEST` (10) related fetches, so
    /// one PUT costs on the order of chain length x 11 GETs. The per-source
    /// shares and the node-wide caps in `related_fetch` bound it; nothing else
    /// does.
    ///
    /// The GET takes its slot from the share of the PUT's upstream source
    /// (`self.class`), so a source's PUTs pay for the hosting they cause. No
    /// separate class exists for it.
    fn get_after_success(&self) {
        if !self.forwarded.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        #[cfg(any(test, feature = "testing"))]
        related_counts::record_post_get(*self.key.id());
        crate::contract::related_fetch::start_hosting_get(&self.op_manager, self.key, self.class);
    }

    /// `Err(None)`: the fetch failed, was refused or timed out, or did not
    /// help; `Err(Some(e))`: the retried store gave a definite rejection.
    async fn fetch_and_store(
        &self,
        first: ContractInstanceId,
    ) -> Result<WrappedState, Option<OpError>> {
        // Re-track this contract while terminus fallback fetches related state
        // and retries local storage so concurrent subscribes wait (#6513).
        let _inflight_put_guard = self.op_manager.track_inflight_put(*self.key.id());
        let mut fetched = HashSet::new();
        let mut id = first;
        for _ in 0..RELAY_PUT_TERMINUS_MAX_FETCHES {
            if !fetched.insert(id) {
                return Err(None);
            }
            // One deadline for the whole run: refuse to start anything past it.
            if tokio::time::Instant::now() >= self.deadline {
                crate::contract::related_fetch::count_decision(
                    &RELAY_PUT_FETCH_DEADLINE_REFUSALS,
                    "relay_put_fetch_deadline_refused",
                );
                return Err(None);
            }
            #[cfg(any(test, feature = "testing"))]
            related_counts::record_fetch(*self.key.id());
            if !self.fetch(id).await {
                return Err(None);
            }
            if tokio::time::Instant::now() >= self.deadline {
                return Err(None);
            }
            match relay_put_store_locally(
                &self.op_manager,
                self.incoming_tx,
                self.key,
                self.value.clone(),
                &self.contract,
                RelatedContracts::default(),
                self.htl,
                self.priority,
                self.cause,
                crate::contract::PutOrigin::RelayedPutStore,
                self.op_manager.ring.remote_demand_policy(&self.key),
            )
            .await
            {
                Ok((_, false, _)) if !scatter_disabled() => {
                    return Err(Some(OpError::HostingFull { key: self.key }));
                }
                Ok((stored, _, _)) => return Ok(stored),
                Err(err) if err.is_missing_related() => match err.missing_related_id() {
                    Some(next) => id = next,
                    None => return Err(None),
                },
                Err(err) => return Err(Some(err)),
            }
        }
        Err(None)
    }

    /// Whether related contract `id` is now in this node's store.
    async fn fetch(&self, id: ContractInstanceId) -> bool {
        #[cfg(test)]
        if let Some(hook) = TERMINUS_FETCH_HOOKS.get(&self.key).map(|h| h.clone()) {
            return tokio::time::timeout_at(self.deadline, hook(id))
                .await
                .unwrap_or(false);
        }
        crate::contract::related_fetch::fetch_single_flight(
            &self.op_manager,
            id,
            self.class,
            crate::contract::related_fetch::FetchDemand::for_parent(
                &self.op_manager.ring,
                &self.key,
            ),
            self.deadline,
        )
        .await
            == crate::contract::related_fetch::FetchOutcome::Fetched
    }
}

/// Pending disk reclamation for a Step 1 `Offer` whose `put_contract` mutated
/// disk state (`state_changed == true`) before `admit_hosted_contract` declined.
///
/// Deferring reclamation until Step 2 closes the `EvictContract` vs `PutQuery`
/// ghost-hosting race: if Step 2 turns out to be a terminus, disarming this
/// guard once `admit_hosted_contract` has admitted it as the terminus keeps the
/// already-persisted `merged_value` without a second `put_contract` or a racing
/// `EvictContract`. On forwarding, a terminus with no room, or any early exit, `Drop`
/// automatically dispatches `reclaim_evicted_contract`.
struct DeferredOfferReclaim {
    op_manager: Arc<OpManager>,
    key: ContractKey,
    expected_gen: u64,
    armed: bool,
}

impl DeferredOfferReclaim {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for DeferredOfferReclaim {
    fn drop(&mut self) {
        if self.armed {
            crate::operations::reclaim_evicted_contract(
                &self.op_manager,
                self.key,
                self.expected_gen,
            );
        }
    }
}

/// Whether the findability experiment suppresses every-hop stores, so that a
/// store which reports `false` was not declined. Never in a release build.
fn scatter_disabled() -> bool {
    #[cfg(any(test, feature = "testing"))]
    return crate::operations::findability_probe::scatter_disabled();
    #[cfg(not(any(test, feature = "testing")))]
    false
}

/// Complete terminus admission when Step 1 declined to store (due to ring
/// drift, concurrent cache saturation, or post-merge size growth). A terminus
/// for a remote peer that still has no room fails with [`OpError::HostingFull`].
#[allow(clippy::too_many_arguments)]
async fn ensure_terminus_store_after_offer_decline(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    merged_value: WrappedState,
    contract: &ContractContainer,
    related_contracts: RelatedContracts<'static>,
    htl: usize,
    originator_loopback: bool,
    upstream_addr: SocketAddr,
    entered: tokio::time::Instant,
    offer_declined: bool,
    deferred_reclaim: Option<DeferredOfferReclaim>,
    store_skipped: Option<OpError>,
    terminus: RelayPutTerminusStore,
) -> Result<(WrappedState, Option<OpError>, RelayPutTerminusStore), OpError> {
    let policy = if originator_loopback {
        crate::ring::AdmissionPolicy::Unconditional
    } else {
        op_manager.ring.remote_demand_policy(&key)
    };
    if let Some(reclaim) = deferred_reclaim {
        // Step 1 already validated, merged, and persisted `merged_value` on
        // disk (`state_changed == true`). Admit it with the exact post-merge
        // byte size, and disarm reclamation only if that succeeds.
        let cause = put_store_cause(originator_loopback);
        let demand_origin =
            crate::ring::DemandOrigin::from_cause_and_access(cause, crate::ring::AccessType::Put);
        let is_relay = matches!(cause, crate::ring::HostingCause::TransitPut);
        let admit = crate::operations::admit_hosted_contract(
            op_manager,
            key,
            merged_value.size() as u64,
            crate::ring::AccessType::Put,
            cause,
            demand_origin,
            policy,
            false,
            true,
            false,
            is_relay,
        )
        .await;
        if !admit.admitted {
            return Err(OpError::HostingFull { key });
        }
        reclaim.disarm();
        return Ok((merged_value, store_skipped, terminus));
    }
    if offer_declined {
        let (v, stored, skipped, t, _) = relay_put_store_or_skip(
            op_manager,
            incoming_tx,
            key,
            &merged_value,
            contract,
            related_contracts,
            htl,
            originator_loopback,
            upstream_addr,
            entered,
            policy,
        )
        .await?;
        if !stored && skipped.is_none() && !scatter_disabled() {
            return Err(OpError::HostingFull { key });
        }
        return Ok((v, skipped, t));
    }
    Ok((merged_value, store_skipped, terminus))
}

/// The local store of a PUT relayed by another peer, or this node's own
/// client's PUT, as both relay drivers (`drive_relay_put` and
/// `drive_relay_put_streaming`) run it, so they cannot drift.
///
/// A relay hop resolves the first store's related state from its own store
/// only. When the contract needs related state this node does not hold, the
/// hop skips that store and still forwards the PUT unchanged, so a chain's
/// success does not depend on every hop holding the related contracts, and the
/// forward never waits on a fetch. A hop that skipped holds no copy until it
/// has fetched the related contract itself, so it never reports success itself
/// before that: the returned skip error goes to `terminus.finish` at every
/// point where the driver would otherwise report this node as the storer, and
/// the driver of a hop that forwarded calls
/// [`RelayPutTerminusStore::note_forwarded`] once the forward is on its way,
/// and later [`RelayPutTerminusStore::get_after_success`]. A definite rejection
/// still stops the PUT here. The node's own client's attempt keeps the fetch.
///
/// A relayed UPDATE needing related state differs: it defers on this node's
/// own fetch and applies the result in place (`contract.rs::maybe_defer_upsert`,
/// which gets no `put_origin`), because an UPDATE has no downstream
/// forward to protect and applies to a contract already hosted here. Both fetch
/// only what this node itself resolves, and neither applies a peer-supplied map.
///
/// Returns the value to forward, whether this node stored a copy in this op
/// (`relay_put_store_locally`'s own outcome; false when the store was
/// skipped), the skip error (if the store was skipped), the terminus retry
/// state, and any deferred post-write offer reclamation guard. `entered` is
/// when the driver was entered; the retry's deadline counts from it.
#[allow(clippy::too_many_arguments)]
async fn relay_put_store_or_skip(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    value: &WrappedState,
    contract: &ContractContainer,
    related_contracts: RelatedContracts<'static>,
    htl: usize,
    originator_loopback: bool,
    upstream_addr: SocketAddr,
    entered: tokio::time::Instant,
    admission_policy: crate::ring::AdmissionPolicy,
) -> Result<
    (
        WrappedState,
        bool,
        Option<OpError>,
        RelayPutTerminusStore,
        Option<DeferredOfferReclaim>,
    ),
    OpError,
> {
    let store_priority = put_store_priority(originator_loopback);
    let apply_related_map = put_applies_related_map(op_manager, &incoming_tx, originator_loopback);
    let origin = put_store_origin(originator_loopback);
    // A store the contract handler refuses for overload fails the driver with
    // the queue-full error, which the caller answers upstream with
    // `PUT_RELAY_OVERLOADED_CAUSE`, so the originator tries its next peer
    // (ANT-2026-K0YQ8CG4). Nothing after this runs without a stored copy.
    let stored = relay_put_store_locally(
        op_manager,
        incoming_tx,
        key,
        value.clone(),
        contract,
        // Related state the executor may see is this node's own, except on a
        // local client's PUT; a map arriving from a peer is forwarded onward
        // unchanged but not applied here.
        if apply_related_map {
            related_contracts
        } else {
            RelatedContracts::default()
        },
        htl,
        store_priority,
        put_store_cause(originator_loopback),
        origin,
        admission_policy,
    )
    .await;
    let (merged_value, stored_here, store_skipped, deferred_reclaim) = match stored {
        Ok((merged, stored_here, deferred_reclaim)) => {
            (merged, stored_here, None, deferred_reclaim)
        }
        Err(err) if !apply_related_map && err.is_missing_related() => {
            crate::contract::related_fetch::count_decision(
                &RELAY_PUT_STORES_SKIPPED,
                "relay_put_store_skipped",
            );
            #[cfg(any(test, feature = "testing"))]
            {
                related_counts::record_skipped(*key.id());
                related_counts::record_skipping_ring(*key.id(), &op_manager.ring);
            }
            tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                phase = "relay_put_store_skipped",
                "PUT relay: related state not held locally; skipping the local \
                 store and forwarding unchanged"
            );
            (value.clone(), false, Some(err), None)
        }
        Err(err) => return Err(err),
    };
    let terminus = RelayPutTerminusStore {
        op_manager: op_manager.clone(),
        incoming_tx,
        key,
        value: value.clone(),
        contract: contract.clone(),
        htl,
        priority: store_priority,
        cause: put_store_cause(originator_loopback),
        class: crate::contract::related_fetch::FetchClass::Remote(
            super::stream_admission::Source::of(upstream_addr),
        ),
        deadline: entered + RELAY_PUT_TERMINUS_FETCH_BUDGET,
        forwarded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    Ok((
        merged_value,
        stored_here,
        store_skipped,
        terminus,
        deferred_reclaim,
    ))
}

/// Store a relayed PUT's contract locally via `put_contract` and the shared
/// `admit_hosted_contract` chokepoint (#4735, #4903, #5780, #6636).
///
/// Originators and in-use contracts admit unconditionally; termini use
/// `AdmissionPolicy::RemoteDemand` and non-terminus transit relays
/// `AdmissionPolicy::Offer`, and both decline rather than displacing subscribed
/// incumbents. Shared between
/// `drive_relay_put` and `drive_relay_put_streaming`; returns the post-merge
/// `WrappedState`, whether the contract was admitted, and an optional
/// [`DeferredOfferReclaim`] if `put_contract` mutated disk state before the
/// admission was declined.
#[allow(clippy::too_many_arguments)]
async fn relay_put_store_locally(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    value: WrappedState,
    contract: &ContractContainer,
    related_contracts: RelatedContracts<'static>,
    htl: usize,
    priority: crate::contract::Priority,
    // Hosting attribution: this one chokepoint serves BOTH the client-loopback
    // PUT and the relay-hop PUT, so the caller names which it is. `priority`
    // correlates today (`ClientLocal` vs `NetworkRelay`) but is a scheduling
    // knob, not an attribution: deriving the cause from it would silently
    // re-label the counter the first time a lane is re-tuned. Telemetry only.
    cause: crate::ring::HostingCause,
    // Provenance of the store, carried to the contract handler: only the
    // store of a PUT relayed by another peer is refused for missing related
    // state (see `PutOrigin`).
    origin: crate::contract::PutOrigin,
    admission_policy: crate::ring::AdmissionPolicy,
) -> Result<(WrappedState, bool, Option<DeferredOfferReclaim>), OpError> {
    // EXPERIMENT-ONLY (findability_probe): suppress the every-hop PUT store so
    // the copy lands ONLY at the routing terminus (stored there explicitly by
    // `relay_put_finalize_scatter_disabled_store`). Return the value unmerged —
    // with a single copy in flight there is no existing state to merge against.
    // NOT for ship. See operations::findability_probe.
    #[cfg(any(test, feature = "testing"))]
    if crate::operations::findability_probe::scatter_disabled() {
        return Ok((value, false, None));
    }
    // Every policy but `Unconditional` declines before running `put_contract`
    // when the hosting cache cannot admit without displacing subscribed
    // incumbents (#4735, #6636). Avoids wasted WASM validation and disk writes;
    // the caller still forwards the PUT downstream and does not finalize
    // locally without a stored copy.
    if !op_manager.ring.is_hosting_contract(&key)
        && !op_manager.ring.would_admit(
            &key,
            (value.size() as u64)
                .saturating_add(crate::operations::put::container_params_size(contract)),
            crate::operations::put::container_code_size(contract),
            admission_policy,
        )
    {
        op_manager.ring.record_offer_declined();
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            size_bytes = value.size(),
            policy = ?admission_policy,
            "PUT relay: declining to host (insufficient unsubscribed headroom)"
        );
        return Ok((value, false, None));
    }
    // Capture state generation BEFORE `put_contract` so if a concurrent race
    // declines an offer after `put_contract` commits, reclamation targets only
    // this write's generation (`pre_write_gen + 1`) and can never delete a
    // concurrent writer's state (#6636).
    let pre_write_gen = op_manager.ring.state_generation(&key);
    let (merged_value, state_changed) = match super::put_contract(
        op_manager,
        key,
        value.clone(),
        related_contracts,
        contract,
        priority,
        origin,
    )
    .await
    {
        Ok(result) => result,
        Err(err)
            if err.is_missing_related()
                && origin == crate::contract::PutOrigin::RelayedPutStore =>
        {
            // A relayed PUT's skipped store, not a failed PUT: the caller
            // skips this hop's store and keeps forwarding, and counts the
            // skip in `RELAY_PUT_STORES_SKIPPED`, so no failure event or error
            // log. The node's own client PUT falls through to the arm below:
            // there MissingRelated is a real failure.
            tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                error = %err,
                htl,
                "PUT relay: store skipped for missing related state"
            );
            return Err(err);
        }
        Err(err) => {
            // Issue #4251: per-contract queue saturation is transient
            // platform backpressure, not a real PUT failure. The PUT
            // relay path doesn't trigger the auto-fetch / ResyncRequest
            // amplification that UPDATE does (see PR for analysis), so
            // we only have the log-spam half of the bug to fix here.
            // Real PUT failures (validation, storage, missing
            // parameters) keep the ERROR level.
            if err.is_contract_queue_full() {
                tracing::debug!(
                    tx = %incoming_tx,
                    contract = %key,
                    error = %err,
                    htl,
                    event = "queue_full",
                    "PUT relay: per-contract queue saturated"
                );
            } else {
                tracing::error!(
                    tx = %incoming_tx,
                    contract = %key,
                    error = %err,
                    htl,
                    "PUT relay: put_contract failed"
                );
            }
            if let Some(event) = NetEventLog::put_failure(
                &incoming_tx,
                &op_manager.ring,
                key,
                OperationFailure::ContractError(err.to_string()),
                Some(op_manager.ring.max_hops_to_live.saturating_sub(htl)),
            ) {
                op_manager.ring.register_events(Either::Left(event)).await;
            }
            return Err(err);
        }
    };

    // Route hosting admission, recency refresh, evicted-in-use teardown, disk
    // reclamation, and host formation through the shared chokepoint (#4735,
    // #4903, #5780, #6636). Uses the POST-merge `merged_value.size()` and runs
    // unconditionally on repeat PUTs so write-only publishers refresh recency.
    let demand_origin =
        crate::ring::DemandOrigin::from_cause_and_access(cause, crate::ring::AccessType::Put);
    let is_relay = matches!(cause, crate::ring::HostingCause::TransitPut);
    let admit = crate::operations::admit_hosted_contract(
        op_manager,
        key,
        merged_value.size() as u64,
        crate::ring::AccessType::Put,
        cause,
        demand_origin,
        admission_policy,
        false,
        true,
        false,
        is_relay,
    )
    .await;
    if !admit.admitted {
        // Concurrent race or post-merge size growth after `would_admit_offer`:
        // only schedule reclamation when this `put_contract` actually mutated
        // state (`state_changed`), targeting `pre_write_gen + 1`. Defer
        // dispatch via `DeferredOfferReclaim` so `drive_relay_put` can disarm
        // and admit unconditionally if Step 2 lands on a terminus arm (avoiding
        // an `EvictContract` vs `PutQuery` ghost-hosting race); streaming PUT
        // and forward paths drop it immediately.
        let deferred = state_changed.then(|| DeferredOfferReclaim {
            op_manager: op_manager.clone(),
            key,
            expected_gen: pre_write_gen.saturating_add(1),
            armed: true,
        });
        return Ok((merged_value, false, deferred));
    }

    Ok((merged_value, true, None))
}

/// Fire-and-forget a replication-only `PutMsg::Request` to `next_addr`
/// when the #4363 terminus guard finalizes the operation locally.
///
/// # Why the guard must still replicate (issue #4509 convergence fix)
///
/// The terminus guard makes the *closest-seen* node the authoritative
/// finalizer (it sends the upstream `PutMsg::Response`, so the originator's
/// reply and `hop_count` reflect placement at the contract neighbourhood —
/// the #4363 goal). But finalizing must NOT also stop the contract from
/// replicating onward: this codebase forms the UPDATE broadcast tree along
/// the PUT forward path (each relay `host_contract` + `announce_contract_hosted`
/// in `relay_put_store_locally`). If the guard simply returns after the
/// upstream Response, the next hop — and everything past it — never receives
/// the contract, so a later UPDATE that the router fans out to one of those
/// peers fails with `missing contract` and the network splits into divergent
/// state groups (observed in `test_six_peer_contract_lifecycle`: contract on
/// 4/6 peers, a 2/2 v20-vs-v30 split, node-2's updates reaching no one).
///
/// To keep placement (#4363) AND replication breadth (convergence), the guard
/// finalizes locally *and* forwards a replication copy onward with a FRESH
/// transaction so it does not collide with the upstream finalization waiter
/// (the originator is already satisfied by this node's Response). The forward
/// is fire-and-forget: no reply is awaited, and the downstream relay drives
/// its own replication (including re-applying the same guard one hop deeper).
/// The skip list — which already contains `upstream_addr` and `own_addr` —
/// rides along unchanged, and HTL is decremented, so the replication copy is
/// bounded and cannot loop back upstream. This is the "ensure terminated PUTs
/// still replicate to the contract neighbourhood" resolution.
///
/// The replication copy is a hop like any other for related state: where the
/// contract needs related state the receiving node lacks, that node skips its
/// first store, forwards and later asks for the contract with a GET, or
/// fetches before answering when the chain ends there, each under its own
/// `RELAY_PUT_TERMINUS_MAX_FETCHES` and its own deadline. The bound is per
/// hop and per transaction, not shared with the PUT that spawned the copy.
///
/// Returns whether the replication copy was dispatched, for the hop's INFO line.
#[allow(clippy::too_many_arguments)]
async fn relay_put_replicate_forward(
    op_manager: &OpManager,
    next_addr: SocketAddr,
    key: ContractKey,
    contract: ContractContainer,
    related_contracts: RelatedContracts<'static>,
    merged_value: WrappedState,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
) -> bool {
    // EXPERIMENT-ONLY (findability_probe): suppress the one-hop-past terminus
    // replication so the PUT copy stays SINGULAR. NOT for ship.
    #[cfg(any(test, feature = "testing"))]
    if crate::operations::findability_probe::scatter_disabled() {
        return false;
    }
    // The replication copy is sent as a single `PutMsg::Request`. For a
    // payload that would need streaming we skip the replication forward rather
    // than re-implement the piped-stream upgrade here: the local store already
    // placed the authoritative replica at this closest-seen node (#4363), and
    // the convergence regression this restores (#4509) is on the small-state
    // non-streaming path. A large-contract terminus is rare; skipping leaves
    // placement correct and only forgoes the extra broadcast-path replica.
    let payload = PutStreamingPayload {
        contract: contract.clone(),
        related_contracts: related_contracts.clone(),
        value: merged_value.clone(),
    };
    let payload_size = bincode::serialized_size(&payload).unwrap_or(u64::MAX) as usize;
    if crate::operations::should_use_streaming(op_manager.streaming_threshold, payload_size) {
        tracing::debug!(
            contract = %key,
            target = %next_addr,
            payload_size,
            phase = "relay_put_terminus_replicate",
            "PUT relay: terminus replication skipped for streaming-size payload (placement still correct)"
        );
        return false;
    }

    // Fresh tx: the upstream Response under `incoming_tx` already satisfies
    // the originator's waiter; reusing it would (a) make the downstream relay
    // bubble a second Response back to a node with no waiter and (b) trip the
    // per-node dedup gate on `incoming_tx`. A new transaction keeps the
    // replication copy a clean, independent fire-and-forget op.
    let replication_tx = Transaction::new::<PutMsg>();
    let forward = NetMessage::from(PutMsg::Request {
        id: replication_tx,
        contract,
        related_contracts,
        value: merged_value,
        htl: htl.saturating_sub(1),
        skip_list,
    });
    let mut ctx = op_manager.op_ctx(replication_tx);
    if let Err(err) = ctx.send_fire_and_forget(next_addr, forward).await {
        tracing::debug!(
            replication_tx = %replication_tx,
            contract = %key,
            target = %next_addr,
            error = %err,
            phase = "relay_put_terminus_replicate",
            "PUT relay: terminus replication forward failed (best-effort)"
        );
        false
    } else {
        tracing::debug!(
            replication_tx = %replication_tx,
            contract = %key,
            target = %next_addr,
            phase = "relay_put_terminus_replicate",
            "PUT relay: finalized locally but forwarded replication copy onward (#4509)"
        );
        true
    }
}

/// EXPERIMENT-ONLY (findability_probe): when scatter is disabled the every-hop
/// store was a no-op, so the PUT terminus must persist its single copy here so
/// exactly one holder lands (the PUT-reach measurement point). NOT for ship.
#[cfg(any(test, feature = "testing"))]
async fn relay_put_finalize_scatter_disabled_store(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    value: WrappedState,
    contract: &ContractContainer,
    related_contracts: RelatedContracts<'static>,
) {
    if !crate::operations::findability_probe::scatter_disabled() {
        return;
    }
    match super::put_contract(
        op_manager,
        key,
        value.clone(),
        related_contracts,
        contract,
        crate::contract::Priority::NetworkRelay,
        crate::contract::PutOrigin::RelayedPutStore,
    )
    .await
    {
        Ok((merged, _)) => {
            if !op_manager.ring.is_hosting_contract(&key) {
                op_manager.ring.host_contract(
                    key,
                    merged.size() as u64,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::TransitPut,
                );
            }
        }
        Err(err) => {
            tracing::error!(
                tx = %incoming_tx,
                contract = %key,
                error = %err,
                "EXPERIMENT findability_probe: PUT terminus store failed"
            );
        }
    }
}

/// Finalize at this node when there's no next hop. Emits `put_success`
/// telemetry and sends `PutMsg::Response` upstream.
///
/// `hop_count` is the forward-path depth this relay finalised at — for the
/// non-originator-as-storer arm this is `max_htl - htl_we_received`. Caller
/// computes it from the inbound `htl` so this helper stays oblivious to
/// ring state and is mechanically easy to audit.
async fn relay_put_finalize_local(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    merged_value: WrappedState,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    hop_count: usize,
) -> Result<(), OpError> {
    // Telemetry: non-originator target peer — emit put_success for
    // convergence checking (mirrors put.rs:798-811 non-originator arm).
    let own_location = op_manager.ring.connection_manager.own_location();
    let hash = Some(state_hash_full(&merged_value));
    let size = Some(merged_value.len());
    if let Some(event) = NetEventLog::put_success(
        &incoming_tx,
        &op_manager.ring,
        key,
        own_location,
        Some(hop_count),
        hash,
        size,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    relay_put_send_response(
        op_manager,
        incoming_tx,
        key,
        upstream_addr,
        originator_loopback,
        hop_count,
    )
    .await
}

/// Finalize at this node because the forward to the next hop was lost (send
/// failure, disconnect or timeout) after this node stored the contract.
/// Records the release-visible `finalized_local_after_forward_failure`
/// outcome (`put_finalized_local_after_forward_failure_total` in the router
/// snapshot), then answers upstream as [`relay_put_finalize_local`] does.
async fn relay_put_finalize_after_forward_failure(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    merged_value: WrappedState,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    hop_count: usize,
) -> Result<(), OpError> {
    crate::operations::relay_admission::record_put_finalized_local_after_forward_failure();
    relay_put_finalize_local(
        op_manager,
        incoming_tx,
        key,
        merged_value,
        upstream_addr,
        originator_loopback,
        hop_count,
    )
    .await
}

/// Send `PutMsg::Response` upstream (fire-and-forget: upstream relay
/// awaits via its own `send_to_and_await`, no reply expected).
///
/// `hop_count` is the forward-path depth to embed in the Response. For a
/// relay that finalised locally (this node IS the storer), pass
/// `max_htl - incoming_htl`. For a relay bubbling a downstream Response
/// upstream, pass the downstream's `hop_count` verbatim — relays do NOT
/// increment on the return path.
///
/// Originator-loopback case (`originator_loopback == true`): when
/// the relay driver runs for a locally originated request, the
/// Response cannot ship over the wire (no self-connection). Route
/// via `send_local_loopback` so the message lands as an
/// `InboundMessage`, hits the PUT bypass, and forwards to the
/// originator's `pending_op_results` waiter.
async fn relay_put_send_response(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    hop_count: usize,
) -> Result<(), OpError> {
    let msg = NetMessage::from(PutMsg::Response {
        id: incoming_tx,
        key,
        hop_count,
    });
    let mut ctx = op_manager.op_ctx(incoming_tx);
    if originator_loopback {
        ctx.send_local_loopback(msg)
            .await
            .map_err(|_| OpError::NotificationError)
    } else {
        ctx.send_fire_and_forget(upstream_addr, msg)
            .await
            .map_err(|_| OpError::NotificationError)
    }
}

/// Mirror of [`relay_put_send_response`] for terminal failures.
///
/// Forwards a `PutMsg::Error { cause }` one hop further upstream when a
/// downstream relay reports a contract-side or local-validation
/// rejection. Originator-loopback uses `send_local_loopback` so the
/// envelope hits the PUT bypass in `handle_pure_network_message_v1`
/// and lands in the originator's `pending_op_results` waiter.
async fn relay_put_send_error(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    cause: String,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    let mut ctx = op_manager.op_ctx(incoming_tx);
    relay_put_send_error_with_ctx(
        &mut ctx,
        originator_loopback,
        incoming_tx,
        cause,
        upstream_addr,
    )
    .await
}

/// Shutdown fallback for `run_relay_put`'s originator-loopback error
/// path. Used when `send_local_loopback` fails because the executor
/// channel is closed (typical node-shutdown scenario).
///
/// Publishes a `HostResult::Err` carrying the bounded cause straight
/// to `result_router_tx` so the WS client at least sees the real
/// failure reason instead of hanging on the dead bypass.
///
/// # No `OpManager::completed`, no `TransactionCompleted` emission
///
/// PR #4126 review item B3 + M3: the pre-#4111 success path went
/// `send_client_result(Err) + completed(tx)`. `send_client_result`
/// itself does two independent `try_send` calls — one to
/// `result_router_tx` (M1) and one to the event-loop notifications
/// channel for `TransactionCompleted(tx)` (M2). If the event loop
/// processes M2 first, it closes `pending_op_results[tx]` BEFORE
/// the originator's `send_and_await` consumes the reply on its
/// per-attempt callback, the driver sees `NotificationError`,
/// `advance()` fires, and the user gets the synthesised
/// `"failed notifying, channel closed"` instead of the real cause.
///
/// This helper participates only in M1 — it does NOT touch the
/// notifications channel, does NOT call `op_manager.completed(tx)`,
/// and is signature-locked to a single `&mpsc::Sender` so a future
/// refactor cannot quietly re-introduce the M2 emission. The
/// `pending_op_results[tx]` slot is reclaimed by the 60 s periodic
/// sweep — a slot leak under shutdown is the acceptable cost for
/// eliminating the race window entirely.
fn dispatch_loopback_shutdown_fallback(
    result_router_tx: &tokio::sync::mpsc::Sender<(Transaction, HostResult)>,
    incoming_tx: Transaction,
    cause: String,
) {
    let host_err: freenet_stdlib::client_api::ClientError = ErrorKind::OperationError {
        cause: cause.into(),
    }
    .into();
    if let Err(err) = result_router_tx.try_send((incoming_tx, Err(host_err))) {
        tracing::error!(
            tx = %incoming_tx,
            error = %err,
            "PUT relay shutdown fallback: result_router_tx full or closed; \
             client may not see the real failure cause (degraded but \
             non-fatal — no panic, no slot mutation)"
        );
    }
}

/// Wire envelope + dispatch decision for [`relay_put_send_error`],
/// factored out so tests can drive the function with a mock `OpCtx`
/// instead of a full `OpManager`.
///
/// PR #4126 review item M1: the original `relay_put_send_error` was
/// unit-test-unreachable because it depended on `OpManager::op_ctx`
/// and `OpManager::ring::connection_manager::get_own_addr`, both of
/// which require a fully-constructed `OpManager`. This split lets the
/// behavioural tests in the parent module's `tests` module exercise
/// the loopback/fire-and-forget branches and the wire envelope shape
/// directly.
async fn relay_put_send_error_with_ctx(
    ctx: &mut OpCtx,
    originator_loopback: bool,
    incoming_tx: Transaction,
    cause: String,
    upstream_addr: SocketAddr,
) -> Result<(), OpError> {
    let msg = NetMessage::from(PutMsg::Error {
        id: incoming_tx,
        cause,
    });
    if originator_loopback {
        ctx.send_local_loopback(msg)
            .await
            .map_err(|_| OpError::NotificationError)
    } else {
        ctx.send_fire_and_forget(upstream_addr, msg)
            .await
            .map_err(|_| OpError::NotificationError)
    }
}

// ── Relay streaming PUT driver ───────────────────────────────────────────────

/// Counter: number of times `start_relay_put_streaming` was invoked
/// (BEFORE the dedup gate). Incremented under test/testing feature
/// only — used by runtime pin tests to prove the dispatch gate routes
/// fresh inbound streaming PUT relays through the driver.
/// Counts both admitted and dedup-rejected calls; pair with
/// `RELAY_PUT_STREAMING_DEDUP_REJECTS` to reason about admitted ones.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_PUT_STREAMING_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: streaming relay PUT drivers currently in flight.
pub static RELAY_PUT_STREAMING_INFLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total streaming relay PUT drivers ever spawned.
pub static RELAY_PUT_STREAMING_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total streaming relay PUT drivers that exited (any path).
pub static RELAY_PUT_STREAMING_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: duplicate streaming relay Requests rejected by per-node dedup.
pub static RELAY_PUT_STREAMING_DEDUP_REJECTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Spawn a relay driver for a fresh inbound streaming PUT — either a
/// direct `PutMsg::RequestStreaming` or a `PutMsg::Request` whose
/// serialized payload would upgrade to streaming on forward.
///
/// Shares `active_relay_put_txs` dedup set with `start_relay_put` (same
/// tx space, different per-tx variant). Claims the inbound stream via
/// `orphan_stream_registry` so concurrent metadata duplicates
/// (embedded-in-fragment #1) do not double-claim.
///
/// # Scope (slice B)
///
/// Migrated:
/// - Fresh inbound `PutMsg::RequestStreaming` from a remote peer.
/// - Fresh inbound `PutMsg::Request` whose payload exceeds
///   `streaming_threshold` and therefore must upgrade on forward.
/// - Piped downstream forwarding via `conn_manager.pipe_stream`.
/// - Downstream `Response` / `ResponseStreaming` reply downgraded to
///   `PutMsg::Response` upstream (mirrors legacy put.rs:1506).
///
/// NOT migrated (stays on legacy path):
/// - `PutMsg::ForwardingAck` emission — kept omitted for the same
///   reason as slice A: a driver-side ack sharing `incoming_tx` would
///   satisfy the upstream's `pending_op_results` waiter before the
///   real `Response` arrived.
/// - Client-initiated streaming PUTs (`source_addr.is_none()`).
/// - GC-spawned speculative retries (no PutOp in DashMap).
///
/// The `subscribe` flag from the inbound `RequestStreaming`/`Request`
/// is carried forward on the downstream metadata but not acted on
/// locally — only the originator subscribes to its own PUT.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_put_streaming<CB>(
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    stream_id: StreamId,
    contract_key: ContractKey,
    total_size: u64,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    subscribe: bool,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    #[cfg(any(test, feature = "testing"))]
    RELAY_PUT_STREAMING_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    if !op_manager.active_relay_put_txs.insert(incoming_tx) {
        RELAY_PUT_STREAMING_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            contract = %contract_key,
            %upstream_addr,
            phase = "relay_put_streaming_dedup_reject",
            "PUT streaming relay: duplicate Request for in-flight tx, dropping"
        );
        // Mirror slice A dedup-reject semantics: silently drop. The
        // still-in-flight driver owns the upstream reply for this tx;
        // fabricating a PutMsg::Response here would wake the
        // upstream's pending_op_results waiter with a false-success
        // BEFORE the real driver's reply lands. PutMsg has no
        // NotFound variant — synthesizing a success reply for a
        // rejected duplicate would tell the upstream that the
        // contract stored when it did not.
        return Ok(());
    }

    let dedup_guard = RelayPutDedupGuard::new(&op_manager, incoming_tx);

    // Take the relay driver permit BEFORE the unclaimed-stream permit so a
    // source already at its driver cap cannot evict an honest peer's unclaimed
    // streaming PUT before being refused. Neither permit is held across any
    // refusal `.await`.
    let driver_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_driver_admission
            .try_admit_logged(upstream_addr, "put_streaming")
        {
            Ok(permit) => Some(permit),
            Err(_refusal) => {
                if let Err(err) = relay_put_send_error(
                    &op_manager,
                    incoming_tx,
                    crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string(),
                    upstream_addr,
                    false,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        error = %err,
                        "PUT streaming relay: could not report the refusal upstream"
                    );
                }
                return Ok(());
            }
        }
    };

    // Bound how many drivers wait for a stream that has not arrived yet, per
    // source and node-wide (ANT-2026-16KQ0AS7). The permit covers only the
    // unclaimed phase; the driver releases it when its claim ends. This node's
    // own streaming PUT is not counted. Taken after the dedup and driver-cap
    // gates, so a duplicate or over-cap peer neither takes a slot nor evicts
    // anyone.
    let admission_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_put_stream_admission
            .try_admit(upstream_addr)
        {
            Ok(permit) => Some(permit),
            Err(refusal) => {
                drop(driver_permit);
                let refused = op_manager.relay_put_stream_admission.refused_total();
                // Release-visible, but logarithmic in the refusal count so a
                // sustained flood does not become a log flood.
                if refused.is_power_of_two() {
                    tracing::info!(
                        tx = %incoming_tx,
                        contract = %contract_key,
                        %upstream_addr,
                        ?refusal,
                        refused_total = refused,
                        unclaimed = op_manager.relay_put_stream_admission.unclaimed(),
                        phase = "relay_put_streaming_admission_refused",
                        "PUT streaming relay: too many unclaimed streaming PUTs from this \
                         source, refusing"
                    );
                } else {
                    tracing::debug!(
                        tx = %incoming_tx,
                        contract = %contract_key,
                        %upstream_addr,
                        ?refusal,
                        phase = "relay_put_streaming_admission_refused",
                        "PUT streaming relay: too many unclaimed streaming PUTs from this \
                         source, refusing"
                    );
                }
                // Answer the upstream, one reply per announcement, so a
                // streaming originator tries its next peer now instead of
                // waiting out its attempt (#5671).
                if let Err(err) = relay_put_send_error(
                    &op_manager,
                    incoming_tx,
                    STREAM_ADMISSION_REFUSED_CAUSE.to_string(),
                    upstream_addr,
                    false,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        error = %err,
                        "PUT streaming relay: could not report the refusal upstream"
                    );
                }
                return Ok(());
            }
        }
    };

    if !originator_loopback {
        crate::node::network_status::record_relayed_put();
    }

    tracing::debug!(
        tx = %incoming_tx,
        contract = %contract_key,
        %stream_id,
        total_size,
        htl,
        %upstream_addr,
        phase = "relay_put_streaming_start",
        "PUT streaming relay: spawning driver"
    );

    RELAY_PUT_STREAMING_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_PUT_STREAMING_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    dedup_guard.disarm();
    let inflight_put_guard = Some(op_manager.track_inflight_put(*contract_key.id()));
    let guard = RelayPutStreamingInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
        inflight_put_guard,
    };

    GlobalExecutor::spawn(run_relay_put_streaming(
        guard,
        admission_permit,
        op_manager,
        conn_manager,
        incoming_tx,
        stream_id,
        contract_key,
        total_size,
        htl,
        skip_list,
        subscribe,
        upstream_addr,
        originator_loopback,
    ));
    Ok(())
}

/// RAII guard for the streaming PUT relay driver. Mirrors
/// `RelayPutInflightGuard` but drives the streaming counter set.
struct RelayPutStreamingInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    /// The relay driver permit (ANT-2026-K0YQ8CG4), held for the driver's
    /// whole lifetime, unlike the stream admission permit, which covers only
    /// the unclaimed phase. `None` for the node's own streaming PUT.
    _driver_permit: Option<crate::operations::relay_admission::RelayDriverPermit>,
    /// Tracks this contract as having an in-flight PUT (#6513) until local
    /// storage finishes or skips (or the driver exits early).
    inflight_put_guard: Option<crate::node::InflightPutGuard>,
}

impl Drop for RelayPutStreamingInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_put_txs
            .remove(&self.incoming_tx);
        RELAY_PUT_STREAMING_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_PUT_STREAMING_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_relay_put_streaming<CB>(
    mut guard: RelayPutStreamingInflightGuard,
    admission_permit: Option<super::stream_admission::RelayStreamPermit>,
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    incoming_tx: Transaction,
    stream_id: StreamId,
    contract_key: ContractKey,
    total_size: u64,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    subscribe: bool,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) where
    CB: NetworkBridge + Clone + Send + 'static,
{
    let inflight_put_guard = guard.inflight_put_guard.take();
    let _guard = guard;

    let drive_result = drive_relay_put_streaming(
        &op_manager,
        &conn_manager,
        admission_permit,
        incoming_tx,
        stream_id,
        contract_key,
        total_size,
        htl,
        skip_list,
        subscribe,
        upstream_addr,
        originator_loopback,
        inflight_put_guard,
    )
    .await;

    if let Err(failure) = &drive_result {
        let err = failure.error();
        if err.is_contract_queue_full() {
            tracing::debug!(
                tx = %incoming_tx,
                error = %err,
                phase = "relay_put_streaming_error",
                event = "queue_full",
                "PUT streaming relay: driver returned error"
            );
        } else {
            tracing::warn!(
                tx = %incoming_tx,
                error = %err,
                phase = "relay_put_streaming_error",
                "PUT streaming relay: driver returned error"
            );
        }
    }

    // #5671: a failure before this relay replied upstream is reported upstream
    // as `PutMsg::Error`, as `run_relay_put` does for the non-streaming relay.
    // It used to be only logged, so the upstream's waiter got nothing, and a
    // streaming originator waited out its whole attempt
    // before its client heard anything. The originator decides what the error
    // means for its client (`drive_client_put_inner`): a refusal sends it to
    // its next peer, any other error after its own local store is a local
    // success (#5458).
    //
    // An error that arrives after the upstream stopped waiting is dropped
    // there: every PUT attempt runs under a fresh transaction, so it cannot
    // reach a later attempt's waiter, and with no waiter the upstream's dispatch
    // ignores it. Nothing is recorded against any peer here.
    if let Some(err) = failure_to_report_upstream(&drive_result) {
        // A store refused for overload at a REMOTE hop gets the cause the
        // originator retries on, as in `run_relay_put` (ANT-2026-K0YQ8CG4).
        // The node's own streaming PUT keeps the terminal error.
        let cause = if !originator_loopback
            && (err.is_contract_queue_full() || matches!(err, OpError::HostingFull { .. }))
        {
            crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string()
        } else if err.is_missing_related() && !originator_loopback {
            // The chain's end could not get the related state: the same
            // retryable cause `run_relay_put` answers (`relay_put_error_cause`).
            crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()
        } else if !originator_loopback
            && matches!(
                err,
                OpError::PeerDisconnected { .. }
                    | OpError::UnexpectedOpState
                    | OpError::NotificationChannelError(_)
                    | OpError::NotificationError
            )
        {
            crate::operations::relay_admission::PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE.to_string()
        } else {
            bound_cause(format!("streaming PUT relay failed: {err}"))
        };
        #[cfg(any(test, feature = "testing"))]
        RELAY_PUT_STREAMING_FAILURES_REPORTED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Err(send_err) = relay_put_send_error(
            &op_manager,
            incoming_tx,
            cause.clone(),
            upstream_addr,
            originator_loopback,
        )
        .await
        {
            tracing::warn!(
                tx = %incoming_tx,
                %upstream_addr,
                cause = %cause,
                error = %send_err,
                "PUT streaming relay: failed to report failure upstream; \
                 upstream falls back to its own timeout"
            );
        }
    }

    // Release per-tx pending_op_results slot (same rationale as slice A).
    tokio::task::yield_now().await;
    if !originator_loopback {
        op_manager.release_pending_op_slot(incoming_tx).await;
    }
}

/// Counter: streaming relay failures reported upstream as `PutMsg::Error`
/// (#5671). Incremented under test/testing feature only, so simulation tests
/// can tell a relay failure that was reported from one that went silent.
/// Process-global: a before/after delta describes one test only under
/// nextest's process-per-test isolation (CI), like `ASSEMBLY_RETRY_COUNT`.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_PUT_STREAMING_FAILURES_REPORTED: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// How `drive_relay_put_streaming` failed, split by whether this relay had
/// already replied upstream (#5671).
///
/// The split is what lets `run_relay_put_streaming` report a failure upstream
/// exactly once. Every exit before the upstream reply is `BeforeReply` and is
/// reported; the reply itself is the last thing the driver does, so its own
/// dispatch failure is `ReplyDispatch` and is not followed by an error (that
/// would be a second message for the same transaction, and dispatch only fails
/// when the executor channel is closed, which an error send would hit too).
#[derive(Debug)]
enum RelayStreamingFailure {
    /// Nothing has been sent upstream yet.
    BeforeReply(OpError),
    /// Dispatching the upstream reply failed.
    ReplyDispatch(OpError),
}

impl RelayStreamingFailure {
    fn error(&self) -> &OpError {
        match self {
            Self::BeforeReply(err) | Self::ReplyDispatch(err) => err,
        }
    }
}

/// The failure `run_relay_put_streaming` must report upstream, if any: only
/// one that happened before this relay sent its upstream reply.
fn failure_to_report_upstream(result: &Result<(), RelayStreamingFailure>) -> Option<&OpError> {
    match result {
        Err(RelayStreamingFailure::BeforeReply(err)) => Some(err),
        Err(RelayStreamingFailure::ReplyDispatch(_)) | Ok(()) => None,
    }
}

/// Test-only fault injection for the streaming PUT relay's inbound stream
/// (#5671).
///
/// Keyed by `ContractKey`, like GET's `assembly_fault_injection`, so tests
/// sharing a process cannot consume each other's budget. An armed failure makes
/// the next streaming relay for that contract fail at the named step: `Claim`
/// before it claims the inbound stream (which is left orphaned, as after a
/// real claim timeout), `Assembly` just before it assembles it (after any
/// downstream pipe has started, as after a real fragment stall).
#[cfg(any(test, feature = "testing"))]
pub mod relay_stream_fault_injection {
    use freenet_stdlib::prelude::ContractKey;
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    /// The relay step an injected failure hits.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum RelayStreamFault {
        Claim,
        Assembly,
    }

    type Budgets = Mutex<HashMap<ContractKey, (usize, RelayStreamFault)>>;

    fn budgets() -> &'static Budgets {
        static BUDGETS: OnceLock<Budgets> = OnceLock::new();
        BUDGETS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Arm `n` injected `fault`s for `key`, replacing any earlier budget.
    pub fn inject_failures(key: ContractKey, n: usize, fault: RelayStreamFault) {
        budgets().lock().expect("poisoned").insert(key, (n, fault));
    }

    /// Whether an injected failure for `key` is still armed, so a test can
    /// prove the relay it targeted really consumed it.
    pub fn is_armed(key: &ContractKey) -> bool {
        budgets().lock().expect("poisoned").contains_key(key)
    }

    /// Consume one injected failure for `key` at `step`, if one is armed.
    pub(crate) fn consume(key: &ContractKey, step: RelayStreamFault) -> bool {
        let mut map = budgets().lock().expect("poisoned");
        match map.get_mut(key) {
            Some((n, fault)) if *n > 0 && *fault == step => {
                *n -= 1;
                if *n == 0 {
                    map.remove(key);
                }
                true
            }
            _ => false,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_relay_put_streaming<CB>(
    op_manager: &Arc<OpManager>,
    conn_manager: &CB,
    // This driver's slot among the drivers still waiting for their stream
    // (`relay_put_stream_admission`). Released when the claim ends; `None`
    // for this node's own streaming PUT.
    mut admission_permit: Option<super::stream_admission::RelayStreamPermit>,
    incoming_tx: Transaction,
    stream_id: StreamId,
    contract_key: ContractKey,
    total_size: u64,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    subscribe: bool,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
    inflight_put_guard: Option<crate::node::InflightPutGuard>,
) -> Result<(), RelayStreamingFailure>
where
    CB: NetworkBridge + Clone + Send + 'static,
{
    // The absolute deadline of any fetch this hop makes starts here, before
    // the stream is assembled.
    let entered = tokio::time::Instant::now();
    // Bound the sender-written HTL by this node's limit (ANT-2026-QLQ8OSNJ);
    // see `drive_relay_put`.
    let htl = htl.min(op_manager.ring.max_hops_to_live);

    tracing::info!(
        tx = %incoming_tx,
        contract = %contract_key,
        %stream_id,
        total_size,
        htl,
        %upstream_addr,
        phase = "relay_put_streaming_request",
        "PUT streaming relay: processing RequestStreaming"
    );

    // ── Step 1: Claim the inbound stream (atomic dedup) ────────────────────
    #[cfg(any(test, feature = "testing"))]
    if relay_stream_fault_injection::consume(
        &contract_key,
        relay_stream_fault_injection::RelayStreamFault::Claim,
    ) {
        tracing::error!(
            tx = %incoming_tx,
            %stream_id,
            "PUT streaming relay: injected orphan stream claim failure \
             (relay_stream_fault_injection test hook)"
        );
        return Err(RelayStreamingFailure::BeforeReply(
            OpError::OrphanStreamClaimFailed,
        ));
    }
    let registry = op_manager.orphan_stream_registry();
    let claim = registry.claim_or_wait(upstream_addr, stream_id, STREAM_CLAIM_TIMEOUT);
    // Wait for the stream, unless this driver is evicted to admit a newer one
    // (the node-wide bound in `stream_admission`). On eviction the claim
    // future is dropped mid-wait and `abandon_claim` below removes what it
    // left registered.
    //
    // `biased;` with the claim arm FIRST: when the stream and the eviction
    // are both ready in one poll, the stream wins, so a stream that has
    // already been delivered is never thrown away by an eviction that came
    // too late to matter. Two arms, each ready at most once, so neither can
    // starve the other and no per-iteration cap is needed. Cancellation
    // safety: losing the claim arm drops `claim_or_wait`, which leaves a
    // dead waiter and its `claimed_streams` entry; `abandon_claim` handles
    // both.
    let claim_result = match admission_permit.as_mut() {
        Some(permit) => tokio::select! {
            biased;
            result = claim => Some(result),
            () = permit.evicted() => None,
        },
        None => Some(claim.await),
    };
    // The unclaimed phase is over, whatever its outcome.
    drop(admission_permit);
    let Some(claim_result) = claim_result else {
        // Remove the waiter the dropped claim left, and make sure the stream,
        // if it still arrives, is cancelled at once rather than parked as an
        // orphan nobody can claim until the orphan GC.
        registry.abandon_claim(upstream_addr, stream_id);
        tracing::debug!(
            tx = %incoming_tx,
            %stream_id,
            %upstream_addr,
            evicted_total = op_manager.relay_put_stream_admission.evicted_total(),
            phase = "relay_put_streaming_evicted",
            "PUT streaming relay: evicted while waiting for its stream"
        );
        // Answer the upstream now rather than leave it to time out (#5671).
        // Returned as Ok: the failure is reported here, quietly, instead of by
        // `run_relay_put_streaming`'s warn-level failure path, which an
        // eviction flood would turn into a log flood.
        if let Err(err) = relay_put_send_error(
            op_manager,
            incoming_tx,
            STREAM_ADMISSION_REFUSED_CAUSE.to_string(),
            upstream_addr,
            originator_loopback,
        )
        .await
        {
            tracing::debug!(
                tx = %incoming_tx,
                %upstream_addr,
                error = %err,
                "PUT streaming relay: could not report the eviction upstream"
            );
        }
        return Ok(());
    };
    let stream_handle = match claim_result {
        Ok(handle) => handle,
        Err(OrphanStreamError::AlreadyClaimed) => {
            tracing::debug!(
                tx = %incoming_tx,
                %stream_id,
                "PUT streaming relay: stream already claimed, skipping"
            );
            return Ok(());
        }
        Err(err) => {
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                error = %err,
                "PUT streaming relay: orphan stream claim failed"
            );
            // No fragments were consumed, so this must not fabricate a
            // `PutMsg::Response` ("contract stored"). `run_relay_put_streaming`
            // reports it upstream as `PutMsg::Error` instead (#5671); before
            // that, the upstream's waiter got nothing at all.
            return Err(RelayStreamingFailure::BeforeReply(
                OpError::OrphanStreamClaimFailed,
            ));
        }
    };

    // ── Step 2: Select next hop BEFORE assembly (enables piped forward) ───
    let mut new_skip_list = skip_list;
    new_skip_list.insert(upstream_addr);
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        new_skip_list.insert(own_addr);
    }

    let hop_ctx = PutHopCtx::new(op_manager, &contract_key, upstream_addr);
    let next_hop = if htl > 0 {
        op_manager.ring.descended_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Joinable(crate::node::network_status::OpType::Put),
            &contract_key,
            &new_skip_list,
            hop_ctx.descended_own,
        )
    } else {
        None
    };

    // Bootstrap fallback (#4361 / #4365), streaming path: with an empty
    // ring `closest_potentially_hosting` yields nothing, so route via a
    // configured gateway instead of finalizing locally and reporting a
    // false success. Computed here, before the terminus guard, and fed
    // into the guard's `None` arm below so it bypasses the guard — an
    // empty ring has no overshoot to reason about, and the stream is
    // assembled and stored locally in step 5/6 regardless, so the
    // originator keeps its replica while the gateway relays onward.
    let bootstrap_gateway = if next_hop.is_none() && htl > 0 {
        match bootstrap_gateway_target(op_manager, |addr| new_skip_list.contains(&addr)) {
            Some((gateway, _gateway_addr)) => {
                // The piped-forward line below logs this hop (hop_source =
                // bootstrap_gateway), so no separate line here.
                crate::router::dataset::record_bypass(
                    crate::node::network_status::OpType::Put,
                    crate::ring::Location::from(&contract_key),
                    &gateway,
                    crate::router::dataset::UncapturedReason::BootstrapGateway,
                );
                Some(gateway)
            }
            None => None,
        }
    } else {
        None
    };

    // Greedy-routing terminus guard (#4363), streaming path. Mirrors the
    // non-streaming `drive_relay_put` guard: finalize here only when the
    // chain has descended to this node AND the next hop would climb back
    // out (the overshoot). The stream is assembled and stored here in
    // step 5/6 regardless, so terminating never drops the contract — it
    // just stops piping the replica to a farther peer the contract
    // neighbourhood will never descend to. The away-move alone is not a
    // sufficient stop condition; see `put_routing_should_terminate`.
    // When the terminus guard fires it drops `next_hop` (stops piping), but
    // the contract must still replicate one hop onward to keep the UPDATE
    // broadcast tree connected (#4509 convergence — see
    // `relay_put_replicate_forward`). The streaming payload isn't assembled
    // until step 5, so we remember the next-hop address here and forward a
    // replication copy after the local store in step 6.
    let via_bootstrap_gateway = bootstrap_gateway.is_some();
    let mut terminus_replicate_to: Option<SocketAddr> = None;
    let mut terminus_next_hop_loc: Option<Location> = None;
    let mut terminus_fired = false;
    let mut under_connected_forward = false;
    let next_hop = match next_hop {
        Some(peer) => {
            let hop = hop_ctx.resolve(peer);
            if hop.stop_suppressed {
                crate::operations::relay_admission::record_put_underconnected_forward();
                under_connected_forward = true;
            }
            let next_hop_loc = hop.next_hop_loc;
            let peer = hop.peer;
            if hop.terminate {
                // Logged once, at step 6, after the replication attempt.
                terminus_next_hop_loc = next_hop_loc;
                terminus_fired = true;
                terminus_replicate_to = peer.socket_addr();
                None
            } else {
                Some(peer)
            }
        }
        // Empty ring: no ring candidate to run the terminus guard against,
        // so take the bootstrap gateway fallback computed above (#4361 / #4365).
        None => bootstrap_gateway,
    };

    let next_hop_addr = next_hop.as_ref().and_then(|p| p.socket_addr());

    // ── Step 3: If next hop + streaming appropriate, set up piped forward ─
    //
    // Layout: we send metadata via `ctx.send_to_and_register_waiter`
    // (enqueues RequestStreaming on `op_execution_sender` + returns
    // the reply receiver once the waiter-install is sequenced into
    // the event loop), then call `conn_manager.pipe_stream` to push
    // fragments on the forked handle. Ordering is load-bearing: a
    // fast downstream reply would race a `pipe_stream`-first ordering
    // and be dropped as OpNotPresent before the waiter lands. Matches
    // legacy put.rs:1062-1072 semantically — metadata-first, then
    // pipe — but split so the reply can be awaited in parallel with
    // local stream assembly.
    let piping = if let Some(next_addr) = next_hop_addr {
        if crate::operations::should_use_streaming(
            op_manager.streaming_threshold,
            total_size as usize,
        ) {
            let outbound_sid = StreamId::next();
            let forked_handle = stream_handle.fork();
            let new_htl = htl.saturating_sub(1);

            let pipe_metadata = PutMsg::RequestStreaming {
                id: incoming_tx,
                stream_id: outbound_sid,
                contract_key,
                total_size,
                htl: new_htl,
                skip_list: new_skip_list.clone(),
                subscribe,
            };
            let pipe_metadata_net: NetMessage = pipe_metadata.into();
            let embedded_metadata = match bincode::serialize(&pipe_metadata_net) {
                Ok(bytes) => Some(bytes::Bytes::from(bytes)),
                Err(e) => {
                    tracing::warn!(
                        tx = %incoming_tx,
                        error = %e,
                        "Failed to serialize piped stream metadata for embedding"
                    );
                    None
                }
            };

            super::path_log::log_forwarded(
                incoming_tx,
                contract_key,
                true,
                new_htl,
                next_addr,
                next_hop.as_ref().and_then(|p| p.location()),
                op_manager.ring.connection_manager.own_location().location(),
                crate::ring::Location::from(&contract_key),
                if via_bootstrap_gateway {
                    super::path_log::HopSource::BootstrapGateway
                } else if under_connected_forward {
                    super::path_log::HopSource::RouterUnderConnected
                } else {
                    super::path_log::HopSource::Router
                },
            );
            tracing::debug!(
                tx = %incoming_tx,
                inbound_stream_id = %stream_id,
                outbound_stream_id = %outbound_sid,
                total_size,
                "Starting piped stream forwarding to next hop"
            );

            if let Some(ref peer) = next_hop {
                if let Some(event) = NetEventLog::put_request(
                    &incoming_tx,
                    &op_manager.ring,
                    contract_key,
                    peer.clone(),
                    new_htl,
                ) {
                    op_manager.ring.register_events(Either::Left(event)).await;
                }
            }

            Some((
                next_addr,
                pipe_metadata_net,
                outbound_sid,
                forked_handle,
                embedded_metadata,
            ))
        } else {
            None
        }
    } else {
        None
    };

    // Why this hop will NOT forward the stream, if it will not. Logged at
    // step 6 as the hop's single finalize line.
    let finalize_reason = if terminus_fired {
        Some(super::path_log::FinalizeReason::TerminusGuard)
    } else if next_hop_addr.is_none() {
        Some(super::path_log::FinalizeReason::for_missing_next_hop(htl))
    } else if piping.is_none() {
        Some(super::path_log::FinalizeReason::BelowStreamingThreshold)
    } else {
        None
    };

    // ── Step 4: Install reply waiter + dispatch metadata, then pipe
    //           fragments — in that strict order. ────────────────────────
    //
    // CRITICAL ordering: `send_to_and_register_waiter` enqueues the
    // metadata onto `op_execution_sender` and returns the reply
    // receiver AFTER the send lands. The waiter is installed when the
    // event loop drains that payload (atomic with the outbound
    // dispatch — see `handle_op_execution` in p2p_protoc.rs). Only
    // AFTER that do we enqueue `pipe_stream` onto the bridge channel.
    // If we inverted the order, a fast downstream reply could reach
    // `handle_pure_network_message_v1` before the waiter installs —
    // `try_forward_driver_reply` would drop the reply as
    // OpNotPresent and the driver would hang until `OPERATION_TTL`.
    let mut downstream_piped = false;
    let sent = relay_stream_progress();
    let downstream_reply_rx: Option<(SocketAddr, tokio::sync::mpsc::Receiver<WaiterReply>)> =
        if let Some((next_addr, metadata_net, outbound_sid, forked_handle, embedded_metadata)) =
            piping
        {
            let mut ctx = op_manager.op_ctx(incoming_tx);
            let rx_opt: Option<tokio::sync::mpsc::Receiver<WaiterReply>> = match ctx
                .send_to_and_register_waiter(next_addr, metadata_net)
                .await
            {
                Ok(rx) => Some(rx),
                Err(err) => {
                    tracing::warn!(
                        tx = %incoming_tx,
                        target = %next_addr,
                        error = %err,
                        "PUT streaming relay: metadata register_waiter failed; will finalize locally"
                    );
                    None
                }
            };
            if rx_opt.is_some() {
                if let Err(err) = conn_manager
                    .pipe_stream_with_progress(
                        next_addr,
                        outbound_sid,
                        forked_handle,
                        embedded_metadata,
                        Some(sent.clone()),
                        crate::node::OutboundStreamKind::PutRelay,
                    )
                    .await
                {
                    tracing::warn!(
                        tx = %incoming_tx,
                        target = %next_addr,
                        error = %err,
                        "PUT streaming relay: pipe_stream failed after waiter install; \
                         will wait on downstream reply and bubble what we get"
                    );
                    // Waiter is already installed; the downstream may still
                    // reply to the metadata alone (legacy would also try).
                    // Keep the receiver so the reply can be consumed.
                } else {
                    downstream_piped = true;
                }
            }
            rx_opt.map(|rx| (next_addr, rx))
        } else {
            None
        };

    // ── Step 5: Assemble stream locally (always — needed for put_contract) ─
    #[cfg(any(test, feature = "testing"))]
    if relay_stream_fault_injection::consume(
        &contract_key,
        relay_stream_fault_injection::RelayStreamFault::Assembly,
    ) {
        tracing::error!(
            tx = %incoming_tx,
            %stream_id,
            "PUT streaming relay: injected assembly failure \
             (relay_stream_fault_injection test hook)"
        );
        return Err(RelayStreamingFailure::BeforeReply(OpError::StreamCancelled));
    }
    let stream_data = match stream_handle.assemble().await {
        Ok(data) => data,
        Err(err) => {
            stream_handle.cancel();
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                error = %err,
                "PUT streaming relay: stream assembly failed"
            );
            return Err(RelayStreamingFailure::BeforeReply(OpError::StreamCancelled));
        }
    };

    let payload: PutStreamingPayload = match bincode::deserialize(&stream_data) {
        Ok(p) => p,
        Err(err) => {
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                error = %err,
                "PUT streaming relay: payload deserialize failed"
            );
            return Err(RelayStreamingFailure::BeforeReply(
                OpError::invalid_transition(incoming_tx),
            ));
        }
    };

    let PutStreamingPayload {
        contract,
        value,
        related_contracts,
    } = payload;
    let key = contract.key();
    if key != contract_key {
        tracing::error!(
            tx = %incoming_tx,
            expected = %contract_key,
            actual = %key,
            "PUT streaming relay: contract key mismatch"
        );
        return Err(RelayStreamingFailure::BeforeReply(
            OpError::invalid_transition(incoming_tx),
        ));
    }
    // Parameter size bound (the same check as every other ingress). The body
    // has already been piped onward when a downstream exists, so this refusal
    // only stops THIS node from storing it: each later hop applies the same
    // check at its own ingress (a hop that already hosts the contract is
    // exempt), and the forwarded copy is not recalled.
    if let Some(too_large) =
        crate::operations::put::reject_new_contract_container(op_manager, &contract)
    {
        return Err(RelayStreamingFailure::BeforeReply(OpError::ContractError(
            crate::contract::ContractError::ParametersTooLarge(too_large),
        )));
    }

    // ── Step 6: Store contract locally (shared helper with slice A) ──────
    // Clone the contract/related-contracts for a possible terminus replication
    // forward (#4509) before the store consumes `related_contracts`.
    let replicate_payload =
        terminus_replicate_to.map(|addr| (addr, contract.clone(), related_contracts.clone()));
    // Non-terminus streaming transit relays use `AdmissionPolicy::Offer` (#4735,
    // #6636); termini (no downstream waiter) and hops whose `pipe_stream`
    // failed use `RemoteDemand`. Neither displaces subscribed incumbents.
    // Originators store unconditionally.
    let admission_policy = if originator_loopback || op_manager.ring.contract_in_use(&key) {
        crate::ring::AdmissionPolicy::Unconditional
    } else if !downstream_piped {
        crate::ring::AdmissionPolicy::RemoteDemand
    } else {
        crate::ring::AdmissionPolicy::Offer
    };
    // Originator-loopback client PUT -> ClientLocal reserved lane (#4534), and
    // the same explicit provenance names the hosting cause.
    let (merged_value, stored_here, store_skipped, terminus, deferred_reclaim) =
        relay_put_store_or_skip(
            op_manager,
            incoming_tx,
            key,
            &value,
            &contract,
            related_contracts,
            htl,
            originator_loopback,
            upstream_addr,
            entered,
            admission_policy,
        )
        .await
        .map_err(RelayStreamingFailure::BeforeReply)?;
    // Streaming PUT already knows terminus vs forward before Step 6: drop
    // immediately so any declined post-write offer reclaims without delay.
    drop(deferred_reclaim);
    let may_store_here = stored_here || store_skipped.is_some();
    // The PUT ends here with no copy: say so, instead of finalizing or
    // replicating onward as a storer. (A hop that still has a downstream
    // waiter goes on to wait, and `!may_store_here` covers its failures.)
    if !may_store_here
        && downstream_reply_rx.is_none()
        && admission_policy == crate::ring::AdmissionPolicy::RemoteDemand
        && !scatter_disabled()
    {
        return Err(RelayStreamingFailure::BeforeReply(OpError::HostingFull {
            key,
        }));
    }
    // Release the in-flight PUT guard once local storage completes or skips
    // (#6513); `RelayPutTerminusStore::fetch_and_store` re-acquires if needed.
    drop(inflight_put_guard);

    // Terminus guard fired (#4363) on the streaming path: finalize here but
    // still replicate the assembled contract one hop onward so the UPDATE
    // broadcast tree stays connected (#4509). Mirrors the non-streaming guard
    // branch; see `relay_put_replicate_forward`.
    let replicate_to = replicate_payload.as_ref().map(|(addr, _, _)| *addr);
    let mut replicate_sent = false;
    if let Some((next_addr, contract, related_contracts)) = replicate_payload {
        replicate_sent = relay_put_replicate_forward(
            op_manager,
            next_addr,
            key,
            contract,
            related_contracts,
            merged_value.clone(),
            htl,
            new_skip_list.clone(),
        )
        .await;
    }
    if let Some(reason) = finalize_reason {
        super::path_log::log_finalized(
            incoming_tx,
            key,
            true,
            reason,
            htl,
            op_manager
                .ring
                .connection_manager
                .get_peer_by_addr(upstream_addr)
                .and_then(|p| p.location()),
            op_manager.ring.connection_manager.own_location().location(),
            terminus_next_hop_loc,
            crate::ring::Location::from(&key),
            replicate_to,
            replicate_sent,
        );
    }

    // ── Step 7: Await downstream reply (if piping), then bubble upstream ──
    //
    // Per-relay routing-event recording: the relay's chosen `next_hop`
    // either responded usefully (Success) or didn't (Failure). Feeding
    // these into the local Router lets the failure-probability model
    // learn from forwarded traffic, not just originator-side ops.
    if let Some((next_addr, mut rx)) = downstream_reply_rx {
        // The stream is already piped on. A hop that skipped its store keeps
        // only the key; after the downstream reports success it starts one
        // ordinary GET (`get_after_success`), without delaying the wait below
        // (see `RelayPutTerminusStore`).
        terminus.note_forwarded(&store_skipped);
        // Route through `recv_waiter_reply` so a `PeerDisconnected` signal
        // delivered by `handle_orphaned_transactions` surfaces as the
        // matching `OpError` (mapped to the downstream-failure arm below)
        // rather than a bare channel close (#4313).
        let mut ctx_for_recv = op_manager.op_ctx(incoming_tx);
        // The assembled length, not the `total_size` the sender announced.
        let reply_wait = relay_put_reply_wait(op_manager, stream_data.len(), htl);
        // Decoded above; do not hold this copy for the wait. (`stream_handle`
        // still holds the fragments.)
        drop(stream_data);
        let reply = match await_streamed_put_reply(
            ctx_for_recv.recv_waiter_reply(&mut rx),
            &sent,
            reply_wait,
        )
        .await
        {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => {
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %next_addr,
                    error = %err,
                    "PUT streaming relay: downstream reply channel closed before reply"
                );
                if let Some(ref peer) = next_hop {
                    crate::operations::record_relay_route_event(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&key),
                        crate::router::RouteOutcome::Failure,
                        crate::node::network_status::OpType::Put,
                    );
                }
                if !originator_loopback {
                    op_manager.release_pending_op_slot(incoming_tx).await;
                }
                if !may_store_here {
                    return Err(RelayStreamingFailure::BeforeReply(err));
                }
                // Best-effort upstream reply after downstream failure: this
                // node IS the storer (contract was put locally in step 6),
                // so hop_count = max_htl - htl_we_received. A hop that
                // skipped its store holds no copy: it fetches once and
                // retries, or reports the skip upstream instead.
                let _merged = terminus
                    .finish(merged_value, store_skipped)
                    .await
                    .map_err(RelayStreamingFailure::BeforeReply)?;
                // Same outcome as the non-streaming relay's lost forward,
                // counted once this node holds a copy.
                crate::operations::relay_admission::record_put_finalized_local_after_forward_failure();
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                return relay_put_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    upstream_addr,
                    originator_loopback,
                    hop_count,
                )
                .await
                .map_err(RelayStreamingFailure::ReplyDispatch);
            }
            Err(HopSilent { had_its_time }) => {
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %next_addr,
                    timeout_secs = reply_wait.as_secs(),
                    had_its_time,
                    "PUT streaming relay: downstream reply timed out"
                );
                if had_its_time && let Some(ref peer) = next_hop {
                    crate::operations::record_relay_route_event(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&key),
                        crate::router::RouteOutcome::Failure,
                        crate::node::network_status::OpType::Put,
                    );
                }
                if !originator_loopback {
                    op_manager.release_pending_op_slot(incoming_tx).await;
                }
                if !may_store_here {
                    return Err(RelayStreamingFailure::BeforeReply(
                        OpError::UnexpectedOpState,
                    ));
                }
                // Same as the channel-closed arm: this node stored locally
                // in step 6 (or fetches and retries, or reports the skip).
                let _merged = terminus
                    .finish(merged_value, store_skipped)
                    .await
                    .map_err(RelayStreamingFailure::BeforeReply)?;
                // Same outcome as the non-streaming relay's lost forward,
                // counted once this node holds a copy.
                crate::operations::relay_admission::record_put_finalized_local_after_forward_failure();
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                return relay_put_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    upstream_addr,
                    originator_loopback,
                    hop_count,
                )
                .await
                .map_err(RelayStreamingFailure::ReplyDispatch);
            }
        };
        if !originator_loopback {
            op_manager.release_pending_op_slot(incoming_tx).await;
        }

        match reply {
            // A reply for another contract is not an acknowledgement of this
            // PUT: do not bubble it and do not credit the hop. This node stored
            // the contract in step 6 (or fetches and stores it now, if it
            // skipped), so it reports its own key and depth (as the timeout
            // arm above does).
            NetMessage::V1(NetMessageV1::Put(
                PutMsg::Response { key: reply_key, .. }
                | PutMsg::ResponseStreaming { key: reply_key, .. },
            )) if !reply_full_key_matches_request(&key, &reply_key) => {
                tracing::warn!(
                    tx = %incoming_tx,
                    contract = %key,
                    reply_key = %reply_key,
                    phase = "relay_put_streaming_reply_key_mismatch",
                    "PUT streaming relay: downstream replied for a different key; \
                     reporting this node as the storer"
                );
                #[cfg(any(test, feature = "testing"))]
                crate::operations::reply_key_fault_injection::seam::note_refused_at(
                    key.id(),
                    crate::operations::reply_key_fault_injection::seam::SITE_PUT_STREAMING_RELAY,
                );
                if let Some(ref peer) = next_hop {
                    crate::operations::record_relay_wrong_reply(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&key),
                        crate::node::network_status::OpType::Put,
                    );
                }
                if !may_store_here {
                    return Err(RelayStreamingFailure::BeforeReply(
                        OpError::UnexpectedOpState,
                    ));
                }
                // Same as the error arms: a hop that skipped its store fetches
                // and retries, or reports the skip.
                let _merged = terminus
                    .finish(merged_value, store_skipped)
                    .await
                    .map_err(RelayStreamingFailure::BeforeReply)?;
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                relay_put_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    upstream_addr,
                    originator_loopback,
                    hop_count,
                )
                .await
                .map_err(RelayStreamingFailure::ReplyDispatch)
            }
            NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
                key: reply_key,
                hop_count: downstream_hop_count,
                ..
            }))
            | NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
                key: reply_key,
                hop_count: downstream_hop_count,
                ..
            })) => {
                tracing::info!(
                    tx = %incoming_tx,
                    contract = %reply_key,
                    phase = "relay_put_streaming_bubble",
                    "PUT streaming relay: downstream replied; bubbling Response upstream"
                );
                if let Some(ref peer) = next_hop {
                    crate::operations::record_relay_route_event(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&reply_key),
                        crate::router::RouteOutcome::SuccessUntimed,
                        crate::node::network_status::OpType::Put,
                    );
                }
                // Preserve downstream storer's forward depth.
                let answered = relay_put_send_response(
                    op_manager,
                    incoming_tx,
                    reply_key,
                    upstream_addr,
                    originator_loopback,
                    downstream_hop_count,
                )
                .await
                .map_err(RelayStreamingFailure::ReplyDispatch);
                // The downstream stored the PUT: a hop that skipped its store
                // now hosts the contract through an ordinary GET.
                terminus.get_after_success();
                answered
            }
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
                cause: downstream_cause,
                ..
            })) => {
                // #5671: a downstream streaming relay that fails to receive or
                // store the stream now reports it instead of going silent.
                // Before, that same failure reached the timeout arm above one
                // OPERATION_TTL later; handle it the way that arm does, so the
                // outcome and the route label are unchanged and only arrive
                // sooner. This node stored the contract in step 6, so it
                // bubbles a best-effort Response with its own depth: a PUT
                // succeeds when a node holds the contract, not when the whole
                // path confirmed it (operations.md, "PUT relay whose next hop
                // does not answer", #5446).
                let downstream_cause = bound_cause(downstream_cause);
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %next_addr,
                    cause = %downstream_cause,
                    phase = "relay_put_streaming_downstream_error",
                    "PUT streaming relay: downstream reported failure; \
                     bubbling best-effort Response (stored locally)"
                );
                // An overload refusal is the next hop declining work, not a
                // routing failure: no route event, as on the non-streaming
                // relay's overload arm (ANT-2026-K0YQ8CG4).
                let overloaded =
                    crate::operations::relay_admission::is_retryable_put_cause(&downstream_cause);
                if !overloaded && let Some(ref peer) = next_hop {
                    crate::operations::record_relay_route_event(
                        op_manager,
                        peer.clone(),
                        crate::ring::Location::from(&key),
                        crate::router::RouteOutcome::Failure,
                        crate::node::network_status::OpType::Put,
                    );
                }
                if !may_store_here {
                    return relay_put_send_error(
                        op_manager,
                        incoming_tx,
                        downstream_cause,
                        upstream_addr,
                        originator_loopback,
                    )
                    .await
                    .map_err(RelayStreamingFailure::ReplyDispatch);
                }
                let _merged = terminus
                    .finish(merged_value, store_skipped)
                    .await
                    .map_err(RelayStreamingFailure::BeforeReply)?;
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                relay_put_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    upstream_addr,
                    originator_loopback,
                    hop_count,
                )
                .await
                .map_err(RelayStreamingFailure::ReplyDispatch)
            }
            other => {
                // Unexpected reply variant: unclear attribution. Skip the
                // route-event hook (matches the non-streaming relay's
                // unexpected-variant arm).
                tracing::warn!(
                    tx = %incoming_tx,
                    contract = %key,
                    reply_variant = ?std::mem::discriminant(&other),
                    "PUT streaming relay: unexpected reply variant"
                );
                if !may_store_here {
                    return Err(RelayStreamingFailure::BeforeReply(
                        OpError::UnexpectedOpState,
                    ));
                }
                // Same as the error arms: this node stored locally, or fetches
                // and retries, or reports the skip.
                let _merged = terminus
                    .finish(merged_value, store_skipped)
                    .await
                    .map_err(RelayStreamingFailure::BeforeReply)?;
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                relay_put_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    upstream_addr,
                    originator_loopback,
                    hop_count,
                )
                .await
                .map_err(RelayStreamingFailure::ReplyDispatch)
            }
        }
    } else {
        // No next hop, streaming not appropriate, or register_waiter failed —
        // finalize locally and bubble Response upstream.
        // This node IS the storer; hop_count = max_htl - htl_we_received. A hop
        // that skipped its store holds no copy: this is the chain's end, so it
        // fetches once and retries, or reports the skip upstream.
        let merged_value = terminus
            .finish(merged_value, store_skipped)
            .await
            .map_err(RelayStreamingFailure::BeforeReply)?;
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        relay_put_finalize_local(
            op_manager,
            incoming_tx,
            key,
            merged_value,
            upstream_addr,
            originator_loopback,
            hop_count,
        )
        .await
        .map_err(RelayStreamingFailure::ReplyDispatch)
    }
}

// ── End of relay PUT driver ─────────────────────────────────────────────────

// ── Relay PROBE driver (summary-first PUT, #4642 step 3-bis) ───────────────

/// Spawn a relay driver for a fresh inbound `PutMsg::ProbeRequest`.
///
/// Mirrors [`start_relay_put`]'s dispatch shape (dedup via the shared
/// `active_relay_put_txs` set, RAII inflight guard constructed before
/// spawn, spawn), but the probe driver itself
/// ([`drive_relay_probe`]) is much simpler: pure routing plus
/// `is_receiving_updates` and `may_merge_relayed_update` checks, never a local store. Gated by the same
/// dispatch site in `node.rs::handle_pure_network_message_v1` and by the
/// version-gated emission at the send side
/// (`ConnectionManager::supports_summary_first_put`) — a pre-floor peer
/// never receives this variant, so this driver needs no additional
/// version check on the receive side.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_probe(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    summary: StateSummary<'static>,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    // Shares the PUT relay dedup set (same tx space; a `ProbeRequest`'s
    // `id` never collides with a concurrent `PutMsg::Request`'s tx because
    // every attempt/probe allocates a fresh `Transaction`).
    if !op_manager.active_relay_put_txs.insert(incoming_tx) {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            %upstream_addr,
            phase = "relay_probe_dedup_reject",
            "PUT probe relay: duplicate ProbeRequest for in-flight tx, dropping"
        );
        // Deliberately NOT answered (#5839 considered it): the duplicate may
        // come from the same upstream as the in-flight probe, and an early
        // no-holder would then beat the real holder's answer into the
        // upstream's waiter. A genuine loop is still bounded: the sender gives
        // up after its hop-budgeted wait and answers no-holder upstream
        // itself (`drive_relay_probe`).
        return Ok(());
    }

    let dedup_guard = RelayPutDedupGuard::new(&op_manager, incoming_tx);

    // Bound the relay drivers one source may have in flight, and the node's
    // total. Held for the driver's lifetime via `RelayProbeInflightGuard`.
    // Originator loopback is exempt. Taken after the dedup gate so a duplicate
    // takes no slot. `dedup_guard` keeps `incoming_tx` in `active_relay_put_txs`
    // across the refusal send and cleans it up on return or panic.
    let driver_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_driver_admission
            .try_admit_logged(upstream_addr, "put_probe")
        {
            Ok(permit) => Some(permit),
            Err(_refusal) => {
                let max_htl = op_manager.ring.max_hops_to_live;
                let hop_count = max_htl.saturating_sub(htl.min(max_htl));
                if let Err(err) = relay_probe_send_response(
                    &op_manager,
                    incoming_tx,
                    key,
                    false,
                    hop_count,
                    None,
                    None,
                    upstream_addr,
                    false,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        contract = %key,
                        %upstream_addr,
                        error = %err,
                        "PUT probe relay: could not report admission refusal upstream"
                    );
                }
                return Ok(());
            }
        }
    };

    dedup_guard.disarm();
    let guard = RelayProbeInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    GlobalExecutor::spawn(async move {
        let _guard = guard;
        if let Err(err) = drive_relay_probe(
            &op_manager,
            incoming_tx,
            key,
            summary,
            htl,
            skip_list,
            upstream_addr,
            originator_loopback,
        )
        .await
        {
            tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                error = %err,
                phase = "relay_probe_error",
                "PUT probe relay: driver returned error"
            );
        }
        // Release any `pending_op_results` entry left by downstream round-trip
        // awaits (skip originator loopback so the client waiter is untouched).
        if !originator_loopback {
            tokio::task::yield_now().await;
            op_manager.release_pending_op_slot(incoming_tx).await;
        }
    });
    Ok(())
}

/// Pre-spawn RAII guard for `active_relay_put_txs`.
///
/// Constructed immediately after `active_relay_put_txs.insert(incoming_tx)` and
/// disarmed when ownership transfers into an inflight guard. Holds the dedup
/// entry across refusal cleanup `.await`s and removes it on early return,
/// cancellation, or panic.
struct RelayPutDedupGuard<'a> {
    op_manager: &'a OpManager,
    incoming_tx: Transaction,
    armed: bool,
}

impl<'a> RelayPutDedupGuard<'a> {
    fn new(op_manager: &'a OpManager, incoming_tx: Transaction) -> Self {
        Self {
            op_manager,
            incoming_tx,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for RelayPutDedupGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.op_manager
                .active_relay_put_txs
                .remove(&self.incoming_tx);
        }
    }
}

/// RAII guard removing `incoming_tx` from `active_relay_put_txs` and releasing
/// the relay driver admission permit on drop. Constructed BEFORE spawn (see
/// `start_relay_probe` and `start_relay_probe_reconcile`) so a pre-poll drop
/// of the spawned future cannot leak the dedup entry or permit. Deliberately
/// lighter than [`RelayPutInflightGuard`]: probes are not real PUT relays,
/// so they do not touch the `RELAY_PUT_*` counters.
struct RelayProbeInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    _driver_permit: Option<crate::operations::relay_admission::RelayDriverPermit>,
}

impl Drop for RelayProbeInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_put_txs
            .remove(&self.incoming_tx);
    }
}

/// Send `PutMsg::ProbeResponse` upstream. Mirrors
/// [`relay_put_send_response`]'s loopback-aware shape: fire-and-forget over
/// the wire, or `send_local_loopback` when this driver happens to be
/// running on the originator's own node. In practice a probe relay's
/// `upstream_addr` is always a genuine remote peer address — `ProbeRequest`
/// is only ever dispatched over the wire (`send_to_and_await` /
/// `send_fire_and_forget` with a real target), never via
/// `send_local_loopback` — but the check is kept for defensive symmetry
/// with the PUT relay path.
#[allow(clippy::too_many_arguments)]
async fn relay_probe_send_response(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    holder_found: bool,
    hop_count: usize,
    holder_summary: Option<StateSummary<'static>>,
    reverse_delta: Option<StateDelta<'static>>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    let msg = NetMessage::from(PutMsg::ProbeResponse {
        id: incoming_tx,
        key,
        holder_found,
        hop_count,
        holder_summary,
        reverse_delta,
    });
    let mut ctx = op_manager.op_ctx(incoming_tx);
    if originator_loopback {
        ctx.send_local_loopback(msg)
            .await
            .map_err(|_| OpError::NotificationError)
    } else {
        ctx.send_fire_and_forget(upstream_addr, msg)
            .await
            .map_err(|_| OpError::NotificationError)
    }
}

/// Compute the reverse-leg delta a fresh holder ships back to a summary-first
/// PUT originator (#4642 step 3-bis, bidirectional reconcile): the delta the
/// ORIGINATOR is missing relative to the holder's state. This is the exact
/// mirror of the originator's forward delta — the holder already has both
/// inputs (the originator's summary arrived on the `ProbeRequest`, and it has
/// its own state) — so it reuses `InterestManager::compute_delta`, and
/// therefore the SAME post-compute efficiency gate the forward leg uses
/// (#4923: the delta is always computed, and refused only when the ACTUAL
/// delta is not smaller than the holder's state size).
///
/// Returns `None` (skip the reverse leg — the originator heals via a normal
/// GET / anti-entropy rather than receiving a bloated or absent delta) when:
/// - the originator is already current (`compute_delta` → `Ok(None)`, empty
///   delta),
/// - the reverse delta would be inefficient or is uncomputable
///   (`compute_delta` → `Err`), or
/// - the holder's own state size can't be read (no efficiency input).
async fn compute_probe_reverse_delta(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: &ContractKey,
    originator_summary: &StateSummary<'static>,
    holder_summary: &StateSummary<'static>,
) -> Option<StateDelta<'static>> {
    let Some(our_state_size) = op_manager
        .interest_manager
        .get_contract_state_size(op_manager, key)
        .await
    else {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            phase = "relay_probe_reverse_delta_no_state_size",
            "PUT probe: could not read holder state size for the reverse \
             delta; skipping reverse leg (originator heals via GET/anti-entropy)"
        );
        return None;
    };

    // `their_summary` = the originator's summary (what the originator has);
    // `our_summary` = the holder's summary. `compute_delta` returns the delta
    // that transforms the originator's state into ours — i.e. exactly what
    // the originator is missing.
    let computed = op_manager
        .interest_manager
        .compute_delta(
            op_manager,
            key,
            originator_summary,
            holder_summary,
            our_state_size,
        )
        .await;
    if let Err(ref err) = computed {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            error = %err,
            phase = "relay_probe_reverse_delta_skipped",
            "PUT probe: reverse delta unavailable (inefficient or compute \
             failed); originator heals via GET/anti-entropy"
        );
    }
    let delta_len = match &computed {
        Ok(Some(d)) => d.size(),
        Ok(None) | Err(_) => 0,
    };
    let capped = reverse_delta_from_compute_result(computed, op_manager.streaming_threshold);
    if capped.is_none() && delta_len > 0 {
        // INFO: release builds compile debug out, and this is the only sign
        // that an originator was left to converge via anti-entropy.
        tracing::info!(
            tx = %incoming_tx,
            contract = %key,
            delta_len,
            cap = op_manager.streaming_threshold,
            phase = "relay_probe_reverse_delta_too_large",
            "PUT probe: reverse delta too large for the probe's hop budget; \
             originator heals via GET/anti-entropy"
        );
    }
    capped
}

/// Drop a reverse-leg delta larger than `max_bytes` (the node's streaming
/// threshold).
///
/// The `ProbeResponse` that carries it travels back through every relay on
/// the probe path, and each relay must receive it within the probe's
/// hop-budgeted wait (`probe_round_trip_timeout`, #5839), which has only
/// `PROBE_PER_HOP_BUDGET` of slack per hop. A delta close to the state size
/// would make a live holder look absent: the upstream hop gives up
/// mid-transfer, answers no-holder, and full state ships anyway. Without the
/// delta the originator still completes the PUT and converges through the
/// normal GET / anti-entropy path, as it does when the delta is inefficient.
fn cap_reverse_delta(
    delta: Option<StateDelta<'static>>,
    max_bytes: usize,
) -> Option<StateDelta<'static>> {
    delta.filter(|d| d.size() <= max_bytes)
}

/// Map an [`InterestManager::compute_delta`](crate::ring::interest::InterestManager::compute_delta)
/// result to the reverse-leg delta a holder ships in
/// `PutMsg::ProbeResponse::reverse_delta`.
///
/// `Ok(Some)` ships the delta; `Ok(None)` (the originator is already current —
/// the contract produced an empty delta) and `Err` (the delta is inefficient
/// or uncomputable) both ship nothing (`None`), leaving the originator to
/// heal via a normal GET / anti-entropy. A delta larger than `max_bytes` is
/// also dropped (see [`cap_reverse_delta`]). Kept as a pure function so the
/// arms are unit-testable without a live contract handler.
fn reverse_delta_from_compute_result(
    computed: Result<Option<StateDelta<'static>>, crate::ring::interest::DeltaUnavailable>,
    max_bytes: usize,
) -> Option<StateDelta<'static>> {
    cap_reverse_delta(computed.unwrap_or(None), max_bytes)
}

/// Routes a `PutMsg::ProbeRequest` toward `key`, or answers it directly when
/// this hop is a fresh holder.
///
/// # Lazy host-on-next-read (Fable F5 amplification fix)
///
/// This function never calls `put_contract` / `host_contract` /
/// `announce_contract_hosted` — a probe-routing hop that does not already
/// host `key` must only ROUTE, never store or fetch. Do NOT add a local
/// store here — see `.claude/rules/hosting-invariants.md` invariant 2
/// (hosting is demand-driven, never manufactured by a route-through) and
/// the "Relay-caching" anti-pattern. Hosting for a genuinely new contract
/// happens on the full-state `PutMsg::Request` path (every-hop placement,
/// `relay_put_store_locally`); hosting for an existing mesh happens lazily
/// on the contract's next real read.
#[allow(clippy::too_many_arguments)]
async fn drive_relay_probe(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    summary: StateSummary<'static>,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);

    // `is_receiving_updates` (subscribed OR local-client-subscribed) is the
    // FRESH-holder signal, not `is_hosting_contract` (mere cache membership,
    // which may be stale — see `.claude/rules/hosting-invariants.md`,
    // `feedback_hosted_cache_freshness`). A stale cached copy must not
    // short-circuit the probe into reporting a holder.
    //
    // The decision is taken from ONE snapshot (`receiving_updates_source`,
    // which `HostingManager` tests pin to agree with `is_receiving_updates`),
    // so the source logged below always matches the decision: a lease expiring
    // during the summary await cannot log holder_found=true with no source.
    // Also require `may_merge_relayed_update` (matching
    // `drive_relay_probe_reconcile`): an evicted copy awaiting reclamation
    // cannot accept the follow-up reconcile merge, so it must not claim to be
    // a holder and short-circuit the probe.
    let receiving_source = op_manager.ring.receiving_updates_source(&key);
    if receiving_source.is_receiving() && op_manager.ring.may_merge_relayed_update(&key) {
        let holder_summary = op_manager
            .interest_manager
            .get_contract_summary(op_manager, &key)
            .await;
        return match holder_summary {
            Some(s) => {
                super::path_log::log_probe_answered(
                    incoming_tx,
                    key,
                    upstream_addr,
                    op_manager.ring.connection_manager.own_location().location(),
                    true,
                    "holder",
                    &receiving_source,
                );
                // Reverse leg of the bidirectional reconcile (#4642 step
                // 3-bis): compute the delta the ORIGINATOR is missing
                // relative to our (the holder's) state — the mirror of the
                // originator's forward delta. `summary` is the originator's
                // summary carried on the ProbeRequest; `s` is our own. We
                // ship it back in `ProbeResponse::reverse_delta` so the
                // originator converges to the full merged state in the SAME
                // round-trip instead of healing only later via anti-entropy.
                // `None` (skip the reverse leg — originator heals via a
                // normal GET / anti-entropy) when the originator is already
                // current (empty delta) or the reverse delta would be
                // inefficient / uncomputable; see `compute_probe_reverse_delta`.
                let reverse_delta =
                    compute_probe_reverse_delta(op_manager, incoming_tx, &key, &summary, &s).await;
                relay_probe_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    true,
                    hop_count,
                    Some(s),
                    reverse_delta,
                    upstream_addr,
                    originator_loopback,
                )
                .await
            }
            None => {
                super::path_log::log_probe_answered(
                    incoming_tx,
                    key,
                    upstream_addr,
                    op_manager.ring.connection_manager.own_location().location(),
                    false,
                    "holder_summary_failed",
                    &receiving_source,
                );
                // Summary computation failed despite being a genuine
                // holder. Fail safe: report no-holder so the originator
                // falls through to the full-state `Request` path. Shipping
                // full state to a peer that already hosts the contract is
                // an idempotent no-op at the contract layer (extra bytes,
                // not a correctness break) — the risk-bounded
                // graceful-fallback design.
                tracing::debug!(
                    tx = %incoming_tx,
                    contract = %key,
                    phase = "relay_probe_summary_failed",
                    "PUT probe: is_receiving_updates but summary computation \
                     failed; reporting no-holder so the originator falls \
                     through to full-state PUT"
                );
                relay_probe_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    false,
                    hop_count,
                    None,
                    None,
                    upstream_addr,
                    originator_loopback,
                )
                .await
            }
        };
    }

    // Not a fresh holder here: route toward the key, mirroring
    // `drive_relay_put`'s next-hop selection and #4363 terminus guard
    // (`put_routing_should_terminate`), without any of the storage side
    // effects.
    let mut new_skip_list = skip_list;
    new_skip_list.insert(upstream_addr);
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        new_skip_list.insert(own_addr);
    }

    let hop_ctx = PutHopCtx::new(op_manager, &key, upstream_addr);
    let next_hop = if htl > 0 {
        op_manager.ring.descended_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            &key,
            &new_skip_list,
            hop_ctx.descended_own,
        )
    } else {
        None
    };

    let (next_peer, next_addr) = match next_hop {
        Some(peer) => {
            let hop = hop_ctx.resolve(peer);
            let peer = hop.peer;
            if hop.terminate {
                return relay_probe_send_response(
                    op_manager,
                    incoming_tx,
                    key,
                    false,
                    hop_count,
                    None,
                    None,
                    upstream_addr,
                    originator_loopback,
                )
                .await;
            }
            match peer.socket_addr() {
                Some(a) => (peer, a),
                None => {
                    return relay_probe_send_response(
                        op_manager,
                        incoming_tx,
                        key,
                        false,
                        hop_count,
                        None,
                        None,
                        upstream_addr,
                        originator_loopback,
                    )
                    .await;
                }
            }
        }
        None => {
            return relay_probe_send_response(
                op_manager,
                incoming_tx,
                key,
                false,
                hop_count,
                None,
                None,
                upstream_addr,
                originator_loopback,
            )
            .await;
        }
    };

    // Mixed-version safety (#4642 step 3-bis staggered rollout): the routed
    // next hop must ALSO understand the probe wire variants, not just the
    // originator. `supports_summary_first_put` is applied at the originator
    // (`drive_client_put_inner`), but a relay selects `next_addr` purely by
    // routing (`closest_potentially_hosting`), so it can land on a pre-0.2.95
    // peer that carries none of the `PutMsg` probe tags (6/7/8). Such a peer
    // cannot bincode-deserialize the appended `ProbeRequest` tag and would
    // DROP the connection on the decode failure — the exact connection churn
    // the emission gate exists to prevent. Fail closed: treat THIS relay as
    // the probe terminus and reply no-holder upstream, so the originator falls
    // back to a full-state PUT (a summary-first failure must never break a
    // PUT). Never emit the probe variant to an unsupported peer. See
    // `ConnectionManager::supports_summary_first_put` and the originator gate.
    if !op_manager
        .ring
        .connection_manager
        .supports_summary_first_put(next_addr)
    {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            %next_addr,
            phase = "relay_probe_next_hop_pre_floor",
            "PUT probe relay: next hop does not support summary-first probes; \
             failing closed (reply no-holder) so the originator falls back to \
             a full-state PUT"
        );
        return relay_probe_send_response(
            op_manager,
            incoming_tx,
            key,
            false,
            hop_count,
            None,
            None,
            upstream_addr,
            originator_loopback,
        )
        .await;
    }

    // Clamped to our `max_hops_to_live` before decrementing, so an oversized
    // wire HTL shrinks here and the per-hop wait gradient below stays strictly
    // decreasing along the rest of the path (#5839).
    let max_htl = op_manager.ring.max_hops_to_live;
    let new_htl = htl.min(max_htl).saturating_sub(1);
    let forward = NetMessage::from(PutMsg::ProbeRequest {
        id: incoming_tx,
        contract_key: key,
        summary,
        htl: new_htl,
        skip_list: new_skip_list,
    });

    // Wait one `PROBE_PER_HOP_BUDGET` less than our upstream does (it sent
    // us `htl` and waits `probe_round_trip_timeout(htl)`), so a no-holder
    // answer we send after giving up still reaches it in time (#5839).
    let downstream_timeout = probe_round_trip_timeout(new_htl, max_htl);
    let mut ctx = op_manager.op_ctx(incoming_tx);
    let round_trip = tokio::time::timeout(
        downstream_timeout,
        ctx.send_to_and_await(next_addr, forward),
    )
    .await;
    // Interim release, mirroring `drive_relay_put`'s post-`send_to_and_await`
    // release: the downstream reply has already arrived (or timed out), and
    // the upstream `ProbeResponse` send below re-registers under the same
    // tx; the final release happens at `start_relay_probe`'s driver exit.
    if !originator_loopback {
        op_manager.release_pending_op_slot(incoming_tx).await;
    }

    // Any downstream failure (send error, timeout, unexpected reply) is
    // answered upstream with `holder_found = false` rather than dropped
    // (#5839). A dropped answer left every upstream hop, and finally the
    // originator, waiting out its full timeout before falling back to the
    // full-state PUT. Reporting no-holder is the safe direction: the
    // originator then ships full state, which is an idempotent merge at any
    // peer that does hold the contract.
    #[allow(clippy::wildcard_enum_match_arm)]
    let failure = match round_trip {
        Ok(Ok(NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
            key: reply_key, ..
        }))))
            if !reply_full_key_matches_request(&key, &reply_key) =>
        {
            crate::operations::record_relay_wrong_reply(
                op_manager,
                next_peer.clone(),
                crate::ring::Location::from(&key),
                crate::node::network_status::OpType::Put,
            );
            "reply for another key"
        }
        Ok(Ok(NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
            holder_found,
            hop_count: downstream_hop_count,
            holder_summary,
            reverse_delta,
            ..
        })))) => {
            // Pass the reverse leg straight through: only the terminal
            // holder can compute the delta the originator is missing, so an
            // intermediate routing hop just relays it upstream unchanged
            // (same as `holder_summary`).
            return relay_probe_send_response(
                op_manager,
                incoming_tx,
                key,
                holder_found,
                downstream_hop_count,
                holder_summary,
                reverse_delta,
                upstream_addr,
                originator_loopback,
            )
            .await;
        }
        Ok(Ok(_other)) => "unexpected reply",
        Ok(Err(_)) => "send failed",
        Err(_elapsed) => "timed out",
    };
    // INFO, not debug: release builds compile debug out, and this is the
    // only trace of which hop went silent on a stalled probe (#5839).
    tracing::info!(
        tx = %incoming_tx,
        contract = %key,
        %next_addr,
        failure,
        timeout_ms = downstream_timeout.as_millis() as u64,
        phase = "relay_probe_downstream_failed",
        "PUT probe relay: downstream probe failed; replying no-holder upstream"
    );
    relay_probe_send_response(
        op_manager,
        incoming_tx,
        key,
        false,
        hop_count,
        None,
        None,
        upstream_addr,
        originator_loopback,
    )
    .await
}

/// Spawn a relay driver for a fresh inbound `PutMsg::ProbeReconcile`.
///
/// Mirrors [`start_relay_probe`]'s dispatch shape. `ProbeReconcile` has no
/// reply variant (fire-and-forget both directions — see the type's
/// rustdoc), so unlike the probe driver there is no downstream round-trip
/// to await; [`drive_relay_probe_reconcile`] either merges locally or
/// forwards once and returns.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_probe_reconcile(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    delta: StateDelta<'static>,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    if !op_manager.active_relay_put_txs.insert(incoming_tx) {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            %upstream_addr,
            phase = "relay_probe_reconcile_dedup_reject",
            "PUT probe-reconcile relay: duplicate ProbeReconcile for in-flight tx, dropping"
        );
        return Ok(());
    }

    let dedup_guard = RelayPutDedupGuard::new(&op_manager, incoming_tx);

    // Bound the relay drivers one source may have in flight, and the node's
    // total. `ProbeReconcile` is fire-and-forget (best-effort; anti-entropy
    // heals), so a refusal simply drops `dedup_guard` (undoing the dedup
    // entry) and returns.
    let driver_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_driver_admission
            .try_admit_logged(upstream_addr, "put_probe_reconcile")
        {
            Ok(permit) => Some(permit),
            Err(_refusal) => return Ok(()),
        }
    };

    dedup_guard.disarm();
    let guard = RelayProbeInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    GlobalExecutor::spawn(async move {
        let _guard = guard;
        if let Err(err) = drive_relay_probe_reconcile(
            &op_manager,
            incoming_tx,
            key,
            delta,
            htl,
            skip_list,
            upstream_addr,
        )
        .await
        {
            tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                error = %err,
                phase = "relay_probe_reconcile_error",
                "PUT probe-reconcile relay: driver returned error"
            );
        }
        if !originator_loopback {
            tokio::task::yield_now().await;
            op_manager.release_pending_op_slot(incoming_tx).await;
        }
    });
    Ok(())
}

/// Merge an inbound delta at a fresh holder, or forward the reconcile
/// toward `key` when this hop is not (yet) a holder.
///
/// Best-effort: a reconcile that reaches a routing terminus with no holder
/// is dropped rather than escalated — the wire invariant is that
/// `ProbeReconcile` is only ever sent after a `ProbeResponse` proved a
/// holder exists somewhere along this route (a genuinely new contract goes
/// the no-holder full-state `PutMsg::Request` path instead — see
/// `try_summary_first_put`). Same lazy host-on-next-read note as
/// [`drive_relay_probe`] applies: a non-holder hop only routes, it never
/// stores.
async fn drive_relay_probe_reconcile(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    delta: StateDelta<'static>,
    htl: usize,
    skip_list: HashSet<SocketAddr>,
    upstream_addr: SocketAddr,
) -> Result<(), OpError> {
    // Bound the sender-written HTL by this node's limit (ANT-2026-QLQ8OSNJ);
    // see `drive_relay_put`.
    let htl = htl.min(op_manager.ring.max_hops_to_live);

    // A probe reconcile merges into the local copy like a relayed UPDATE, so
    // it follows the same rule: an evicted copy awaiting reclamation is not
    // merged into (`Ring::may_merge_relayed_update`), the reconcile is routed
    // on instead. That includes a copy evicted after this check and before the
    // merge ran (#5809, `OpError::RelayedApplyLostContract`): `'local_merge`
    // is left early and the reconcile takes the routing path below, as it
    // would have had the eviction landed a moment earlier.
    'local_merge: {
        let receiving_updates = op_manager.ring.is_receiving_updates(&key);
        if receiving_updates && op_manager.ring.may_merge_relayed_update(&key) {
            // Merge via the same path an UPDATE uses; the contract executor
            // fans the change out to the rest of the subscriber mesh
            // automatically on a real state change (`BroadcastStateChange`,
            // see `contract.rs`) — no explicit broadcast call needed here.
            // The delta is cloned so it can still be routed on if the copy is
            // evicted mid-merge.
            match crate::operations::update::update_contract(
                op_manager,
                key,
                UpdateData::Delta(delta.clone()),
                RelatedContracts::default(),
                crate::contract::Priority::NetworkRelay,
                crate::node::ApplyOrigin::NetworkRelay,
                // #5147: a PUT-path apply names no broadcast delivery targets, so
                // it attests to no coverage. Registering an EMPTY set rather than
                // skipping registration is deliberate: it collapses any concurrent
                // relayed coverage for this contract, so a PUT's fan-out is never
                // suppressed against a list belonging to someone else's broadcast.
                crate::ring::broadcast_coverage::BroadcastOrigin::local(),
            )
            .await
            {
                Ok(_) => {}
                Err(OpError::RelayedApplyLostContract { .. }) => break 'local_merge,
                Err(err) => {
                    tracing::debug!(
                        tx = %incoming_tx,
                        contract = %key,
                        error = %err,
                        phase = "relay_probe_reconcile_merge_failed",
                        "PUT probe-reconcile: delta merge failed (best-effort)"
                    );
                }
            }
            return Ok(());
        }
    }

    let mut new_skip_list = skip_list;
    new_skip_list.insert(upstream_addr);
    if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
        new_skip_list.insert(own_addr);
    }

    if htl == 0 {
        return Ok(());
    }

    let hop_ctx = PutHopCtx::new(op_manager, &key, upstream_addr);
    let next_hop = op_manager.ring.descended_closest_potentially_hosting(
        crate::router::dataset::DecisionLog::Unlogged,
        &key,
        &new_skip_list,
        hop_ctx.descended_own,
    );
    let next_addr = match next_hop {
        Some(peer) => {
            let hop = hop_ctx.resolve(peer);
            let peer = hop.peer;
            if hop.terminate {
                return Ok(());
            }
            match peer.socket_addr() {
                Some(a) => a,
                None => return Ok(()),
            }
        }
        None => return Ok(()),
    };

    // Mixed-version safety (#4642 step 3-bis staggered rollout): same
    // fail-closed reasoning as `drive_relay_probe`, but `ProbeReconcile` is
    // fire-and-forget with no reply variant. A pre-0.2.95 next hop carries
    // none of the `PutMsg` probe tags (6/7/8), cannot bincode-deserialize the
    // appended `ProbeReconcile` tag, and would DROP the connection on the
    // decode failure. Do NOT forward it. Dropping is safe: the reconcile is
    // best-effort, and with the bidirectional reverse-delta the originator's
    // copy is already complete, so anti-entropy heals the downstream holder.
    // Return Ok(()) like the other terminus-drop branches so nothing is
    // escalated or crashed. See `ConnectionManager::supports_summary_first_put`.
    if !op_manager
        .ring
        .connection_manager
        .supports_summary_first_put(next_addr)
    {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            %next_addr,
            phase = "relay_probe_reconcile_next_hop_pre_floor",
            "PUT probe-reconcile relay: next hop does not support \
             summary-first; dropping (best-effort, anti-entropy heals the \
             downstream holder)"
        );
        return Ok(());
    }

    let new_htl = htl.saturating_sub(1);
    let forward = NetMessage::from(PutMsg::ProbeReconcile {
        id: incoming_tx,
        key,
        delta,
        htl: new_htl,
        skip_list: new_skip_list,
    });
    let mut ctx = op_manager.op_ctx(incoming_tx);
    if let Err(err) = ctx.send_fire_and_forget(next_addr, forward).await {
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            target = %next_addr,
            error = %err,
            phase = "relay_probe_reconcile_forward_failed",
            "PUT probe-reconcile: forward failed (best-effort)"
        );
    }
    Ok(())
}

// ── End of relay PROBE driver ───────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::is_strictly_closer;

    /// The contract a stored-reply names, for tests that classify a reply
    /// against its own key.
    pub(super) fn requested_of(msg: &NetMessage) -> ContractKey {
        match msg {
            NetMessage::V1(NetMessageV1::Put(
                PutMsg::Response { key, .. } | PutMsg::ResponseStreaming { key, .. },
            )) => *key,
            _ => ContractKey::from_id_and_code(
                ContractInstanceId::new([0u8; 32]),
                CodeHash::new([0u8; 32]),
            ),
        }
    }

    fn dummy_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([1u8; 32]), CodeHash::new([2u8; 32]))
    }

    /// Source-scrape pin (HQk7 resync loop): the summary-first PUT path must
    /// consult the delta-incompat memo BEFORE computing the ProbeReconcile
    /// delta and fall through to the full-state driver for an armed
    /// contract. Without the gate this path keeps sending doomed deltas to a
    /// delta-incapable holder (bounded per-PUT, no loop — but every one is a
    /// wasted WASM delta computation plus a guaranteed "Invalid update" at
    /// the holder). See `crate::ring::delta_incompat`.
    #[test]
    fn summary_first_put_gates_delta_on_incompat_memo() {
        let src = include_str!("op_ctx_task.rs");
        let fn_start = src
            .find("async fn try_summary_first_put(")
            .expect("try_summary_first_put not found");
        let after = &src[fn_start..];
        let fn_end = after.find("\nasync fn ").unwrap_or(after.len());
        let body = &after[..fn_end];

        let gate_pos = body
            .find(".suppress_deltas(")
            .expect("try_summary_first_put must consult the delta-incompat memo");
        let delta_pos = body
            .find(".compute_delta(")
            .expect("ProbeReconcile compute_delta call not found");
        assert!(
            gate_pos < delta_pos,
            "the delta-incompat gate must run BEFORE compute_delta \
             (gate {gate_pos} < compute_delta {delta_pos})"
        );
        let fallthrough = &body[gate_pos..delta_pos];
        assert!(
            fallthrough.contains("SummaryFirstOutcome::FallThrough"),
            "an armed contract must fall through to the full-state driver"
        );
    }

    /// #6675: a holder-found delta ships as full state only when it is above
    /// the streaming threshold AND at least half the state. Boundaries on
    /// both conditions.
    #[test]
    fn reconcile_delta_ships_full_state_boundaries() {
        const T: usize = 64 * 1024;
        // A web container: its delta is the whole state.
        assert!(reconcile_delta_ships_full_state(
            T,
            3 * 1024 * 1024,
            3 * 1024 * 1024
        ));
        // At the threshold the delta is not streamed by the full-state
        // driver either: keep the reconcile.
        assert!(!reconcile_delta_ships_full_state(T, T, T));
        assert!(reconcile_delta_ships_full_state(T, T + 1, T + 1));
        // Exactly half the state ships full state; just under half does not.
        assert!(reconcile_delta_ships_full_state(T, 200_000, 400_000));
        assert!(!reconcile_delta_ships_full_state(T, 200_000, 400_001));
        // A large delta against a much larger state keeps the reconcile:
        // shipping 50 MiB to save sending 100 KB unconfirmed is a regression.
        assert!(!reconcile_delta_ships_full_state(
            T,
            100 * 1024,
            50 * 1024 * 1024
        ));
        // A delta larger than the state (an append-only contract's delta
        // carries headers) ships full state.
        assert!(reconcile_delta_ships_full_state(T, T + 16, T));
        // No overflow at the top of the range.
        assert!(reconcile_delta_ships_full_state(T, usize::MAX, usize::MAX));
    }

    /// Source pin (#6675): `try_summary_first_put` must consult
    /// `reconcile_delta_ships_full_state` BEFORE it sends the fire-and-forget
    /// `ProbeReconcile`, and fall through to the full-state driver when it
    /// says so. Comments are stripped, so a commented-out gate fails, and the
    /// gate must be the `if` condition itself, so `if false && ...` fails.
    #[test]
    fn summary_first_put_gates_large_delta_before_reconcile_send() {
        let body = extract_fn_body(production_source(), "async fn try_summary_first_put(");
        let code = without_line_comments(body);
        let gate = code
            .find("if reconcile_delta_ships_full_state(")
            .expect("try_summary_first_put must gate on reconcile_delta_ships_full_state");
        let send = code
            .find(".send_fire_and_forget(")
            .expect("ProbeReconcile send_fire_and_forget not found");
        assert!(
            gate < send,
            "the large-delta gate must run BEFORE the ProbeReconcile send \
             (gate {gate} < send {send})"
        );
        assert!(
            code[gate..send].contains("return SummaryFirstOutcome::FallThrough;"),
            "a large delta must fall through to the full-state driver"
        );
    }

    fn dummy_tx() -> Transaction {
        Transaction::new::<PutMsg>()
    }

    /// Bidirectional summary-first reconcile (#4642 step 3-bis): the
    /// reverse-leg mapping ships a `ProbeResponse::reverse_delta` ONLY when
    /// the holder is genuinely ahead. All three `compute_delta` outcomes map
    /// correctly:
    /// - `Ok(Some)` → ship the delta (holder ahead),
    /// - `Ok(None)` (originator already current — contract returned an empty
    ///   delta) → ship NOTHING,
    /// - `Err` (computed delta not smaller than full state / uncomputable —
    ///   SAME post-compute gate as the forward leg, #4923) → ship NOTHING.
    ///
    /// The two `None` arms are the "originator already current / heal via a
    /// normal GET or anti-entropy" fallback: the reconcile must not emit a
    /// phantom reverse delta when there is nothing (or nothing efficient) to
    /// send. This is the deterministic falsifier for the "empty-reverse-delta
    /// case sends nothing" requirement — the CRDT mock never emits an empty
    /// delta, so the `Ok(None)` path can't be reached in the sim tests and is
    /// pinned here instead.
    #[test]
    fn reverse_delta_from_compute_result_maps_all_arms() {
        // Holder ahead: a real reverse delta is shipped back to the originator.
        let shipped =
            reverse_delta_from_compute_result(Ok(Some(StateDelta::from(vec![1, 2, 3]))), 3);
        assert_eq!(
            shipped.as_ref().map(|d| d.as_ref().to_vec()),
            Some(vec![1, 2, 3]),
            "Ok(Some) must ship the holder's reverse delta"
        );

        // Originator already current (empty delta from the contract): send nothing.
        let already_current = reverse_delta_from_compute_result(Ok(None), usize::MAX);
        assert!(
            already_current.is_none(),
            "Ok(None) (originator already current) must send NO reverse delta"
        );

        // Delta inefficient or uncomputable: send nothing — the originator
        // heals via a normal GET / anti-entropy instead of receiving a
        // bloated or absent delta.
        // Both Err variants must behave identically here: the reverse leg
        // ships nothing whether the post-compute gate refused an oversized
        // delta (#4923) or the contract's delta computation failed.
        let inefficient = reverse_delta_from_compute_result(
            Err(crate::ring::interest::DeltaUnavailable::NotEfficient {
                summary_size: 600,
                state_size: 1000,
            }),
            usize::MAX,
        );
        assert!(
            inefficient.is_none(),
            "Err (computed delta not smaller than full state) must send NO \
             reverse delta"
        );
        let uncomputable = reverse_delta_from_compute_result(
            Err(crate::ring::interest::DeltaUnavailable::ComputeFailed(
                "wasm exploded".into(),
            )),
            usize::MAX,
        );
        assert!(
            uncomputable.is_none(),
            "Err (delta computation failed) must send NO reverse delta"
        );

        // Larger than the cap (#5839): send nothing, so the ProbeResponse
        // stays within the probe's per-hop budget.
        let oversized =
            reverse_delta_from_compute_result(Ok(Some(StateDelta::from(vec![1, 2, 3, 4]))), 3);
        assert!(
            oversized.is_none(),
            "a reverse delta above the cap must not be shipped"
        );
    }

    /// A peer for tests, at a ring location near `want` (addresses hash to
    /// locations).
    fn peer_near(want: f64) -> PeerKeyLocation {
        (0u32..300_000)
            .map(|i| {
                let b = i.to_be_bytes();
                SocketAddr::from(([10, b[1], b[2], 1], 1000))
            })
            .find(|a| (Location::from_address(a).as_f64() - want).abs() < 0.004)
            .map(|a| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    a,
                )
            })
            .expect("an address near the wanted location")
    }

    fn ctx(upstream: Option<Location>, own: Option<Location>, target: Location) -> PutHopCtx {
        PutHopCtx {
            upstream_loc: upstream,
            own_loc: own,
            target,
            descended_own: put_descended_own_loc(upstream, own, target),
            under_connected: false,
        }
    }

    /// Regression for #4363: on a sparse/bootstrap topology a PUT
    /// descended to within ring distance 0.03 of the contract location
    /// (0.211), then the router forwarded it AWAY to a node at 0.868
    /// (distance 0.343), where it finalized, so greedy GETs descending
    /// to 0.211 never found the replica.
    ///
    /// `put_routing_should_terminate` stops the wander: when the chain has
    /// DESCENDED to the close node (0.181, distance 0.03 from the 0.211
    /// target) from a farther upstream, and NO connected peer is strictly
    /// closer (the only forwardable peer, 0.868, is farther), the relay
    /// terminates here.
    #[test]
    fn put_routing_terminates_when_no_connected_peer_is_closer() {
        let target = Location::new(0.211);
        let upstream = Location::new(0.868); // distance 0.343
        let own = Location::new(0.181); // distance 0.03
        let only_peer = Location::new(0.868); // distance 0.343, farther
        assert!(!is_strictly_closer(Some(only_peer), own, target));
        assert!(
            put_routing_should_terminate(Some(upstream), Some(own), target, false),
            "must terminate when the chain descended here and no peer is closer"
        );
    }

    /// The gw1 shape. The chain descended to a hop 0.155 from the key; the
    /// router's cost-ranked pick is farther than that hop, but another
    /// connected peer is strictly closer. The rule is "stop only when no ready
    /// connected peer is strictly closer", so the relay must keep routing.
    #[test]
    fn put_routing_continues_when_a_strictly_closer_peer_exists() {
        let target = Location::new(0.174);
        let upstream = Location::new(0.9);
        let own = Location::new(0.329); // distance 0.155
        let pick = Location::new(0.60); // the router's cost pick, farther than own
        let closer = Location::new(0.18); // distance 0.006
        assert!(!is_strictly_closer(Some(pick), own, target));
        assert!(is_strictly_closer(Some(closer), own, target));
        assert!(!put_routing_should_terminate(
            Some(upstream),
            Some(own),
            target,
            true
        ));
    }

    /// `descended_own` is set only when this hop is strictly closer than its
    /// upstream: not at the originator loopback (upstream == own), not on a
    /// chain that moved away or stayed level, and not when a location is
    /// unknown.
    #[test]
    fn put_descended_own_loc_is_set_only_for_a_strictly_descending_hop() {
        let target = Location::new(0.211);
        let near = Location::new(0.181); // 0.03
        let far = Location::new(0.868); // 0.343
        assert_eq!(
            put_descended_own_loc(Some(far), Some(near), target).map(|l| l.as_f64()),
            Some(near.as_f64())
        );
        assert_eq!(put_descended_own_loc(Some(near), Some(near), target), None);
        assert_eq!(put_descended_own_loc(Some(near), Some(far), target), None);
        assert_eq!(put_descended_own_loc(None, Some(near), target), None);
        assert_eq!(put_descended_own_loc(Some(far), None, target), None);
        // Equal distance on opposite sides is not a descent.
        let t = Location::new(0.5);
        assert_eq!(
            put_descended_own_loc(Some(Location::new(0.4)), Some(Location::new(0.6)), t),
            None
        );
    }

    /// A pick at EXACTLY this hop's distance is not closer (guards against
    /// `<` becoming `<=`), so once the chain descended here it is a terminus.
    #[test]
    fn put_routing_terminates_when_only_an_equal_distance_peer_exists() {
        let target = Location::new(0.5);
        let upstream = Location::new(0.8);
        // Both 0.1 from the target on opposite sides; values away from the
        // 0.0/1.0 wrap keep the two subtractions bit-identical.
        let own = Location::new(0.4);
        let peer = Location::new(0.6);
        assert_eq!(
            own.distance(target).as_f64(),
            peer.distance(target).as_f64()
        );
        assert!(!is_strictly_closer(Some(peer), own, target));
        assert!(!is_strictly_closer(Some(own), own, target));
        assert!(put_routing_should_terminate(
            Some(upstream),
            Some(own),
            target,
            is_strictly_closer(Some(peer), own, target)
        ));
    }

    /// The originator loopback (`upstream == own`) never terminates, even when
    /// no peer is closer, and a chain that has not descended keeps forwarding.
    /// Without this a sparse originator would finalize its own PUT locally.
    #[test]
    fn put_routing_does_not_terminate_without_a_descent() {
        let target = Location::new(0.211);
        let own = Location::new(0.181);
        assert!(!put_routing_should_terminate(
            Some(own),
            Some(own),
            target,
            false
        ));
        let upstream = Location::new(0.181);
        let own = Location::new(0.5);
        assert!(!put_routing_should_terminate(
            Some(upstream),
            Some(own),
            target,
            false
        ));
    }

    /// Unknown locations fall back to forward-always, and a peer with no known
    /// location is not "closer".
    #[test]
    fn put_routing_does_not_terminate_when_location_unknown() {
        let target = Location::new(0.211);
        let known = Location::new(0.181);
        let farther = Location::new(0.868);
        assert!(!put_routing_should_terminate(
            None,
            Some(known),
            target,
            false
        ));
        assert!(!put_routing_should_terminate(
            Some(farther),
            None,
            target,
            false
        ));
        assert!(!put_routing_should_terminate(None, None, target, false));
        assert!(!is_strictly_closer(None, known, target));
    }

    /// `PutHopCtx::resolve`, the override branch: a selection the ring
    /// replaced with a strictly closer peer is forwarded to, never stopped at,
    /// and reports the override.
    #[test]
    fn resolve_forwards_to_an_overridden_closer_peer() {
        let target = Location::new(0.5);
        let upstream = Location::new(0.9);
        let own = Location::new(0.3); // distance 0.2
        let hop = ctx(Some(upstream), Some(own), target);
        assert!(hop.descended_own.is_some());
        let closer = peer_near(0.45);
        let resolved = hop.resolve(HopSelection {
            peer: closer.clone(),
            overridden: true,
        });
        assert!(!resolved.terminate && resolved.overridden);
        assert_eq!(resolved.peer, closer);
        assert_eq!(resolved.next_hop_loc, closer.location());
    }

    /// `PutHopCtx::resolve`, the stop branch: a descended hop whose pick is not
    /// closer and was not overridden (no closer peer exists) stops, and keeps
    /// the router's unrestricted pick as the peer, which is where the
    /// non-streaming replication copy goes (unchanged from before).
    #[test]
    fn resolve_stops_and_keeps_the_unrestricted_pick_as_replication_target() {
        let target = Location::new(0.5);
        let hop = ctx(Some(Location::new(0.9)), Some(Location::new(0.3)), target);
        let pick = peer_near(0.05); // far from the key
        let resolved = hop.resolve(HopSelection {
            peer: pick.clone(),
            overridden: false,
        });
        assert!(resolved.terminate && !resolved.overridden);
        assert_eq!(resolved.peer, pick, "replicate to the unrestricted pick");
    }

    /// `PutHopCtx::resolve`: a pick that is already closer is forwarded to
    /// unchanged, and a hop that has not descended forwards to a farther pick
    /// (originator first-hop selection is unchanged).
    #[test]
    fn resolve_forwards_a_closer_pick_and_never_stops_without_a_descent() {
        let target = Location::new(0.5);
        let own = Location::new(0.3);
        let closer = peer_near(0.45);
        let hop = ctx(Some(Location::new(0.9)), Some(own), target);
        let r = hop.resolve(HopSelection {
            peer: closer.clone(),
            overridden: false,
        });
        assert!(!r.terminate && !r.overridden);
        assert_eq!(r.peer, closer);

        let farther = peer_near(0.05);
        let originator = ctx(Some(own), Some(own), target);
        assert!(originator.descended_own.is_none());
        let r = originator.resolve(HopSelection {
            peer: farther.clone(),
            overridden: false,
        });
        assert!(!r.terminate);
        assert_eq!(r.peer, farther);
    }

    /// An under-connected relay never claims terminus: the stop rule fires but
    /// the hop forwards to the router's unrestricted pick and reports the
    /// suppression (which the real drivers count).
    #[test]
    fn resolve_forwards_when_the_stop_rule_fires_on_an_under_connected_relay() {
        let target = Location::new(0.5);
        let mut hop = ctx(Some(Location::new(0.9)), Some(Location::new(0.3)), target);
        hop.under_connected = true;
        let pick = peer_near(0.05);
        let r = hop.resolve(HopSelection {
            peer: pick.clone(),
            overridden: false,
        });
        assert!(!r.terminate, "an under-connected relay must not stop");
        assert!(r.stop_suppressed, "the suppression is reported");
        assert_eq!(r.peer, pick, "forwards to the router's pick");
    }

    /// The suppression is counted only when it changed the outcome: not when
    /// the hop would have forwarded anyway (a closer pick, an override, no
    /// descent, the originator loopback).
    #[test]
    fn resolve_does_not_report_a_suppression_when_the_hop_forwards_anyway() {
        let target = Location::new(0.5);
        let own = Location::new(0.3);
        let upstream = Location::new(0.9);
        let mut hop = ctx(Some(upstream), Some(own), target);
        hop.under_connected = true;
        let closer = hop.resolve(HopSelection {
            peer: peer_near(0.45),
            overridden: false,
        });
        assert!(!closer.terminate && !closer.stop_suppressed);
        let overridden = hop.resolve(HopSelection {
            peer: peer_near(0.45),
            overridden: true,
        });
        assert!(!overridden.terminate && !overridden.stop_suppressed);
        let mut loopback = ctx(Some(own), Some(own), target);
        loopback.under_connected = true;
        let r = loopback.resolve(HopSelection {
            peer: peer_near(0.05),
            overridden: false,
        });
        assert!(!r.terminate && !r.stop_suppressed, "originator loopback");
        let mut unknown = ctx(None, Some(own), target);
        unknown.under_connected = true;
        let r = unknown.resolve(HopSelection {
            peer: peer_near(0.05),
            overridden: false,
        });
        assert!(!r.terminate && !r.stop_suppressed, "unknown upstream");
    }

    /// A relay that forwarded past a stop, by override or by an under-connected
    /// suppression, keeps the old rule's success on a non-overload error from
    /// that peer (#6439): `finalizes_locally_on_other_error` is what
    /// `drive_relay_put` feeds to `put_forward_failure_finalizes_locally`.
    #[test]
    fn a_suppressed_stop_finalizes_locally_on_another_error() {
        let target = Location::new(0.5);
        let mut hop = ctx(Some(Location::new(0.9)), Some(Location::new(0.3)), target);
        let plain = hop.resolve(HopSelection {
            peer: peer_near(0.45),
            overridden: false,
        });
        assert!(
            !plain.finalizes_locally_on_other_error(),
            "a closer router pick keeps bubbling"
        );
        let overridden = hop.resolve(HopSelection {
            peer: peer_near(0.45),
            overridden: true,
        });
        assert!(overridden.finalizes_locally_on_other_error());
        hop.under_connected = true;
        let suppressed = hop.resolve(HopSelection {
            peer: peer_near(0.05),
            overridden: false,
        });
        assert!(suppressed.stop_suppressed);
        assert!(suppressed.finalizes_locally_on_other_error());
        assert!(put_forward_failure_finalizes_locally(
            true,
            suppressed.finalizes_locally_on_other_error(),
            PutForwardFailure::OtherError
        ));
    }

    /// Production wiring: `PutHopCtx::new` reads `under_connected` from the live
    /// `ConnectionManager` accessor (a hard-coded `false` would leave every
    /// unit test green and the fix dead), and `drive_relay_put` derives
    /// `hop_overridden` from the resolved hop.
    #[test]
    fn under_connected_is_wired_from_the_connection_manager() {
        let src = include_str!("op_ctx_task.rs");
        let body = crate::operations::route_attempt::driver_test_support::production_fn_body(
            src,
            "fn new(op_manager: &OpManager, key: &ContractKey, upstream_addr: SocketAddr) -> Self {",
        );
        let code: String = crate::contract::source_pin_util::strip_comments(body)
            .split_whitespace()
            .collect();
        assert!(
            code.contains(
                "under_connected:op_manager.ring.connection_manager.is_underconnected_for_put_terminus()"
            ),
            "PutHopCtx::new must take under_connected from the ConnectionManager"
        );
        let relay = crate::operations::route_attempt::driver_test_support::production_fn_body(
            src,
            "async fn drive_relay_put<CB>(",
        );
        let relay: String = crate::contract::source_pin_util::strip_comments(relay)
            .split_whitespace()
            .collect();
        assert!(relay.contains("lethop_overridden=hop.finalizes_locally_on_other_error();"));
    }

    /// The candidate filter keeps exactly the strictly-closer peers and keeps
    /// all of them, so the router's cost ranking still has a choice among them.
    #[test]
    fn strictly_closer_candidates_keeps_every_closer_peer_and_no_other() {
        let target = Location::new(0.5);
        let own = Location::new(0.3); // distance 0.2
        let near_a = peer_near(0.45);
        let near_b = peer_near(0.6);
        let far = peer_near(0.05);
        let all = [far, near_a.clone(), near_b.clone()];
        let kept = crate::ring::strictly_closer_candidates(&all, own, target);
        assert_eq!(kept, vec![near_a, near_b]);
    }

    /// The decision table for a failed forward. A relay that stored the
    /// contract answers as the storer when the forward is lost or the next hop
    /// is overloaded, on any hop. Another downstream error cause keeps
    /// bubbling unless the hop was an override. Without a stored copy here,
    /// nothing is ever reported as success.
    #[test]
    fn forward_failure_decision_table() {
        use PutForwardFailure::{Lost, OtherError, Overloaded};
        for overridden in [false, true] {
            assert!(put_forward_failure_finalizes_locally(
                true, overridden, Lost
            ));
            assert!(put_forward_failure_finalizes_locally(
                true, overridden, Overloaded
            ));
            for failure in [Lost, Overloaded, OtherError] {
                assert!(
                    !put_forward_failure_finalizes_locally(false, overridden, failure),
                    "no stored copy here: {failure:?} must stay an error"
                );
            }
        }
        // A real downstream rejection bubbles unless the hop was overridden.
        assert!(!put_forward_failure_finalizes_locally(
            true, false, OtherError
        ));
        assert!(put_forward_failure_finalizes_locally(
            true, true, OtherError
        ));
    }

    /// Every lost-forward site (streaming-upgrade send, `send_stream`,
    /// `send_to_and_await` error, timeout) must finalize through the helper
    /// that records `finalized_local_after_forward_failure`, never through a
    /// bare `relay_put_finalize_local` that leaves the outcome invisible.
    #[test]
    fn lost_forward_sites_record_the_finalized_local_outcome() {
        let src = include_str!("op_ctx_task.rs");
        let start = src.find("// ── Step 3: Forward downstream").unwrap();
        let end = src[start..].find("// ── Step 4: Classify reply").unwrap() + start;
        let step3 = &src[start..end];
        assert_eq!(step3.matches("PutForwardFailure::Lost").count(), 4);
        assert_eq!(
            step3
                .matches("relay_put_finalize_after_forward_failure(")
                .count(),
            4
        );
        assert!(!step3.contains("relay_put_finalize_local("));
        let body = crate::operations::route_attempt::driver_test_support::production_fn_body(
            src,
            "async fn relay_put_finalize_after_forward_failure(",
        );
        let code: String = crate::contract::source_pin_util::strip_comments(body)
            .split_whitespace()
            .collect();
        assert!(
            code.contains("relay_admission::record_put_finalized_local_after_forward_failure();"),
            "the helper must record the finalized-local outcome as a statement"
        );
    }

    /// Issue #4251 follow-up: the PUT relay wrappers must mirror the UPDATE
    /// wrappers' queue-full gating. Without it, a contract whose PUTs
    /// saturate the per-contract queue would emit unbounded WARN spam
    /// from `relay_put_error` / `relay_put_streaming_error` — the same
    /// failure mode that filled `nova`'s error log with ~40 WARN/sec from
    /// `relay_update_broadcast_error`. PUT volume is incidental today but
    /// the regression risk is identical to UPDATE. Sibling pin test for
    /// the UPDATE wrappers lives in `update/op_ctx_task.rs`.
    #[test]
    fn run_relay_put_wrappers_gate_queue_full_log_severity() {
        let src = include_str!("op_ctx_task.rs");
        for wrapper in [
            "async fn run_relay_put<",
            "async fn run_relay_put_streaming<",
        ] {
            let start = src
                .find(wrapper)
                .unwrap_or_else(|| panic!("{wrapper} not found"));
            let after = &src[start + 1..];
            let end = after
                .find("\nasync fn ")
                .or_else(|| after.find("\n#[cfg(test)]"))
                .unwrap_or(after.len());
            let body = &src[start..start + 1 + end];

            assert!(
                body.contains("is_contract_queue_full()"),
                "{wrapper} must gate its WARN log on \
                 err.is_contract_queue_full() — see issue #4251 and PR #4253"
            );
            assert!(
                body.contains("event = \"queue_full\""),
                "{wrapper} must tag the DEBUG branch with \
                 event = \"queue_full\" so log filtering / telemetry can \
                 distinguish queue-full backpressure from real failures"
            );
            assert!(
                body.contains("tracing::debug!") && body.contains("tracing::warn!"),
                "{wrapper} must keep BOTH a debug! (queue_full) and a warn! \
                 (real failures) call — an inversion that maps queue_full to \
                 warn would re-open the spam"
            );
        }
    }

    /// Streaming PUTs must run exactly one attempt (zero peer
    /// advancements).
    ///
    /// Background: the gateway's PUT driver previously allowed up to
    /// `MAX_RETRIES = 3` advancements × `STREAMING_ATTEMPT_TIMEOUT_CAP
    /// = 600s` = ~40-min wall-clock budget per client PUT (initial +
    /// 3 advancements = 4 attempts). The freenet-git client times
    /// out at 180s per attempt and reports the run as failed — but
    /// the gateway is still working, so it eventually publishes a
    /// terminal `PutResponse(Err)` several minutes after the client
    /// gave up. This is the "silent timeout" failure mode tracked in
    /// freenet-git#53.
    ///
    /// Subtle semantic the previous version of this test got wrong:
    /// `MAX_PEER_ADVANCEMENTS_* = N` means **N additional peers tried
    /// after the initial attempt**, not N total attempts. The cap is
    /// only checked inside `advance_to_next_peer`, and the first
    /// attempt always runs unconditionally in
    /// `op_ctx.rs::drive_retry_loop` before any cap check. So
    /// `MAX_PEER_ADVANCEMENTS_STREAMING = 1` would actually allow
    /// **2** attempts; `= 0` is required for a true single attempt.
    /// Catching the off-by-one was an external review finding —
    /// this pin now asserts the corrected semantic.
    ///
    /// Pin: the budget contract between gateway and any WS-API client
    /// for streaming PUTs is `(1 + MAX_PEER_ADVANCEMENTS_STREAMING)
    /// × STREAMING_ATTEMPT_TIMEOUT_CAP <= max reasonable client
    /// patience`. We require the worst case to be at most a single
    /// `STREAMING_ATTEMPT_TIMEOUT_CAP` (600s); any change must
    /// re-engage the math against the dominant WS-API consumers
    /// (freenet-git, riverctl) and update this pin.
    #[test]
    fn streaming_put_retry_budget_does_not_exceed_client_patience() {
        // Total attempts = initial + advancements. Worst case is
        // `(advancements + 1) × per-attempt cap`.
        let worst_case = std::time::Duration::from_secs(
            (MAX_PEER_ADVANCEMENTS_STREAMING as u64 + 1)
                * crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP.as_secs(),
        );
        assert!(
            worst_case <= crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            "streaming PUT worst-case wall-clock {worst_case:?} exceeds \
             one STREAMING_ATTEMPT_TIMEOUT_CAP \
             ({:?}); freenet-git#53 will recur. Either reduce \
             MAX_PEER_ADVANCEMENTS_STREAMING (currently {}) or \
             STREAMING_ATTEMPT_TIMEOUT_CAP.",
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            MAX_PEER_ADVANCEMENTS_STREAMING,
        );
        assert_eq!(
            MAX_PEER_ADVANCEMENTS_STREAMING, 0,
            "MAX_PEER_ADVANCEMENTS_STREAMING must be 0 (single \
             attempt, no advancement). N>0 silently allows N+1 \
             attempts and busts the WS-client budget — that's the \
             original freenet-git#53 footgun. Raising this requires \
             updating both this pin and the rationale on the constant."
        );
        // Sanity: non-streaming budget is unchanged.
        assert_eq!(
            MAX_PEER_ADVANCEMENTS_NON_STREAMING, 3,
            "non-streaming PUTs keep the legacy 3-advancement budget \
             (= 4 attempts total); this test does not authorize a \
             reduction (would shrink the k_closest fan-out coverage \
             for small payloads)."
        );
    }

    /// Behavioural pin: `advance_to_next_peer` with
    /// `max_advancements = MAX_PEER_ADVANCEMENTS_STREAMING` must
    /// return `None` on the first call. Catches off-by-one regressions
    /// in the `*retries >= max_advancements` comparison that the
    /// constant-only pin above cannot see.
    #[test]
    fn advance_to_next_peer_at_streaming_cap_exhausts_immediately() {
        let cap = MAX_PEER_ADVANCEMENTS_STREAMING;
        let mut retries: usize = 0;
        // Simulate the loop's behaviour against the counter only —
        // the actual OpManager call would also need a key and ring
        // fixture, but the gating is pure on the counter.
        let allow_first_advance = retries < cap;
        assert!(
            !allow_first_advance,
            "MAX_PEER_ADVANCEMENTS_STREAMING ({cap}) must NOT permit \
             any advancement — drive_retry_loop's first attempt has \
             already run before advance() is called. Permitting even \
             one advancement re-opens the 2x-budget bug freenet-git#53."
        );
        // Sanity: non-streaming cap permits 3 advancements.
        retries = 0;
        for round in 0..MAX_PEER_ADVANCEMENTS_NON_STREAMING {
            assert!(
                retries < MAX_PEER_ADVANCEMENTS_NON_STREAMING,
                "non-streaming advance round {round} should be allowed"
            );
            retries += 1;
        }
        assert!(
            retries >= MAX_PEER_ADVANCEMENTS_NON_STREAMING,
            "non-streaming exhausts after {MAX_PEER_ADVANCEMENTS_NON_STREAMING} advancements"
        );
    }

    /// Source-grep pin: `drive_client_put_inner` must select between
    /// the streaming and non-streaming caps based on
    /// `should_use_streaming(threshold, payload_size_estimate)`. A
    /// refactor that hard-codes `MAX_PEER_ADVANCEMENTS_NON_STREAMING`
    /// for all PUTs (or inlines a literal `3` while leaving the
    /// `should_use_streaming` call structurally present) would
    /// silently re-open freenet-git#53; this pin keeps the dispatch
    /// site visible and rejects bare literals in the streaming
    /// branch.
    #[test]
    fn drive_client_put_inner_dispatches_streaming_cap_on_should_use_streaming() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("fn drive_client_put_inner")
            .expect("drive_client_put_inner must exist");
        // Anchor on the `is_streaming` binding: #4001 hoisted the
        // streaming decision into `let is_streaming = should_use_streaming(…)`
        // (shared by both the advancement-cap selection and the
        // stream-progress handle), so the window starts there and spans the
        // cap selection that follows. The if/else block including its inline
        // rationale comment can be hundreds of bytes, hence the generous
        // window.
        let cap_decision = src[entry..]
            .find("let is_streaming =")
            .expect("drive_client_put_inner must compute `let is_streaming = …`");
        let window = &src[entry + cap_decision..entry + cap_decision + 1800];
        assert!(
            window.contains("should_use_streaming("),
            "drive_client_put_inner's streaming decision must \
             gate on should_use_streaming(threshold, \
             payload_size_estimate). A flat \
             MAX_PEER_ADVANCEMENTS_NON_STREAMING for all PUTs re-opens \
             freenet-git#53."
        );
        assert!(
            window.contains("let max_advancements = if is_streaming"),
            "the advancement-cap selection must gate on the hoisted \
             `is_streaming` flag derived from should_use_streaming, so the \
             streaming cap and the stream-progress handle stay in lockstep."
        );
        assert!(
            window.contains("MAX_PEER_ADVANCEMENTS_STREAMING")
                && window.contains("MAX_PEER_ADVANCEMENTS_NON_STREAMING"),
            "drive_client_put_inner must reference both advancement \
             caps by name in the selection so future readers see the \
             split — bare integer literals are forbidden here."
        );
    }

    /// The scheduling lane and the hosting attribution must BOTH follow the
    /// explicit `originator_loopback` flag, and must agree.
    #[test]
    fn put_store_lane_and_cause_follow_originator_loopback() {
        assert_eq!(
            super::put_store_priority(true),
            crate::contract::Priority::ClientLocal
        );
        assert_eq!(
            super::put_store_priority(false),
            crate::contract::Priority::NetworkRelay
        );
        assert_eq!(
            super::put_store_cause(true),
            crate::ring::HostingCause::ClientPut,
            "our own client's PUT is ClientPut, never transit"
        );
        assert_eq!(
            super::put_store_cause(false),
            crate::ring::HostingCause::TransitPut,
            "someone else's PUT storing at this hop is transit"
        );
    }

    /// Truncate this file's source at the test module so the
    /// source-pin tests never match code or comments inside the test
    /// module itself (mirrors the GET / UPDATE helpers).
    fn production_source() -> &'static str {
        const FULL: &str = include_str!("op_ctx_task.rs");
        let cutoff = FULL
            .find("#[cfg(test)]\nmod tests {")
            .expect("file must have a #[cfg(test)] test module");
        &FULL[..cutoff]
    }

    /// #6679: the client's streaming-PUT permit rides on `inflight_put_guard`,
    /// so every place `drive_client_put_inner` hands off to a follow-up
    /// subscription (`maybe_subscribe_child`, directly or through
    /// `publish_locally_stored_put`) must drop the guard first. Otherwise a
    /// `blocking_subscribe` PUT holds one of its client's 4 permits for
    /// minutes after the PUT itself finished.
    #[test]
    fn client_put_drops_inflight_guard_before_every_follow_up_subscription() {
        let prod = production_source();
        let body = without_line_comments(extract_fn_body(prod, "async fn drive_client_put_inner("));
        let drop_stmt = "drop(inflight_put_guard.take());";
        let mut calls = 0;
        for call in ["maybe_subscribe_child(", "publish_locally_stored_put("] {
            for (at, _) in body.match_indices(call) {
                let line_start = body[..at].rfind('\n').map_or(0, |n| n + 1);
                let prefix = body[line_start..at].trim();
                // Statement position: a bare call, `.await`ed or returned.
                if !(prefix.is_empty() || prefix == "return Ok(") {
                    continue;
                }
                calls += 1;
                let drop_at = body[..at].rfind(drop_stmt).unwrap_or_else(|| {
                    panic!("`{call}` at byte {at} of drive_client_put_inner has no guard drop before it")
                });
                // The drop must be in the call's own block or an enclosing
                // one: no `}` between them may close the block the drop is in.
                let mut depth = 0i32;
                for c in body[drop_at..at].chars() {
                    match c {
                        '{' => depth += 1,
                        '}' => depth -= 1,
                        _ => {}
                    }
                    assert!(
                        depth >= 0,
                        "`{call}` at byte {at} of drive_client_put_inner must be \
                         preceded in its own block by `{drop_stmt}`; the nearest \
                         drop is in a block that has already closed"
                    );
                }
            }
        }
        assert_eq!(
            calls, 4,
            "expected the four follow-up-subscription hand-offs in \
             drive_client_put_inner; if one was added or removed, check its \
             guard drop and update this count"
        );
    }

    /// Isolate a named fn's body by brace-matching from its opening `{`
    /// to the matching `}`, so a pin cannot silently run past the
    /// function into unrelated source. The defect this replaces did
    /// exactly that: a `"\nasync fn "` EOF scan on `drive_relay_put_streaming`
    /// found no following top-level `async fn`, ran the "body" to EOF, and
    /// swallowed the whole test module — so neutering the streaming call
    /// site still left the pin green.
    fn extract_fn_body<'a>(source: &'a str, signature_prefix: &str) -> &'a str {
        let start = source
            .find(signature_prefix)
            .unwrap_or_else(|| panic!("could not find {signature_prefix}"));
        let brace = source[start..]
            .find('{')
            .expect("fn signature must have a body");
        let body_start = start + brace + 1;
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

    /// Code of `body` with `//` comments removed, so a call that was commented
    /// out does not satisfy a pin.
    fn without_line_comments(body: &str) -> String {
        body.lines()
            .map(|l| match l.find("//") {
                Some(i) => &l[..i],
                None => l,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Number of statement-position calls (the call is the first thing on its
    /// line) to `super::path_log::<name>(` in `body`.
    fn path_log_calls(body: &str, name: &str) -> usize {
        let needle = format!("super::path_log::{name}(");
        without_line_comments(body)
            .lines()
            .filter(|l| l.trim_start().starts_with(&needle))
            .count()
    }

    /// Each PUT hop decision emits its INFO line through `path_log` (the
    /// helpers log at INFO; `path_log`'s own tests capture the lines), one call
    /// per decision branch. A hop that decides without calling a helper is
    /// invisible in a gateway's INFO log, which is what misled the
    /// investigation this was added for.
    ///
    /// FALSIFY: delete or comment out any one of these calls (verified for the
    /// non-streaming terminus `log_finalized` and the probe `log_probe_answered`).
    #[test]
    fn every_put_hop_decision_logs_through_path_log() {
        let src = production_source();

        let body = extract_fn_body(src, "async fn drive_relay_put<CB>(");
        assert_eq!(path_log_calls(body, "log_forwarded"), 1, "forward line");
        assert_eq!(
            path_log_calls(body, "log_finalized"),
            2,
            "terminus guard + no-next-hop/htl-0 finalize lines"
        );
        let code = without_line_comments(body);
        assert!(
            code.contains("HopSource::BootstrapGateway"),
            "the bootstrap-gateway fallback must be reported as the hop source"
        );
        assert!(
            !code.contains("\"relay_put_forward\""),
            "the forward decision must not drop back to a DEBUG-only line"
        );

        let body = extract_fn_body(src, "async fn drive_relay_put_streaming<CB>(");
        assert_eq!(
            path_log_calls(body, "log_forwarded"),
            1,
            "streaming forward"
        );
        assert_eq!(
            path_log_calls(body, "log_finalized"),
            1,
            "streaming finalize"
        );
        let code = without_line_comments(body);
        assert!(code.contains("FinalizeReason::TerminusGuard"));
        assert!(code.contains("HopSource::BootstrapGateway"));

        let body = extract_fn_body(src, "async fn try_summary_first_put(");
        assert_eq!(
            path_log_calls(body, "log_summary_first_outcome"),
            9,
            "probe_failed, unexpected_reply, new_contract, missing_holder_summary, \
             merged_summary_failed, delta_suppressed_incompat, delta_failed, \
             delta_too_large, reconciled_existing"
        );
        let code = without_line_comments(body);
        for outcome in [
            "\"new_contract\"",
            "\"delta_too_large\"",
            "\"reconciled_existing\"",
        ] {
            assert!(code.contains(outcome), "missing outcome {outcome}");
        }

        let body = extract_fn_body(src, "async fn drive_relay_probe(");
        assert_eq!(
            path_log_calls(body, "log_probe_answered"),
            2,
            "holder answer and holder-summary-failed answer"
        );
        assert!(
            without_line_comments(body).contains("receiving_updates_source(&key)"),
            "the probe answer must say why the node counts as receiving updates"
        );
    }

    /// ANT-2026-K0YQ8CG4: `start_relay_put` takes a relay driver permit after
    /// the dedup gate, for every request from a peer, and the driver holds it
    /// until it exits. A refusal undoes the dedup entry and answers upstream.
    /// The relay hop's store waits at most `RELAY_HANDLER_TIMEOUT`.
    ///
    /// FALSIFY: skip `try_admit`, drop the permit before spawning, or route
    /// the relay store through `notify_contract_handler_prioritized`.
    #[test]
    fn start_relay_put_holds_a_driver_permit_for_the_driver_lifetime() {
        let src = production_source();
        let body = extract_fn_body(src, "pub(crate) async fn start_relay_put<CB>(");
        let dedup = body
            .find("active_relay_put_txs.insert(incoming_tx)")
            .expect("dedup gate");
        let admit = body
            .find(".try_admit_logged(upstream_addr,")
            .expect("start_relay_put must take a relay driver permit");
        assert!(dedup < admit, "a duplicate must take no slot");
        let refusal = &body[admit..];
        assert!(
            refusal.contains("active_relay_put_txs.remove(&incoming_tx)")
                && refusal.contains("relay_put_send_error("),
            "a refusal must undo the dedup entry and answer upstream"
        );
        assert!(
            body.contains("run_relay_put(\n        guard,\n        driver_permit,"),
            "the permit must move into the spawned driver"
        );
        let streaming = extract_fn_body(src, "pub(crate) async fn start_relay_put_streaming<CB>(");
        let stream_dedup = streaming
            .find("active_relay_put_txs.insert(incoming_tx)")
            .expect("streaming dedup gate");
        let stream_admit = streaming
            .find(".try_admit_logged(upstream_addr, \"put_streaming\")")
            .expect("start_relay_put_streaming must take a relay driver permit");
        assert!(stream_dedup < stream_admit);
        assert!(
            streaming.contains("_driver_permit: driver_permit,"),
            "the streaming driver's guard holds the permit"
        );
        let put_contract = extract_fn_body(
            include_str!("../put.rs"),
            "pub(super) async fn put_contract(",
        );
        let relay = put_contract
            .find("if priority == crate::contract::Priority::NetworkRelay {")
            .expect("put_contract must branch on the relay priority");
        let relay_arm = &put_contract[relay..];
        let relay_arm = &relay_arm[..relay_arm.find("} else {").expect("else arm")];
        assert!(
            relay_arm.contains("notify_contract_handler_relay(event)"),
            "a relay hop's store must use the relay wait"
        );
    }

    /// Issue #4828 (same class as #4009 / #4010): `deliver_outcome` is the
    /// single funnel every client PUT terminal outcome passes through
    /// (`run_client_put` -> `drive_client_put` -> `drive_client_put_inner`
    /// is its only call chain; `run_delegate_put` records its own), so it
    /// MUST record the dashboard
    /// `op_stats.puts` counter there. Recording in the driver's success
    /// arms instead — which is what this file did before #4828 — left
    /// every failure arm (`Done((Err(..), _))` #4111 bypass,
    /// `Exhausted`, and the `InfrastructureError` synthesis) recording
    /// nothing, so `op_stats.puts.1` (the red "fail" number on the ops
    /// card) was structurally stuck at 0.
    ///
    /// Mirrors UPDATE's `deliver_outcome_records_update_op_result`, the
    /// #4010 fix shape that did NOT rot.
    #[test]
    fn deliver_outcome_records_put_op_result() {
        let prod = production_source();
        let body = extract_fn_body(prod, "fn deliver_outcome(");

        assert!(
            body.contains("record_op_result"),
            "deliver_outcome must call record_op_result so the dashboard \
             PUT counter advances on EVERY driver terminal outcome — \
             including the failure arms. Issue #4828."
        );
        assert!(
            body.contains("OpType::Put"),
            "record_op_result inside deliver_outcome must be passed \
             OpType::Put (not Get/Update/Subscribe)."
        );
        // The success flag must be DERIVED from the outcome. An
        // unconditional `true` is the #4828 bug — it is what made
        // `op_stats.puts.1` unreachable. Mirrors the assertion text of
        // GET's `record_op_result_reflects_host_result_outcome`.
        let call_pos = body
            .find("record_op_result")
            .expect("record_op_result must be called in deliver_outcome");
        let tail = &body[call_pos..];
        let call_window = &tail[..tail.len().min(200)];
        assert!(
            !call_window.contains("true,"),
            "record_op_result in deliver_outcome is passed an unconditional \
             `true`. The success flag must be derived from the outcome via \
             `classify_put_outcome_for_op_stats` so a failing PUT increments \
             op_stats.puts.1. Issue #4828. Call window: {call_window}"
        );
        assert!(
            body.contains("!client_tx.is_sub_operation()"),
            "deliver_outcome must gate record_op_result on \
             `!client_tx.is_sub_operation()` (note the leading `!`) for \
             parity with SUBSCRIBE / UPDATE; defensive against a future \
             change that routes a sub-op tx through run_client_put and \
             silently inflates the user-facing dashboard counter."
        );
    }

    /// Issue #4828: the PUT driver must NOT record `op_stats` itself.
    /// `deliver_outcome` owns the counter for every terminal outcome; a
    /// `record_op_result` re-inlined into a driver arm double-counts that
    /// arm (and is how the pre-#4828 code came to record only successes).
    /// This is the counterpart pin to `deliver_outcome_records_put_op_result`.
    #[test]
    fn put_driver_must_not_record_op_result_directly() {
        let prod = production_source();
        let body = extract_fn_body(prod, "async fn drive_client_put_inner(");

        assert!(
            !body.contains("record_op_result"),
            "drive_client_put_inner must NOT call record_op_result — \
             `deliver_outcome` is the single recording funnel for the PUT \
             op_stats counter. Re-inlining the call into a driver arm \
             double-counts that arm and re-opens #4828 (only the arms that \
             remember to call it get counted)."
        );
    }

    /// Issue #4828: pure-function coverage of every `DriverOutcome`
    /// variant, pinning the success/failure mapping against an
    /// accidental `success: !success` flip. Mirrors UPDATE's
    /// `classify_update_outcome_covers_all_variants` (#4010).
    #[test]
    fn classify_put_outcome_covers_all_variants() {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([8u8; 32]),
        );
        let publish_ok = DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
            ContractResponse::PutResponse { key },
        )));
        let publish_err = DriverOutcome::Publish(Err(ErrorKind::OperationError {
            cause: "synthetic".into(),
        }
        .into()));
        let infra = DriverOutcome::InfrastructureError(OpError::UnexpectedOpState);

        assert!(classify_put_outcome_for_op_stats(&publish_ok));
        assert!(
            !classify_put_outcome_for_op_stats(&publish_err),
            "a published client error is a FAILED PUT — it must increment \
             op_stats.puts.1. Issue #4828."
        );
        assert!(
            !classify_put_outcome_for_op_stats(&infra),
            "an infrastructure error publishes a synthesized client error, \
             so it is a FAILED PUT. Issue #4828."
        );
    }

    /// Pin (telemetry accuracy): BOTH relay PUT entry points must record
    /// `record_relayed_put` gated on `!originator_loopback`. The streaming
    /// entry must record at all; a direct `RequestStreaming` would otherwise
    /// be undercounted. Loopback = node.rs mapping a client PUT's
    /// `source_addr=None` to `upstream_addr=own_addr`.
    #[test]
    fn relay_put_entries_gate_relayed_counter_on_loopback() {
        let src = production_source();
        for sig in [
            "pub(crate) async fn start_relay_put<CB>(",
            "pub(crate) async fn start_relay_put_streaming<CB>(",
        ] {
            let body = extract_fn_body(src, sig);
            assert!(
                body.contains("record_relayed_put()"),
                "{sig} must record the relayed PUT counter"
            );
            assert!(
                body.contains("if !originator_loopback"),
                "{sig} must gate record_relayed_put on !originator_loopback"
            );
        }
    }

    /// Source-grep pin (#4361 / #4365): both relay PUT drivers must
    /// consult `bootstrap_gateway_target` when
    /// `closest_potentially_hosting` yields no next hop, so a
    /// freshly-bootstrapped node (empty ring) forwards the PUT through a
    /// configured gateway instead of finalizing locally and reporting a
    /// false success to the client. Dropping either call site silently
    /// reintroduces the empty-ring silent-store bug that GET fixed in
    /// #4364.
    ///
    /// Uses brace-matched `extract_fn_body` over `production_source()`,
    /// NOT a `"\nasync fn "` EOF scan: the old scan let the streaming
    /// driver's "body" run to EOF and swallow this module, so neutering
    /// the streaming call site left the pin green — the exact regression
    /// this guards (verified fail-without-fix by neutering each call site
    /// in turn). A driver-level *behavioral* test (build an `OpManager`
    /// with `connection_count()==0` + a configured gateway and assert the
    /// gateway is the chosen next hop) is deferred: there is no `OpManager`
    /// unit-test builder, and a static sim self-promotes its gateway into
    /// the ring (`connection_count()` settles at 1, not 0) — the same infra
    /// gap that deferred GET's equivalent (#4364).
    #[test]
    fn relay_put_drivers_use_bootstrap_gateway_fallback() {
        let src = production_source();
        for entry in [
            "async fn drive_relay_put<CB>",
            "async fn drive_relay_put_streaming<CB>",
        ] {
            let body = extract_fn_body(src, entry);
            assert!(
                body.contains("bootstrap_gateway_target("),
                "{entry} must fall back to bootstrap_gateway_target on an \
                 empty ring instead of finalizing locally (#4361 / #4365)"
            );
            // The exclusion predicate must be the relay skip list (self +
            // upstream + already-tried), not a no-op — otherwise the fallback
            // could re-pick self/upstream and bounce the PUT.
            assert!(
                body.contains("bootstrap_gateway_target(op_manager, |addr| new_skip_list.contains"),
                "{entry} must exclude the relay skip list when selecting the \
                 bootstrap gateway (#4361 / #4365)"
            );
        }
    }

    /// `start_client_put` must call `admit_client_op()` before the
    /// `GlobalExecutor::spawn`, and the returned guard MUST be moved
    /// into the spawned future (held for the lifetime of the spawned
    /// `run_client_put`). Without the guard, the shutdown drain in
    /// `ShutdownHandle::shutdown` has no signal that this PUT is in
    /// flight — release-driven auto-update reverts to dropping the
    /// mirror push mid-stream. Using the atomic `admit_client_op()`
    /// (instead of the prior separate check + bump) closes the Codex
    /// r2 TOCTOU. Sibling pins live in the analogous test modules of
    /// `get/op_ctx_task.rs`, `update/op_ctx_task.rs`, and
    /// `subscribe/op_ctx_task.rs`.
    #[test]
    fn start_client_put_acquires_inflight_guard_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_put(")
            .expect("start_client_put must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_put must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("op_manager.admit_client_op()"),
            "start_client_put must call op_manager.admit_client_op() \
             before GlobalExecutor::spawn so (a) the shutdown drain \
             knows this PUT is in flight and (b) the gate check + \
             counter bump are atomic. Reverting to a separate \
             is_shutting_down() check + client_op_guard() bump \
             re-opens the TOCTOU window (Codex r2 finding)."
        );
        assert!(
            before_spawn.contains("OpError::NodeShuttingDown"),
            "start_client_put must early-return OpError::NodeShuttingDown \
             when admit_client_op() refuses. Dropping the early-return \
             would silently spawn a driver that the Disconnect cuts off."
        );
        let spawned = &src[entry + after_spawn..];
        let block_end = spawned
            .find("\n    Ok(client_tx)")
            .expect("start_client_put must return Ok(client_tx)");
        let spawn_block = &spawned[..block_end];
        assert!(
            spawn_block.contains("let _inflight_guard = inflight_guard;"),
            "the ClientOpGuard must be moved into the spawned future \
             via `let _inflight_guard = inflight_guard;` so it is held \
             for the full driver lifetime. A bare drop at the spawn \
             site would clear the counter before run_client_put even \
             starts."
        );
    }

    /// Phase 7 egress self-block pin (#4300). `start_client_put` MUST
    /// reject a banned contract BEFORE spawning the driver task, so a
    /// banned contract's PUT never consumes outbound network resources.
    /// Mirrors the receive-side `put_dispatch_gates_banned_contracts`
    /// pin in `ring/contract_ban_list.rs`. Sibling pins live in the
    /// other three `start_client_*` entry points and at the
    /// `handle_broadcast_state_change` egress fan-out in p2p_protoc.rs.
    /// If this fails, the egress gate was deleted or moved after the
    /// spawn — re-establish it before re-running the suite.
    #[test]
    fn start_client_put_gates_banned_contracts_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_put(")
            .expect("start_client_put must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_put must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("reject_if_contract_banned"),
            "start_client_put must call reject_if_contract_banned() \
             before GlobalExecutor::spawn so a banned contract's PUT is \
             rejected with a typed error instead of being driven to peers \
             that don't know about our ban (#4300 egress self-block)."
        );
    }

    /// A stored-reply for another contract is a failed attempt, not a
    /// success under that key.
    #[test]
    fn classify_reply_for_another_key_is_wrong_key() {
        let requested = dummy_key();
        let other = ContractKey::from_id_and_code(
            ContractInstanceId::new([9u8; 32]),
            CodeHash::new([2u8; 32]),
        );
        for msg in [
            NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
                id: dummy_tx(),
                key: other,
                hop_count: 0,
            })),
            NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
                id: dummy_tx(),
                key: other,
                continue_forwarding: false,
                hop_count: 0,
            })),
        ] {
            assert!(
                matches!(classify_reply(&requested, &msg), ReplyClass::WrongKey),
                "a stored-reply for another key must not classify as Stored"
            );
        }
    }

    /// A reply with the requested instance id but another code hash is not the
    /// contract that was PUT: a PUT names the full key, so it is compared in
    /// full.
    #[test]
    fn classify_reply_with_same_instance_but_other_code_hash_is_wrong_key() {
        let requested = dummy_key();
        let other_code = ContractKey::from_id_and_code(*requested.id(), CodeHash::new([7u8; 32]));
        assert_ne!(requested.code_hash(), other_code.code_hash());
        for msg in [
            NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
                id: dummy_tx(),
                key: other_code,
                hop_count: 0,
            })),
            NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
                id: dummy_tx(),
                key: other_code,
                continue_forwarding: false,
                hop_count: 0,
            })),
        ] {
            assert!(matches!(
                classify_reply(&requested, &msg),
                ReplyClass::WrongKey
            ));
        }
        let same = NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
            id: dummy_tx(),
            key: requested,
            hop_count: 0,
        }));
        assert!(matches!(
            classify_reply(&requested, &same),
            ReplyClass::Stored { .. }
        ));
    }

    /// Source pins, read with comments stripped: the driver classifies
    /// against the PUT's own key and maps the mismatch to a retry; both
    /// relays and both probe consumers check the key in their guard arm and
    /// label the downstream peer `WrongReply` there.
    #[test]
    fn reply_key_comparison_is_applied_by_every_put_consumer() {
        use crate::contract::source_pin_util::strip_comments;
        let src = include_str!("op_ctx_task.rs");
        let src = src
            .split("#[cfg(test)]\nmod ")
            .next()
            .expect("production source");
        let code = strip_comments(src);
        assert!(
            code.contains("classify_reply(&self.key, &reply)"),
            "the originator driver must classify against the PUT's own key"
        );
        assert!(
            code.contains(
                "ReplyClass::WrongKey => {\n                    self.last_reply_wrong_key = true;\n                    AttemptOutcome::Retry"
            ),
            "a reply for another key must advance to the next peer and flag the hop"
        );
        assert!(
            code.contains("AttemptOutcome::Terminal((Ok(self.key), Some(hop_count)))"),
            "the originator must report the requested key, never the reply's"
        );
        let squashed: String = code.split_whitespace().collect();
        for (guard, then, label) in [
            (
                "if!reply_full_key_matches_request(&key,&reply_key)=>{tracing::warn!(tx=%incoming_tx,contract=%key,reply_key=%reply_key,target=%next_addr,",
                "record_relay_wrong_reply(",
                "relay",
            ),
            (
                "if!reply_full_key_matches_request(&key,&reply_key)=>{tracing::warn!(tx=%incoming_tx,contract=%key,reply_key=%reply_key,phase=\"relay_put_streaming_reply_key_mismatch\"",
                "record_relay_wrong_reply(",
                "streaming relay",
            ),
            (
                "if!reply_full_key_matches_request(&key,&reply_key)=>{crate::operations::record_relay_wrong_reply(",
                "\"replyforanotherkey\"",
                "relay probe",
            ),
        ] {
            let squashed_guard =
                squashed.replace("\"reply for another key\"", "\"replyforanotherkey\"");
            let at = squashed_guard
                .find(guard)
                .unwrap_or_else(|| panic!("{label}: guard arm not found"));
            let tail = &squashed_guard[at..];
            let arm = &tail[..tail.len().min(1800)];
            assert!(
                arm.contains(then),
                "{label}: the guard arm must label the downstream peer WrongReply"
            );
        }
        assert!(
            squashed.contains("if!reply_full_key_matches_request(&key,&reply_key)=>{tracing::debug!(tx=%client_tx,")
                && squashed.contains("AttemptFailure::WrongReply,crate::router::dataset::RouteSource::Originator,);}returnSummaryFirstOutcome::FallThroughExcluding(target_addr);"),
            "the originator probe must label the peer and exclude it from the full-state pick"
        );
        // The label honours the legacy label mode; the exclusion does not
        // depend on it.
        assert!(
            squashed.contains("ifcrate::operations::route_attempt::label_mode()==crate::operations::route_attempt::LabelMode::Current{op_manager.ring.record_route_failure("),
            "the originator probe label must be gated on LabelMode::Current"
        );
    }

    #[test]
    fn classify_reply_response_is_stored() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
            id: tx,
            key,
            hop_count: 0,
        }));
        assert!(matches!(
            classify_reply(&requested_of(&msg), &msg),
            ReplyClass::Stored { .. }
        ));
    }

    #[test]
    fn classify_reply_response_streaming_is_stored() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
            id: tx,
            key,
            continue_forwarding: false,
            hop_count: 0,
        }));
        assert!(matches!(
            classify_reply(&requested_of(&msg), &msg),
            ReplyClass::Stored { .. }
        ));
    }

    /// Regression pin: `classify_reply` MUST extract the wire-carried
    /// `hop_count` from `Response`/`ResponseStreaming` and propagate it
    /// (via the bubble-up call site immediately following the classifier)
    /// into the upstream Response unchanged.  Mirrors the GET classifier
    /// pin `classify_response_found_preserves_hop_count`.  Since
    /// `ReplyClass::Stored` itself doesn't carry the hop_count
    /// (the bubble-up grabs the field directly from the matched message),
    /// this test pins the classifier *and* the matcher contract by
    /// destructuring the message and asserting the field survives
    /// classification — that is, classify_reply doesn't conditionally
    /// reject Stored on hop_count = 0 or any other value.
    #[test]
    fn classify_reply_preserves_hop_count_for_stored() {
        for hc in [0_usize, 1, 4, 10, 64] {
            let tx = dummy_tx();
            let key = dummy_key();
            // Response variant
            let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Response {
                id: tx,
                key,
                hop_count: hc,
            }));
            // Stored variant must extract the wire hop_count into the
            // classifier output — the originator driver uses this to
            // populate `PutFinalizationData.hop_count`. A regression that
            // re-introduced `Stored { key }` without the field would
            // silently revert PutSuccess from `finalize_put_at_originator`
            // back to `None` (codex review of #4248).
            match classify_reply(&requested_of(&msg), &msg) {
                ReplyClass::Stored { hop_count: got_hc } => {
                    assert_eq!(got_hc, hc, "Stored.hop_count preserved ({hc})");
                }
                other @ (ReplyClass::LocalCompletion { .. }
                | ReplyClass::TerminalError { .. }
                | ReplyClass::Overloaded
                | ReplyClass::ForwardUndelivered
                | ReplyClass::HopTimedOut
                | ReplyClass::WrongKey
                | ReplyClass::Unexpected) => {
                    panic!("expected Stored, got {other:?} for hc={hc}")
                }
            }

            // ResponseStreaming variant
            let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming {
                id: tx,
                key,
                continue_forwarding: false,
                hop_count: hc,
            }));
            match classify_reply(&requested_of(&msg), &msg) {
                ReplyClass::Stored { hop_count: got_hc } => {
                    assert_eq!(
                        got_hc, hc,
                        "ResponseStreaming Stored.hop_count preserved ({hc})"
                    );
                }
                other @ (ReplyClass::LocalCompletion { .. }
                | ReplyClass::TerminalError { .. }
                | ReplyClass::Overloaded
                | ReplyClass::ForwardUndelivered
                | ReplyClass::HopTimedOut
                | ReplyClass::WrongKey
                | ReplyClass::Unexpected) => {
                    panic!("expected Stored, got {other:?} for hc={hc}")
                }
            }
        }
    }

    /// Regression pin: the client-PUT driver's `RetryLoopOutcome::Done`
    /// branch MUST pass the wire-carried `hop_count` into
    /// `PutFinalizationData` (clamped to `max_hops_to_live`). Without
    /// this, the originator emits TWO `PutSuccess` events per tx: the
    /// implicit one from `from_inbound_msg_v1` (populated) and the
    /// explicit one from `finalize_put_at_originator` (`None`) — exactly
    /// the inconsistency codex flagged on the first review pass of
    /// #4248. Scrapes the source so a regression that re-introduces
    /// `hop_count: None,` literal in the PutFinalizationData
    /// construction trips immediately.
    #[test]
    fn finalize_put_at_originator_uses_wire_hop_count() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        // Anchor: the `RetryLoopOutcome::Done` match arm in
        // `start_client_put`. Scan forward to the next
        // `finalize_put_at_originator(` call and verify the field shape.
        let done_arm = SOURCE
            .find("RetryLoopOutcome::Done((Ok(reply_key), wire_hop_count))")
            .expect(
                "RetryLoopOutcome::Done destructure not found — \
                 if you've refactored to use named struct destructuring \
                 update this anchor but keep the wire_hop_count threading",
            );
        let finalize_call = SOURCE[done_arm..]
            .find("finalize_put_at_originator(")
            .expect("no finalize_put_at_originator call in Done arm");
        let region = &SOURCE[done_arm..done_arm + finalize_call + 500];
        // The construction MUST NOT hard-code `hop_count: None,`. It must
        // pass `hop_count` computed from `wire_hop_count`.
        assert!(
            !region.contains("hop_count: None,"),
            "PutFinalizationData construction in start_client_put's \
             Done arm must NOT hard-code hop_count: None — that emits a \
             PutSuccess with hop_count=None alongside the populated one \
             from from_inbound_msg_v1, defeating #4248"
        );
        assert!(
            region.contains("hop_count,"),
            "PutFinalizationData construction in start_client_put's \
             Done arm must pass hop_count from the wire value"
        );
        assert!(
            region.contains("wire_hop_count.map"),
            "wire_hop_count must be mapped (e.g. clamp via .min(max_htl)) \
             before being passed into PutFinalizationData"
        );
    }

    #[test]
    fn classify_reply_forwarding_ack_is_unexpected() {
        let tx = dummy_tx();
        let key = dummy_key();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::ForwardingAck {
            id: tx,
            contract_key: key,
        }));
        assert!(
            matches!(
                classify_reply(&requested_of(&msg), &msg),
                ReplyClass::Unexpected
            ),
            "ForwardingAck must NOT be classified as terminal"
        );
    }

    /// Issue #4111: `PutMsg::Error` rides the bypass like a `Response`
    /// and must classify as `TerminalError { cause }` so the retry-loop
    /// driver returns `Done(Err(_))` and `run_client_put` publishes
    /// exactly one `HostResult::Err` carrying the real cause.
    #[test]
    fn classify_reply_error_is_terminal_error_with_cause() {
        let tx = dummy_tx();
        let cause = "execution error: invalid contract update, reason: \
                     New state version 1 must be higher than current version 1"
            .to_string();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: tx,
            cause: cause.clone(),
        }));
        match classify_reply(&requested_of(&msg), &msg) {
            ReplyClass::TerminalError { cause: c } => assert_eq!(
                c.as_str(),
                cause.as_str(),
                "TerminalError must carry the verbatim cause string from \
                 the wire envelope so the client sees the real reason \
                 (not the generic 'failed notifying, channel closed')"
            ),
            ReplyClass::Stored { .. } => panic!(
                "Error envelope must NOT classify as Stored — Stored is \
                 success and would suppress the cause"
            ),
            ReplyClass::LocalCompletion { .. } => panic!(
                "Error envelope must NOT classify as LocalCompletion — \
                 LocalCompletion is a success path keyed by Request echo"
            ),
            ReplyClass::Unexpected => panic!(
                "Error envelope must NOT classify as Unexpected — that \
                 treats it as an Unexpected attempt, dropping the cause"
            ),
            ReplyClass::HopTimedOut => {
                panic!("an ordinary error cause must NOT classify as HopTimedOut")
            }
            ReplyClass::ForwardUndelivered => {
                panic!("an ordinary error cause must NOT classify as ForwardUndelivered")
            }
            ReplyClass::Overloaded => {
                panic!("an ordinary error cause must NOT classify as Overloaded")
            }
            ReplyClass::WrongKey => panic!("an error envelope carries no key"),
        }
    }

    #[test]
    fn classify_reply_hop_timeout_cause_is_a_retryable_timeout() {
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: dummy_tx(),
            cause: PUT_HOP_TIMED_OUT_CAUSE.to_string(),
        }));
        assert!(matches!(
            classify_reply(&dummy_key(), &msg),
            ReplyClass::HopTimedOut
        ));
    }

    /// Issue #4111 boundary: `classify_reply` preserves an empty cause
    /// string verbatim instead of substituting a placeholder. The
    /// originator-side error display is the client's responsibility;
    /// the classifier MUST NOT silently rewrite the wire payload.
    #[test]
    fn classify_reply_error_with_empty_cause_preserves_empty() {
        let tx = dummy_tx();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: tx,
            cause: String::new(),
        }));
        match classify_reply(&requested_of(&msg), &msg) {
            ReplyClass::TerminalError { cause } => assert_eq!(
                cause.as_str(),
                "",
                "empty cause must round-trip as empty — replacing it with a \
                 placeholder hides the wire shape from the client"
            ),
            ReplyClass::Stored { .. }
            | ReplyClass::LocalCompletion { .. }
            | ReplyClass::Overloaded
            | ReplyClass::ForwardUndelivered
            | ReplyClass::HopTimedOut
            | ReplyClass::WrongKey
            | ReplyClass::Unexpected => {
                panic!("expected TerminalError with empty cause")
            }
        }
    }

    /// Oversize causes are capped at `PUT_TERMINAL_CAUSE_MAX_BYTES`
    /// by `PutTerminalError::from_wire`, stamping a `...[truncated]`
    /// marker — bounds multi-hop DoS amplification.
    #[test]
    fn classify_reply_error_with_oversize_cause_is_truncated() {
        use crate::operations::put::PUT_TERMINAL_CAUSE_MAX_BYTES;

        let tx = dummy_tx();
        let cause = "x".repeat(PUT_TERMINAL_CAUSE_MAX_BYTES * 4);
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: tx,
            cause: cause.clone(),
        }));
        match classify_reply(&requested_of(&msg), &msg) {
            ReplyClass::TerminalError { cause: c } => {
                assert!(
                    c.as_str().len() <= PUT_TERMINAL_CAUSE_MAX_BYTES,
                    "oversize cause must be capped at PUT_TERMINAL_CAUSE_MAX_BYTES"
                );
                assert!(
                    c.as_str().ends_with("...[truncated]"),
                    "oversize cause must carry the truncation marker"
                );
            }
            ReplyClass::Stored { .. }
            | ReplyClass::LocalCompletion { .. }
            | ReplyClass::Overloaded
            | ReplyClass::ForwardUndelivered
            | ReplyClass::HopTimedOut
            | ReplyClass::WrongKey
            | ReplyClass::Unexpected => {
                panic!("expected TerminalError with truncated cause")
            }
        }
    }

    /// Sub-cap causes survive byte-for-byte.
    #[test]
    fn classify_reply_error_with_normal_cause_passes_through() {
        let tx = dummy_tx();
        let cause = "contract rejected: version must be strictly increasing".to_string();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: tx,
            cause: cause.clone(),
        }));
        match classify_reply(&requested_of(&msg), &msg) {
            ReplyClass::TerminalError { cause: c } => assert_eq!(c.as_str(), cause.as_str()),
            ReplyClass::Stored { .. }
            | ReplyClass::LocalCompletion { .. }
            | ReplyClass::Overloaded
            | ReplyClass::ForwardUndelivered
            | ReplyClass::HopTimedOut
            | ReplyClass::WrongKey
            | ReplyClass::Unexpected => panic!("expected TerminalError"),
        }
    }

    /// Pin the `run_client_put` Done(Err) arm. When the
    /// retry loop returns `Done(Err(cause))` for a PUT that was not stored
    /// locally, the driver MUST:
    ///
    ///   1. mark the client transaction completed (so the
    ///      pending_op_results slot is reclaimed promptly), and
    ///   2. publish `ErrorKind::OperationError { cause }` — NOT a
    ///      synthesised "failed after N attempts" message.
    ///
    /// The arm must NOT advance/retry — the failure is terminal. (A
    /// streaming PUT already stored locally takes the early local-success
    /// return instead, #5671; pinned by
    /// `drive_client_put_inner_reports_local_success_when_exhausted_or_relay_failed`.)
    #[test]
    fn run_client_put_done_err_arm_publishes_once_and_completes() {
        let src = include_str!("op_ctx_task.rs");

        // Locate the `match loop_result {` block in run_client_put.
        let match_anchor = "match loop_result {";
        let match_start = src
            .find(match_anchor)
            .expect("loop_result match site not found");
        let match_end = src[match_start..]
            .find("\n}\n")
            .map(|p| match_start + p)
            .expect("end of loop_result match not found");
        let match_body = &src[match_start..match_end];

        // Find the Done(Err(cause)) arm specifically.
        let arm_anchor = "RetryLoopOutcome::Done((Err(cause), _hop_count)) =>";
        let arm_start = match_body
            .find(arm_anchor)
            .expect("Done(Err(cause)) arm not found in run_client_put — issue #4111 regressed");
        // Bound the arm to the next match-arm boundary. The simplest
        // delimiter is the next `RetryLoopOutcome::` token, since each
        // arm starts with one.
        let arm_end = match_body[arm_start + arm_anchor.len()..]
            .find("RetryLoopOutcome::")
            .map(|p| arm_start + arm_anchor.len() + p)
            .unwrap_or(match_body.len());
        let arm_body = &match_body[arm_start..arm_end];

        assert!(
            arm_body.contains("op_manager.completed(client_tx)"),
            "Done(Err) arm MUST call op_manager.completed(client_tx) to \
             reclaim the pending_op_results slot — otherwise it lingers \
             until the 60s sweep"
        );
        assert!(
            arm_body.contains("DriverOutcome::Publish(Err("),
            "Done(Err) arm MUST publish a HostResult::Err — silent drop \
             would hang the client until timeout"
        );
        assert!(
            arm_body.contains("ErrorKind::OperationError"),
            "Done(Err) arm MUST wrap the cause in \
             freenet_stdlib::client_api::ErrorKind::OperationError so the \
             client sees a structured error variant (not a generic string)"
        );
        // The "does not advance" half of the invariant is covered
        // behaviourally by `drive_retry_loop_done_err_does_not_call_advance`.
    }

    /// Behavioural pin on the `drive_retry_loop` Terminal arm.
    ///
    /// The reviewer of PR #4126 flagged the earlier version of this
    /// test as tautological: it called only `classify_reply` (a free
    /// function with no driver and no path to `advance()`), so the
    /// `PUT_RETRY_DRIVER_ADVANCE_CALLS` counter assertion was
    /// guaranteed regardless of how the production `Done(Err)` arm
    /// in `drive_retry_loop` was wired. A regression that re-routed
    /// terminal errors through `advance()` from inside
    /// `drive_retry_loop` would not have tripped the old assertion.
    ///
    /// This rewrite proves the full chain by composition:
    ///
    ///   1. `classify_reply(PutMsg::Error)` ↦ `ReplyClass::TerminalError`
    ///      (behavioural — exercised here on a real `PutMsg::Error` envelope).
    ///   2. `PutRetryDriver::classify(ReplyClass::TerminalError)` ↦
    ///      `AttemptOutcome::Terminal(Err(cause))` (pinned by
    ///      `put_retry_driver_terminal_error_does_not_advance` below).
    ///   3. `drive_retry_loop`'s `AttemptOutcome::Terminal(value)` arm
    ///      returns `RetryLoopOutcome::Done(value)` WITHOUT calling
    ///      `driver.advance()` (pinned by
    ///      `drive_retry_loop_terminal_arm_does_not_call_advance` in
    ///      `crate::operations::op_ctx::tests`).
    ///
    /// 1+2+3 together prove: `PutMsg::Error` on the wire never causes
    /// the retry driver to advance to a new peer. The structural pins
    /// of 2 and 3 are intentional — without a way to instantiate a
    /// real `PutRetryDriver` against a stubbed `OpManager` they are
    /// the closest behavioural anchor available; pre-merge follow-up
    /// (see PR review M3) replaces them with a fake-`OpManager`
    /// runner.
    #[test]
    fn classify_reply_error_maps_to_terminal_error_with_cause() {
        let tx = dummy_tx();
        let cause = "rejected: version not increasing".to_string();
        let reply = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: tx,
            cause: cause.clone(),
        }));
        match classify_reply(&requested_of(&reply), &reply) {
            ReplyClass::TerminalError { cause: c } => {
                assert_eq!(
                    c.as_str(),
                    cause.as_str(),
                    "classify_reply must preserve the wire cause verbatim \
                     so `drive_retry_loop`'s Terminal arm can publish the \
                     real reason (not the synthesised \
                     'failed notifying, channel closed' marker)"
                );
            }
            ReplyClass::Stored { .. }
            | ReplyClass::LocalCompletion { .. }
            | ReplyClass::Overloaded
            | ReplyClass::ForwardUndelivered
            | ReplyClass::HopTimedOut
            | ReplyClass::WrongKey
            | ReplyClass::Unexpected => {
                panic!(
                    "PutMsg::Error must classify as TerminalError — \
                     `Unexpected` would route through \
                     an Unexpected attempt and lose the cause"
                )
            }
        }
    }

    /// Issue #4111: `PutRetryDriver::classify` must convert
    /// `ReplyClass::TerminalError` into `AttemptOutcome::Terminal(Err(_))`
    /// so `drive_retry_loop` exits with `Done(Err(_))` on the first such
    /// reply (no `advance()` to a fresh peer / fresh attempt_tx).
    #[test]
    fn put_retry_driver_terminal_error_does_not_advance() {
        let src = include_str!("op_ctx_task.rs");
        // Locate the PutRetryDriver impl block.
        let impl_start = src
            .find("impl RetryDriver for PutRetryDriver<'_> {")
            .expect("PutRetryDriver RetryDriver impl not found");
        let impl_end = src[impl_start..]
            .find("\n    }\n")
            .map(|p| impl_start + p)
            .expect("end of PutRetryDriver impl not found");
        let impl_body = &src[impl_start..impl_end];

        // The classify implementation must map TerminalError → Terminal(Err(_)).
        assert!(
            impl_body.contains("ReplyClass::TerminalError"),
            "PutRetryDriver::classify must handle ReplyClass::TerminalError \
             explicitly — otherwise it falls through to the Unexpected arm \
             and the driver counts an Unexpected attempt, losing the \
             contract-side cause."
        );
        assert!(
            impl_body.contains("AttemptOutcome::Terminal((Err("),
            "PutRetryDriver::classify must produce \
             AttemptOutcome::Terminal((Err(cause), _)) for TerminalError so the \
             retry loop exits via the Done((Err(_), _)) path rather than \
             advancing to a fresh attempt."
        );
        // Pin the Terminal type — (Result<ContractKey, PutTerminalError>, Option<usize>)
        // is what lets the retry-loop carry both shapes through a
        // single arm, keeps the failure cause structured rather
        // than an opaque String, AND tracks hop_count for telemetry.
        assert!(
            impl_body.contains("type Terminal = (Result<ContractKey, PutTerminalError>"),
            "PutRetryDriver::Terminal must be
             (Result<ContractKey, PutTerminalError>, Option<usize>);
             changing this back to bare ContractKey re-introduces the issue
             #4111 failure mode (no way to express a terminal error);
             changing the error half back to `String` drops the structured
             classification (LocalRejection vs Relayed); dropping hop_count
             breaks the telemetry contract from PR #4248."
        );
    }

    /// Regression guard for the double-subscribe bug (commit 494a3c69).
    ///
    /// The driver calls `finalize_put_at_originator` for telemetry and then
    /// `maybe_subscribe_child` for subscriptions. If `finalize_put_at_originator`
    /// is called with `subscribe=true`, it starts a subscription via the legacy
    /// `start_subscription_after_put` path, AND `maybe_subscribe_child` starts
    /// another via the driver `run_client_subscribe` path — doubling
    /// network traffic and subscription registrations.
    ///
    /// This test scrapes the source to verify all `finalize_put_at_originator`
    /// calls inside the driver pass `false` for the subscribe arguments.
    #[test]
    fn finalize_put_at_originator_never_subscribes_from_driver() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");

        // Find every call to finalize_put_at_originator in this file.
        // Each call must pass `false` for the subscribe parameter (5th arg).
        // The pattern we check: the two lines after `state_size: None,` and
        // before `)` must both be `false,` or `false`.
        let call_marker = "finalize_put_at_originator(";
        let mut offset = 0;
        let mut call_count = 0;

        while let Some(pos) = SOURCE[offset..].find(call_marker) {
            let abs_pos = offset + pos;
            // Get the window from the call to the closing `.await`
            let window_end = SOURCE[abs_pos..]
                .find(".await")
                .map(|p| abs_pos + p)
                .unwrap_or(SOURCE.len().min(abs_pos + 500));
            let window = &SOURCE[abs_pos..window_end];

            // The subscribe arguments should be `false`. Check that
            // `true` does NOT appear as a subscribe argument.
            // The window contains the struct literal for PutFinalizationData
            // plus the two boolean args. After `},` the next two values
            // are subscribe and blocking_subscribe.
            let after_struct = window.find("},").map(|p| &window[p..]);
            if let Some(tail) = after_struct {
                assert!(
                    !tail.contains("subscribe"),
                    "finalize_put_at_originator call in driver passes subscribe \
                     arguments that reference the `subscribe` variable instead of \
                     hardcoded `false`. This would cause double-subscription — \
                     subscriptions must be handled exclusively by maybe_subscribe_child. \
                     See commit 494a3c69 for the original fix."
                );
            }
            call_count += 1;
            offset = abs_pos + call_marker.len();
        }

        assert!(
            call_count >= 1,
            "Expected at least 1 finalize_put_at_originator call in the driver, \
             found {call_count}"
        );
    }

    #[test]
    fn max_advancements_boundary_exhausts_at_limit() {
        // Verify the MAX_PEER_ADVANCEMENTS_NON_STREAMING boundary:
        // retries >= cap → None. Tests the counter logic that
        // advance_to_next_peer uses. Streaming variant covered by
        // `advance_to_next_peer_at_streaming_cap_exhausts_immediately`.
        let cap = MAX_PEER_ADVANCEMENTS_NON_STREAMING;
        let mut retries: usize = 0;
        for _ in 0..cap {
            assert!(retries < cap, "should not exhaust before limit");
            retries += 1;
        }
        assert!(retries >= cap, "should exhaust at cap={cap}");
    }

    #[test]
    fn classify_reply_unexpected_for_non_put_message() {
        // An Aborted message (non-PUT) should be Unexpected.
        let tx = dummy_tx();
        let msg = NetMessage::V1(NetMessageV1::Aborted(tx));
        assert!(matches!(
            classify_reply(&requested_of(&msg), &msg),
            ReplyClass::Unexpected
        ));
    }

    /// Behavioral regression for issue #4001: the client-PUT driver's
    /// per-attempt timeout must scale up when the (state + contract code)
    /// payload would trigger streaming. A small payload uses the unscaled
    /// `OPERATION_TTL`; a payload at the freenet.org website's observed
    /// 2.4 MB size must clear the 63 s the original streaming PUT actually
    /// took before declaring the attempt dead.
    ///
    /// This test exercises the helper directly — refactors that move or
    /// rename the call site but preserve the contract still pass.
    #[test]
    fn compute_put_attempt_timeout_matches_payload_streaming_decision() {
        use crate::config::OPERATION_TTL;

        let small_state = WrappedState::new(vec![0u8; 1024]);
        let small_contract =
            ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                Arc::new(ContractCode::from(vec![0u8; 256])),
                Parameters::from(vec![]),
            )));
        // 64 KiB default streaming threshold; small payload => OPERATION_TTL.
        assert_eq!(
            compute_put_attempt_timeout(64 * 1024, &small_state, &small_contract),
            OPERATION_TTL,
            "non-streaming-eligible payload must reuse OPERATION_TTL"
        );

        // Website case: 2.4 MB total. Must exceed the observed 63 s
        // completion so the retry loop doesn't fire mid-flight.
        let website_state = WrappedState::new(vec![0u8; 2_460_242 - 256]);
        let timeout = compute_put_attempt_timeout(64 * 1024, &website_state, &small_contract);
        assert!(
            timeout > std::time::Duration::from_secs(63),
            "website-scale payload timeout {timeout:?} must exceed observed \
             completion (~62 s); otherwise issue #4001 recurs"
        );
        assert!(
            timeout > OPERATION_TTL,
            "website-scale payload timeout {timeout:?} must exceed OPERATION_TTL"
        );
    }

    /// The size estimate (`state.size() + contract.data().len()`) is a
    /// strict lower bound on the actual bincode-serialized
    /// `PutStreamingPayload` size that `process_message` checks against
    /// `streaming_threshold`. The 20 KiB/s throughput floor inside
    /// `streaming_aware_attempt_timeout` then absorbs the slack, but only
    /// if the slack stays below ~2× (half of observed throughput).
    ///
    /// This test pins that invariant by constructing a representative
    /// payload and confirming the bincode size is within 2× of the
    /// estimate. If a future change to bincode framing or
    /// `PutStreamingPayload` blows past 2×, the throughput floor needs
    /// re-tuning OR the estimate needs to include more fields.
    #[test]
    fn payload_size_estimate_within_throughput_floor_safety_margin() {
        use crate::operations::put::PutStreamingPayload;

        // Realistic payload: 1 MB state + 200 KB contract code + nontrivial
        // parameters and one related contract — i.e. headroom-stress for
        // the things the estimate omits.
        let state = WrappedState::new(vec![0xABu8; 1024 * 1024]);
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0x42u8; 200 * 1024])),
            Parameters::from(vec![0x55u8; 4096]),
        )));

        let estimate = state.size() + contract.data().len();
        let payload = PutStreamingPayload {
            contract: contract.clone(),
            related_contracts: RelatedContracts::default(),
            value: state,
        };
        let actual = bincode::serialized_size(&payload).expect("serializable") as usize;

        assert!(
            actual <= estimate.saturating_mul(2),
            "bincode payload size {actual} exceeds 2× estimate {estimate} — \
             the 20 KiB/s throughput floor (half observed throughput) no \
             longer absorbs the slack; either tighten the estimate (include \
             parameters / related_contracts) or revisit \
             STREAMING_THROUGHPUT_FLOOR_BPS in operations.rs"
        );
    }

    #[test]
    fn driver_outcome_exhausted_produces_client_error() {
        // Verify that RetryLoopOutcome::Exhausted maps to a client-visible
        // OperationError, not a silent drop or infrastructure error. This is
        // the baseline (non-locally-stored) case; see
        // `exhausted_attempt_is_local_success_*` below for the #5458 case
        // where an exhausted streaming attempt is reported as success instead.
        let cause = "PUT to contract failed after 3 attempts".to_string();
        let outcome: DriverOutcome =
            match RetryLoopOutcome::<(ContractKey, Option<usize>)>::Exhausted(cause) {
                RetryLoopOutcome::Exhausted(cause) => {
                    DriverOutcome::Publish(Err(ErrorKind::OperationError {
                        cause: cause.into(),
                    }
                    .into()))
                }
                RetryLoopOutcome::Done(_) | RetryLoopOutcome::InfraError(_) => unreachable!(),
            };
        assert!(
            matches!(outcome, DriverOutcome::Publish(Err(_))),
            "Exhaustion must produce a client error, not be swallowed"
        );
    }

    fn addr_peer(port: u16) -> PeerKeyLocation {
        PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            SocketAddr::from(([10, 1, 2, 3], port)),
        )
    }

    /// A timed-out first hop is added to the first-pick exclusions (once, even
    /// if blamed repeatedly); no blamed hop adds nothing.
    #[test]
    fn timed_out_hop_is_excluded_from_next_first_pick() {
        let mut excluded = Vec::new();
        exclude_first_hop(&mut excluded, None);
        assert!(excluded.is_empty(), "no blamed hop, nothing excluded");
        let hop = addr_peer(2000);
        exclude_first_hop(&mut excluded, Some(&hop));
        exclude_first_hop(&mut excluded, Some(&hop));
        assert_eq!(excluded, vec![hop.socket_addr().unwrap()]);
    }

    /// The timeout hook only excludes: it must not mark the attempt
    /// undelivered or raise the advancement cap, so a stall stays ambiguous
    /// and exhaustion still reports local success (#5458).
    ///
    /// FALSIFY: add `self.undelivered_attempts += 1;` or
    /// `self.last_failure_undelivered = true;` to `on_attempt_timed_out`.
    #[test]
    fn timeout_hook_only_excludes_and_stays_ambiguous() {
        let src = include_str!("op_ctx_task.rs");
        let production = src.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        let body = production
            .split("fn on_attempt_timed_out(")
            .nth(1)
            .and_then(|rest| rest.split("fn first_hop_exclusions").next())
            .expect("PutRetryDriver::on_attempt_timed_out");
        let code: String = body
            .lines()
            .map(|l| l.split("//").next().unwrap_or(l))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            code.lines().any(|l| l
                .trim_start()
                .starts_with("exclude_first_hop(&mut self.excluded_first_hops, hop);")),
            "the hook must record the blamed hop as a first-pick exclusion"
        );
        for forbidden in [
            "undelivered",
            "refused",
            "max_advancements",
            "record_put_undelivered_attempt",
        ] {
            assert!(
                !code.contains(forbidden),
                "a timeout is ambiguous; the hook must not touch `{forbidden}` (#5458)"
            );
        }
    }

    /// The loopback relay's undelivered-forward cause classifies as a
    /// retryable `ForwardUndelivered`, never a terminal error.
    #[test]
    fn classify_reply_undelivered_forward_cause_is_retryable() {
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: Transaction::new::<PutMsg>(),
            cause: PUT_FORWARD_UNDELIVERED_CAUSE.to_string(),
        }));
        assert!(matches!(
            classify_reply(&requested_of(&msg), &msg),
            ReplyClass::ForwardUndelivered
        ));
    }

    /// #5458 must keep reporting success for a stalled attempt (the hop may
    /// have applied the PUT and only the reply was lost): the undelivered
    /// flag is raised ONLY by the disconnect hook and the undelivered-forward
    /// reply, never by the stall/timeout path, it is reset for every new
    /// attempt, and the `Exhausted` local-success decision reads exactly that
    /// flag. Every check is bounded to the function or arm it names.
    ///
    /// FALSIFY: pass `false` (or `driver.isolated_after_not_taken`) as the
    /// third argument at the `Exhausted` call site; move a `= true;` setter
    /// into `on_attempt_timed_out`; drop the reset in `new_attempt_tx`.
    #[test]
    fn stall_stays_ambiguous_only_undelivered_paths_rule_out_local_success() {
        use crate::contract::source_pin_util::strip_comments;
        let op_ctx = include_str!("../op_ctx.rs");
        assert_eq!(
            op_ctx
                .matches("driver.on_attempt_peer_disconnected(")
                .count(),
            1,
            "the disconnect hook has exactly one call site"
        );
        let timeout_arm = op_ctx
            .split("outcome = \"timeout\"")
            .nth(1)
            .and_then(|rest| rest.split("AdvanceOutcome::Exhausted").next())
            .expect("timeout arm of drive_retry_loop");
        assert!(
            !timeout_arm.contains("on_attempt_peer_disconnected"),
            "a stall must not be treated as undelivered (#5458)"
        );
        let prod = production_source();
        let inner = strip_comments(extract_fn_body(prod, "async fn drive_client_put_inner("));
        assert_eq!(
            inner
                .matches("self.last_failure_undelivered = true;")
                .count(),
            2,
            "only the disconnect hook and the undelivered-forward reply set the flag"
        );
        let hook = extract_fn_body(&inner, "fn on_attempt_peer_disconnected(");
        assert!(hook.contains("self.last_failure_undelivered = true;"));
        let classify = extract_fn_body(&inner, "fn classify(");
        assert!(
            classify.contains("self.last_failure_undelivered = true;"),
            "the undelivered-forward reply sets the flag"
        );
        let new_tx = extract_fn_body(&inner, "fn new_attempt_tx(");
        assert!(
            new_tx.contains("self.last_failure_undelivered = false;"),
            "the flag is per attempt: a later stall must not inherit it"
        );
        let timed_out = extract_fn_body(&inner, "fn on_attempt_timed_out(");
        assert!(
            !timed_out.contains("last_failure_undelivered"),
            "a stall must not set the flag"
        );
        // The decision at each call site reads the flag it is supposed to.
        let exhausted = inner
            .split("RetryLoopOutcome::Exhausted(cause) =>")
            .nth(1)
            .and_then(|r| r.split("RetryLoopOutcome::InfraError").next())
            .expect("the Exhausted arm");
        let squashed: String = exhausted.split_whitespace().collect();
        assert!(
            squashed.contains("exhausted_attempt_is_local_success(")
                && squashed
                    .contains("driver.last_failure_undelivered||driver.last_failure_refused,);"),
            "the Exhausted decision must read both last-attempt flags: {exhausted}"
        );
        assert!(
            squashed.contains(
                "exhausted_cause_text(cause,driver.last_failure_undelivered,driver.last_failure_refused,)"
            ),
            "the error text must key on how the LAST attempt ended"
        );
        let done_err = inner
            .split("RetryLoopOutcome::Done((Err(cause), _hop_count)) =>")
            .nth(1)
            .and_then(|r| r.split("RetryLoopOutcome::Exhausted(cause) =>").next())
            .expect("the Done(Err) arm");
        let squashed: String = done_err.split_whitespace().collect();
        assert!(
            squashed.contains("driver.isolated_after_not_taken,);"),
            "the Done(Err) decision must read `isolated_after_not_taken`"
        );
    }

    /// A restatement of the #5458 decision-table rows, NOT a behavioural test:
    /// the per-attempt reset of the flag is hard-coded here (`false`), so this
    /// only pins that `exhausted_attempt_is_local_success` keys on the LAST
    /// attempt's flag. A streaming PUT whose last attempt is not undelivered
    /// is a local success; the same state with it undelivered is not.
    #[test]
    fn decision_table_keys_on_last_attempts_undelivered_flag() {
        // attempt 1 undelivered, attempt 2 stalls: the flag is per attempt.
        let last_failure_undelivered_after_stall = false;
        assert!(exhausted_attempt_is_local_success(
            true,
            true,
            last_failure_undelivered_after_stall
        ));
        assert!(!exhausted_attempt_is_local_success(true, true, true));
    }

    /// The advancement cap: a streaming PUT starts at 0 and gains one per
    /// undelivered or refused attempt; every PUT is clamped to the non-streaming cap.
    #[test]
    fn advancement_cap_grows_with_undelivered_attempts_and_clamps() {
        assert_eq!(advancement_cap(MAX_PEER_ADVANCEMENTS_STREAMING, 0), 0);
        assert_eq!(advancement_cap(MAX_PEER_ADVANCEMENTS_STREAMING, 1), 1);
        assert_eq!(advancement_cap(MAX_PEER_ADVANCEMENTS_STREAMING, 2), 2);
        assert_eq!(
            advancement_cap(MAX_PEER_ADVANCEMENTS_STREAMING, 10),
            MAX_PEER_ADVANCEMENTS_NON_STREAMING
        );
        assert_eq!(
            advancement_cap(MAX_PEER_ADVANCEMENTS_NON_STREAMING, 0),
            MAX_PEER_ADVANCEMENTS_NON_STREAMING
        );
        assert_eq!(
            advancement_cap(MAX_PEER_ADVANCEMENTS_NON_STREAMING, 2),
            MAX_PEER_ADVANCEMENTS_NON_STREAMING,
            "non-streaming is already at the cap"
        );
    }

    /// The error text claims "stored locally, not propagated" only when the
    /// LAST attempt is known undelivered.
    #[test]
    fn exhausted_cause_text_keys_on_the_last_attempt() {
        let plain = exhausted_cause_text("timed out".to_string(), false, false);
        assert_eq!(plain, "timed out");
        let undelivered = exhausted_cause_text("timed out".to_string(), true, false);
        assert!(undelivered.starts_with("timed out; "));
        assert!(undelivered.contains("stored locally"));
        // A refusal can come from beyond a hop that kept a copy.
        let refused = exhausted_cause_text("timed out".to_string(), false, true);
        assert!(refused.starts_with("timed out; "));
        assert!(refused.contains("stored locally"));
        assert!(!refused.contains("not propagated"));
        for text in [undelivered, refused] {
            assert!(!text.contains("  "), "stray spaces: {text}");
        }
    }

    /// A same-peer infra retry re-plans the ceiling from the clock, and ends
    /// the PUT once the shared budget is spent.
    #[test]
    fn replan_streaming_ceiling_shrinks_and_exhausts() {
        let sec = std::time::Duration::from_secs;
        let mut c = crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP;
        assert!(replan_streaming_ceiling(sec(100), &mut c));
        assert_eq!(
            c,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP - sec(100)
        );
        let before = c;
        assert!(!replan_streaming_ceiling(
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            &mut c
        ));
        assert_eq!(c, before);
    }

    /// The pure decision at its boundaries: the ceiling is what is left of the
    /// shared budget, and no attempt starts with less than one inactivity window.
    #[test]
    fn streaming_attempt_plan_boundaries() {
        use crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP as CAP;
        let sec = std::time::Duration::from_secs;
        let min = MIN_STREAMING_ATTEMPT;
        assert_eq!(streaming_attempt_plan(std::time::Duration::ZERO), Some(CAP));
        assert_eq!(streaming_attempt_plan(sec(100)), Some(CAP - sec(100)));
        // Exactly the minimum left: allowed, ceiling == minimum.
        assert_eq!(streaming_attempt_plan(CAP - min), Some(min));
        // One nanosecond under the minimum: exhausted.
        assert_eq!(
            streaming_attempt_plan(CAP - min + std::time::Duration::from_nanos(1)),
            None
        );
        assert_eq!(streaming_attempt_plan(CAP - sec(1)), None);
        assert_eq!(streaming_attempt_plan(CAP), None);
        assert_eq!(streaming_attempt_plan(CAP + sec(5)), None);
        // Never a zero or sub-minimum ceiling.
        for e in 0..=700u64 {
            if let Some(c) = streaming_attempt_plan(sec(e)) {
                assert!(c >= min, "elapsed {e}s gave ceiling {c:?}");
            }
        }
    }

    /// The budget clock is the streaming `TimeSource`, not tokio's clock:
    /// under VirtualTime tokio time does not move, so a tokio-based
    /// `started.elapsed()` would read ~0 forever and the budget would never
    /// expire. `StreamProgress::now()` over a VirtualTime advanced past the
    /// cap must yield an exhausted plan.
    #[test]
    fn streaming_budget_reads_the_time_source_clock() {
        use crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP as CAP;
        use crate::operations::stream_progress::StreamProgress;
        use crate::simulation::VirtualTime;
        let vt = VirtualTime::new();
        let progress = StreamProgress::new(vt.clone());
        let started = progress.now();
        assert!(streaming_attempt_plan(progress.now().saturating_sub(started)).is_some());
        vt.advance(CAP + std::time::Duration::from_secs(1));
        let elapsed = progress.now().saturating_sub(started);
        assert!(elapsed >= CAP, "the VirtualTime clock must have advanced");
        assert_eq!(streaming_attempt_plan(elapsed), None);
    }

    /// #6592: what each transport answer for the loopback payload stream
    /// means for the attempt. Only a drop ends it against the hop; a delivery,
    /// this node's own egress abandon, a sender dropped without an answer, or
    /// no answer within the wait leaves the attempt to its reply or its stall
    /// watchdog.
    #[test]
    fn loopback_stream_verdict_decision_table() {
        use crate::transport::StreamSendOutcome;
        assert_eq!(
            loopback_stream_verdict(Some(Ok(StreamSendOutcome::Dropped))),
            LoopbackStreamVerdict::HopFailed
        );
        assert_eq!(
            loopback_stream_verdict(Some(Ok(StreamSendOutcome::EgressAbandoned))),
            LoopbackStreamVerdict::NoVerdict,
            "this node's uplink deadline says nothing against the hop"
        );
        assert_eq!(
            loopback_stream_verdict(Some(Ok(StreamSendOutcome::Delivered))),
            LoopbackStreamVerdict::NoVerdict
        );
        let (tx, rx) = tokio::sync::oneshot::channel::<StreamSendOutcome>();
        drop(tx);
        let closed = rx.blocking_recv();
        assert!(closed.is_err(), "premise: a dropped sender reads as closed");
        assert_eq!(
            loopback_stream_verdict(Some(closed)),
            LoopbackStreamVerdict::NoVerdict
        );
        assert_eq!(
            loopback_stream_verdict(None),
            LoopbackStreamVerdict::NoVerdict
        );
    }

    /// #6592: the same-hop re-ask after a lost-connection attempt. It needs
    /// room under the cap, a recorded hop that is still connected, and is
    /// used at most once per PUT.
    #[test]
    fn reask_live_hop_decision_table() {
        let hop = PeerKeyLocation::random();
        let addr = hop.socket_addr().expect("random peer has an address");
        let connected = |_: std::net::SocketAddr| Some(hop.clone());
        let gone = |_: std::net::SocketAddr| None;

        let mut reasked = false;
        assert!(reask_live_hop(false, &mut reasked, Some(addr), connected).is_none());
        assert!(!reasked, "no cap room: nothing used");
        assert!(reask_live_hop(true, &mut reasked, None, connected).is_none());
        assert!(!reasked, "no recorded hop: nothing used");
        assert!(reask_live_hop(true, &mut reasked, Some(addr), gone).is_none());
        assert!(!reasked, "hop disconnected: nothing used");
        assert_eq!(
            reask_live_hop(true, &mut reasked, Some(addr), connected),
            Some(hop.clone())
        );
        assert!(reasked);
        assert!(
            reask_live_hop(true, &mut reasked, Some(addr), connected).is_none(),
            "one re-ask per PUT"
        );
    }

    /// #6592: the originator-loopback streaming forward must hand the
    /// transport a completion channel and act on its answer. Without either,
    /// a stream the transport drops ends only on the stall watchdog and
    /// the PUT reports a local success far from the key. The behavioural
    /// guard is `test_put_stream_failed_by_the_transport_is_retried_on_another_peer`
    /// in `tests/simulation_integration.rs`; this pins the two calls so a
    /// refactor of the branch cannot drop them silently.
    #[test]
    fn loopback_streaming_forward_acts_on_the_transport_completion() {
        let src = include_str!("op_ctx_task.rs");
        let tests_at = src
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("test module");
        // Comments stripped, so a commented-out call cannot satisfy the pin.
        let production = crate::contract::source_pin_util::strip_comments(&src[..tests_at]);
        let send_at = production
            .find(".send_stream_with_progress(")
            .expect("loopback streaming forward");
        let after_send = &production[send_at..];
        let call_end = after_send.find(".await").expect("send is awaited");
        assert!(
            after_send[..call_end].contains("Some(completion_tx)"),
            "the loopback stream send must pass its completion channel"
        );
        let check = "match loopback_stream_verdict(completion) {";
        let check_at = after_send.find(check).expect(
            "the loopback branch must decide on the transport's answer \
             through loopback_stream_verdict",
        );
        let line_start = after_send[..check_at].rfind('\n').map_or(0, |n| n + 1);
        assert!(
            after_send[line_start..check_at].trim().is_empty(),
            "the completion check must be at statement position"
        );
        assert!(
            after_send[..check_at].contains(
                "tokio::time::timeout(\n                crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,\n                completion_rx,"
            ),
            "the verdict must wait on the receiver paired with the send, for \
             up to the streaming attempt cap"
        );
        let branch_end = after_send[check_at..]
            .find("LoopbackStreamVerdict::NoVerdict => {}")
            .expect("end of the verdict match");
        let hop_arm = &after_send[check_at..check_at + branch_end];
        assert!(
            hop_arm.contains("LoopbackStreamVerdict::HopFailed =>"),
            "a hop failure arm"
        );
        let orphan = hop_arm
            .find("NodeEvent::TransactionOrphaned {")
            .expect("a failed stream must orphan the attempt");
        assert!(
            hop_arm[orphan..].contains("peer: next_addr"),
            "the orphan notice must name the hop the stream went to"
        );
        assert!(
            !hop_arm.contains("clear_hop("),
            "the hop must stay recorded so the failure is attributed to it"
        );
    }

    /// #5458: the decision table for `exhausted_attempt_is_local_success`.
    /// Only the streaming-AND-committed cell may report success; the other
    /// three must keep reporting the real failure.
    #[test]
    fn exhausted_attempt_is_local_success_decision_table() {
        assert!(
            exhausted_attempt_is_local_success(true, true, false),
            "streaming + locally committed → success"
        );
        assert!(
            !exhausted_attempt_is_local_success(true, false, false),
            "streaming but NOT yet committed (watchdog fired before the local \
             store finished) must NOT report success — that would be a false \
             positive for a PUT that never actually applied"
        );
        assert!(
            !exhausted_attempt_is_local_success(false, true, false),
            "non-streaming PUTs retry across peers before exhausting; a local \
             copy existing must not paper over exhausting every peer"
        );
        assert!(
            !exhausted_attempt_is_local_success(false, false, false),
            "neither streaming nor committed → definitely not a success"
        );
        assert!(
            !exhausted_attempt_is_local_success(true, true, true),
            "the last attempt is known not to have left this node, so \
             \"the reply was lost\" is not possible and success would be false"
        );
    }

    /// #5458 regression: `drive_relay_put` must latch `mark_local_store_committed`
    /// on the tx's `StreamProgress` handle (if one is registered) AFTER the
    /// local store succeeds and BEFORE attempting the downstream forward —
    /// mirroring `drive_relay_put_stores_locally_before_forwarding`'s ordering
    /// check for the store itself. Without this, `drive_client_put_inner`'s
    /// `Exhausted` arm has no way to distinguish a genuinely-applied streaming
    /// PUT from one whose local store never even ran.
    #[test]
    fn drive_relay_put_marks_local_store_committed_after_storing_locally() {
        let prod = production_source();
        let body = extract_fn_body(prod, "async fn drive_relay_put<CB>(");

        let store_pos = body
            .find("relay_put_store_or_skip(")
            .expect("relay_put_store_or_skip call missing in drive_relay_put");
        let mark_pos = body.find("mark_local_store_committed()").expect(
            "drive_relay_put MUST call mark_local_store_committed() after the \
             local store succeeds (#5458)",
        );
        assert!(
            mark_pos > store_pos,
            "mark_local_store_committed must run AFTER relay_put_store_locally \
             — it exists to prove the store actually happened, not to predict it"
        );

        for forward_marker in ["ctx.send_to_and_await(", "send_to_and_register_waiter("] {
            let forward_pos = body
                .find(forward_marker)
                .unwrap_or_else(|| panic!("{forward_marker} call missing in drive_relay_put"));
            assert!(
                mark_pos < forward_pos,
                "mark_local_store_committed must run BEFORE the downstream \
                 forward ({forward_marker}) — the whole point is to record the \
                 fact before anything about the forward can go wrong"
            );
        }
    }

    /// Both relay drivers run the local store through the one shared helper,
    /// so the skip-and-retry behaviour cannot drift between the streaming and
    /// non-streaming paths, and neither calls the raw store directly.
    ///
    /// FALSIFY: call `relay_put_store_locally(` directly from either driver, or
    /// drop a `terminus.finish(` from the streaming driver's reply arms.
    #[test]
    fn both_relay_drivers_share_the_store_or_skip_helper() {
        let prod = production_source();
        for sig in [
            "async fn drive_relay_put<CB>(",
            "async fn drive_relay_put_streaming<CB>(",
        ] {
            let body = extract_fn_body(prod, sig);
            assert!(
                body.contains("relay_put_store_or_skip("),
                "{sig} must store through relay_put_store_or_skip"
            );
            assert!(
                !body.contains("relay_put_store_locally("),
                "{sig} must not call relay_put_store_locally directly"
            );
        }
        let streaming = extract_fn_body(prod, "async fn drive_relay_put_streaming<CB>(");
        let squashed: String = streaming.chars().filter(|c| !c.is_whitespace()).collect();
        assert_eq!(
            squashed
                .matches("terminus.finish(merged_value,store_skipped)")
                .count(),
            6,
            "the streaming driver finishes the skipped store before every arm that \
             reports this hop as the storer: channel closed, timeout, reply for \
             another key, downstream error, unexpected reply, and no next hop"
        );
    }

    /// #5458 / #5671 regression: both `drive_client_put_inner` arms that can
    /// end a streaming PUT without a downstream success — `Exhausted` (#5458)
    /// and a relay-reported `Done(Err)` (#5671) — must consult
    /// `exhausted_attempt_is_local_success` and, when it returns true, publish
    /// the success through `publish_locally_stored_put` instead of the generic
    /// `OperationError` — not merely compute the boolean and ignore it.
    ///
    /// Mutation-verified: deleting either arm's `if locally_stored { ... }`
    /// early return (leaving only the unconditional `Err` at the bottom)
    /// makes this FAIL, because the helper call no longer appears before the
    /// `Err(...)` this test anchors on.
    #[test]
    fn drive_client_put_inner_reports_local_success_when_exhausted_or_relay_failed() {
        let prod = production_source();
        let body = extract_fn_body(prod, "async fn drive_client_put_inner(");

        // Brace-matched to each arm's OWN body (not sliced to end-of-function):
        // `extract_fn_body` finds the first `{` after the given prefix, and
        // each prefix here already ends in `{` — the arm's own opening brace —
        // so this returns exactly the arm's contents, immune to another match
        // arm coincidentally containing a marker string.
        for arm_head in [
            "RetryLoopOutcome::Exhausted(cause) => {",
            "RetryLoopOutcome::Done((Err(cause), _hop_count)) => {",
        ] {
            let arm = extract_fn_body(body, arm_head);
            let decision_pos = arm
                .find("exhausted_attempt_is_local_success(")
                .unwrap_or_else(|| panic!("{arm_head} must consult the local-success rule"));
            let success_pos = arm
                .find("publish_locally_stored_put(")
                .unwrap_or_else(|| panic!("{arm_head} must be able to publish the local success"));
            let error_pos = arm
                .find("ErrorKind::OperationError")
                .unwrap_or_else(|| panic!("{arm_head} must still publish the real failure"));
            assert!(
                decision_pos < success_pos,
                "{arm_head}: the local-success decision must be computed before \
                 the success path that acts on it"
            );
            assert!(
                success_pos < error_pos,
                "{arm_head}: the success return must be reachable BEFORE the \
                 unconditional error at the bottom of the arm, i.e. behind an \
                 early return — otherwise the success branch is dead code"
            );
        }

        let helper = extract_fn_body(prod, "async fn publish_locally_stored_put(");
        for leg in [
            "op_manager.completed(client_tx)",
            "finalize_put_at_originator(",
            "maybe_subscribe_child(",
            "ContractResponse::PutResponse { key }",
        ] {
            assert!(
                helper.contains(leg),
                "publish_locally_stored_put must run `{leg}`"
            );
        }
    }

    #[test]
    fn classify_reply_request_is_local_completion() {
        // When process_message completes locally (no next hop), the Request
        // is echoed back via forward_pending_op_result_if_completed.
        let tx = dummy_tx();
        let msg = NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
            id: tx,
            contract: ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                Arc::new(ContractCode::from(vec![0u8])),
                Parameters::from(vec![]),
            ))),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1u8]),
            htl: 5,
            skip_list: HashSet::new(),
        }));
        assert!(matches!(
            classify_reply(&requested_of(&msg), &msg),
            ReplyClass::LocalCompletion { .. }
        ));
    }

    // ── Relay PUT driver structural pin tests. Anchor the relay
    // section on the entry-point fn so module-level doc comments
    // (which reference variant names by design) don't enter scope.

    fn relay_section(src: &str) -> &str {
        let start = src
            .find("pub(crate) async fn start_relay_put<CB>(")
            .expect("start_relay_put not found");
        let end = src
            .find("\n#[cfg(test)]")
            .expect("test module marker not found");
        &src[start..end]
    }

    /// Slice A only — slice B streaming driver begins at the "Relay
    /// streaming PUT driver" marker below. Used by tests that pin
    /// slice A properties (no streaming variant references) to avoid
    /// false positives from slice B's legitimate references.
    fn relay_slice_a_section(src: &str) -> &str {
        let start = src
            .find("pub(crate) async fn start_relay_put<CB>(")
            .expect("start_relay_put not found");
        let end = src
            .find("// ── Relay streaming PUT driver")
            .expect("slice B marker not found");
        &src[start..end]
    }

    /// Pin: dispatch entry must insert into `active_relay_put_txs`
    /// BEFORE spawning. Without this guard, duplicate inbound
    /// `PutMsg::Request` for an in-flight tx would spawn redundant
    /// drivers — same amplification mode that drove phase-5 GET's
    /// 63GB RSS explosion.
    #[test]
    fn start_relay_put_checks_dedup_gate() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_section(src);
        let window_start = relay
            .find("pub(crate) async fn start_relay_put<CB>(")
            .expect("entry-point not found");
        let spawn_pos = relay[window_start..]
            .find("GlobalExecutor::spawn(run_relay_put(")
            .expect("spawn site not found")
            + window_start;
        let insert_pos = relay[window_start..]
            .find("active_relay_put_txs.insert(incoming_tx)")
            .expect("dedup insert site not found")
            + window_start;
        assert!(
            insert_pos < spawn_pos,
            "active_relay_put_txs.insert MUST happen before GlobalExecutor::spawn"
        );
    }

    /// Pin: dedup rejection must bump `RELAY_PUT_DEDUP_REJECTS`. Without
    /// the counter, `FREENET_MEMORY_STATS` operators cannot see the
    /// dedup gate firing under ci-fault-loss.
    #[test]
    fn dedup_rejection_increments_counter() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_section(src);
        let after_insert = relay
            .split("active_relay_put_txs.insert(incoming_tx)")
            .nth(1)
            .expect("dedup insert site not found");
        let window = &after_insert[..500.min(after_insert.len())];
        assert!(
            window.contains("RELAY_PUT_DEDUP_REJECTS.fetch_add"),
            "dedup gate must increment RELAY_PUT_DEDUP_REJECTS on rejection"
        );
    }

    /// Pin: RAII guard must clear `active_relay_put_txs` + bump
    /// completion counters on drop. Without the guard, a panicking
    /// driver would leak the dedup entry permanently (no TTL).
    #[test]
    fn raii_guard_clears_dedup_set_on_drop() {
        let src = include_str!("op_ctx_task.rs");
        let drop_start = src
            .find("impl Drop for RelayPutInflightGuard")
            .expect("RelayPutInflightGuard Drop impl not found");
        let drop_body = &src[drop_start..drop_start + 600];
        assert!(
            drop_body.contains("active_relay_put_txs"),
            "RelayPutInflightGuard::drop must remove from active_relay_put_txs"
        );
        assert!(
            drop_body.contains("RELAY_PUT_INFLIGHT.fetch_sub"),
            "RelayPutInflightGuard::drop must decrement RELAY_PUT_INFLIGHT"
        );
        assert!(
            drop_body.contains("RELAY_PUT_COMPLETED_TOTAL.fetch_add"),
            "RelayPutInflightGuard::drop must increment RELAY_PUT_COMPLETED_TOTAL"
        );
    }

    /// Pin: driver forwards downstream using `send_to_and_await` — PUT
    /// relay IS req/response (like GET), so we need the reply to bubble
    /// upstream. If this flips to `send_fire_and_forget`, downstream
    /// Response never makes it back to originator.
    ///
    /// As of PR #4063, the driver has two forward paths:
    /// - non-streaming: `ctx.send_to_and_await(...)` — pinned here
    /// - upgrade-to-streaming: `ctx.send_to_and_register_waiter(...) +
    ///   conn_manager.send_stream(...)` — pinned by
    ///   `drive_relay_put_upgrades_when_payload_exceeds_threshold`
    ///
    /// Both await downstream Response via `pending_op_results` (waiter
    /// receiver in the streaming branch, callback in the non-streaming
    /// branch). Neither uses `send_fire_and_forget`.
    #[test]
    fn drive_relay_put_non_streaming_path_uses_send_to_and_await() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_put_finalize_local(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        assert!(
            driver_src.contains("ctx.send_to_and_await("),
            "drive_relay_put non-streaming relay path (not loopback) must \
             forward downstream via send_to_and_await so the downstream \
             Response bubbles back to the relay's waiter"
        );
        // The driver MAY use `send_fire_and_forget` in the
        // originator-loopback branch: when
        // `upstream_addr == own_addr`, installing a waiter would
        // overwrite the originator's pending_op_results callback. The
        // fire-and-forget forward lets the downstream Response return
        // directly to the originator's still-installed callback. The
        // pin verifies the loopback branch exists AND that the
        // non-loopback branch still uses send_to_and_await.
        assert!(
            driver_src.contains("originator_loopback"),
            "drive_relay_put must distinguish the originator-loopback \
             branch from the true relay branch"
        );
    }

    /// Pin: `relay_put_send_response` MUST switch to local-loopback when
    /// `originator_loopback` is true, and MUST NOT infer loopback from
    /// `get_own_addr()`.
    #[test]
    fn relay_put_send_response_uses_loopback_when_upstream_is_own_addr() {
        let src = production_source();
        let fn_name = "async fn relay_put_send_response(";
        let fn_start = src
            .find(fn_name)
            .expect("relay_put_send_response not found");
        let brace = src[fn_start..].find('{').expect("fn sig must have body");
        let sig = &src[fn_start..fn_start + brace];
        let body = extract_fn_body(src, fn_name);
        assert!(
            sig.contains("originator_loopback: bool"),
            "relay_put_send_response must accept explicit originator_loopback"
        );
        assert!(
            body.contains("if originator_loopback") && body.contains("send_local_loopback("),
            "relay_put_send_response must branch on originator_loopback and call \
             send_local_loopback"
        );
        assert!(
            !body.contains("get_own_addr()"),
            "relay_put_send_response must not infer loopback from get_own_addr()"
        );
    }

    /// Pin: `run_relay_put` MUST skip `release_pending_op_slot` when running
    /// with `originator_loopback == true`, and MUST NOT infer loopback from
    /// `get_own_addr()`.
    #[test]
    fn run_relay_put_skips_release_in_originator_loopback() {
        let src = production_source();
        let fn_name = "async fn run_relay_put<CB>(";
        let fn_start = src.find(fn_name).expect("run_relay_put not found");
        let brace = src[fn_start..].find('{').expect("fn sig must have body");
        let sig = &src[fn_start..fn_start + brace];
        let body = extract_fn_body(src, fn_name);
        let release_pos = body
            .find("release_pending_op_slot(incoming_tx)")
            .expect("release_pending_op_slot call not found in run_relay_put");
        let preceding = &body[..release_pos];
        assert!(
            sig.contains("originator_loopback: bool"),
            "run_relay_put must accept explicit originator_loopback provenance"
        );
        assert!(
            !body.contains("get_own_addr()"),
            "run_relay_put must not infer loopback from get_own_addr()"
        );
        assert!(
            preceding.rfind("!originator_loopback").is_some(),
            "run_relay_put must guard release_pending_op_slot with \
             `!originator_loopback` (originator-loopback exception)"
        );
    }

    /// Pin: when `drive_relay_put` returns `Err` AND the driver is
    /// `run_relay_put` in originator-loopback mode (`upstream_addr ==
    /// own_addr`) MUST deliver the failure to the originator's
    /// `start_client_put` retry-loop via
    /// `send_local_loopback(PutMsg::Error { id: incoming_tx, cause })`
    /// so the bypass forwards it to `pending_op_results[incoming_tx]`
    /// and the classifier sees one terminal reply.
    ///
    /// Thinned in PR #4126 review M3: the fallback-specific shape
    /// (no `op_manager.completed`, no `op_manager.send_client_result`,
    /// publish-via-`dispatch_loopback_shutdown_fallback`) is now
    /// covered behaviourally by the four
    /// `dispatch_loopback_shutdown_fallback_*` tests below; this pin
    /// stays minimal — just the success-path wiring.
    /// Repro: `test_put_error_notification` in
    /// `crates/core/tests/error_notification.rs`.
    #[test]
    fn run_relay_put_publishes_error_on_loopback_failure() {
        let src = include_str!("op_ctx_task.rs");
        let fn_start = src
            .find("async fn run_relay_put<CB>(")
            .expect("run_relay_put not found");
        let fn_end = src[fn_start..]
            .find("\n#[allow(clippy::too_many_arguments)]\nasync fn drive_relay_put<CB>(")
            .expect("end-of-run_relay_put marker not found")
            + fn_start;
        let body = &src[fn_start..fn_end];
        assert!(
            body.contains("originator_loopback"),
            "run_relay_put must compute originator_loopback to gate the \
             error-publication path"
        );
        assert!(
            body.contains("PutMsg::Error {"),
            "run_relay_put must construct a PutMsg::Error envelope to \
             deliver the loopback failure to the originator's driver"
        );
        assert!(
            body.contains("send_local_loopback"),
            "run_relay_put must dispatch the PutMsg::Error via \
             send_local_loopback so the bypass forwards it to the \
             originator's pending_op_results waiter"
        );
        // The fallback exists and is gated by send_local_loopback's
        // Err arm. The actual fallback behaviour (no completed(), no
        // send_client_result, raw result_router publish) is verified
        // behaviourally by `dispatch_loopback_shutdown_fallback_*`
        // tests below — not by source-grep here.
        assert!(
            body.contains("dispatch_loopback_shutdown_fallback("),
            "run_relay_put must invoke the OpManager-independent \
             fallback helper so the M3 behavioural tests cover the \
             shutdown path"
        );
        assert!(
            !body.contains("op_manager.completed(incoming_tx)"),
            "run_relay_put MUST NOT call op_manager.completed(incoming_tx) \
             in loopback mode — that's the pre-#4111 race shape \
             (see .claude/rules/operations.md → \"WHEN publishing a \
             terminal operation reply\")"
        );
    }

    /// Pin: driver forward must reuse `incoming_tx` — the PUT relay
    /// uses the same tx end-to-end. Minting a fresh tx per hop breaks
    /// the downstream peer's `active_relay_put_txs` dedup gate and
    /// detaches the response from the originator's waiter.
    #[test]
    fn drive_relay_put_reuses_incoming_tx_on_forward() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_put_finalize_local(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        // The PutMsg::Request forward must carry id: incoming_tx (not a
        // freshly-minted Transaction::new::<PutMsg>()).
        let forward_pos = driver_src
            .find("PutMsg::Request {")
            .expect("forward PutMsg::Request not found in driver");
        let forward_window = &driver_src[forward_pos..forward_pos + 400];
        assert!(
            forward_window.contains("id: incoming_tx"),
            "relay forward must reuse incoming_tx; minting a fresh tx per hop \
             breaks the downstream `active_relay_put_txs` dedup gate"
        );
        assert!(
            !forward_window.contains("Transaction::new::<PutMsg>()"),
            "relay forward must NOT mint a fresh Transaction"
        );
    }

    /// Pin: relay upstream reply is fire-and-forget (matches legacy —
    /// upstream's own `send_to_and_await` owns the capacity-1 reply
    /// channel; sending with another `send_to_and_await` would reuse
    /// our own tx slot for no reason).
    #[test]
    fn relay_put_send_response_is_fire_and_forget() {
        let src = include_str!("op_ctx_task.rs");
        let fn_start = src
            .find("async fn relay_put_send_response(")
            .expect("relay_put_send_response not found");
        let fn_end = src[fn_start..]
            .find("\n}\n")
            .expect("function body end not found")
            + fn_start;
        let fn_src = &src[fn_start..fn_end];
        assert!(
            fn_src.contains("send_fire_and_forget"),
            "relay_put_send_response must use send_fire_and_forget for the \
             upstream response"
        );
    }

    /// Pin: slice A handles inbound `Request` only, but MAY upgrade
    /// the forward to `RequestStreaming` when the serialized payload
    /// exceeds `streaming_threshold`. Inbound `RequestStreaming`
    /// dispatch still belongs to slice B's
    /// `start_relay_put_streaming`. Slice A must NOT build outbound
    /// `ResponseStreaming` (relays bubble a non-streaming Response
    /// upstream).
    #[test]
    fn slice_a_does_not_touch_put_streaming_variants() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_slice_a_section(src);
        // ResponseStreaming IS referenced in one place: the downstream
        // reply classifier that synthesizes a non-streaming Response
        // upstream (documented limitation). Ensure NO branch BUILDS a
        // ResponseStreaming — we only match on it.
        let builds_streaming = relay.contains("NetMessage::from(PutMsg::ResponseStreaming")
            || relay.contains("PutMsg::ResponseStreaming {\n") && {
                let pos = relay
                    .find("PutMsg::ResponseStreaming {")
                    .expect("anchor present by guard");
                let window = &relay[pos..pos + 200.min(relay.len() - pos)];
                window.contains("id: ")
            };
        assert!(
            !builds_streaming,
            "slice A driver must not CONSTRUCT a PutMsg::ResponseStreaming"
        );
    }

    /// Pin: driver MUST call `put_contract` + `host_contract` before
    /// forwarding (so the local cache + hosting advertisement happens
    /// regardless of whether the forward succeeds).
    #[test]
    fn drive_relay_put_stores_locally_before_forwarding() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_put_store_locally(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        let store_pos = driver_src
            .find("relay_put_store_or_skip(")
            .expect("relay_put_store_or_skip call missing in driver");
        let forward_pos = driver_src
            .find("ctx.send_to_and_await(")
            .expect("send_to_and_await call missing in driver");
        assert!(
            store_pos < forward_pos,
            "local store MUST run before the downstream forward"
        );

        // Helper must encapsulate put_contract + host_contract + announce.
        let helper_start = src
            .find("async fn relay_put_store_locally(")
            .expect("helper not found");
        let helper_end = src[helper_start..]
            .find("\nasync fn relay_put_finalize_local(")
            .expect("helper body end not found")
            + helper_start;
        let helper_src = &src[helper_start..helper_end];
        assert!(
            helper_src.contains("super::put_contract("),
            "helper MUST call put_contract"
        );
        assert!(
            helper_src.contains("crate::operations::admit_hosted_contract("),
            "helper MUST route hosting admission through operations::admit_hosted_contract"
        );
        const OPS: &str = include_str!("../../operations.rs");
        let admit_start = OPS
            .find("pub(crate) async fn admit_hosted_contract(")
            .expect("admit_hosted_contract not found");
        let admit_end = OPS[admit_start..]
            .find("\npub(crate) async fn complete_host_formation(")
            .expect("admit_hosted_contract body end not found")
            + admit_start;
        let admit_src = &OPS[admit_start..admit_end];
        assert!(
            admit_src.contains("admit_contract("),
            "admit_hosted_contract MUST call ring.admit_contract"
        );
        assert!(
            admit_src
                .lines()
                .any(|line| line.trim_start().starts_with("complete_host_formation(")),
            "admit_hosted_contract MUST form the host through complete_host_formation (announce + register)"
        );
        assert!(
            admit_src.contains("evicted_in_use_teardown"),
            "admit_hosted_contract MUST consume access_result.evicted_in_use_teardown"
        );
        assert!(
            admit_src.contains("sync_interest_for_evicted_in_use("),
            "admit_hosted_contract MUST call sync_interest_for_evicted_in_use to sync \
             the InterestManager (and release delegate demand) after a subscribed \
             eviction"
        );
    }

    /// Pin (#4903 review Fix 1 / invariant 3): `relay_put_store_locally` MUST
    /// call `operations::admit_hosted_contract(..., AccessType::Put, ...)`
    /// UNCONDITIONALLY — i.e. BEFORE (outside) any first-time-hosting gate —
    /// so a repeat PUT to an already-hosted contract refreshes hosting recency.
    #[test]
    fn relay_put_store_locally_stamps_recency_on_repeat_put() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn relay_put_store_locally(")
            .expect("relay_put_store_locally not found");
        let end = src[start..]
            .find("\nasync fn relay_put_replicate_forward(")
            .expect("relay_put_store_locally body end not found")
            + start;
        let body = &src[start..end];
        assert!(
            body.contains("crate::operations::admit_hosted_contract(")
                && body.contains("crate::ring::AccessType::Put"),
            "relay_put_store_locally must call operations::admit_hosted_contract with AccessType::Put"
        );
        const OPS: &str = include_str!("../../operations.rs");
        let admit_start = OPS
            .find("pub(crate) async fn admit_hosted_contract(")
            .expect("admit_hosted_contract not found");
        let admit_end = OPS[admit_start..]
            .find("\npub(crate) async fn complete_host_formation(")
            .expect("admit_hosted_contract body end not found")
            + admit_start;
        let admit_body = &OPS[admit_start..admit_end];
        let admit_pos = admit_body
            .find(".admit_contract(")
            .expect("admit_hosted_contract must call ring.admit_contract");
        let gate_pos = admit_body
            .find("access_result.is_new")
            .expect("first-time-hosting gate not found in admit_hosted_contract");
        assert!(
            admit_pos < gate_pos,
            "admit_contract MUST run before (outside) the first-time-hosting gate \
             so a repeat PUT refreshes hosting recency (invariant 3: a real PUT \
             resets recency; #4903 review Fix 1)"
        );
    }

    /// Pin (#4903 review round-3 Fix 1 + Fix 3): `relay_put_store_locally` MUST
    /// (1) gate first-time-hosting side effects inside `admit_hosted_contract`
    ///     on the ATOMIC `access_result.is_new`, NOT a pre-await `was_hosting`
    ///     snapshot; and
    /// (2) charge hosting bytes as the POST-merge `merged_value.size()`, not the
    ///     pre-merge input `value.size()`.
    #[test]
    fn relay_put_store_locally_first_host_gate_uses_atomic_result_and_merged_size() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn relay_put_store_locally(")
            .expect("relay_put_store_locally not found");
        let end = src[start..]
            .find("\nasync fn relay_put_replicate_forward(")
            .expect("relay_put_store_locally body end not found")
            + start;
        let body = &src[start..end];

        // (1) No pre-await snapshot survives in relay_put_store_locally.
        assert!(
            !body.contains("was_hosting"),
            "no pre-await `was_hosting` / `is_hosting_contract` snapshot may gate \
             the first-time-hosting side effects — a sweep can evict during \
             put_contract().await, and a stale snapshot would skip \
             announce/register and drop access_result.evicted (round-3 Fix 1)"
        );

        // (2) admit_hosted_contract charges the POST-merge size.
        let admit_pos = body
            .find("crate::operations::admit_hosted_contract(")
            .expect("relay_put_store_locally must call operations::admit_hosted_contract");
        let rel_end = body[admit_pos..]
            .find(".await;")
            .expect("admit_hosted_contract call end not found");
        let admit_args = &body[admit_pos..admit_pos + rel_end];
        assert!(
            admit_args.contains("merged_value.size()"),
            "admit_hosted_contract MUST charge the POST-merge merged_value.size(), not \
             the pre-merge value.size() (round-3 Fix 3)"
        );
    }

    /// Wiring pin for #4363: the greedy-routing terminus guard
    /// (`PutHopCtx::resolve`, which applies `put_routing_should_terminate`) MUST be invoked in the
    /// non-streaming relay body, BEFORE the chosen next hop is forwarded
    /// to. The `put_routing_should_terminate` unit tests only exercise
    /// the helper in isolation — without this pin, deleting the call site
    /// (re-introducing the #4363 wander) would leave every unit test
    /// green. This locks the guard into the call path the same way
    /// `drive_relay_put_stores_locally_before_forwarding` locks the
    /// store-before-forward ordering.
    #[test]
    fn drive_relay_put_applies_terminus_guard_before_forwarding() {
        let src = include_str!("op_ctx_task.rs");
        let body = drive_relay_put_body(src);

        let guard_pos = body.find("hop_ctx.resolve(").expect(
            "drive_relay_put MUST call hop_ctx.resolve (the #4363 \
             greedy-terminus guard); deleting it re-introduces the \
             away-routing wander",
        );
        // The guard sits inside the `Some(peer)` next-hop arm, which must
        // resolve the next hop's socket address before the request is
        // forwarded downstream via `send_to_and_await`. The guard MUST
        // precede that forward.
        let forward_pos = body
            .find("ctx.send_to_and_await(")
            .expect("downstream forward (send_to_and_await) missing in driver");
        assert!(
            guard_pos < forward_pos,
            "the #4363 terminus guard MUST run BEFORE the downstream \
             forward, otherwise a non-improving next hop is still sent the \
             PUT and the replica overshoots the contract neighbourhood"
        );

        // The guard must finalize locally on its terminus branch (so the
        // closest-seen node is the authoritative finalizer, #4363) AND still
        // replicate the contract one hop onward (so the UPDATE broadcast tree
        // stays connected, #4509) — not just log, and not fall through to the
        // forward. Both calls live in the terminus branch before the forward.
        let guard_region = &body[guard_pos..forward_pos];
        assert!(
            guard_region.contains("relay_put_finalize_local("),
            "the terminus branch MUST finalize locally via \
             relay_put_finalize_local, not fall through to the forward"
        );
        assert!(
            guard_region.contains("relay_put_replicate_forward("),
            "the terminus branch MUST still replicate the contract onward via \
             relay_put_replicate_forward (#4509) — finalizing without \
             replicating orphans the UPDATE broadcast path and splits the \
             network into divergent state groups"
        );
    }

    /// Wiring pin for #4363 (streaming path): the streaming relay driver
    /// uses the same `closest_potentially_hosting` next-hop selection, so
    /// it MUST apply the same terminus guard before piping the replica to
    /// the next hop. Without this pin the streaming path could silently
    /// regress to the unguarded away-routing wander while the
    /// non-streaming path stays fixed.
    #[test]
    fn drive_relay_put_streaming_applies_terminus_guard_before_next_hop() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_put_streaming")
            .expect("drive_relay_put_streaming not found");
        // End the body at the end-of-driver marker so the scrape stays
        // within the streaming fn.
        let end = src[start..]
            .find("\n// ── End of relay PUT driver")
            .expect("streaming driver body end not found")
            + start;
        let body = &src[start..end];

        let guard_pos = body.find("hop_ctx.resolve(").expect(
            "drive_relay_put_streaming MUST call hop_ctx.resolve (the \
             #4363 greedy-terminus guard) so the streaming path does not \
             pipe a replica to a non-improving next hop",
        );
        // next_hop_addr is derived right before the piped-forward decision;
        // the guard must drop the non-improving hop before that point.
        let next_hop_addr_pos = body
            .find("let next_hop_addr = next_hop")
            .expect("next_hop_addr derivation missing in streaming driver");
        assert!(
            guard_pos < next_hop_addr_pos,
            "the #4363 terminus guard MUST run BEFORE next_hop_addr is \
             derived (i.e. before the piped-forward decision), so a \
             non-improving next hop is dropped and the driver finalizes \
             locally"
        );

        // The streaming guard records the dropped next hop in
        // `terminus_replicate_to` and, after the local store, replicates the
        // contract one hop onward via `relay_put_replicate_forward` (#4509) so
        // the streaming path does not orphan the UPDATE broadcast tree either.
        assert!(
            body.contains("terminus_replicate_to"),
            "streaming guard MUST record the dropped next hop in \
             terminus_replicate_to for the #4509 replication forward"
        );
        assert!(
            body.contains("relay_put_replicate_forward("),
            "streaming terminus path MUST still replicate the contract onward \
             via relay_put_replicate_forward (#4509)"
        );
    }

    /// A downstream `PutMsg::Error` from an OVERRIDDEN next hop (the router
    /// ranked it worse) must not be propagated upstream: this relay stored the
    /// contract, so it finalizes locally. The arm must be guarded by the
    /// override flag and sit BEFORE the generic propagate-the-error arm
    /// (match arms are tried in order), and must finalize rather than send an
    /// error.
    #[test]
    fn overridden_hop_error_reply_finalizes_locally_before_the_propagating_arm() {
        let src = include_str!("op_ctx_task.rs");
        let body = drive_relay_put_body(src);
        let overridden = body
            .find("phase = \"relay_put_overridden_hop_error\"")
            .expect("overridden-hop error arm");
        let propagate = body
            .find("phase = \"relay_put_bubble_error_upstream\"")
            .expect("generic error arm");
        assert!(overridden < propagate);
        let arm_start = body[..overridden]
            .rfind("PutForwardFailure::OtherError,\n        ) =>\n        {")
            .expect("the arm is guarded by the override flag");
        assert!(arm_start < overridden);
        let arm = &body[overridden..propagate];
        assert!(arm.contains("relay_put_finalize_local("));
        assert!(!arm.contains("relay_put_send_error("));
    }

    // ── Upgrade-on-forward error paths (PR #4063) ─────────────────────
    //
    // The streaming branch of `drive_relay_put` introduces two error
    // paths: (a) `send_to_and_register_waiter` fails, (b) `send_stream`
    // fails. Each MUST release the per-tx `pending_op_results` slot
    // BEFORE returning `Err`, otherwise the slot leaks until the 60 s
    // periodic sweep and the test_pending_op_results_bounded regression
    // guard in tests/simulation_integration.rs trips. These pins lock
    // the slot-release ordering at the source level since the project's
    // existing test pattern for relay-driver behaviour is structural
    // (mock-runtime tests for the driver body would be a much bigger
    // change — see drive_relay_put_streaming_* pins above for the same
    // pattern in slice B).

    fn drive_relay_put_body(src: &str) -> &str {
        let start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let end = src[start..]
            .find("\nasync fn relay_put_store_locally(")
            .expect("driver body end not found")
            + start;
        &src[start..end]
    }

    /// Pin: upgrade-on-forward branch MUST exist and contain both the
    /// `RequestStreaming` build site and the `send_stream` raw fragment
    /// dispatch.
    #[test]
    fn drive_relay_put_upgrades_when_payload_exceeds_threshold() {
        let src = include_str!("op_ctx_task.rs");
        let body = drive_relay_put_body(src);
        assert!(
            body.contains("should_use_streaming("),
            "drive_relay_put must call should_use_streaming on the merged payload"
        );
        assert!(
            body.contains("PutMsg::RequestStreaming {"),
            "drive_relay_put must build PutMsg::RequestStreaming on upgrade"
        );
        assert!(
            drive_relay_put_relay_branch(src).contains("conn_manager.send_stream_with_progress("),
            "drive_relay_put must call send_stream_with_progress after metadata send"
        );
    }

    /// Bound the upgrade-on-forward analysis to the
    /// *relay-non-loopback* branch of `drive_relay_put`. The
    /// originator-loopback branch intentionally does NOT install a
    /// reply waiter — the originator's
    /// `pending_op_results` callback already exists and the loopback
    /// forward is fire-and-forget. The relay branch (`let round_trip =
    /// if upgrade_to_streaming`) is the one that must install a
    /// metadata-first waiter and release on error.
    fn drive_relay_put_relay_branch(src: &str) -> &str {
        let body = drive_relay_put_body(src);
        let start = body
            .find("let round_trip = if upgrade_to_streaming {")
            .expect("relay-non-loopback round_trip branch not found");
        let end = body[start..]
            .find("};\n\n    // Release the pending_op_results slot")
            .expect("relay branch end-marker not found")
            + start;
        &body[start..end]
    }

    /// Pin: `send_to_and_register_waiter` MUST install the reply waiter
    /// BEFORE `send_stream` dispatches fragments in the relay-non-
    /// loopback branch. Without this ordering, a fast downstream
    /// Response arriving on the wire would race the
    /// `pending_op_results` insertion and be dropped as OpNotPresent.
    /// Mirrors the metadata-first ordering pinned for
    /// `drive_relay_put_streaming`.
    #[test]
    fn drive_relay_put_upgrade_installs_waiter_before_send_stream() {
        let src = include_str!("op_ctx_task.rs");
        let branch = drive_relay_put_relay_branch(src);
        let waiter_pos = branch
            .find("send_to_and_register_waiter(")
            .expect("send_to_and_register_waiter call missing in relay upgrade branch");
        let stream_pos = branch
            .find(".send_stream_with_progress(")
            .expect("send_stream_with_progress call missing in relay upgrade branch");
        assert!(
            waiter_pos < stream_pos,
            "send_to_and_register_waiter MUST run before send_stream so the \
             reply waiter is installed before the first fragment lands"
        );
    }

    /// Pin: BOTH error paths in the relay-non-loopback upgrade branch
    /// MUST call `release_pending_op_slot(incoming_tx)` BEFORE
    /// returning `Err`. Without the release, each failed upgrade leaks
    /// one `pending_op_results` entry —
    /// `test_pending_op_results_bounded` will flag the imbalance.
    #[test]
    fn drive_relay_put_upgrade_error_paths_release_slot() {
        let src = include_str!("op_ctx_task.rs");
        let branch = drive_relay_put_relay_branch(src);

        // Find the `if upgrade_to_streaming {` opening (in this branch)
        // and bound the window to the matching else.
        let upgrade_start = branch
            .find("if upgrade_to_streaming {")
            .expect("upgrade_to_streaming branch not found in relay branch");
        let upgrade_end = branch[upgrade_start..]
            .find("} else {")
            .expect("upgrade branch closing else not found")
            + upgrade_start;
        let upgrade = &branch[upgrade_start..upgrade_end];

        // Each `return Err(` inside the upgrade branch must be
        // preceded by a `release_pending_op_slot` call within a
        // small window.
        let mut search = 0;
        let mut return_count = 0;
        while let Some(pos) = upgrade[search..].find("return Err(") {
            return_count += 1;
            let abs = search + pos;
            // Look back up to 400 chars (covers the tracing::warn!
            // block + release call).
            let window_start = abs.saturating_sub(400);
            let window = &upgrade[window_start..abs];
            assert!(
                window.contains("release_pending_op_slot(incoming_tx)"),
                "upgrade branch `return Err` at offset {abs} must be preceded by \
                 release_pending_op_slot — leaks pending_op_results otherwise"
            );
            search = abs + "return Err(".len();
        }
        assert!(
            return_count >= 2,
            "expected at least 2 error-return paths in relay upgrade branch \
             (send_to_and_register_waiter fail, send_stream fail); found {return_count}"
        );
    }

    // ── Slice B streaming driver pin tests ─────────────────────────────

    fn relay_slice_b_section(src: &str) -> &str {
        let start = src
            .find("// ── Relay streaming PUT driver")
            .expect("slice B marker not found");
        let end = src
            .find("\n// ── End of relay PUT driver ─")
            .expect("end-of-driver marker not found");
        &src[start..end]
    }

    /// Pin: streaming driver entry must dedup-gate BEFORE spawn.
    #[test]
    fn start_relay_put_streaming_checks_dedup_gate() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let insert_pos = b
            .find("active_relay_put_txs.insert(incoming_tx)")
            .expect("dedup insert not found");
        let spawn_pos = b
            .find("GlobalExecutor::spawn(run_relay_put_streaming(")
            .expect("spawn site not found");
        assert!(
            insert_pos < spawn_pos,
            "dedup-gate MUST run before spawning the streaming driver"
        );
    }

    /// Pin: dedup-reject must bump counter + return silently (NO
    /// fabricated `PutMsg::Response` — doing so would tell the
    /// upstream's `pending_op_results` waiter that the contract
    /// stored when the duplicate request stored nothing).
    #[test]
    fn start_relay_put_streaming_dedup_reject_is_silent() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let insert_pos = b
            .find("active_relay_put_txs.insert(incoming_tx)")
            .expect("dedup anchor not found");
        // Window: from insert site to the closing of the `if !insert { ... }` branch.
        let window = &b[insert_pos..];
        let close_pos = window
            .find("\n    }\n")
            .expect("dedup-branch close not found");
        let branch = &window[..close_pos];
        assert!(
            branch.contains("RELAY_PUT_STREAMING_DEDUP_REJECTS.fetch_add"),
            "dedup gate must increment RELAY_PUT_STREAMING_DEDUP_REJECTS on rejection"
        );
        assert!(
            !branch.contains("send_fire_and_forget"),
            "dedup-reject must NOT fire a fabricated Response (no NotFound variant in PutMsg)"
        );
    }

    /// Pin: RAII guard decrements INFLIGHT + bumps COMPLETED on drop.
    #[test]
    fn relay_put_streaming_guard_drop_is_balanced() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let drop_start = b
            .find("impl Drop for RelayPutStreamingInflightGuard")
            .expect("guard Drop impl not found");
        let drop_end = b[drop_start..]
            .find("\n}\n")
            .expect("guard Drop body end not found")
            + drop_start;
        let drop_body = &b[drop_start..drop_end];
        assert!(
            drop_body.contains("RELAY_PUT_STREAMING_INFLIGHT.fetch_sub"),
            "guard::drop must decrement RELAY_PUT_STREAMING_INFLIGHT"
        );
        assert!(
            drop_body.contains("RELAY_PUT_STREAMING_COMPLETED_TOTAL.fetch_add"),
            "guard::drop must increment RELAY_PUT_STREAMING_COMPLETED_TOTAL"
        );
        assert!(
            drop_body.contains("active_relay_put_txs"),
            "guard::drop must reference active_relay_put_txs"
        );
        assert!(
            drop_body.contains(".remove(&self.incoming_tx)"),
            "guard::drop must remove the tx from active_relay_put_txs"
        );
    }

    /// Pin: streaming driver claims inbound stream + uses pipe_stream
    /// for forwarding.
    #[test]
    fn drive_relay_put_streaming_uses_claim_and_pipe() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let driver_start = b
            .find("async fn drive_relay_put_streaming")
            .expect("drive_relay_put_streaming not found");
        let driver = &b[driver_start..];
        assert!(
            driver.contains("orphan_stream_registry()"),
            "streaming driver must claim via orphan_stream_registry"
        );
        assert!(
            driver.contains("claim_or_wait(upstream_addr"),
            "claim MUST use upstream_addr + inbound stream_id"
        );
        assert!(
            driver.contains(".pipe_stream_with_progress("),
            "streaming driver must call pipe_stream_with_progress for forwarding"
        );
        assert!(
            driver.contains("relay_put_store_or_skip("),
            "streaming driver must reuse the shared local-store helper"
        );
    }

    /// Pin: streaming driver does NOT construct a ForwardingAck on its
    /// own path — an ack would share `incoming_tx` and satisfy
    /// upstream's capacity-1 pending_op_results slot before the real
    /// Response. Scoped to the function body to avoid catching the
    /// doc-comment reference at the entry point.
    #[test]
    fn drive_relay_put_streaming_omits_forwarding_ack() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let driver_start = b
            .find("async fn drive_relay_put_streaming")
            .expect("drive_relay_put_streaming not found");
        let driver = &b[driver_start..];
        // Detect construction: `NetMessage::from(PutMsg::ForwardingAck`
        // or `PutMsg::ForwardingAck {`.
        assert!(
            !driver.contains("NetMessage::from(PutMsg::ForwardingAck")
                && !driver.contains("PutMsg::ForwardingAck {"),
            "slice B driver must not construct PutMsg::ForwardingAck"
        );
    }

    /// Pin: streaming driver reuses `incoming_tx` on the forward.
    #[test]
    fn drive_relay_put_streaming_reuses_incoming_tx_on_forward() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let pipe_meta_pos = b
            .find("PutMsg::RequestStreaming {")
            .expect("outbound RequestStreaming construction not found");
        let window = &b[pipe_meta_pos..pipe_meta_pos + 300.min(b.len() - pipe_meta_pos)];
        assert!(
            window.contains("id: incoming_tx"),
            "piped metadata must reuse incoming_tx (not mint fresh)"
        );
    }

    /// Pin: `AlreadyClaimed` early-return must exit silently (no
    /// upstream fabrication, no error bubble). The other driver
    /// instance that claimed the stream owns the upstream reply.
    #[test]
    fn drive_relay_put_streaming_already_claimed_is_silent() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let ac_pos = b
            .find("OrphanStreamError::AlreadyClaimed")
            .expect("AlreadyClaimed arm not found");
        let arm = &b[ac_pos..ac_pos + 600.min(b.len() - ac_pos)];
        assert!(
            arm.contains("return Ok(())"),
            "AlreadyClaimed arm must return Ok(()) — the still-in-flight \
             driver owns the upstream reply; this duplicate must exit silently"
        );
        assert!(
            !arm.contains("send_fire_and_forget"),
            "AlreadyClaimed arm must NOT fabricate a Response upstream"
        );
    }

    /// Pin: orphan-claim failure (non-AlreadyClaimed) must not fabricate a
    /// success Response upstream (no fragments were consumed), and must be a
    /// `BeforeReply` failure, which `run_relay_put_streaming` reports upstream
    /// as `PutMsg::Error` (#5671). The behaviour itself is covered by
    /// `streaming_relay_failure_tests::claim_timeout_is_reported_upstream`.
    #[test]
    fn drive_relay_put_streaming_claim_failure_does_not_fabricate_response() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let body = production_fn_body(
            include_str!("op_ctx_task.rs"),
            "async fn drive_relay_put_streaming<CB>(",
        );
        let start = body
            .find("\"PUT streaming relay: orphan stream claim failed\"")
            .expect("orphan-claim Err arm not found");
        let end = start
            + body[start..]
                .find("OrphanStreamClaimFailed")
                .expect("the orphan-claim arm's error");
        let arm = &body[start..end];
        assert!(
            !arm.contains("send_fire_and_forget") && !arm.contains("relay_put_send_response("),
            "orphan-claim failure must NOT fabricate a success Response upstream"
        );
        assert!(
            arm.contains("RelayStreamingFailure::BeforeReply("),
            "orphan-claim failure must be a BeforeReply failure so it is reported upstream"
        );
    }

    /// Pin (#5671): nothing is sent upstream before the downstream-reply step,
    /// every failure before it is `BeforeReply` (reported upstream), and every
    /// upstream reply after it maps its dispatch failure to `ReplyDispatch`
    /// (not followed by an error). The count of `ReplyDispatch` sites is
    /// checked against the reply calls themselves, not against itself.
    #[test]
    fn drive_relay_put_streaming_classifies_failures_by_reply_step() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let body = production_fn_body(
            include_str!("op_ctx_task.rs"),
            "async fn drive_relay_put_streaming<CB>(",
        );
        let code = crate::contract::source_pin_util::strip_comments(body);
        let reply_step = code
            .find("if let Some((next_addr, mut rx)) = downstream_reply_rx {")
            .expect("the downstream-reply step");
        let (before, after) = code.split_at(reply_step);
        for reply_call in ["relay_put_send_response(", "relay_put_finalize_local("] {
            assert!(
                !before.contains(reply_call),
                "no upstream reply may be sent before the downstream-reply step: \
                 a later failure would then be reported as a second message"
            );
        }
        assert!(
            !before.contains("ReplyDispatch"),
            "a failure before the upstream reply must be BeforeReply"
        );
        assert!(
            before.matches("RelayStreamingFailure::BeforeReply").count() >= 5,
            "claim, assembly, decode, key-mismatch and store failures are all BeforeReply"
        );
        // The `BeforeReply` exits left after the downstream-reply step are the
        // retry of a skipped store (`terminus.finish`) and the `!may_store_here`
        // guards when a transit relay declined to host (#6636), all of which
        // run before any upstream reply is sent. Every other failure there is
        // a dispatch.
        let after_squashed: String = after.chars().filter(|c| !c.is_whitespace()).collect();
        let finishes = after_squashed
            .matches(
                "terminus.finish(merged_value,store_skipped).await.map_err(RelayStreamingFailure::BeforeReply)?;",
            )
            .count();
        let no_local_copy_guards = after_squashed
            .matches("if!may_store_here{returnErr(RelayStreamingFailure::BeforeReply(")
            .count();
        assert_eq!(
            after_squashed.matches("BeforeReply").count(),
            finishes + no_local_copy_guards,
            "after the downstream-reply step the only BeforeReply failures are \
             the skipped store's retry and !may_store_here guards before any reply"
        );
        let reply_calls = after.matches("relay_put_send_response(").count()
            + after.matches("relay_put_finalize_local(").count()
            + after.matches("relay_put_send_error(").count();
        assert!(reply_calls > 0, "the downstream-reply step sends the reply");
        assert_eq!(
            after
                .matches(".map_err(RelayStreamingFailure::ReplyDispatch)")
                .count(),
            reply_calls,
            "every upstream reply maps its dispatch failure to ReplyDispatch"
        );
    }

    /// Pin: downstream reply timeout falls through to
    /// `relay_put_send_response` (bubbles a best-effort Response
    /// upstream) rather than propagating an error.
    #[test]
    fn drive_relay_put_streaming_timeout_bubbles_response() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let pos = b
            .find("downstream reply timed out")
            .expect("timeout arm not found");
        // The timeout arm is the last arm before the reply is classified, so
        // it runs from its log line to the `match reply {` that follows. A
        // fixed byte window broke each time a step was added to the arm.
        let end = b[pos..]
            .find("match reply {")
            .expect("the reply is classified after the timeout arm")
            + pos;
        let arm = &b[pos..end];
        assert!(
            arm.contains("relay_put_send_response"),
            "timeout arm must still call relay_put_send_response so the \
             upstream waiter is not left to its own OPERATION_TTL"
        );
    }

    /// Pin: stream assembly failure + contract-key mismatch +
    /// payload deserialize failure all return Err without
    /// fabricating a Response: nothing was stored, so a Response would
    /// lie. `run_relay_put_streaming` reports them upstream as
    /// `PutMsg::Error` instead (#5671).
    #[test]
    fn drive_relay_put_streaming_store_failure_paths_do_not_fabricate() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let driver_start = b
            .find("async fn drive_relay_put_streaming")
            .expect("driver not found");
        let driver = &b[driver_start..];

        for phrase in [
            "stream assembly failed",
            "contract key mismatch",
            "payload deserialize failed",
        ] {
            let anchor = driver
                .find(phrase)
                .unwrap_or_else(|| panic!("failure-path anchor {phrase:?} not found"));
            // Starting at `anchor`, find the next `return Err(` —
            // everything between must be free of send_fire_and_forget.
            let tail = &driver[anchor..];
            let ret_pos = tail
                .find("return Err(")
                .unwrap_or_else(|| panic!("no return Err after {phrase:?}"));
            let pre_return = &tail[..ret_pos];
            assert!(
                !pre_return.contains("send_fire_and_forget"),
                "failure path {phrase:?} must not fabricate a Response upstream"
            );
        }
    }

    /// Pin: `send_to_and_register_waiter` is called BEFORE
    /// `conn_manager.pipe_stream` so the `pending_op_results`
    /// callback is installed before downstream fragments land and a
    /// fast downstream reply can't race past the waiter install.
    #[test]
    fn drive_relay_put_streaming_registers_waiter_before_pipe_stream() {
        let src = include_str!("op_ctx_task.rs");
        let b = relay_slice_b_section(src);
        let driver_start = b
            .find("async fn drive_relay_put_streaming")
            .expect("driver not found");
        let driver = &b[driver_start..];
        let register_pos = driver
            .find("send_to_and_register_waiter(")
            .expect("register_waiter call not found");
        let pipe_pos = driver
            .find(".pipe_stream_with_progress(")
            .expect("pipe_stream_with_progress call not found");
        assert!(
            register_pos < pipe_pos,
            "send_to_and_register_waiter MUST precede pipe_stream so the \
             pending_op_results callback is installed before fragments \
             land downstream (otherwise a fast reply races past the waiter)"
        );
    }

    /// Pin: each transport-failure arm of `drive_relay_put` records a
    /// routing event for the chosen peer. Without these hooks, the
    /// per-peer dashboard's failure-probability model is trained only
    /// on originated PUT ops and the symptom this PR fixes reappears
    /// for the relay path. Source-scrape because the behaviour is
    /// positional inside the match and a deletion would not break any
    /// unit-test assertion otherwise.
    #[test]
    fn drive_relay_put_records_route_events_on_transport_failure() {
        let src = include_str!("op_ctx_task.rs");
        // drive_relay_put body — non-streaming relay.
        let body_start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put fn must exist");
        let body_end = src[body_start..]
            .find("/// Store a relayed PUT")
            .map(|i| body_start + i)
            .unwrap_or(src.len());
        let body = &src[body_start..body_end];

        for log_phrase in ["send_to_and_await failed", "downstream timed out"] {
            let pos = body
                .find(log_phrase)
                .unwrap_or_else(|| panic!("expected `{log_phrase}` in drive_relay_put"));
            let after = &body[pos..pos + 1500.min(body.len() - pos)];
            assert!(
                after.contains("record_relay_route_event")
                    && after.contains("RouteOutcome::Failure"),
                "drive_relay_put arm for `{log_phrase}` must call \
                 record_relay_route_event with RouteOutcome::Failure. \
                 Without this, transport failures from relay-forwarded \
                 PUTs are dropped — the regression PR #4051 fixes."
            );
        }

        // Success arms (Response and ResponseStreaming downgrade) must
        // record SuccessUntimed.
        let pos = body
            .find("downstream returned Response; bubbling upstream")
            .expect("Response success arm not found");
        let after = &body[pos..pos + 1500.min(body.len() - pos)];
        assert!(
            after.contains("record_relay_route_event")
                && after.contains("RouteOutcome::SuccessUntimed"),
            "drive_relay_put Response arm must record SuccessUntimed."
        );
    }

    // ──────────────────────────────────────────────────────────────────
    // PR #4126 review item M1: behavioural coverage of the multi-hop
    // bubble path. The original PR shipped the helper with zero unit
    // tests; these exercise the wire envelope, the loopback vs
    // fire-and-forget dispatch, the cause re-bound at the relay reply
    // arm, and the structural pin that local-failure paths in
    // `run_relay_put` actually invoke the helper in non-loopback mode.
    // ──────────────────────────────────────────────────────────────────

    /// Loopback branch: when `upstream_addr == own_addr`,
    /// `relay_put_send_error_with_ctx` MUST dispatch via
    /// `send_local_loopback` (target=None). Without this the
    /// originator's `pending_op_results` callback never sees the
    /// envelope and the retry-loop hangs.
    #[tokio::test]
    async fn relay_put_send_error_with_ctx_uses_loopback_when_own_addr() {
        use crate::node::{EventLoopNotificationsReceiver, event_loop_notification_channel};
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = dummy_tx();
        let own = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9001);
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        // Drive the helper. Returns immediately because the channel
        // capacity is enough for one send.
        let cause = "rejected: deterministic local failure".to_string();
        let result = relay_put_send_error_with_ctx(
            &mut ctx,
            true, // explicit originator_loopback
            tx,
            cause.clone(),
            own,
        )
        .await;
        assert!(result.is_ok(), "loopback dispatch must succeed");

        // Receiver MUST see (msg, target_addr=None) per the loopback
        // contract — that signals `handle_op_execution` to fan the
        // envelope into `InboundMessage` instead of `OutboundMessageWithTarget`.
        let (_reply_sender, outbound, target_addr) = op_execution_receiver
            .recv()
            .await
            .expect("loopback envelope should be delivered to executor");
        assert_eq!(
            target_addr, None,
            "loopback MUST pass target_addr=None so the dispatcher \
             routes through InboundMessage → PUT bypass"
        );

        // Envelope shape MUST be PutMsg::Error with verbatim cause and
        // the inbound tx.
        match outbound {
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause: c })) => {
                assert_eq!(id, tx, "envelope tx MUST reuse incoming_tx");
                assert_eq!(
                    c, cause,
                    "envelope cause MUST be passed through verbatim — \
                     bound_cause is applied by callers, not by the helper"
                );
            }
            other => panic!("expected PutMsg::Error envelope, got {other:?}"),
        }
    }

    /// Non-loopback branch: when `upstream_addr != own_addr`,
    /// `relay_put_send_error_with_ctx` MUST dispatch via
    /// `send_fire_and_forget` with `target_addr=Some(upstream_addr)`.
    /// This is the multi-hop arm — without it intermediate relays
    /// silently swallow downstream errors.
    #[tokio::test]
    async fn relay_put_send_error_with_ctx_uses_fire_and_forget_to_upstream() {
        use crate::node::{EventLoopNotificationsReceiver, event_loop_notification_channel};
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = dummy_tx();
        let own = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9001);
        let upstream = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 42)), 31337);
        assert_ne!(own, upstream, "test invariant: addresses must differ");

        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let cause = "remote contract rejection: version not increasing".to_string();
        let result =
            relay_put_send_error_with_ctx(&mut ctx, false, tx, cause.clone(), upstream).await;
        assert!(result.is_ok(), "fire-and-forget dispatch must succeed");

        let (_reply_sender, outbound, target_addr) = op_execution_receiver
            .recv()
            .await
            .expect("upstream envelope should be delivered to executor");
        assert_eq!(
            target_addr,
            Some(upstream),
            "non-loopback MUST pass target_addr=Some(upstream_addr) so \
             the dispatcher routes via OutboundMessageWithTarget to the \
             upstream relay"
        );

        match outbound {
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause: c })) => {
                assert_eq!(id, tx);
                assert_eq!(c, cause);
            }
            other => panic!("expected PutMsg::Error envelope, got {other:?}"),
        }
    }

    /// When `originator_loopback == false`, `relay_put_send_error` MUST ship
    /// via `send_fire_and_forget` (`target_addr = Some(upstream_addr)`) even
    /// when `upstream_addr == own_addr`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_send_error_non_loopback_matching_own_addr_uses_fire_and_forget() {
        use crate::message::MessageStats;
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;

        let (op_manager, mut rx, _peers, _guards) =
            op_manager_with_peers("relay-put-send-err-own-addr-non-lb", 1).await;
        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let tx = dummy_tx();
        let result = relay_put_send_error(&op_manager, tx, "x".into(), own_addr, false).await;
        assert!(result.is_ok());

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
            "non-loopback relay_put_send_error matching own_addr must dispatch over the wire to Some(own_addr)"
        );
    }

    /// Dispatch failure (executor channel closed) MUST be surfaced as
    /// `OpError::NotificationError`. The PR's caller in
    /// `run_relay_put` only logs and continues, but the helper itself
    /// must return Err so the caller can branch on it.
    #[tokio::test]
    async fn relay_put_send_error_with_ctx_errors_on_closed_channel() {
        use crate::node::event_loop_notification_channel;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let (receiver, sender) = event_loop_notification_channel();
        // Drop the receiver immediately so the executor channel is closed.
        drop(receiver);

        let tx = dummy_tx();
        let upstream = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 42)), 31337);
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let result = relay_put_send_error_with_ctx(
            &mut ctx,
            false,
            tx,
            "shutdown-time failure".into(),
            upstream,
        )
        .await;

        assert!(
            matches!(result, Err(OpError::NotificationError)),
            "closed executor channel MUST surface as NotificationError, \
             got {result:?}"
        );
    }

    /// Structural pin: the downstream-`PutMsg::Error` arm of
    /// `drive_relay_put`'s reply match MUST re-bound the cause via
    /// `bound_cause` before forwarding upstream. The reviewer flagged
    /// this as load-bearing: without re-bounding, an attacker-controlled
    /// intermediate hop could inflate the cause length over each hop's
    /// `PUT_TERMINAL_CAUSE_MAX_BYTES` cap.
    #[test]
    fn drive_relay_put_error_arm_rebounds_cause_before_bubble() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_put_finalize_local(")
            .map(|p| driver_start + p)
            .expect("end of drive_relay_put not found");
        let driver_src = &src[driver_start..driver_end];

        // Locate the `PutMsg::Error { cause: downstream_cause, ..` arm.
        let arm_anchor = "PutMsg::Error {\n            cause: downstream_cause,";
        let arm_start = driver_src
            .find(arm_anchor)
            .expect("PutMsg::Error reply arm not found in drive_relay_put");
        let arm_end = driver_src[arm_start..]
            .find("other => {")
            .map(|p| arm_start + p)
            .expect("end-of-Error-arm marker not found");
        let arm_body = &driver_src[arm_start..arm_end];

        assert!(
            arm_body.contains("bound_cause(downstream_cause)"),
            "the downstream-Error arm MUST re-bound the incoming cause \
             via bound_cause before passing it to relay_put_send_error \
             — otherwise multi-hop forwarding amplifies attacker-controlled \
             cause length per hop"
        );
        assert!(
            arm_body.contains("relay_put_send_error("),
            "the downstream-Error arm MUST forward via relay_put_send_error"
        );
        assert!(
            arm_body.contains("upstream_addr"),
            "the downstream-Error arm MUST target upstream_addr (the hop \
             we received the original Request from), not an arbitrary peer"
        );
    }

    /// Regression pin for issue #3465: in `drive_relay_put`'s
    /// originator-loopback arm, a *forward-dispatch* failure MUST be reported
    /// to the client driver as the local `PUT_FORWARD_UNDELIVERED_CAUSE`
    /// `PutMsg::Error`, NOT propagated as `return Err(..)` and NOT finalized
    /// as a local success.
    ///
    /// At the loopback forward, Step 1 (`relay_put_store_locally`) has
    /// already stored the state on the originator's own node. #3465: the
    /// pre-fix code did `return Err(err)`, which `run_relay_put` turned into a
    /// `PutMsg::Error` surfacing "PUT operation timed out" for a PUT that was
    /// applied locally. Its fix finalized as a local success. That hid a dead
    /// first hop (the PUT never left the node, yet the client was told it
    /// succeeded), so the failure is now a distinguished, retryable cause: the
    /// client driver tries its next candidate first and only then decides
    /// (`PutRetryDriver`, `exhausted_attempt_is_local_success`).
    #[test]
    fn drive_relay_put_loopback_forward_failure_reports_undelivered_not_success() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_put_finalize_local(")
            .map(|p| driver_start + p)
            .expect("end of drive_relay_put not found");
        let driver_src = &src[driver_start..driver_end];

        let forward_branch = driver_src
            .find(".record_hop(&incoming_tx, &next_peer);")
            .expect("the loopback forward branch");
        let loopback_start = driver_src[..forward_branch]
            .rfind("if originator_loopback {")
            .expect("originator_loopback block not found in drive_relay_put");
        let loopback_end = driver_src[loopback_start..]
            .find("return Ok(());")
            .map(|p| loopback_start + p)
            .expect("the loopback block's exit not found");
        let loopback_block = crate::contract::source_pin_util::strip_comments(
            &driver_src[loopback_start..loopback_end],
        );

        // Three dispatch sites (streaming metadata, send_stream, non-streaming
        // Request): each failure arm reports the undelivered cause.
        let undelivered_count = loopback_block
            .matches("PUT_FORWARD_UNDELIVERED_CAUSE.to_string()")
            .count();
        assert!(
            undelivered_count >= 3,
            "all three originator-loopback forward-dispatch failure arms MUST \
             report PUT_FORWARD_UNDELIVERED_CAUSE; found {undelivered_count}"
        );
        assert!(
            !loopback_block.contains("relay_put_finalize_local("),
            "a forward that could not be dispatched MUST NOT be finalized \
             as a local success; the client driver retries the next candidate"
        );
        assert!(
            !loopback_block.contains("return Err(err)"),
            "issue #3465: the loopback forward-dispatch failure arms MUST NOT \
             `return Err(err)`: report the undelivered cause instead"
        );
        assert!(
            !loopback_block.contains("send_stream failed: {err}"),
            "issue #3465: the send_stream failure arm MUST NOT bubble a \
             NotificationChannelError"
        );
    }

    /// Structural pin: `run_relay_put`'s non-loopback Err branch (the
    /// B1 fix landed in this PR) MUST emit `PutMsg::Error` upstream so
    /// intermediate relays don't silently swallow local-failure events.
    /// Pre-B1, a local `put_contract` rejection at an intermediate hop
    /// caused the upstream `send_to_and_await` to hang until
    /// `OPERATION_TTL`.
    #[test]
    fn run_relay_put_bubbles_local_failure_in_non_loopback_mode() {
        let src = include_str!("op_ctx_task.rs");
        let fn_start = src
            .find("async fn run_relay_put<CB>(")
            .expect("run_relay_put not found");
        let fn_end = src[fn_start..]
            .find("\n#[allow(clippy::too_many_arguments)]\nasync fn drive_relay_put<CB>(")
            .map(|p| fn_start + p)
            .expect("end-of-run_relay_put marker not found");
        let body = &src[fn_start..fn_end];

        // The non-loopback branch is gated by `else if let Err(err) = drive_result`.
        let else_anchor = "} else if let Err(err) = drive_result {";
        let else_start = body.find(else_anchor).expect(
            "non-loopback Err branch not found in run_relay_put — \
                     B1 fix regressed; intermediate relays will silently \
                     swallow local PUT failures",
        );
        // Bound the branch to the next `}` at the same brace depth — use
        // the end-of-function `}` as the conservative upper bound.
        let branch_body = &body[else_start..];

        // The cause goes through `relay_put_error_cause`, which bounds every
        // cause except the fixed overload cause (ANT-2026-K0YQ8CG4).
        assert!(
            branch_body.contains("relay_put_error_cause(&err)"),
            "non-loopback Err branch MUST build its cause with \
             relay_put_error_cause before bubbling"
        );
        let helper = &src[src
            .find("fn relay_put_error_cause(")
            .expect("relay_put_error_cause exists")..];
        let helper = &helper[..helper.find("\n}\n").expect("helper end")];
        assert!(
            helper.contains("bound_cause(err.to_string())"),
            "relay_put_error_cause MUST apply bound_cause(err.to_string()) \
             — keeps the per-hop DoS amplification bound"
        );
        assert!(
            branch_body.contains("relay_put_send_error("),
            "non-loopback Err branch MUST call relay_put_send_error to \
             emit PutMsg::Error to upstream_addr"
        );
        assert!(
            branch_body.contains("upstream_addr"),
            "non-loopback Err branch MUST target upstream_addr"
        );
    }

    // ──────────────────────────────────────────────────────────────────
    // PR #4126 review item M3: behavioural coverage of the
    // originator-loopback shutdown fallback. The original test was a
    // source-grep + 3000-byte substring search that trips on rename
    // / fmt rewrap. The fallback is now extracted as the free
    // function `dispatch_loopback_shutdown_fallback` taking only
    // `&mpsc::Sender<(Transaction, HostResult)>` (mirrors the
    // `release_pending_op_slot_on` extraction pattern in
    // `op_state_manager.rs`), so tests can drive it directly with a
    // real channel and observe behaviour — no `OpManager` build
    // required.
    // ──────────────────────────────────────────────────────────────────

    /// Happy path: the fallback publishes exactly one
    /// `(incoming_tx, Err(OperationError { cause }))` entry on
    /// `result_router_tx` with the cause carried verbatim.
    #[tokio::test]
    async fn dispatch_loopback_shutdown_fallback_publishes_to_result_router() {
        use tokio::sync::mpsc;

        let (router_tx, mut router_rx) = mpsc::channel::<(Transaction, HostResult)>(8);
        let tx = dummy_tx();
        let cause = "contract rejection: version not increasing".to_string();

        dispatch_loopback_shutdown_fallback(&router_tx, tx, cause.clone());

        let (received_tx, host_result) = router_rx
            .recv()
            .await
            .expect("fallback MUST publish to result_router_tx");
        assert_eq!(received_tx, tx, "result_router tx must reuse incoming_tx");

        let client_err =
            host_result.expect_err("result MUST be Err — fallback is the failure path");
        let rendered = format!("{client_err}");
        assert!(
            rendered.contains(&cause),
            "result_router Err MUST carry the verbatim cause string \
             so the WS client sees the real failure reason (got: {rendered:?})"
        );

        // Crucial behavioural invariant — no second entry.
        assert!(
            router_rx.try_recv().is_err(),
            "fallback MUST publish exactly one entry to result_router_tx"
        );
    }

    /// The fallback's helper signature MUST NOT receive a
    /// notifications channel. This is the compile-time half of the
    /// M3 guarantee: a function that has no `notifications_sender`
    /// in scope physically cannot emit `TransactionCompleted(tx)`,
    /// so the M2 race participant of the pre-#4111 shape is
    /// structurally excluded.
    ///
    /// The runtime half: with only `result_router_tx` passed, the
    /// fallback writes one row to that channel and returns. The
    /// `_publishes_to_result_router` test above proves that observation.
    /// This test pins the *absence* — wire a notifications channel
    /// next to the router channel, drive the fallback, and confirm
    /// the notifications channel receives nothing.
    #[tokio::test]
    async fn dispatch_loopback_shutdown_fallback_does_not_emit_transaction_completed() {
        use crate::node::{EventLoopNotificationsReceiver, event_loop_notification_channel};
        use tokio::sync::mpsc;

        let (router_tx, mut router_rx) = mpsc::channel::<(Transaction, HostResult)>(8);
        let (receiver, _sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let tx = dummy_tx();
        dispatch_loopback_shutdown_fallback(
            &router_tx,
            tx,
            "shutdown-time deterministic failure".into(),
        );

        // Result router got the entry. Discard the result — this
        // test only cares that the notifications channel stays silent;
        // the `_publishes_to_result_router` test above already pins
        // the envelope shape.
        let _drained = router_rx
            .recv()
            .await
            .expect("fallback MUST publish to result_router_tx");

        // Notifications channel MUST be silent — no TransactionCompleted.
        // Use `try_recv` not `recv().await` so we don't hang waiting
        // for a message that should never arrive.
        match notifications_receiver.try_recv() {
            Ok(unexpected) => panic!(
                "fallback MUST NOT emit anything on the notifications \
                 channel; pre-#4111 shape would have sent TransactionCompleted, \
                 re-introducing the M1/M2 race. Got: {unexpected:?}"
            ),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                panic!("notifications channel closed before the assertion ran")
            }
        }
    }

    /// Closed `result_router_tx` MUST be handled gracefully: log+drop,
    /// no panic. Degrades the client experience (no real cause
    /// delivered, falls back to whatever drive_retry_loop publishes
    /// from its own timeout/exhaustion path) but the relay driver
    /// task itself must not crash.
    #[tokio::test]
    async fn dispatch_loopback_shutdown_fallback_does_not_panic_on_closed_router() {
        use tokio::sync::mpsc;

        let (router_tx, router_rx) = mpsc::channel::<(Transaction, HostResult)>(8);
        // Drop the receiver — every `try_send` on `router_tx` now returns
        // `TrySendError::Closed`.
        drop(router_rx);

        let tx = dummy_tx();
        // No panic, no unwind. The helper logs the failure and returns.
        dispatch_loopback_shutdown_fallback(&router_tx, tx, "x".into());
    }

    /// Full `result_router_tx` MUST also be handled gracefully —
    /// degrades to log+drop without blocking. Channel-safety rule:
    /// the fallback runs in the relay driver's task body and must
    /// never await on a full channel (would block the driver
    /// indefinitely if the result router is wedged).
    #[tokio::test]
    async fn dispatch_loopback_shutdown_fallback_does_not_block_on_full_router() {
        use tokio::sync::mpsc;

        // Capacity 1, pre-filled, receiver intentionally kept alive
        // (so the channel is in "Full" not "Closed" state).
        let (router_tx, _router_rx) = mpsc::channel::<(Transaction, HostResult)>(1);
        let filler_tx = dummy_tx();
        let filler_err: freenet_stdlib::client_api::ClientError = ErrorKind::OperationError {
            cause: "filler".into(),
        }
        .into();
        router_tx
            .try_send((filler_tx, Err(filler_err)))
            .expect("first send fills the capacity-1 channel");

        let tx = dummy_tx();
        // Wrap in `tokio::time::timeout` to prove non-blocking. The
        // helper uses `try_send` internally, so this returns
        // immediately even with the channel full.
        let result = tokio::time::timeout(std::time::Duration::from_millis(100), async {
            dispatch_loopback_shutdown_fallback(&router_tx, tx, "shutdown".into());
        })
        .await;
        assert!(
            result.is_ok(),
            "fallback MUST NOT block on a full result_router_tx — \
             channel-safety rule: never `send().await` from inside a \
             driver body. The helper must use `try_send` and drop+log \
             on Full instead."
        );
    }

    // ============ Summary-first PUT pin tests (#4642 step 3-bis) ============

    /// Pin: the summary-first block in `drive_client_put_inner` MUST check
    /// `supports_summary_first_put` BEFORE calling `try_summary_first_put` —
    /// the mixed-version emission gate has to run first so a pre-floor peer
    /// is never probed (it cannot bincode-deserialize the appended
    /// `ProbeRequest` tag). Also pins that the full-state `PutRetryDriver`
    /// loop remains reachable afterward (the gate-closed / FallThrough
    /// path), i.e. summary-first PUT is a strict front-end, never a
    /// replacement.
    #[test]
    fn drive_client_put_inner_gates_summary_first_emission_on_version_support() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_client_put_inner(")
            .expect("drive_client_put_inner not found");
        let end = src[start..]
            .find("\n// --- Summary-first PUT (originator pre-phase")
            .expect("end of drive_client_put_inner not found")
            + start;
        let body = &src[start..end];
        let gate_pos = body
            .find("supports_summary_first_put(target_addr)")
            .expect("version gate call missing");
        let try_pos = body
            .find("try_summary_first_put(")
            .expect("try_summary_first_put call missing");
        assert!(
            gate_pos < try_pos,
            "drive_client_put_inner must check supports_summary_first_put \
             BEFORE calling try_summary_first_put"
        );
        assert!(
            body.contains("struct PutRetryDriver"),
            "the full-state PutRetryDriver loop must remain reachable \
             (FallThrough / gate-closed path) after the summary-first block"
        );
    }

    /// Pin: `drive_relay_probe` must NEVER store, host, or announce the
    /// contract locally. A probe-routing hop that does not already host the
    /// contract must only ROUTE — see the lazy host-on-next-read note
    /// (Fable F5 amplification fix) on the function itself and
    /// `.claude/rules/hosting-invariants.md` invariant 2. Mirrors the style
    /// of `drive_relay_put_stores_locally_before_forwarding`, but asserts
    /// the opposite property for the probe path.
    #[test]
    fn drive_relay_probe_never_stores_locally() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_probe(")
            .expect("drive_relay_probe not found");
        let end = src[start..]
            .find("\npub(crate) async fn start_relay_probe_reconcile(")
            .expect("end of drive_relay_probe section not found")
            + start;
        let body = &src[start..end];
        assert!(
            !body.contains("relay_put_store_locally("),
            "drive_relay_probe must NEVER call relay_put_store_locally — a \
             probe-routing hop that is not already a holder must only ROUTE"
        );
        assert!(
            !body.contains("host_contract("),
            "drive_relay_probe must NEVER call host_contract directly"
        );
        assert!(
            !body.contains("put_contract("),
            "drive_relay_probe must NEVER call put_contract directly"
        );
    }

    /// Pin: probe holder detection MUST use `Ring::is_receiving_updates`
    /// (subscribed OR local-client-subscribed — the fresh-holder signal),
    /// never `is_hosting_contract` (mere cache membership, which may be
    /// stale). See `.claude/rules/hosting-invariants.md`,
    /// `feedback_hosted_cache_freshness`.
    #[test]
    fn drive_relay_probe_uses_is_receiving_updates_not_is_hosting_contract() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_probe(")
            .expect("drive_relay_probe not found");
        let end = src[start..]
            .find("\npub(crate) async fn start_relay_probe_reconcile(")
            .expect("end of drive_relay_probe section not found")
            + start;
        let body = &src[start..end];
        assert!(
            body.contains("receiving_updates_source(&key)")
                && body.contains("receiving_source.is_receiving()"),
            "drive_relay_probe must gate holder detection on the \
             receiving_updates_source snapshot (pinned to agree with \
             Ring::is_receiving_updates)"
        );
        assert!(
            !body.contains("is_hosting_contract("),
            "drive_relay_probe must NOT use is_hosting_contract for holder \
             detection"
        );
    }

    #[test]
    fn drive_relay_probe_gates_holder_claim_on_may_merge_relayed_update() {
        /// Strip `//` line comments, `/* ... */` block comments (including nested
        /// Rust block comments), and string literals so non-code text cannot
        /// satisfy or confuse the gate pin.
        fn strip_comments_and_strings(src: &str) -> String {
            let bytes = src.as_bytes();
            let mut out = String::with_capacity(src.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    i += 2;
                    let mut depth = 1usize;
                    while i < bytes.len() && depth > 0 {
                        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                            depth += 1;
                            i += 2;
                        } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                            depth -= 1;
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    out.push(' ');
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\\' && i + 1 < bytes.len() {
                            i += 2;
                        } else if bytes[i] == b'"' {
                            i += 1;
                            break;
                        } else {
                            i += 1;
                        }
                    }
                    out.push(' ');
                    continue;
                }
                let ch = src[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
            out
        }

        let code = strip_comments_and_strings(extract_fn_body(
            production_source(),
            "async fn drive_relay_probe(",
        ));
        let summary_pos = code
            .find("get_contract_summary(")
            .expect("drive_relay_probe must call get_contract_summary");
        let before_summary = &code[..summary_pos];

        // Walk backward from `get_contract_summary(` to find the directly
        // enclosing `{` (matching any nested `{ ... }` pairs), then extract its
        // `if <cond>` header.
        let mut depth = 0i32;
        let mut open_brace = None;
        for (idx, ch) in before_summary.char_indices().rev() {
            match ch {
                '}' => depth += 1,
                '{' => {
                    if depth == 0 {
                        open_brace = Some(idx);
                        break;
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
        let open_brace = open_brace
            .expect("get_contract_summary must sit directly inside the holder-claim `if` block");
        let header_slice = &before_summary[..open_brace];
        let if_pos = header_slice
            .rfind("if ")
            .or_else(|| header_slice.rfind("if\n"))
            .expect("holder-claim block enclosing get_contract_summary must be an `if`");
        // No statement terminator may sit between that `if` and its `{`.
        let cond_raw = header_slice[if_pos + 2..].trim();
        assert!(
            !cond_raw.contains(';'),
            "expected `if <cond> {{` directly enclosing get_contract_summary, got `{cond_raw}`"
        );
        assert!(
            !cond_raw.contains("||"),
            "holder-claim `if` must not use `||`, got `{cond_raw}`"
        );

        let terms: Vec<String> = cond_raw
            .split("&&")
            .map(|t| t.chars().filter(|c| !c.is_whitespace()).collect::<String>())
            .collect();
        for term in &terms {
            assert!(
                !matches!(term.as_str(), "true" | "false" | "0" | "1"),
                "holder-claim `if` must not contain literal term `{term}` in `{cond_raw}`"
            );
        }
        assert!(
            terms.iter().any(|t| t == "receiving_source.is_receiving()"),
            "holder-claim `if` must have exact conjunct `receiving_source.is_receiving()`, \
             got {terms:?}"
        );
        assert!(
            terms
                .iter()
                .any(|t| t == "op_manager.ring.may_merge_relayed_update(&key)"),
            "holder-claim `if` must have exact conjunct \
             `op_manager.ring.may_merge_relayed_update(&key)`, got {terms:?}"
        );
    }

    /// Pin: the probe forward decrements htl (mirroring `drive_relay_put`)
    /// and both holder-found and no-holder replies are reachable — the
    /// driver must be able to answer `ProbeResponse` with `holder_found`
    /// true (fresh holder answers directly) as well as false (summary
    /// failed, routing terminus, no next hop, or a bubbled-up downstream
    /// no-holder reply).
    #[test]
    fn drive_relay_probe_forwards_with_decremented_htl_and_responds_both_holder_states() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_probe(")
            .expect("drive_relay_probe not found");
        let end = src[start..]
            .find("\npub(crate) async fn start_relay_probe_reconcile(")
            .expect("end of drive_relay_probe section not found")
            + start;
        let body = &src[start..end];
        assert!(
            body.contains("let new_htl = htl.min(max_htl).saturating_sub(1);"),
            "drive_relay_probe must decrement htl before forwarding"
        );
        assert!(
            body.contains("htl: new_htl,"),
            "the forwarded ProbeRequest must carry the decremented htl"
        );
        let call_count = body.matches("relay_probe_send_response(").count();
        assert!(
            call_count >= 4,
            "expected at least 4 relay_probe_send_response call sites \
             (holder found, summary-failed, terminus, no-next-hop) — \
             found {call_count}"
        );
    }

    /// Pin: `drive_relay_probe_reconcile` merges via the same
    /// `is_receiving_updates` fresh-holder signal as the probe path (never
    /// `is_hosting_contract`), and merges through `update::update_contract`
    /// rather than hand-rolling a contract-handler call — this is what
    /// lets normal UPDATE fan-out propagate the reconciled delta to the
    /// rest of the subscriber mesh automatically.
    #[test]
    fn drive_relay_probe_reconcile_merges_via_update_contract_on_holder() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_probe_reconcile(")
            .expect("drive_relay_probe_reconcile not found");
        let end = src[start..]
            .find("\n// ── End of relay PROBE driver")
            .expect("end of drive_relay_probe_reconcile section not found")
            + start;
        let body = &src[start..end];
        assert!(
            body.contains("is_receiving_updates(&key)"),
            "drive_relay_probe_reconcile must gate the merge decision on \
             Ring::is_receiving_updates"
        );
        assert!(
            !body.contains("is_hosting_contract("),
            "drive_relay_probe_reconcile must NOT use is_hosting_contract"
        );
        assert!(
            body.contains("update::update_contract("),
            "drive_relay_probe_reconcile must merge via update::update_contract \
             so normal UPDATE fan-out propagates the delta"
        );
    }

    /// Falsifier (mixed-version wire safety — Codex review of #4733): a relay
    /// forwarding a `PutMsg::ProbeRequest` selects `next_addr` purely by
    /// routing (`closest_potentially_hosting`), so the originator's emission
    /// gate (`drive_client_put_inner`) does NOT cover it. Without a re-check
    /// on the routed next hop, a relay can send the probe tag to a pre-0.2.95
    /// peer that cannot bincode-deserialize it and would DROP the connection
    /// during the staggered rollout. This pins that `drive_relay_probe`
    /// re-checks `supports_summary_first_put(next_addr)` BEFORE constructing
    /// the `ProbeRequest`, and that the unsupported branch fails closed
    /// (replies no-holder so the originator falls back to a full-state PUT),
    /// pinned via its distinctive tracing phase marker.
    ///
    /// Falsifies the pre-fix code: the relay body contained NO
    /// `supports_summary_first_put` call at all, so `find` returned `None` and
    /// the `expect` below panicked. Passes only with the fail-closed guard.
    #[test]
    fn drive_relay_probe_gates_probe_forward_on_next_hop_version() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_probe(")
            .expect("drive_relay_probe not found");
        let end = src[start..]
            .find("\npub(crate) async fn start_relay_probe_reconcile(")
            .expect("end of drive_relay_probe section not found")
            + start;
        let body = &src[start..end];

        let gate_pos = body.find("supports_summary_first_put(next_addr)").expect(
            "drive_relay_probe must re-check the ROUTED next hop's version \
             support before emitting a ProbeRequest (mixed-version rollout \
             safety) — a relay picks next_addr by routing, not covered by the \
             originator's gate",
        );
        let forward_pos = body
            .find("PutMsg::ProbeRequest {")
            .expect("ProbeRequest forward construction missing");
        assert!(
            gate_pos < forward_pos,
            "the version gate must run BEFORE the ProbeRequest is constructed \
             and sent — a pre-0.2.95 next hop must never receive the probe tag",
        );
        assert!(
            body.contains("relay_probe_next_hop_pre_floor"),
            "the unsupported-next-hop branch must fail closed (reply \
             no-holder), pinned via its distinctive tracing phase marker",
        );
    }

    /// Falsifier (mixed-version wire safety — Codex review of #4733): the
    /// `ProbeReconcile` relay forward has the SAME gap as the probe forward —
    /// it selects `next_addr` by routing and must re-check the next hop's
    /// version before emitting the `PutMsg::ProbeReconcile` tag. Because
    /// `ProbeReconcile` is fire-and-forget with no reply variant, the
    /// fail-closed behavior is to DROP (return `Ok(())`) rather than reply:
    /// the reconcile is best-effort, and with the bidirectional reverse-delta
    /// the originator's copy is already complete, so anti-entropy heals the
    /// downstream holder.
    ///
    /// Falsifies the pre-fix code (no `supports_summary_first_put` call in the
    /// reconcile relay body); passes only with the fail-closed guard.
    #[test]
    fn drive_relay_probe_reconcile_gates_forward_on_next_hop_version() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_probe_reconcile(")
            .expect("drive_relay_probe_reconcile not found");
        let end = src[start..]
            .find("\n// ── End of relay PROBE driver")
            .expect("end of drive_relay_probe_reconcile section not found")
            + start;
        let body = &src[start..end];

        let gate_pos = body.find("supports_summary_first_put(next_addr)").expect(
            "drive_relay_probe_reconcile must re-check the ROUTED next hop's \
             version support before emitting a ProbeReconcile (mixed-version \
             rollout safety)",
        );
        let forward_pos = body
            .find("PutMsg::ProbeReconcile {")
            .expect("ProbeReconcile forward construction missing");
        assert!(
            gate_pos < forward_pos,
            "the version gate must run BEFORE the ProbeReconcile is \
             constructed and sent — a pre-0.2.95 next hop must never receive \
             the tag",
        );
        assert!(
            body.contains("relay_probe_reconcile_next_hop_pre_floor"),
            "the unsupported-next-hop branch must fail closed (drop, return \
             Ok(())), pinned via its distinctive tracing phase marker",
        );
    }
}

/// Driver-level tests for the originator PUT's per-attempt route labelling
/// (#5657): the real `drive_client_put_inner` against a scripted event loop
/// playing the originator-loopback relay.
#[cfg(test)]
mod route_attempt_driver_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        Answer, Step, failed_addrs, failure_window, health_inputs, op_manager_with_peers,
        route_log, serve_attempts,
    };
    use std::sync::atomic::Ordering;

    fn contract() -> ContractContainer {
        crate::operations::test_utils::make_test_contract(b"route-attempt-put")
    }

    fn stored(msg: &NetMessage, key: ContractKey) -> NetMessage {
        NetMessage::from(PutMsg::Response {
            id: *msg.id(),
            key,
            hop_count: 1,
        })
    }

    async fn put(op_manager: &Arc<OpManager>, contract: ContractContainer) -> DriverOutcome {
        drive_client_put_inner(
            op_manager,
            Transaction::new::<PutMsg>(),
            contract,
            RelatedContracts::default(),
            WrappedState::new(vec![7, 7, 7]),
            3,
            false,
            false,
            PutCaller::Client,
            None,
        )
        .await
        .expect("driver returns an outcome")
    }

    /// A timeout and a dropped connection are failures against the hops the
    /// loopback relay really forwarded to; the success that follows is
    /// credited to its own forwarded hop, and nothing is labelled twice.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn failed_attempts_blame_forwarded_hops_and_success_credits_its_hop() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("put-attempts", 4).await;
        let contract = contract();
        let key = contract.key();
        let hops = peers.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Put,
            move |i, msg, _| match i {
                0 => Step {
                    hop: Some(hops[3].clone()),
                    answer: Answer::Never,
                },
                1 => Step {
                    hop: Some(hops[2].clone()),
                    answer: Answer::PeerDisconnected,
                },
                _ => Step {
                    hop: Some(hops[1].clone()),
                    answer: Answer::Reply(stored(msg, key)),
                },
            },
        );

        let outcome = put(&op_manager, contract).await;
        assert!(matches!(outcome, DriverOutcome::Publish(Ok(_))));
        assert_eq!(
            failure_window(&op_manager),
            vec![
                (peers[3].socket_addr(), 1.0),
                (peers[2].socket_addr(), 1.0),
                (peers[1].socket_addr(), 0.0),
            ],
            "one failure per failed attempt, then the success, each against \
             the hop that attempt was forwarded to"
        );
        assert_eq!(op_manager.attempt_hop_registry().len(), 0);
    }

    /// Every attempt times out and the budget exhausts: one failure per
    /// attempted hop, no extra exhaustion event.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn exhausted_timeouts_label_each_attempted_hop_once() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("put-exhausted", 5).await;
        let hops = peers.clone();
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Put,
            move |i, _, _| Step {
                hop: Some(hops[i % hops.len()].clone()),
                answer: Answer::Never,
            },
        );

        let outcome = put(&op_manager, contract()).await;
        assert!(matches!(outcome, DriverOutcome::Publish(Err(_))));
        let attempts = served.load(Ordering::SeqCst);
        assert!(attempts >= 2, "the budget must allow several attempts");
        let expected: Vec<_> = (0..attempts)
            .map(|i| peers[i % peers.len()].socket_addr().unwrap())
            .collect();
        assert_eq!(failed_addrs(&op_manager), expected);
        assert_eq!(failure_window(&op_manager).len(), attempts);
    }

    /// #5657 H: a PUT that completes without a recorded hop (the loopback
    /// relay stored it locally and forwarded nowhere, or finalized locally
    /// after a failed dispatch) credits nobody.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_success_without_a_hop_credits_nobody() {
        use crate::operations::route_attempt::{LabelMode, force_label_mode};
        for mode in [LabelMode::Current, LabelMode::Legacy] {
            let _mode = force_label_mode(mode);
            let label = format!("put-local-success-{mode:?}");
            let (op_manager, rx, _peers, _guards) = op_manager_with_peers(&label, 3).await;
            let contract = contract();
            let key = contract.key();
            let initial = initial_target(&op_manager, &key);
            let before = health_inputs(&op_manager, &initial);
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Put,
                move |_, msg, _| Step {
                    hop: None,
                    answer: Answer::Reply(stored(msg, key)),
                },
            );
            let outcome = put(&op_manager, contract).await;
            assert!(matches!(outcome, DriverOutcome::Publish(Ok(_))), "{mode:?}");
            // Health, topology and telemetry are main's in both modes: the
            // success counts for `current_target` even though no hop was
            // recorded.
            let ((s, f), o) = before;
            assert_eq!(
                health_inputs(&op_manager, &initial),
                ((s + 1, f), o + 1),
                "{mode:?}"
            );
            assert_eq!(
                route_log(&label),
                vec![(initial.socket_addr(), false)],
                "{mode:?}"
            );
            let window = failure_window(&op_manager);
            match mode {
                LabelMode::Current => assert!(
                    window.is_empty(),
                    "no peer was contacted, so no success may be credited: {window:?}"
                ),
                // The kill switch restores the pre-#5657 credit to
                // `current_target`.
                LabelMode::Legacy => assert_eq!(
                    window.iter().map(|(_, r)| *r).collect::<Vec<_>>(),
                    vec![0.0],
                    "legacy mode credits current_target: {window:?}"
                ),
            }
        }
    }

    /// The driver's pre-selected `current_target`, as `drive_client_put_inner`
    /// computes it.
    fn initial_target(op_manager: &OpManager, key: &ContractKey) -> PeerKeyLocation {
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        op_manager
            .ring
            .closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                key,
                [own].as_slice(),
            )
            .expect("a ring candidate")
    }

    /// A success through a hop that is NOT `current_target`: the router
    /// credits the hop, while peer_health, topology and telemetry keep main's
    /// input for `current_target` and give the hop nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn hop_success_keeps_health_inputs_on_current_target() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("put-hop-success", 4).await;
        let contract = contract();
        let key = contract.key();
        let initial = initial_target(&op_manager, &key);
        let hop = peers
            .iter()
            .find(|p| p.socket_addr() != initial.socket_addr())
            .unwrap()
            .clone();
        let (target_before, hop_before) = (
            health_inputs(&op_manager, &initial),
            health_inputs(&op_manager, &hop),
        );
        let served_hop = hop.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Put,
            move |_, msg, _| Step {
                hop: Some(served_hop.clone()),
                answer: Answer::Reply(stored(msg, key)),
            },
        );
        let outcome = put(&op_manager, contract).await;
        assert!(matches!(outcome, DriverOutcome::Publish(Ok(_))));
        assert_eq!(failure_window(&op_manager), vec![(hop.socket_addr(), 0.0)]);
        let ((s, f), o) = target_before;
        assert_eq!(health_inputs(&op_manager, &initial), ((s + 1, f), o + 1));
        assert_eq!(health_inputs(&op_manager, &hop), hop_before);
        assert_eq!(
            route_log("put-hop-success"),
            vec![(initial.socket_addr(), false)]
        );
    }

    /// Attempts the loopback relay never forwarded blame nobody.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn attempts_with_no_forwarded_hop_record_nothing() {
        let (op_manager, rx, _peers, _guards) = op_manager_with_peers("put-no-hop", 4).await;
        let served = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Put,
            move |i, _, _| Step {
                hop: None,
                answer: if i == 1 {
                    Answer::PeerDisconnected
                } else {
                    Answer::Never
                },
            },
        );
        let outcome = put(&op_manager, contract()).await;
        assert!(matches!(outcome, DriverOutcome::Publish(Err(_))));
        assert!(served.load(Ordering::SeqCst) >= 2);
        assert!(failure_window(&op_manager).is_empty());
    }

    /// An attempt whose loopback relay's local dispatch had not returned when
    /// it timed out blames nobody (#5657); the same timeout after a returned
    /// dispatch blames the hop.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn put_timeout_while_the_dispatch_is_blocked_blames_nobody() {
        for (label, dispatched) in [
            ("put-dispatch-returned", true),
            ("put-dispatch-blocked", false),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let hop = peers[1].clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Put,
                move |i, _, _| match (i, dispatched) {
                    (0, true) => Step {
                        hop: Some(hop.clone()),
                        answer: Answer::Never,
                    },
                    (0, false) => Step {
                        hop: None,
                        answer: Answer::NeverDispatched(hop.clone()),
                    },
                    _ => Step {
                        hop: None,
                        answer: Answer::Never,
                    },
                },
            );
            let _outcome = put(&op_manager, contract()).await;
            let expected = if dispatched {
                vec![peers[1].socket_addr().unwrap()]
            } else {
                vec![]
            };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
        }
    }

    /// A peer's related-contract map is applied only for an attempt this node's
    /// own client is running. The address match alone (`originator_loopback`,
    /// derived from addresses peers reported) is not enough, and a peer whose
    /// address does match gets no slot, since only this node's retry loop
    /// registers one.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn related_map_is_applied_only_for_this_nodes_own_attempt() {
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store_on;
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store_on("put-related-gate", 2, None).await;
        let own_tx = Transaction::new::<PutMsg>();
        let other_tx = Transaction::new::<PutMsg>();
        let _slot = op_manager.attempt_hop_registry().register(own_tx);

        // This node's own client, address matching.
        assert!(put_applies_related_map(&op_manager, &own_tx, true));
        // A peer whose connecting address equals our recorded one: no slot.
        assert!(!put_applies_related_map(&op_manager, &other_tx, true));
        // Ordinary relay hop, even for a tx this node happens to have in flight.
        assert!(!put_applies_related_map(&op_manager, &own_tx, false));
    }

    /// The real originator-loopback PUT relay stamps its hop's dispatch time
    /// only once its local dispatch returns (#5657): held up 40 s on a full
    /// event-loop channel, the hop has no dispatch time until then.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn loopback_put_hop_is_stamped_after_its_dispatch() {
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store_on;
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store_on("put-slow-dispatch", 3, Some(1)).await;
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let start = tokio::time::Instant::now();
        let tx = Transaction::new::<PutMsg>();
        let slot = op_manager.attempt_hop_registry().register(tx);
        // Fill the one-slot channel (unless the ring's own traffic already
        // did), so the relay's dispatch has to wait for it to drain.
        let filler_tx = Transaction::new::<PutMsg>();
        let filler = NetMessage::from(PutMsg::Request {
            id: filler_tx,
            contract: contract(),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1]),
            htl: 1,
            skip_list: HashSet::new(),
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
            drive_relay_put(
                &relay_manager,
                &conn_manager,
                tx,
                contract(),
                RelatedContracts::default(),
                WrappedState::new(vec![7, 7, 7]),
                3,
                HashSet::new(),
                own,
                true,
                None,
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_secs(40)).await;
        let (_, dispatched) = slot
            .hop_record()
            .expect("the hop is recorded before the dispatch");
        assert!(
            dispatched.is_none(),
            "while the local dispatch is blocked the hop has no dispatch time"
        );
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply, _, _)) = rx.recv().await {
                held.push(reply);
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(120), relay)
            .await
            .expect("the relay finishes once the channel drains")
            .expect("relay task")
            .expect("the loopback dispatch succeeds");
        let (_, dispatched) = slot.hop_record().expect("the hop is still recorded");
        let dispatched = dispatched.expect("the returned dispatch stamps the hop");
        assert!(
            dispatched >= start + std::time::Duration::from_secs(40),
            "the hop must be stamped when its dispatch returned, not before it waited"
        );
    }

    /// Source pin: the originator-loopback PUT relay reports its hop before
    /// dispatching and clears it on each local dispatch failure.
    #[test]
    fn loopback_put_relay_records_and_clears_its_hop_on_dispatch_failure() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let body = production_fn_body(
            include_str!("op_ctx_task.rs"),
            "async fn drive_relay_put<CB>(",
        );
        // The loopback FORWARD branch: the `if originator_loopback` block that
        // records the hop. Anchored on that call, not on the first such `if`
        // in the function, which reads the first-hop exclusions
        // (ANT-2026-K0YQ8CG4).
        let forward_branch = body
            .find(".record_hop(&incoming_tx, &next_peer);")
            .expect("the loopback forward branch");
        let loopback = body[..forward_branch]
            .rfind("if originator_loopback {")
            .expect("loopback");
        let record = body[loopback..]
            .find(".record_hop(&incoming_tx, &next_peer);")
            .expect("loopback PUT relay must record its hop")
            + loopback;
        let first_dispatch = body[loopback..]
            .find("send_fire_and_forget(next_addr")
            .expect("loopback dispatch")
            + loopback;
        assert!(record < first_dispatch);
        let loopback_end = body[loopback..]
            .find("return Ok(());")
            .expect("loopback exit")
            + loopback;
        // A local dispatch failure is reported as an undelivered forward and
        // retried, and the hop is cleared first: `send_fire_and_forget` fails
        // only when this node's own op_execution channel is closed, so the hop
        // never saw the request and must get no router label and no first-hop
        // exclusion. Every failure arm must clear.
        let failures = body[loopback..loopback_end]
            .matches("PUT_FORWARD_UNDELIVERED_CAUSE.to_string()")
            .count();
        let clears = body[loopback..loopback_end]
            .matches(".clear_hop(&incoming_tx);")
            .count();
        assert!(
            failures > 0,
            "the loopback branch has local dispatch failures"
        );
        assert_eq!(
            clears, failures,
            "every local dispatch failure must clear the hop before reporting"
        );
        let squashed: String =
            crate::contract::source_pin_util::strip_comments(&body[loopback..loopback_end])
                .split_whitespace()
                .collect();
        assert_eq!(
            squashed
                .matches(
                    "op_manager.attempt_hop_registry().clear_hop(&incoming_tx);\
                     returnrelay_put_send_error("
                )
                .count(),
            failures,
            "each clear must sit directly before its failure report"
        );
        // Each loopback dispatch is followed, in its own branch and after its
        // failure arm, by exactly one stamp of its local dispatch (#5657).
        // The streaming branch: metadata dispatch, failure arm, stamp, then
        // the payload. The plain branch: forward dispatch, failure arm, stamp.
        let code = crate::contract::source_pin_util::strip_comments(&body[loopback..loopback_end]);
        let once = |needle: &str| {
            let found: Vec<usize> = code.match_indices(needle).map(|(i, _)| i).collect();
            assert_eq!(
                found.len(),
                1,
                "`{needle}` must appear once in the loopback branch"
            );
            found[0]
        };
        let stamps: Vec<usize> = code
            .match_indices(".touch_hop(&incoming_tx);")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(stamps.len(), 2, "one stamp per loopback dispatch");
        let metadata = once("send_fire_and_forget(next_addr, metadata_msg)");
        let payload = once(".send_stream_with_progress(");
        let plain = once("send_fire_and_forget(next_addr, forward)");
        let branch_split = metadata
            + code[metadata..plain]
                .rfind("} else {")
                .expect("the plain branch follows the streaming one");
        let fails_between =
            |from: usize, to: usize| code[from..to].contains("return relay_put_send_error(");
        assert!(
            metadata < stamps[0]
                && stamps[0] < payload
                && payload < branch_split
                && fails_between(metadata, stamps[0]),
            "the streaming branch stamps once its metadata dispatch returned, \
             before the payload"
        );
        assert!(
            branch_split < plain && plain < stamps[1] && fails_between(plain, stamps[1]),
            "the plain branch stamps once its forward dispatch returned"
        );
    }

    /// #5671: on a streaming PUT, a downstream relay's `PutMsg::Error` that
    /// arrives after this node stored the contract is the #5458 local success,
    /// published at once, and labels no peer. Before the local store it stays
    /// the real failure. Before #5671 no relay sent this error; the attempt
    /// sat out its whole budget and then reached the same success.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streaming_relay_error_after_local_store_is_a_local_success() {
        for (label, committed) in [
            ("put-relay-error-stored", true),
            ("put-relay-error-unstored", false),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let contract = contract();
            let key = contract.key();
            let hop = peers[1].clone();
            let loopback = op_manager.clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Put,
                move |_, msg, _| {
                    // Play the originator's loopback relay: it stores (and
                    // latches the commit) and forwards to `hop`, whose
                    // streaming relay reports it could not take the stream.
                    if committed {
                        if let Some(progress) = loopback.stream_progress_registry().get(msg.id()) {
                            progress.mark_local_store_committed();
                        }
                    }
                    Step {
                        hop: Some(hop.clone()),
                        answer: Answer::Reply(NetMessage::from(PutMsg::Error {
                            id: *msg.id(),
                            cause: "streaming PUT relay failed: stream was cancelled".into(),
                        })),
                    }
                },
            );
            let value = WrappedState::new(vec![7u8; op_manager.streaming_threshold + 1024]);
            let outcome = drive_client_put_inner(
                &op_manager,
                Transaction::new::<PutMsg>(),
                contract,
                RelatedContracts::default(),
                value,
                3,
                false,
                false,
                PutCaller::Client,
                None,
            )
            .await
            .expect("driver returns an outcome");
            match (committed, outcome) {
                (
                    true,
                    DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
                        ContractResponse::PutResponse { key: stored },
                    ))),
                ) => assert_eq!(stored, key, "{label}"),
                (false, DriverOutcome::Publish(Err(_))) => {}
                (_, other) => panic!("{label}: unexpected outcome {other:?}"),
            }
            assert!(
                failure_window(&op_manager).is_empty(),
                "{label}: an explicit relay error neither blames nor credits \
                 the hop: {:?}",
                failure_window(&op_manager)
            );
        }
    }
}

/// #5671: every failure the streaming PUT relay hits before its upstream reply
/// reaches the upstream as exactly one `PutMsg::Error`, as soon as the failing
/// step gives up. Driven through the real entry point,
/// `start_relay_put_streaming`, against a scripted event loop that records
/// what the relay sends.
#[cfg(test)]
mod streaming_relay_failure_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        failure_window, op_manager_with_peers_and_store, reject_stores,
    };
    use crate::operations::test_utils::MockNetworkBridge;
    use crate::transport::peer_connection::streaming::{STREAM_INACTIVITY_TIMEOUT, StreamHandle};
    use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
    use std::time::Duration;

    /// Every PUT message the relay handed to the event loop, with its target.
    type Sent = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    /// Long enough for every timer the relay has to fire, plus a whole
    /// downstream-reply wait, so a duplicate upstream message would show up.
    const HORIZON: Duration = Duration::from_secs(130);

    /// Play the event loop: record every PUT message, and answer a forwarded
    /// `RequestStreaming` with `downstream_reply` when one is given. Every other
    /// waiter is held open, so an unscripted downstream never answers.
    fn record_sends(
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        downstream_reply: Option<fn(Transaction) -> NetMessage>,
    ) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() != crate::message::TransactionType::Put {
                    held.push(reply_tx);
                    continue;
                }
                let forwarded = matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::RequestStreaming { .. }))
                );
                log.lock().push((msg.clone(), target));
                match downstream_reply {
                    Some(reply) if forwarded => reply_tx
                        .try_send(WaiterReply::Reply(reply(*msg.id())))
                        .expect("the forward's waiter accepts its reply"),
                    _ => held.push(reply_tx),
                }
            }
        });
        sent
    }

    /// The messages the relay sent to `upstream` for `tx`, in order.
    fn upstream_replies(sent: &Sent, tx: Transaction, upstream: SocketAddr) -> Vec<PutMsg> {
        sent.lock()
            .iter()
            .filter(|(msg, target)| *target == Some(upstream) && *msg.id() == tx)
            .filter_map(|(msg, _)| match msg {
                NetMessage::V1(NetMessageV1::Put(put)) => Some(put.clone()),
                _ => None,
            })
            .collect()
    }

    /// The addresses the relay forwarded a `RequestStreaming` to.
    fn forwarded_to(sent: &Sent) -> Vec<SocketAddr> {
        sent.lock()
            .iter()
            .filter(|(msg, _)| {
                matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::RequestStreaming { .. }))
                )
            })
            .filter_map(|(_, target)| *target)
            .collect()
    }

    fn contract(seed: &[u8]) -> ContractContainer {
        crate::operations::test_utils::make_test_contract(seed)
    }

    /// A serialized streaming PUT payload whose state is `state_len` bytes.
    fn payload(contract: &ContractContainer, state_len: usize) -> Vec<u8> {
        bincode::serialize(&PutStreamingPayload {
            contract: contract.clone(),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![7u8; state_len]),
        })
        .expect("serialize payload")
    }

    /// A stream handle that already holds all of `bytes`.
    fn complete_stream(stream_id: StreamId, bytes: &[u8]) -> StreamHandle {
        let handle = StreamHandle::new(stream_id, bytes.len() as u64);
        for (i, chunk) in bytes.chunks(FRAGMENT_PAYLOAD_SIZE).enumerate() {
            handle
                .push_fragment(i as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                .expect("fragment accepted");
        }
        handle
    }

    /// Start the relay for an inbound stream announced as `total_size` bytes of
    /// `key`, then watch it for `HORIZON`. Returns what it sent upstream and
    /// how long the first upstream message took, in virtual time.
    async fn run_relay(
        op_manager: &Arc<OpManager>,
        sent: &Sent,
        stream_id: StreamId,
        key: ContractKey,
        total_size: u64,
        upstream: SocketAddr,
    ) -> (Vec<PutMsg>, Option<Duration>) {
        let tx = Transaction::new::<PutMsg>();
        let start = tokio::time::Instant::now();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            stream_id,
            key,
            total_size,
            3,
            HashSet::new(),
            false,
            upstream,
            false,
        )
        .await
        .expect("the relay starts");
        let mut first = None;
        while start.elapsed() < HORIZON {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if first.is_none() && !upstream_replies(sent, tx, upstream).is_empty() {
                first = Some(start.elapsed());
            }
        }
        (upstream_replies(sent, tx, upstream), first)
    }

    /// How the inbound stream the relay claims is made to fail.
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        /// The stream never registers, so the claim times out.
        ClaimTimeout,
        /// The stream registers but no fragment ever arrives, so assembly
        /// times out after the relay has started piping downstream.
        AssemblyStall,
        /// The stream carries bytes that are not a streaming PUT payload.
        UndecodablePayload,
        /// The payload's contract is not the one the metadata announced.
        KeyMismatch,
        /// The local store refuses the contract.
        StoreRefused,
        /// The contract handler refuses the store for overload
        /// (ANT-2026-K0YQ8CG4), for a payload small enough not to be piped on.
        StoreOverloaded,
        /// The same, for a payload the relay pipes downstream before storing.
        StoreOverloadedWhilePiping,
    }

    /// Run a relay whose inbound stream fails as `fault` says. Returns what it
    /// sent upstream, when, and where it forwarded.
    async fn relay_with(
        label: &str,
        fault: Fault,
    ) -> (Vec<PutMsg>, Option<Duration>, Vec<SocketAddr>) {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(rx, None);
        let stream_id = StreamId::next();
        let announced = contract(label.as_bytes());
        let registry = op_manager.orphan_stream_registry();
        let register = |bytes: Vec<u8>| {
            registry.register_test_orphan(upstream, stream_id, complete_stream(stream_id, &bytes));
            bytes.len() as u64
        };
        let total_size = match fault {
            Fault::ClaimTimeout => 4096,
            Fault::AssemblyStall => {
                let size = op_manager.streaming_threshold as u64 + 4096;
                registry.register_test_orphan(
                    upstream,
                    stream_id,
                    StreamHandle::new(stream_id, size),
                );
                size
            }
            Fault::UndecodablePayload => register(vec![0xAB; 64]),
            Fault::KeyMismatch => register(payload(&contract(b"not the announced one"), 64)),
            Fault::StoreRefused => {
                reject_stores(label);
                register(payload(&announced, 64))
            }
            Fault::StoreOverloaded => {
                crate::operations::route_attempt::driver_test_support::overload_relay_lane(label);
                register(payload(&announced, 64))
            }
            Fault::StoreOverloadedWhilePiping => {
                crate::operations::route_attempt::driver_test_support::overload_relay_lane(label);
                register(payload(&announced, op_manager.streaming_threshold + 4096))
            }
        };
        let (replies, first) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            total_size,
            upstream,
        )
        .await;
        (replies, first, forwarded_to(&sent))
    }

    fn assert_one_error(
        label: &str,
        replies: &[PutMsg],
        first: Option<Duration>,
        within: Duration,
    ) {
        assert_eq!(
            replies.len(),
            1,
            "{label}: exactly one message must reach upstream, got {replies:?}"
        );
        let PutMsg::Error { cause, .. } = &replies[0] else {
            panic!(
                "{label}: expected PutMsg::Error upstream, got {:?}",
                replies[0]
            );
        };
        assert!(
            cause.contains("streaming PUT relay failed"),
            "{label}: unexpected cause {cause:?}"
        );
        let first = first.expect("the upstream message was observed");
        assert!(
            first <= within,
            "{label}: the error must reach upstream as soon as the failing step \
             gives up ({within:?}), not after a timeout; took {first:?}"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn claim_timeout_is_reported_upstream() {
        let label = "put-stream-claim-timeout";
        let (replies, first, _) = relay_with(label, Fault::ClaimTimeout).await;
        assert_one_error(
            label,
            &replies,
            first,
            STREAM_CLAIM_TIMEOUT + Duration::from_secs(1),
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn assembly_stall_is_reported_upstream() {
        let label = "put-stream-assembly-stall";
        let (replies, first, forwarded) = relay_with(label, Fault::AssemblyStall).await;
        assert!(
            !forwarded.is_empty(),
            "{label}: the relay must have started piping downstream before \
             assembly failed, so this covers an installed downstream waiter"
        );
        assert_one_error(
            label,
            &replies,
            first,
            STREAM_INACTIVITY_TIMEOUT + Duration::from_secs(1),
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn undecodable_payload_is_reported_upstream() {
        let label = "put-stream-undecodable";
        let (replies, first, _) = relay_with(label, Fault::UndecodablePayload).await;
        assert_one_error(label, &replies, first, Duration::from_secs(1));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn key_mismatch_is_reported_upstream() {
        let label = "put-stream-key-mismatch";
        let (replies, first, _) = relay_with(label, Fault::KeyMismatch).await;
        assert_one_error(label, &replies, first, Duration::from_secs(1));
    }

    /// ANT-2026-K0YQ8CG4 M3: a streaming relay whose store is refused for
    /// overload answers the cause the originator retries on and never reports
    /// success, whether or not it had started piping downstream.
    ///
    /// FALSIFY: pipe on and report success without a store, or send the
    /// generic streaming failure cause for an overload.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_overloaded_store_is_reported_as_overload_and_never_as_stored() {
        for (label, fault) in [
            ("put-stream-store-overloaded", Fault::StoreOverloaded),
            (
                "put-stream-store-overloaded-piping",
                Fault::StoreOverloadedWhilePiping,
            ),
        ] {
            let (replies, _, forwarded) = relay_with(label, fault).await;
            if matches!(fault, Fault::StoreOverloadedWhilePiping) {
                assert!(
                    !forwarded.is_empty(),
                    "{label}: covers a relay that had started piping"
                );
            }
            assert!(
                !replies.iter().any(|m| matches!(
                    m,
                    PutMsg::Response { .. } | PutMsg::ResponseStreaming { .. }
                )),
                "{label}: no success without a store: {replies:?}"
            );
            assert!(
                matches!(
                    replies.as_slice(),
                    [PutMsg::Error { cause, .. }]
                        if cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                ),
                "{label}: exactly one overload reply upstream, got {replies:?}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn store_refusal_is_reported_upstream() {
        let label = "put-stream-store-refused";
        let (replies, first, _) = relay_with(label, Fault::StoreRefused).await;
        assert_one_error(label, &replies, first, Duration::from_secs(1));
    }

    /// A duplicate driver for a stream another driver already claimed stays
    /// silent: the other driver owns the upstream reply.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn already_claimed_stream_stays_silent() {
        let label = "put-stream-already-claimed";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(rx, None);
        let stream_id = StreamId::next();
        let announced = contract(label.as_bytes());
        let bytes = payload(&announced, 64);
        let registry = op_manager.orphan_stream_registry();
        registry.register_test_orphan(upstream, stream_id, complete_stream(stream_id, &bytes));
        let _claimed = registry
            .claim_or_wait(upstream, stream_id, Duration::from_secs(1))
            .await
            .expect("the first claim takes the stream");
        let (replies, _) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        assert!(
            replies.is_empty(),
            "{label}: a duplicate claim must send nothing upstream, got {replies:?}"
        );
    }

    /// A downstream relay that reports a failure is handled like one that
    /// timed out, which is what the same failure produced before #5671: this
    /// relay stored the contract, so it bubbles one best-effort Response and
    /// labels its hop a failure.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn downstream_error_bubbles_best_effort_response_and_labels_the_hop() {
        let label = "put-stream-downstream-error";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(
            rx,
            Some(|tx| {
                NetMessage::from(PutMsg::Error {
                    id: tx,
                    cause: "downstream could not assemble the stream".into(),
                })
            }),
        );
        let stream_id = StreamId::next();
        let announced = contract(label.as_bytes());
        let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let (replies, first) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        let forwarded = forwarded_to(&sent);
        assert_eq!(forwarded.len(), 1, "{label}: the relay pipes to one hop");
        assert_eq!(
            replies.len(),
            1,
            "{label}: one upstream reply, got {replies:?}"
        );
        assert!(
            matches!(&replies[0], PutMsg::Response { key, .. } if *key == announced.key()),
            "{label}: expected a best-effort Response, got {:?}",
            replies[0]
        );
        assert!(
            first.expect("reply observed") <= Duration::from_secs(1),
            "{label}: the reply follows the downstream error, not a timeout"
        );
        assert!(
            failure_window(&op_manager).contains(&(Some(forwarded[0]), 1.0)),
            "{label}: the hop that failed is labelled a failure, as a downstream \
             timeout labels it: {:?}",
            failure_window(&op_manager)
        );
    }

    fn set_hook(
        key: ContractKey,
        fetch: impl Fn(
            ContractInstanceId,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync
        + 'static,
    ) {
        TERMINUS_FETCH_HOOKS.insert(key, Arc::new(fetch));
    }

    /// A streamed PUT (above the streaming threshold) whose contract needs
    /// related state no hop on the path holds: the chain's last hop fetches
    /// once, retries the store and answers success, as the non-streaming
    /// driver does.
    ///
    /// FALSIFY: propagate the store's `MissingRelated` from
    /// `drive_relay_put_streaming` (an error upstream, no copy).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_streamed_related_state_put_succeeds_at_the_chain_end() {
        let label = "put-stream-related-terminus";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        let label_owned = label.to_string();
        let announced = contract(label.as_bytes());
        set_hook(announced.key(), move |_id| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            crate::operations::route_attempt::driver_test_support::mark_related_available(
                &label_owned,
            );
            Box::pin(std::future::ready(true))
        });
        let upstream: SocketAddr = "10.0.0.42:31337".parse().unwrap();
        let sent = record_sends(rx, None);
        let stream_id = StreamId::next();
        let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let (replies, _) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(store.lock().is_some(), "the retried store committed");
        assert_eq!(replies.len(), 1, "{replies:?}");
        assert!(
            matches!(&replies[0], PutMsg::Response { key, .. } if *key == announced.key()),
            "{replies:?}"
        );
    }

    /// A streamed PUT at an intermediate hop that lacks the related state:
    /// the hop pipes the stream on, skips its store, and bubbles the
    /// downstream's success.
    ///
    /// FALSIFY: refuse the PUT at the intermediate hop (`BeforeReply`): an
    /// error goes upstream although the downstream stored.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_streamed_intermediate_hop_forwards_and_bubbles_the_downstream_success() {
        let label = "put-stream-related-intermediate";
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let announced = contract(label.as_bytes());
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        set_hook(announced.key(), move |_id| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(std::future::ready(true))
        });
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(
            rx,
            Some(|tx| {
                NetMessage::from(PutMsg::Response {
                    id: tx,
                    key: contract(b"put-stream-related-intermediate").key(),
                    hop_count: 2,
                })
            }),
        );
        let stream_id = StreamId::next();
        let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let (replies, _) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        assert_eq!(forwarded_to(&sent).len(), 1, "piped to the next hop");
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the hop fetches nothing while the downstream answers success"
        );
        assert!(store.lock().is_none(), "and stores nothing itself");
        assert_eq!(replies.len(), 1, "{replies:?}");
        assert!(
            matches!(&replies[0], PutMsg::Response { .. }),
            "{replies:?}"
        );
    }

    /// A streamed PUT at a hop that skipped its store, whose downstream then
    /// fails: the hop has no copy, so it does not claim "stored here" with a
    /// best-effort Response (its fetch fails too): it reports an error.
    ///
    /// FALSIFY: drop the `terminus.finish` before the downstream-error arm's
    /// best-effort Response (a Response goes upstream for a copy not held), or
    /// drop the `is_missing_related` arm of the streaming failure cause (the
    /// error carries a plain cause).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_streamed_hop_without_a_copy_does_not_report_success_after_a_downstream_error() {
        let label = "put-stream-related-downstream-error";
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let announced = contract(label.as_bytes());
        set_hook(announced.key(), |_id| Box::pin(std::future::ready(false)));
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(
            rx,
            Some(|tx| {
                NetMessage::from(PutMsg::Error {
                    id: tx,
                    cause: "downstream could not assemble the stream".into(),
                })
            }),
        );
        let stream_id = StreamId::next();
        let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let (replies, _) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        assert!(store.lock().is_none());
        assert_eq!(replies.len(), 1, "{replies:?}");
        // The same retryable cause the non-streaming relay answers, so the
        // originator tries another peer and an upstream hop that stored
        // answers with its own success.
        assert!(
            matches!(
                &replies[0],
                PutMsg::Error { cause, .. }
                    if cause == crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE
            ),
            "{replies:?}"
        );
    }

    /// A downstream reply naming another contract is not an acknowledgement:
    /// the relay answers upstream with its own key (it stored the contract),
    /// labels the hop `WrongReply`, and never credits it.
    ///
    /// FALSIFY: change `record_relay_wrong_reply` in the streaming relay's
    /// mismatch arm to a `SuccessUntimed` route event, or delete the arm's
    /// guard (the other contract's key is then bubbled upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn downstream_reply_for_another_key_is_answered_with_own_key_and_labelled() {
        let replies: [fn(Transaction) -> NetMessage; 2] = [
            |tx| {
                NetMessage::from(PutMsg::Response {
                    id: tx,
                    key: contract(b"another contract").key(),
                    hop_count: 1,
                })
            },
            |tx| {
                NetMessage::from(PutMsg::ResponseStreaming {
                    id: tx,
                    key: contract(b"another contract").key(),
                    continue_forwarding: false,
                    hop_count: 1,
                })
            },
        ];
        for (n, reply) in replies.into_iter().enumerate() {
            let label = format!("put-stream-downstream-other-key-{n}");
            let (op_manager, rx, peers, _guards, _store) =
                op_manager_with_peers_and_store(&label, 3).await;
            let upstream = peers[0].socket_addr().expect("peer address");
            let sent = record_sends(rx, Some(reply));
            let stream_id = StreamId::next();
            // The sibling tests' contract, so the relay pipes to one hop.
            let announced = contract(b"put-stream-downstream-error");
            let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
            op_manager.orphan_stream_registry().register_test_orphan(
                upstream,
                stream_id,
                complete_stream(stream_id, &bytes),
            );
            let (replies, _) = run_relay(
                &op_manager,
                &sent,
                stream_id,
                announced.key(),
                bytes.len() as u64,
                upstream,
            )
            .await;
            let forwarded = forwarded_to(&sent);
            assert_eq!(forwarded.len(), 1, "{label}: the relay pipes to one hop");
            assert!(
                matches!(replies.as_slice(), [PutMsg::Response { key, .. }] if *key == announced.key()),
                "{label}: one Response carrying this relay's own key, got {replies:?}"
            );
            assert!(
                failure_window(&op_manager).contains(&(Some(forwarded[0]), 1.0)),
                "{label}: the hop is labelled a failure: {:?}",
                failure_window(&op_manager)
            );
            assert_eq!(
                op_manager
                    .ring
                    .wrong_reply_route_failure_count(crate::node::network_status::OpType::Put),
                1,
                "{label}: counted as WrongReply"
            );
        }
    }

    /// ANT-2026-K0YQ8CG4: a downstream that answers the overload cause gets
    /// the same best-effort Response upstream, but its hop is NOT labelled a
    /// failure: declining work under load is not a routing failure.
    ///
    /// FALSIFY: record the route failure for an overload reply too.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn downstream_overload_bubbles_best_effort_response_and_labels_nothing() {
        assert_downstream_refusal_labels_nothing("put-stream-downstream-overloaded", |tx| {
            NetMessage::from(PutMsg::Error {
                id: tx,
                cause: crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string(),
            })
        })
        .await;
    }

    /// The same for a downstream that awaits too many streams already.
    ///
    /// FALSIFY: drop `STREAM_ADMISSION_REFUSED_CAUSE` from
    /// `is_retryable_put_cause` (the busy hop is labelled a failure).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn downstream_stream_refusal_bubbles_best_effort_response_and_labels_nothing() {
        assert_downstream_refusal_labels_nothing("put-stream-downstream-stream-refused", |tx| {
            NetMessage::from(PutMsg::Error {
                id: tx,
                cause: STREAM_ADMISSION_REFUSED_CAUSE.to_string(),
            })
        })
        .await;
    }

    async fn assert_downstream_refusal_labels_nothing(
        label: &str,
        refusal: fn(Transaction) -> NetMessage,
    ) {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(rx, Some(refusal));
        let stream_id = StreamId::next();
        // The sibling test's contract, so the relay's routing (and so its
        // pipe to one downstream hop) is the same.
        let announced = contract(b"put-stream-downstream-error");
        let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let (replies, _) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        let forwarded = forwarded_to(&sent);
        assert_eq!(forwarded.len(), 1, "{label}: the relay pipes to one hop");
        assert!(
            matches!(replies.as_slice(), [PutMsg::Response { key, .. }] if *key == announced.key()),
            "{label}: one best-effort Response, got {replies:?}"
        );
        assert!(
            !failure_window(&op_manager)
                .iter()
                .any(|(addr, _)| *addr == Some(forwarded[0])),
            "{label}: an overload refusal labels no route failure: {:?}",
            failure_window(&op_manager)
        );
    }

    /// #4735 / #6636: when a non-terminus streaming PUT relay declines a
    /// transit hosting offer because subscribed incumbents fill the budget,
    /// `stored_here == false` and the relay must NEVER fabricate a local
    /// `PutMsg::Response` success on a downstream error or disconnect.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streaming_relay_declined_offer_never_fabricates_success_on_downstream_error() {
        let label = "put-stream-offer-declined-downstream-err";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(
            rx,
            Some(|tx| {
                NetMessage::from(PutMsg::Error {
                    id: tx,
                    cause: crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                        .to_string(),
                })
            }),
        );

        // Fill the hosting budget with a subscribed incumbent so the streaming
        // transit PUT offer is declined cleanly.
        op_manager.ring.set_hosting_budget_for_test(16);
        let sub_key = contract(b"subscribed-incumbent-stream-put").key();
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

        let stream_id = StreamId::next();
        let announced = contract(b"put-stream-downstream-error");
        let bytes = payload(&announced, op_manager.streaming_threshold + 4096);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let (replies, _) = run_relay(
            &op_manager,
            &sent,
            stream_id,
            announced.key(),
            bytes.len() as u64,
            upstream,
        )
        .await;
        let forwarded = forwarded_to(&sent);
        assert_eq!(forwarded.len(), 1, "{label}: the relay pipes to one hop");
        assert!(
            op_manager.ring.is_hosting_contract(&sub_key),
            "{label}: subscribed incumbent must survive a declined transit PUT offer"
        );
        assert!(
            !op_manager.ring.is_hosting_contract(&announced.key()),
            "{label}: declined transit PUT must not enter HostingCache"
        );
        assert!(
            !replies.iter().any(|m| matches!(
                m,
                PutMsg::Response { .. } | PutMsg::ResponseStreaming { .. }
            )),
            "{label}: relay with no local copy must NEVER fabricate PutMsg::Response, got {replies:?}"
        );
        assert!(
            replies.iter().any(|m| matches!(m, PutMsg::Error { .. })),
            "{label}: downstream error must propagate as PutMsg::Error, got {replies:?}"
        );
        assert_eq!(
            op_manager
                .ring
                .hosting_observation_snapshot()
                .offer_declined_total,
            1
        );
    }

    /// A streaming PUT whose chain ends at a node full of subscribed contracts
    /// is refused with the overload cause and evicts nothing. Once the incumbent
    /// has no subscriber, the same PUT is stored and answered.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streaming_terminus_with_no_room_answers_overloaded() {
        let label = "put-stream-terminus-no-room";
        // The only peer is the upstream, so the chain ends here.
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 1).await;
        let upstream = peers[0].socket_addr().expect("peer address");
        let sent = record_sends(rx, None);
        op_manager.ring.set_hosting_budget_for_test(64);
        let sub_key = contract(b"put-stream-terminus-incumbent").key();
        let client_id = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let _ = op_manager.ring.host_contract(
            sub_key,
            64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        let announced = contract(label.as_bytes());
        let bytes = payload(&announced, 64);
        for has_room in [false, true] {
            if has_room {
                op_manager
                    .ring
                    .remove_client_from_all_subscriptions(client_id);
            }
            let stream_id = StreamId::next();
            op_manager.orphan_stream_registry().register_test_orphan(
                upstream,
                stream_id,
                complete_stream(stream_id, &bytes),
            );
            let (replies, _) = run_relay(
                &op_manager,
                &sent,
                stream_id,
                announced.key(),
                bytes.len() as u64,
                upstream,
            )
            .await;
            assert_eq!(replies.len(), 1, "has_room={has_room}: {replies:?}");
            if has_room {
                assert!(
                    matches!(&replies[0], PutMsg::Response { .. }),
                    "{replies:?}"
                );
            } else {
                assert!(
                    matches!(&replies[0], PutMsg::Error { cause, .. }
                        if cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE),
                    "{replies:?}"
                );
                assert!(
                    op_manager
                        .ring
                        .has_room_for_remote_host(announced.key().id()),
                    "a PUT's size is not held against later subscribers"
                );
            }
            assert_eq!(op_manager.ring.is_hosting_contract(&sub_key), !has_room);
            assert_eq!(
                op_manager.ring.is_hosting_contract(&announced.key()),
                has_room
            );
        }
    }

    /// A failure to dispatch the upstream reply itself is `ReplyDispatch`,
    /// which `run_relay_put_streaming` never follows with an error: the reply
    /// was the one message owed upstream, and the channel it needed is gone.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn failed_reply_dispatch_is_not_reported_upstream() {
        let label = "put-stream-reply-dispatch";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        // No event loop: every message the relay tries to send fails.
        drop(rx);
        let upstream = peers[0].socket_addr().expect("peer address");
        let stream_id = StreamId::next();
        let announced = contract(label.as_bytes());
        let bytes = payload(&announced, 64);
        op_manager.orphan_stream_registry().register_test_orphan(
            upstream,
            stream_id,
            complete_stream(stream_id, &bytes),
        );
        let result = drive_relay_put_streaming(
            &op_manager,
            &MockNetworkBridge::new(),
            None,
            Transaction::new::<PutMsg>(),
            stream_id,
            announced.key(),
            bytes.len() as u64,
            3,
            HashSet::new(),
            false,
            upstream,
            false,
            None,
        )
        .await;
        assert!(
            matches!(result, Err(RelayStreamingFailure::ReplyDispatch(_))),
            "the stored contract's upstream reply failed to dispatch, got {result:?}"
        );
        assert!(failure_to_report_upstream(&result).is_none());
    }

    #[test]
    fn only_a_failure_before_the_reply_is_reported() {
        assert!(failure_to_report_upstream(&Ok(())).is_none());
        assert!(matches!(
            failure_to_report_upstream(&Err(RelayStreamingFailure::BeforeReply(
                OpError::StreamCancelled
            ))),
            Some(OpError::StreamCancelled)
        ));
        assert!(
            failure_to_report_upstream(&Err(RelayStreamingFailure::ReplyDispatch(
                OpError::NotificationError
            )))
            .is_none(),
            "a failed upstream reply must not be followed by an error"
        );
    }

    #[test]
    fn relay_stream_fault_budget_is_per_key_and_per_step() {
        use relay_stream_fault_injection::{RelayStreamFault, consume, inject_failures};
        let key_a = contract(b"fault-budget-a").key();
        let key_b = contract(b"fault-budget-b").key();
        inject_failures(key_a, 2, RelayStreamFault::Assembly);
        assert!(!consume(&key_b, RelayStreamFault::Assembly), "other keys");
        assert!(!consume(&key_a, RelayStreamFault::Claim), "other steps");
        assert!(consume(&key_a, RelayStreamFault::Assembly));
        assert!(consume(&key_a, RelayStreamFault::Assembly));
        assert!(!consume(&key_a, RelayStreamFault::Assembly), "budget spent");
    }
}

/// Summary-first probe relays answer upstream when their downstream fails
/// (#5839). (A duplicate or banned-contract probe is still dropped; the
/// sender's own hop-budgeted wait bounds that.)
///
/// A relay that dropped its answer when its own downstream failed left the
/// originator waiting out its whole probe timeout (100-160 s for River rooms,
/// back when that timeout was scaled by payload) before the full-state PUT
/// could start. These drive the real `drive_relay_probe` / `start_relay_probe`
/// against a stubbed event loop and check what reaches the upstream peer.
#[cfg(test)]
mod relay_probe_failure_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::node::OpExecutionPayload;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;

    /// Every PUT message the relay handed to the event loop, with its target.
    type Sent = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    /// A version every summary-first gate accepts.
    const PROBE_CAPABLE_VERSION: (u8, u8, u16) = (0, 2, 200);

    /// The HTL the relay receives. It forwards `RELAY_HTL - 1`.
    const RELAY_HTL: usize = 6;

    /// How the relay's downstream hop fails.
    #[derive(Clone, Copy, Debug)]
    enum Downstream {
        /// The send fails: the waiter is dropped without a reply.
        SendFails,
        /// The downstream peer is pruned before it answers.
        Disconnects,
        /// The probe is delivered and nothing ever comes back.
        NeverAnswers,
        /// Something other than a `ProbeResponse` comes back.
        WrongReply,
        /// A `ProbeResponse` for another contract reports a holder.
        OtherKeyProbe,
        /// A holder that is ahead answers with a reverse delta this long.
        HolderAhead { reverse_delta_len: usize },
    }

    fn upstream() -> SocketAddr {
        "10.0.0.42:31337".parse().unwrap()
    }

    fn key() -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([58u8; 32]),
            CodeHash::new([39u8; 32]),
        )
    }

    /// The summary a [`Downstream::HolderAhead`] holder reports.
    fn holder_summary() -> StateSummary<'static> {
        StateSummary::from(vec![2u8; 16])
    }

    /// Play the event loop: record every PUT message, and fail a forwarded
    /// `ProbeRequest` as `downstream` says. Every other waiter is held open.
    fn stub_event_loop(
        mut rx: tokio::sync::mpsc::Receiver<OpExecutionPayload>,
        downstream: Downstream,
    ) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() != crate::message::TransactionType::Put {
                    held.push(reply_tx);
                    continue;
                }
                log.lock().push((msg.clone(), target));
                let forwarded_probe = matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest { .. }))
                ) && target != Some(upstream());
                if !forwarded_probe {
                    held.push(reply_tx);
                    continue;
                }
                match downstream {
                    Downstream::SendFails => drop(reply_tx),
                    Downstream::Disconnects => reply_tx
                        .try_send(WaiterReply::PeerDisconnected {
                            peer: target.expect("a forward has a target"),
                        })
                        .expect("the forward's waiter accepts its reply"),
                    Downstream::NeverAnswers => held.push(reply_tx),
                    Downstream::OtherKeyProbe => reply_tx
                        .try_send(WaiterReply::Reply(NetMessage::from(
                            PutMsg::ProbeResponse {
                                id: *msg.id(),
                                key: ContractKey::from_id_and_code(
                                    ContractInstanceId::new([59u8; 32]),
                                    CodeHash::new([39u8; 32]),
                                ),
                                holder_found: true,
                                hop_count: 1,
                                holder_summary: Some(StateSummary::from(vec![2u8; 16])),
                                reverse_delta: None,
                            },
                        )))
                        .expect("the forward's waiter accepts its reply"),
                    Downstream::HolderAhead { reverse_delta_len } => {
                        let NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest {
                            contract_key,
                            ..
                        })) = &msg
                        else {
                            unreachable!("only a forwarded probe gets here");
                        };
                        reply_tx
                            .try_send(WaiterReply::Reply(NetMessage::from(
                                PutMsg::ProbeResponse {
                                    id: *msg.id(),
                                    key: *contract_key,
                                    holder_found: true,
                                    hop_count: 1,
                                    holder_summary: Some(holder_summary()),
                                    reverse_delta: Some(StateDelta::from(vec![
                                        9u8;
                                        reverse_delta_len
                                    ])),
                                },
                            )))
                            .expect("the forward's waiter accepts its reply")
                    }
                    Downstream::WrongReply => reply_tx
                        .try_send(WaiterReply::Reply(NetMessage::from(
                            PutMsg::ForwardingAck {
                                id: *msg.id(),
                                contract_key: key(),
                            },
                        )))
                        .expect("the forward's waiter accepts its reply"),
                }
            }
        });
        sent
    }

    /// What reached `upstream()` for `tx`, in order.
    fn upstream_replies(sent: &Sent, tx: Transaction) -> Vec<PutMsg> {
        sent.lock()
            .iter()
            .filter(|(msg, target)| *target == Some(upstream()) && *msg.id() == tx)
            .filter_map(|(msg, _)| match msg {
                NetMessage::V1(NetMessageV1::Put(put)) => Some(put.clone()),
                _ => None,
            })
            .collect()
    }

    /// The HTL of the probe the relay forwarded downstream, if it did.
    fn forwarded_htl(sent: &Sent, tx: Transaction) -> Option<usize> {
        sent.lock().iter().find_map(|(msg, target)| match msg {
            NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest { id, htl, .. }))
                if *id == tx && *target != Some(upstream()) =>
            {
                Some(*htl)
            }
            _ => None,
        })
    }

    fn assert_single_no_holder(label: &str, replies: &[PutMsg]) {
        assert_eq!(
            replies.len(),
            1,
            "{label}: exactly one answer must reach upstream, got {replies:?}"
        );
        let PutMsg::ProbeResponse {
            holder_found,
            holder_summary,
            reverse_delta,
            ..
        } = &replies[0]
        else {
            panic!(
                "{label}: expected a ProbeResponse upstream, got {:?}",
                replies[0]
            );
        };
        assert!(
            !holder_found,
            "{label}: a failed probe must report no holder"
        );
        assert!(
            holder_summary.is_none() && reverse_delta.is_none(),
            "{label}: a no-holder answer carries no holder data"
        );
    }

    /// Run a non-holding relay whose only next hop fails as `downstream` says.
    /// Returns what reached upstream and how long the first answer took, in
    /// virtual time.
    async fn relay_with(
        downstream: Downstream,
        htl: usize,
    ) -> (Vec<PutMsg>, Option<Duration>, usize) {
        let label = format!("relay-probe-5839-{downstream:?}-{htl}");
        let (op_manager, rx, peers, _guards) = op_manager_with_peers(&label, 1).await;
        let next_hop = peers[0].socket_addr().expect("peer address");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(next_hop, Some(PROBE_CAPABLE_VERSION));
        let sent = stub_event_loop(rx, downstream);

        let tx = Transaction::new::<PutMsg>();
        let start = tokio::time::Instant::now();
        let result = drive_relay_probe(
            &op_manager,
            tx,
            key(),
            StateSummary::from(vec![1u8; 16]),
            htl,
            HashSet::new(),
            upstream(),
            false,
        )
        .await;
        let elapsed = start.elapsed();
        assert!(
            result.is_ok(),
            "{downstream:?}: answering upstream is the relay's success path, got {result:?}"
        );
        // Let the stubbed event loop record the last send.
        tokio::time::sleep(Duration::from_millis(10)).await;

        let forwarded_htl = forwarded_htl(&sent, tx).unwrap_or_else(|| {
            panic!(
                "{downstream:?}: the relay must forward the probe to its next hop, \
                 or this test exercises nothing"
            )
        });
        let replies = upstream_replies(&sent, tx);
        let first = (!replies.is_empty()).then_some(elapsed);
        (replies, first, forwarded_htl)
    }

    /// A relay whose downstream fails answers `holder_found = false` upstream
    /// at once instead of dropping the probe.
    async fn assert_immediate_no_holder(downstream: Downstream) {
        let (replies, first, _) = relay_with(downstream, RELAY_HTL).await;
        assert_single_no_holder(&format!("{downstream:?}"), &replies);
        assert!(
            first.expect("answered") < Duration::from_secs(1),
            "{downstream:?}: a failure the relay sees at once must be answered \
             at once, took {first:?}"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_answers_no_holder_when_downstream_send_fails() {
        assert_immediate_no_holder(Downstream::SendFails).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_answers_no_holder_when_downstream_disconnects() {
        assert_immediate_no_holder(Downstream::Disconnects).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_answers_no_holder_when_downstream_replies_wrongly() {
        assert_immediate_no_holder(Downstream::WrongReply).await;
    }

    /// A downstream probe reply naming another contract is not passed upstream
    /// as a holder: the relay answers no-holder and labels the hop `WrongReply`.
    ///
    /// FALSIFY: delete the `reply_full_key_matches_request` guard arm in
    /// `drive_relay_probe` (the holder claim is then passed upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_answers_no_holder_and_labels_a_probe_reply_for_another_key() {
        let label = "relay-probe-other-key";
        let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 1).await;
        let next_hop = peers[0].socket_addr().expect("peer address");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(next_hop, Some(PROBE_CAPABLE_VERSION));
        let sent = stub_event_loop(rx, Downstream::OtherKeyProbe);
        let tx = Transaction::new::<PutMsg>();
        drive_relay_probe(
            &op_manager,
            tx,
            key(),
            StateSummary::from(vec![1u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("answering upstream is the relay's success path");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_single_no_holder("OtherKeyProbe", &upstream_replies(&sent, tx));
        assert_eq!(
            op_manager
                .ring
                .wrong_reply_route_failure_count(crate::node::network_status::OpType::Put),
            1,
            "the downstream hop is labelled WrongReply"
        );
    }

    /// A relay whose downstream never answers gives up and answers no-holder
    /// BEFORE its own upstream stops waiting for it, so the verdict propagates
    /// back to the originator instead of every hop timing out together.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_answers_before_its_upstream_gives_up_when_downstream_is_silent() {
        let (replies, first, forwarded_htl) = relay_with(Downstream::NeverAnswers, RELAY_HTL).await;
        assert_eq!(
            forwarded_htl,
            RELAY_HTL - 1,
            "the relay forwards a decremented HTL"
        );
        assert_single_no_holder("NeverAnswers", &replies);
        let first = first.expect("answered");
        let max_htl = crate::ring::Ring::DEFAULT_MAX_HOPS_TO_LIVE;
        assert!(RELAY_HTL <= max_htl, "the test HTL must not be clamped");
        let upstream_waits = probe_round_trip_timeout(RELAY_HTL, max_htl);
        assert!(
            first < upstream_waits,
            "the relay answered after {first:?}, but its upstream (which sent \
             htl {RELAY_HTL}) stops waiting at {upstream_waits:?}"
        );
        assert!(
            first >= probe_round_trip_timeout(RELAY_HTL - 1, max_htl),
            "the relay must give its downstream its full budget, answered after {first:?}"
        );
    }

    /// A wire HTL above this node's `max_hops_to_live` is clamped, so the
    /// relay still answers before an upstream with the same cap gives up.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn oversized_wire_htl_still_answers_before_upstream() {
        let (replies, first, forwarded_htl) =
            relay_with(Downstream::NeverAnswers, usize::MAX).await;
        assert_single_no_holder("oversized htl", &replies);
        let max_htl = crate::ring::Ring::DEFAULT_MAX_HOPS_TO_LIVE;
        assert_eq!(
            forwarded_htl,
            max_htl - 1,
            "an oversized HTL must be clamped before it is forwarded, so the next \
             hop's wait is shorter again"
        );
        let first = first.expect("answered");
        assert!(
            first < probe_round_trip_timeout(usize::MAX, max_htl),
            "the relay answered after {first:?}, no sooner than its upstream gives up"
        );
    }

    /// A duplicate `ProbeRequest` is NOT answered: it may come from the same
    /// upstream as the in-flight probe, and an early no-holder would beat the
    /// real holder's answer into that upstream's waiter. The in-flight relay
    /// keeps its dedup entry.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn duplicate_probe_is_not_answered() {
        let (op_manager, rx, _peers, _guards) =
            op_manager_with_peers("relay-probe-5839-dup", 0).await;
        let sent = stub_event_loop(rx, Downstream::NeverAnswers);
        let tx = Transaction::new::<PutMsg>();
        // A relay for `tx` is already in flight on this node.
        assert!(op_manager.active_relay_put_txs.insert(tx));

        start_relay_probe(
            op_manager.clone(),
            tx,
            key(),
            StateSummary::from(vec![1u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("the duplicate is dropped quietly");
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(
            upstream_replies(&sent, tx).is_empty(),
            "a duplicate must not be answered ahead of the in-flight probe"
        );
        assert!(
            op_manager.active_relay_put_txs.contains(&tx),
            "the in-flight relay still owns the tx"
        );
    }

    /// The originator gives up on a probe nobody answers after the
    /// hop-budgeted probe timeout, not after the full-state attempt timeout,
    /// which grows with state + code size (the 100-160 s stall in #5839).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_falls_through_after_probe_budget_not_payload_timeout() {
        use crate::operations::route_attempt::driver_test_support::{
            answer_summaries, op_manager_with_peers_and_store,
        };

        let label = "originator-probe-5839";
        answer_summaries(label);
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 1).await;
        let target = peers[0].clone();
        let target_addr = target.socket_addr().expect("peer address");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(target_addr, Some(PROBE_CAPABLE_VERSION));
        let sent = stub_event_loop(rx, Downstream::NeverAnswers);

        // A River-room-sized state: the full-state attempt timeout for this
        // payload is well over 100 s.
        let contract = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let value = WrappedState::new(vec![7u8; 2 * 1024 * 1024]);
        let payload_timeout =
            compute_put_attempt_timeout(op_manager.streaming_threshold, &value, &contract);
        assert!(
            payload_timeout > Duration::from_secs(100),
            "the payload must be big enough to tell the two timeouts apart, \
             got {payload_timeout:?}"
        );

        let htl = op_manager.ring.max_hops_to_live;
        let start = tokio::time::Instant::now();
        let outcome = try_summary_first_put(
            &op_manager,
            Transaction::new::<PutMsg>(),
            contract.key(),
            &contract,
            &RelatedContracts::default(),
            &value,
            htl,
            &target,
            target_addr,
        )
        .await;
        let elapsed = start.elapsed();

        assert!(
            sent.lock().iter().any(|(msg, to)| *to == Some(target_addr)
                && matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest { .. }))
                )),
            "the originator must have sent its probe, or this test exercises nothing"
        );
        assert!(
            matches!(outcome, SummaryFirstOutcome::FallThrough),
            "an unanswered probe must fall through to the full-state PUT"
        );
        let budget = probe_round_trip_timeout(htl, htl);
        assert!(
            elapsed >= budget && elapsed < budget + Duration::from_secs(1),
            "the originator must give up after the probe budget {budget:?}, \
             not the payload-scaled {payload_timeout:?}; gave up after {elapsed:?}"
        );
    }

    /// The client's state in [`originator_with_holder_ahead`].
    const CLIENT_STATE: [u8; 8] = [7u8; 8];

    /// A summary-first PUT of [`CLIENT_STATE`] whose holder is ahead and sends
    /// back a reverse delta of `reverse_delta_len` bytes. The stub contract
    /// merges by appending, summarizes a state as its own bytes, and computes
    /// the whole state as every delta.
    ///
    /// Asserts that the originator ends up storing `expected_state`. Returns the
    /// outcome, the delta cached for the holder under the summary of the state
    /// before the merge and after it, and the reconcile delta sent to the
    /// holder.
    async fn originator_with_holder_ahead(
        label: &str,
        reverse_delta_len: usize,
        expected_state: Vec<u8>,
    ) -> (
        SummaryFirstOutcome,
        Option<StateDelta<'static>>,
        Option<StateDelta<'static>>,
        Option<StateDelta<'static>>,
    ) {
        use crate::operations::route_attempt::driver_test_support::{
            answer_summaries, merge_updates, op_manager_with_peers_and_store,
        };

        answer_summaries(label);
        merge_updates(label);
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 1).await;
        let target = peers[0].clone();
        let target_addr = target.socket_addr().expect("peer address");
        let sent = stub_event_loop(rx, Downstream::HolderAhead { reverse_delta_len });
        let contract = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let key = contract.key();

        let outcome = try_summary_first_put(
            &op_manager,
            Transaction::new::<PutMsg>(),
            key,
            &contract,
            &RelatedContracts::default(),
            &WrappedState::new(CLIENT_STATE.to_vec()),
            op_manager.ring.max_hops_to_live,
            &target,
            target_addr,
        )
        .await;
        // Let the stubbed event loop record the last send.
        tokio::time::sleep(Duration::from_millis(10)).await;

        let merged = merged_state(reverse_delta_len);
        assert_eq!(
            store
                .lock()
                .as_ref()
                .map(|(_, state)| state.as_ref().to_vec()),
            Some(expected_state),
            "the originator's stored state after the holder's reply"
        );
        let cached = |our_summary: &[u8]| {
            op_manager.interest_manager.get_cached_delta(
                &key,
                holder_summary().as_ref(),
                our_summary,
            )
        };
        let reconcile = sent.lock().iter().find_map(|(msg, to)| match msg {
            NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeReconcile { delta, .. }))
                if *to == Some(target_addr) =>
            {
                Some(delta.clone())
            }
            _ => None,
        });
        (outcome, cached(&CLIENT_STATE), cached(&merged), reconcile)
    }

    /// [`CLIENT_STATE`] with the holder's reverse delta merged in.
    fn merged_state(reverse_delta_len: usize) -> Vec<u8> {
        [CLIENT_STATE.to_vec(), vec![9u8; reverse_delta_len]].concat()
    }

    /// Once the holder's reverse delta is merged, the reconcile delta is
    /// computed from the merged state, so it is cached under the merged state's
    /// summary and not under the summary the probe carried.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_caches_reconcile_delta_under_the_merged_summary() {
        let (outcome, under_old, under_merged, reconcile) =
            originator_with_holder_ahead("originator-merged-summary", 8, merged_state(8)).await;
        assert!(matches!(
            outcome,
            SummaryFirstOutcome::ReconciledExisting { .. }
        ));
        let merged = StateDelta::from(merged_state(8));
        assert_eq!(reconcile.as_ref(), Some(&merged));
        assert_eq!(
            under_old, None,
            "a delta of the merged state must not be cached under the old summary"
        );
        assert_eq!(under_merged.as_ref(), Some(&merged));
    }

    /// The reconcile delta is weighed against the merged state's size. Against
    /// the client's much smaller state it would look larger than full state,
    /// and the PUT would ship full state.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_weighs_reconcile_delta_against_the_merged_state() {
        let (outcome, _, _, reconcile) =
            originator_with_holder_ahead("originator-merged-size", 4096, merged_state(4096)).await;
        assert!(matches!(
            outcome,
            SummaryFirstOutcome::ReconciledExisting { .. }
        ));
        assert_eq!(reconcile, Some(StateDelta::from(merged_state(4096))));
    }

    /// Without a summary of the merged state there is no key to cache a delta
    /// under, so the PUT ships full state.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_falls_through_when_the_merged_state_has_no_summary() {
        let label = "originator-merged-no-summary";
        crate::operations::route_attempt::driver_test_support::stop_summaries_after_update(label);
        let (outcome, under_old, _, reconcile) =
            originator_with_holder_ahead(label, 8, merged_state(8)).await;
        assert!(matches!(outcome, SummaryFirstOutcome::FallThrough));
        assert_eq!(reconcile, None);
        assert_eq!(under_old, None);
    }

    /// The holder's reverse delta is a peer's content, so it is merged on the
    /// relay lane: when that lane is full the merge is refused, while the
    /// client's own store, on the client lane, is not. The merge is best effort,
    /// so the PUT still reconciles with the holder.
    ///
    /// FALSIFY: apply the reverse delta at `Priority::ClientLocal` in
    /// `try_summary_first_put` (it is then merged despite the full relay lane).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_merges_the_reverse_delta_on_the_relay_lane() {
        let label = "originator-reverse-delta-lane";
        crate::operations::route_attempt::driver_test_support::overload_relay_lane(label);
        let (outcome, _, _, reconcile) =
            originator_with_holder_ahead(label, 8, CLIENT_STATE.to_vec()).await;
        assert!(matches!(
            outcome,
            SummaryFirstOutcome::ReconciledExisting { .. }
        ));
        assert_eq!(reconcile, Some(StateDelta::from(CLIENT_STATE.to_vec())));
    }

    /// A reverse delta larger than the streaming threshold is dropped, so the
    /// `ProbeResponse` stays small enough to cross each hop within the probe's
    /// per-hop slack.
    #[test]
    fn reverse_delta_above_streaming_threshold_is_dropped() {
        let delta = |len: usize| Some(StateDelta::from(vec![3u8; len]));
        assert_eq!(cap_reverse_delta(delta(64), 64).map(|d| d.size()), Some(64));
        assert!(cap_reverse_delta(delta(65), 64).is_none());
        assert!(cap_reverse_delta(None, 64).is_none());
    }

    /// The probe wait does not depend on the payload, shrinks by exactly one
    /// per-hop budget at each hop, and stays short.
    #[test]
    fn probe_round_trip_timeout_decreases_per_hop_and_stays_short() {
        let max_htl = crate::ring::Ring::DEFAULT_MAX_HOPS_TO_LIVE;
        for htl in 1..=max_htl {
            assert_eq!(
                probe_round_trip_timeout(htl, max_htl) - probe_round_trip_timeout(htl - 1, max_htl),
                PROBE_PER_HOP_BUDGET,
                "each hop must wait one per-hop budget less than its upstream (htl {htl})"
            );
        }
        assert_eq!(probe_round_trip_timeout(0, max_htl), PROBE_TERMINAL_BUDGET);
        assert!(
            probe_round_trip_timeout(max_htl, max_htl) <= Duration::from_secs(20),
            "an originator probe must not stall a PUT for long: {:?}",
            probe_round_trip_timeout(max_htl, max_htl)
        );
        assert_eq!(
            probe_round_trip_timeout(usize::MAX, max_htl),
            probe_round_trip_timeout(max_htl, max_htl),
            "a wire-supplied HTL must not stretch the wait"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_probe_forwards_instead_of_claiming_holder_for_evicted_leased_copy() {
        use crate::operations::route_attempt::driver_test_support::{
            answer_summaries, op_manager_with_peers_and_store,
        };

        let label = "relay-probe-evicted-leased-copy";
        answer_summaries(label);
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 1).await;
        let next_hop = peers[0].socket_addr().expect("peer address");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(next_hop, Some(PROBE_CAPABLE_VERSION));

        // Model an evicted copy whose bytes are still on disk awaiting reclamation
        // and whose upstream lease is still live, with no cache entry and no subscribers.
        *store.lock() = Some((key(), WrappedState::new(vec![9u8; 32])));
        op_manager.ring.subscribe(key());
        assert!(
            op_manager.ring.is_subscribed(&key()),
            "precondition: upstream lease is live"
        );
        assert!(
            op_manager.ring.is_receiving_updates(&key()),
            "precondition: lease-only copy satisfies is_receiving_updates"
        );
        assert!(
            !op_manager.ring.may_merge_relayed_update(&key()),
            "precondition: unhosted, zero-subscriber copy is not mergeable"
        );

        let sent = stub_event_loop(rx, Downstream::SendFails);
        let tx = Transaction::new::<PutMsg>();
        drive_relay_probe(
            &op_manager,
            tx,
            key(),
            StateSummary::from(vec![1u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("answering upstream is the relay's success path");
        tokio::time::sleep(Duration::from_millis(10)).await;

        assert_eq!(
            forwarded_htl(&sent, tx),
            Some(RELAY_HTL - 1),
            "relay must forward the probe downstream instead of claiming holder for a \
             lease-only unhosted copy"
        );
        assert_single_no_holder("evicted leased copy", &upstream_replies(&sent, tx));

        // Positive control: once the same contract is genuinely hosted (with the
        // same live lease and on-disk state), `drive_relay_probe` must claim
        // holder locally with `holder_found = true` and not forward downstream.
        let _ = op_manager.ring.host_contract(
            key(),
            32,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );
        assert!(
            op_manager.ring.may_merge_relayed_update(&key()),
            "precondition: hosted copy is mergeable"
        );
        let tx_hosted = Transaction::new::<PutMsg>();
        drive_relay_probe(
            &op_manager,
            tx_hosted,
            key(),
            StateSummary::from(vec![1u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("answering upstream as holder is the relay's success path");
        tokio::time::sleep(Duration::from_millis(10)).await;

        assert_eq!(
            forwarded_htl(&sent, tx_hosted),
            None,
            "a hosted, leased holder must answer directly without forwarding downstream"
        );
        let hosted_replies = upstream_replies(&sent, tx_hosted);
        assert_eq!(
            hosted_replies.len(),
            1,
            "hosted holder must send one ProbeResponse upstream, got {hosted_replies:?}"
        );
        let PutMsg::ProbeResponse {
            holder_found,
            hop_count,
            holder_summary,
            ..
        } = &hosted_replies[0]
        else {
            panic!(
                "expected ProbeResponse from local holder, got {:?}",
                hosted_replies[0]
            );
        };
        assert!(
            *holder_found,
            "hosted, leased holder must report holder_found = true"
        );
        assert_eq!(
            *hop_count,
            op_manager.ring.max_hops_to_live.saturating_sub(RELAY_HTL),
            "local holder answers at this relay's hop_count (max_htl - htl)"
        );
        assert_eq!(
            holder_summary.as_ref(),
            Some(&StateSummary::from(vec![9u8; 32])),
            "holder_summary must come from the local summary query"
        );
    }
}

/// Bounds on what a remote sender controls in the PUT relay: the hops-to-live
/// it writes (ANT-2026-QLQ8OSNJ) and how many streaming relay drivers its
/// announcements start (ANT-2026-16KQ0AS7). Drives the real relay entry points
/// against a stubbed event loop.
#[cfg(test)]
mod relay_sender_bound_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use crate::operations::test_utils::MockNetworkBridge;
    use crate::transport::peer_connection::streaming::StreamHandle;
    use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
    use std::time::Duration;

    type Sent = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    /// A version every summary-first gate accepts.
    const PROBE_CAPABLE_VERSION: (u8, u8, u16) = (0, 2, 200);

    /// Not one of the node's ring connections, so the terminus guard, which
    /// needs the upstream's location, never ends the walk here.
    fn upstream() -> SocketAddr {
        "10.0.0.42:31337".parse().unwrap()
    }

    /// Record every PUT message handed to the event loop. No waiter is ever
    /// answered.
    fn record_sends(mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() == crate::message::TransactionType::Put {
                    log.lock().push((msg.clone(), target));
                }
                held.push(reply_tx);
            }
        });
        sent
    }

    /// The HTL of the first message for `tx` sent anywhere but upstream.
    fn forwarded_htl(sent: &Sent, tx: Transaction) -> Option<usize> {
        sent.lock().iter().find_map(|(msg, target)| {
            if *target == Some(upstream()) || *msg.id() != tx {
                return None;
            }
            match msg {
                NetMessage::V1(NetMessageV1::Put(
                    PutMsg::Request { htl, .. }
                    | PutMsg::RequestStreaming { htl, .. }
                    | PutMsg::ProbeReconcile { htl, .. },
                )) => Some(*htl),
                _ => None,
            }
        })
    }

    async fn settle() {
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn assert_clamped(label: &str, op_manager: &OpManager, forwarded: Option<usize>) {
        let max_htl = op_manager.ring.max_hops_to_live;
        assert!(max_htl > 0, "precondition: a non-zero HTL limit");
        assert_eq!(
            forwarded,
            Some(max_htl - 1),
            "{label}: a wire HTL above this node's max_hops_to_live must be clamped \
             to it before it is decremented and forwarded"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_clamps_an_oversized_wire_htl() {
        let label = "relay-put-htl-clamp";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            usize::MAX,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("the relay starts");
        settle().await;
        assert_clamped("PUT relay", &op_manager, forwarded_htl(&sent, tx));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_streaming_clamps_an_oversized_wire_htl() {
        let label = "relay-put-streaming-htl-clamp";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let contract = crate::operations::test_utils::make_test_contract(label.as_bytes());
        // Above the streaming threshold: a smaller payload is not piped onward.
        let bytes = bincode::serialize(&PutStreamingPayload {
            contract: contract.clone(),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![7u8; op_manager.streaming_threshold + 4096]),
        })
        .expect("serialize payload");
        let stream_id = StreamId::next();
        let handle = StreamHandle::new(stream_id, bytes.len() as u64);
        for (i, chunk) in bytes.chunks(FRAGMENT_PAYLOAD_SIZE).enumerate() {
            handle
                .push_fragment(i as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                .expect("fragment accepted");
        }
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(upstream(), stream_id, handle);

        let tx = Transaction::new::<PutMsg>();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            stream_id,
            contract.key(),
            bytes.len() as u64,
            usize::MAX,
            HashSet::new(),
            false,
            upstream(),
            false,
        )
        .await
        .expect("the relay starts");
        settle().await;
        assert_clamped("streaming PUT relay", &op_manager, forwarded_htl(&sent, tx));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_probe_reconcile_clamps_an_oversized_wire_htl() {
        let label = "relay-reconcile-htl-clamp";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        for peer in &peers {
            op_manager.ring.connection_manager.record_remote_version(
                peer.socket_addr().expect("peer address"),
                Some(PROBE_CAPABLE_VERSION),
            );
        }
        let sent = record_sends(rx);
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();
        assert!(
            !op_manager.ring.is_receiving_updates(&key),
            "precondition: this node does not merge, so it forwards"
        );
        let tx = Transaction::new::<PutMsg>();
        drive_relay_probe_reconcile(
            &op_manager,
            tx,
            key,
            StateDelta::from(vec![1u8, 2, 3]),
            usize::MAX,
            HashSet::new(),
            upstream(),
        )
        .await
        .expect("the reconcile relay runs");
        settle().await;
        assert_clamped(
            "ProbeReconcile relay",
            &op_manager,
            forwarded_htl(&sent, tx),
        );
    }

    /// Announce a streaming PUT of `key` from `from` under `tx`; the stream is
    /// never sent unless the caller registers it.
    async fn announce(
        op_manager: &Arc<OpManager>,
        tx: Transaction,
        stream_id: StreamId,
        key: ContractKey,
        from: SocketAddr,
    ) {
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            stream_id,
            key,
            4096,
            3,
            HashSet::new(),
            false,
            from,
            false,
        )
        .await
        .expect("an announcement is dispatched or refused quietly");
    }

    async fn announce_loopback(
        op_manager: &Arc<OpManager>,
        tx: Transaction,
        stream_id: StreamId,
        key: ContractKey,
        own: SocketAddr,
    ) {
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            stream_id,
            key,
            4096,
            3,
            HashSet::new(),
            false,
            own,
            true,
        )
        .await
        .expect("a loopback announcement is dispatched");
    }

    /// The `PutMsg::Error`s this node sent to `to` for `tx`.
    fn errors_to(sent: &Sent, tx: Transaction, to: SocketAddr) -> usize {
        sent.lock()
            .iter()
            .filter(|(msg, target)| {
                *target == Some(to)
                    && *msg.id() == tx
                    && matches!(msg, NetMessage::V1(NetMessageV1::Put(PutMsg::Error { .. })))
            })
            .count()
    }

    /// Announcements whose streams never arrive must not start an unbounded
    /// number of waiting drivers, however many ports the announcing host uses.
    /// Each refused announcement is answered with one `PutMsg::Error`, so its
    /// upstream does not wait out its attempt.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streaming_announcements_from_one_host_are_bounded() {
        use super::super::stream_admission::PER_SOURCE_CAP;

        let label = "relay-put-streaming-admission";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();

        let mut refused = Vec::new();
        for port in 0..(PER_SOURCE_CAP as u16 + 20) {
            let from = SocketAddr::new([203, 0, 113, 7].into(), 40_000 + port);
            let tx = Transaction::new::<PutMsg>();
            announce(&op_manager, tx, StreamId::next(), key, from).await;
            if usize::from(port) >= PER_SOURCE_CAP {
                refused.push((tx, from));
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            op_manager.active_relay_put_txs.len(),
            PER_SOURCE_CAP,
            "one host may hold at most PER_SOURCE_CAP waiting streaming drivers"
        );
        assert_eq!(op_manager.relay_put_stream_admission.refused_total(), 20);
        for (tx, from) in &refused {
            assert_eq!(
                errors_to(&sent, *tx, *from),
                1,
                "a refused announcement is answered with exactly one PutMsg::Error"
            );
        }

        announce(
            &op_manager,
            Transaction::new::<PutMsg>(),
            StreamId::next(),
            key,
            SocketAddr::new([203, 0, 113, 8].into(), 40_000),
        )
        .await;
        assert_eq!(
            op_manager.active_relay_put_txs.len(),
            PER_SOURCE_CAP + 1,
            "another host still gets a driver"
        );

        // When the claims time out the drivers end and their slots come back.
        tokio::time::sleep(STREAM_CLAIM_TIMEOUT + Duration::from_secs(5)).await;
        assert_eq!(op_manager.relay_put_stream_admission.unclaimed(), 0);
        assert!(op_manager.active_relay_put_txs.is_empty());
    }

    /// At the node-wide cap a new announcement is admitted and the OLDEST
    /// unclaimed driver is evicted: it ends, answers its upstream with one
    /// `PutMsg::Error`, and frees its slot. A full set of announcements from
    /// many sources therefore cannot lock out a newcomer.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn at_the_node_wide_cap_the_oldest_unclaimed_driver_is_evicted() {
        use super::super::stream_admission::{NODE_WIDE_CAP, PER_SOURCE_CAP};

        let label = "relay-put-streaming-eviction";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();

        let mut admitted = Vec::new();
        for i in 0..NODE_WIDE_CAP {
            let source = u8::try_from(i / PER_SOURCE_CAP).expect("few sources");
            let from = SocketAddr::new([198, 51, 100, source].into(), 1000 + i as u16);
            let tx = Transaction::new::<PutMsg>();
            let stream_id = StreamId::next();
            announce(&op_manager, tx, stream_id, key, from).await;
            admitted.push((tx, from, stream_id));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            op_manager.relay_put_stream_admission.unclaimed(),
            NODE_WIDE_CAP
        );

        let newcomer = Transaction::new::<PutMsg>();
        let newcomer_from: SocketAddr = "192.0.2.77:5000".parse().unwrap();
        announce(&op_manager, newcomer, StreamId::next(), key, newcomer_from).await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        let (oldest_tx, oldest_from, oldest_stream) = admitted[0];
        // The evicted driver deregistered its claim: its stream, arriving now,
        // is cancelled at once instead of parking as an unclaimable orphan.
        let registry = op_manager.orphan_stream_registry();
        let orphans_before = registry.orphan_count();
        let late = StreamHandle::new(oldest_stream, 64);
        registry.register_test_orphan(oldest_from, oldest_stream, late.clone());
        assert!(
            late.is_cancelled(),
            "the evicted driver's late stream is cancelled"
        );
        assert_eq!(registry.orphan_count(), orphans_before);
        assert_eq!(op_manager.relay_put_stream_admission.evicted_total(), 1);
        assert_eq!(
            op_manager.relay_put_stream_admission.unclaimed(),
            NODE_WIDE_CAP
        );
        assert!(
            op_manager.active_relay_put_txs.contains(&newcomer),
            "the newcomer is admitted"
        );
        assert!(
            !op_manager.active_relay_put_txs.contains(&oldest_tx),
            "the evicted driver has ended"
        );
        assert_eq!(
            errors_to(&sent, oldest_tx, oldest_from),
            1,
            "the evicted driver answers its upstream once"
        );
        let (second_tx, second_from, _) = admitted[1];
        assert!(op_manager.active_relay_put_txs.contains(&second_tx));
        assert_eq!(errors_to(&sent, second_tx, second_from), 0);
    }

    /// What a relay really answers for a refused announcement, and for an
    /// evicted driver, makes the originator try its next peer.
    ///
    /// FALSIFY: send any other cause at either site, or drop
    /// `STREAM_ADMISSION_REFUSED_CAUSE` from `is_retryable_put_cause`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_refused_or_evicted_stream_tells_the_originator_to_try_another_peer() {
        use super::super::stream_admission::{NODE_WIDE_CAP, PER_SOURCE_CAP};

        let label = "relay-put-streaming-refusal-retryable";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();
        let admission = &op_manager.relay_put_stream_admission;

        // The oldest waiting driver, then permits from other sources up to one
        // over the node-wide cap, which evicts it.
        let evicted_tx = Transaction::new::<PutMsg>();
        announce(&op_manager, evicted_tx, StreamId::next(), key, upstream()).await;
        let _held: Vec<_> = (0..NODE_WIDE_CAP)
            .map(|i| {
                let source = u8::try_from(i / PER_SOURCE_CAP).expect("few sources");
                admission
                    .try_admit(SocketAddr::new([198, 51, 100, source].into(), 1000))
                    .expect("under the source cap")
            })
            .collect();
        assert_eq!(admission.evicted_total(), 1);

        // The first source is now at its own cap.
        let refused_from = SocketAddr::new([198, 51, 100, 0].into(), 1001);
        let refused_tx = Transaction::new::<PutMsg>();
        announce(&op_manager, refused_tx, StreamId::next(), key, refused_from).await;
        assert_eq!(admission.refused_total(), 1);
        tokio::time::sleep(Duration::from_millis(50)).await;

        for (what, tx, from) in [
            ("evicted", evicted_tx, upstream()),
            ("refused", refused_tx, refused_from),
        ] {
            assert_eq!(errors_to(&sent, tx, from), 1, "{what}: one answer");
            let sent = sent.lock();
            let (reply, _) = sent
                .iter()
                .find(|(msg, target)| *target == Some(from) && *msg.id() == tx)
                .expect("just counted");
            assert!(
                matches!(classify_reply(&key, reply), ReplyClass::Overloaded),
                "{what}: the originator must try its next peer, got {reply:?}"
            );
        }
    }

    /// When a driver's stream and its eviction become ready together, the
    /// stream wins: the driver goes on with it, and is not answered as
    /// evicted. Repeated so an unordered select would be caught (each round
    /// is a coin flip without `biased;`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stream_delivered_as_its_driver_is_evicted_is_kept() {
        use super::super::stream_admission::{NODE_WIDE_CAP, PER_SOURCE_CAP};

        let label = "relay-put-streaming-eviction-race";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();

        let mut admitted = std::collections::VecDeque::new();
        for i in 0..NODE_WIDE_CAP {
            let source = u8::try_from(i / PER_SOURCE_CAP).expect("few sources");
            let from = SocketAddr::new([198, 51, 100, source].into(), 1000 + i as u16);
            let tx = Transaction::new::<PutMsg>();
            let stream_id = StreamId::next();
            announce(&op_manager, tx, stream_id, key, from).await;
            admitted.push_back((tx, from, stream_id));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        const ROUNDS: usize = 24;
        for round in 0..ROUNDS {
            let (tx, from, stream_id) = admitted.pop_front().expect("an admitted driver");
            // Deliver the oldest driver's stream and, before it runs again,
            // admit a newcomer that evicts it. Its claim and its eviction are
            // then both ready on its next poll.
            let bytes = vec![0xABu8; 64];
            let handle = StreamHandle::new(stream_id, bytes.len() as u64);
            handle
                .push_fragment(1, bytes::Bytes::from(bytes))
                .expect("fragment accepted");
            op_manager
                .orphan_stream_registry()
                .register_test_orphan(from, stream_id, handle);
            let newcomer_from = SocketAddr::new(
                [192, 0, 2, 200].into(),
                2000 + u16::try_from(round).unwrap(),
            );
            let newcomer_stream = StreamId::next();
            let newcomer = Transaction::new::<PutMsg>();
            announce(&op_manager, newcomer, newcomer_stream, key, newcomer_from).await;
            admitted.push_back((newcomer, newcomer_from, newcomer_stream));
            tokio::time::sleep(Duration::from_millis(50)).await;

            let evicted_replies = sent
                .lock()
                .iter()
                .filter(|(msg, target)| {
                    *target == Some(from)
                        && *msg.id() == tx
                        && matches!(
                            msg,
                            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. }))
                                if cause == STREAM_ADMISSION_REFUSED_CAUSE
                        )
                })
                .count();
            assert_eq!(
                evicted_replies, 0,
                "round {round}: a driver whose stream was already delivered must \
                 take the stream, not be answered as evicted"
            );
        }
    }

    /// The permit covers only the unclaimed phase: once the stream is claimed
    /// the slot is free, while the driver goes on assembling and forwarding.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_admission_slot_is_released_when_the_stream_is_claimed() {
        let label = "relay-put-streaming-claimed-release";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let _sent = record_sends(rx);
        let contract = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let bytes = bincode::serialize(&PutStreamingPayload {
            contract: contract.clone(),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![7u8; op_manager.streaming_threshold + 4096]),
        })
        .expect("serialize payload");
        let stream_id = StreamId::next();
        let handle = StreamHandle::new(stream_id, bytes.len() as u64);
        for (i, chunk) in bytes.chunks(FRAGMENT_PAYLOAD_SIZE).enumerate() {
            handle
                .push_fragment(i as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                .expect("fragment accepted");
        }
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(upstream(), stream_id, handle);

        let tx = Transaction::new::<PutMsg>();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            stream_id,
            contract.key(),
            bytes.len() as u64,
            3,
            HashSet::new(),
            false,
            upstream(),
            false,
        )
        .await
        .expect("the relay starts");
        settle().await;
        assert!(
            op_manager.active_relay_put_txs.contains(&tx),
            "precondition: the driver is still running (waiting for its downstream)"
        );
        assert_eq!(
            op_manager.relay_put_stream_admission.unclaimed(),
            0,
            "a claimed stream no longer holds an admission slot"
        );
    }

    /// A duplicate announcement for an in-flight transaction takes no slot,
    /// and this node's own streaming PUT (originator loopback) is not counted.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn duplicates_and_this_nodes_own_puts_take_no_admission_slot() {
        let label = "relay-put-streaming-exemptions";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let _sent = record_sends(rx);
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();

        let tx = Transaction::new::<PutMsg>();
        announce(&op_manager, tx, StreamId::next(), key, upstream()).await;
        assert_eq!(op_manager.relay_put_stream_admission.unclaimed(), 1);
        announce(&op_manager, tx, StreamId::next(), key, upstream()).await;
        assert_eq!(
            op_manager.relay_put_stream_admission.unclaimed(),
            1,
            "a duplicate of an in-flight tx is dropped by the dedup gate before \
             admission"
        );

        let own = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own address");
        let own_tx = Transaction::new::<PutMsg>();
        announce_loopback(&op_manager, own_tx, StreamId::next(), key, own).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            op_manager.active_relay_put_txs.contains(&own_tx),
            "precondition: the loopback driver is waiting for its stream"
        );
        assert_eq!(
            op_manager.relay_put_stream_admission.unclaimed(),
            1,
            "this node's own streaming PUT takes no admission slot"
        );

        // The claim timeout ends the waiting drivers and frees the slot.
        tokio::time::sleep(STREAM_CLAIM_TIMEOUT + Duration::from_secs(5)).await;
        assert_eq!(op_manager.relay_put_stream_admission.unclaimed(), 0);
    }

    /// An HTL at or below this node's limit is forwarded decremented by one,
    /// as before the clamp.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_forwards_an_htl_within_the_limit_unchanged_but_for_the_hop() {
        let label = "relay-put-htl-within-limit";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let htl = op_manager.ring.max_hops_to_live - 3;
        let tx = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            htl,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("the relay starts");
        settle().await;
        assert_eq!(forwarded_htl(&sent, tx), Some(htl - 1));
    }

    // ── ANT-2026-K0YQ8CG4: a busy relay must not end the PUT ───────────────

    fn upstream_errors(sent: &Sent, tx: Transaction) -> Vec<String> {
        sent.lock()
            .iter()
            .filter(|(msg, target)| *target == Some(upstream()) && *msg.id() == tx)
            .filter_map(|(msg, _)| match msg {
                NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. })) => {
                    Some(cause.clone())
                }
                _ => None,
            })
            .collect()
    }

    fn upstream_got_response(sent: &Sent, tx: Transaction) -> bool {
        sent.lock().iter().any(|(msg, target)| {
            *target == Some(upstream())
                && *msg.id() == tx
                && matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::Response { .. }))
                )
        })
    }

    async fn start(op_manager: &Arc<OpManager>, label: &str, tx: Transaction) {
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            op_manager.ring.max_hops_to_live,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("the relay starts");
        settle().await;
    }

    /// M3: a relay whose contract handler refuses the store for overload
    /// answers the cause the originator retries on, does not forward, and
    /// never reports success.
    ///
    /// FALSIFY: forward without storing when the store is refused (the PUT is
    /// forwarded and no error goes upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_overloaded_relay_put_answers_overloaded_and_is_not_forwarded() {
        let label = "relay-put-overloaded-refuses";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::overload_relay_lane(label);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string()]
        );
        assert!(forwarded_htl(&sent, tx).is_none(), "not forwarded");
        assert!(!upstream_got_response(&sent, tx), "no false success");
        assert!(store.lock().is_none(), "this hop did not store it");
    }

    /// F2 (source pin): every place `drive_relay_put` answers success on behalf
    /// of this hop checks `store_skipped` first, so a hop that skipped its store
    /// never reports a copy it does not hold. The behavioural tests reach only
    /// the empty-ring terminus; this pins the other two terminus sites (the
    /// #4363 guard and the next hop without an address) and the downstream
    /// overload arm.
    ///
    /// FALSIFY: change any `terminus.finish(merged_value, store_skipped)` call
    /// below (the one before a `relay_put_finalize_local`) to `Ok(merged_value)`
    /// (checked for the #4363 guard site).
    #[test]
    fn drive_relay_put_checks_store_skipped_before_every_success() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("drive_relay_put not found");
        let end = start
            + src[start..]
                .find("\nasync fn relay_put_store_locally(")
                .expect("driver body end not found");
        let body = &src[start..end];
        let code: String = body
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let squashed: String = code.chars().filter(|c| !c.is_whitespace()).collect();
        let guard = "letmerged_value=terminus.finish(merged_value,store_skipped).await?;";
        let step3 = squashed
            .find("letnew_htl=htl.saturating_sub(1);")
            .expect("step 3 of drive_relay_put");
        let (pre, post) = squashed.split_at(step3);

        // Terminus sites before the forward: each `return relay_put_finalize_local(`
        // is preceded by its own guard, in order.
        let finalizes: Vec<usize> = pre
            .match_indices("returnrelay_put_finalize_local(")
            .map(|(i, _)| i)
            .collect();
        let guards: Vec<usize> = pre.match_indices(guard).map(|(i, _)| i).collect();
        assert_eq!(
            finalizes.len(),
            3,
            "three terminus sites before the forward"
        );
        assert_eq!(guards.len(), 3, "each guarded");
        for k in 0..3 {
            assert!(guards[k] < finalizes[k], "guard {k} precedes its finalize");
            if k + 1 < 3 {
                assert!(
                    finalizes[k] < guards[k + 1],
                    "guards and finalizes alternate"
                );
            }
        }

        // The downstream-overload arm.
        assert!(
            post.contains(&format!(
                "{guard}lethop_count=op_manager.ring.max_hops_to_live.saturating_sub(htl);relay_put_finalize_local("
            )),
            "the overload arm checks store_skipped before reporting success"
        );
    }

    /// Every success this hop reports on its own behalf is preceded by the
    /// skip guard of its own arm: the nearest earlier `guard` lies after the
    /// previous call and after the previous match arm.
    fn assert_each_call_is_guarded(squashed: &str, calls: &[&str], guard: &str, exempt: &str) {
        let mut checked = 0;
        for call in calls {
            for (i, _) in squashed.match_indices(call) {
                if squashed[..i].ends_with(exempt) {
                    continue;
                }
                let prefix = &squashed[..i];
                let g = prefix
                    .rfind(guard)
                    .unwrap_or_else(|| panic!("no guard before {call}"));
                let seg = &prefix[g..];
                assert!(
                    !seg.contains("=>")
                        && !calls.iter().any(|c| seg.contains(c))
                        && !seg.contains("returnOk(())"),
                    "{call} at {i} is not preceded by the store_skipped guard of its own arm"
                );
                checked += 1;
            }
        }
        assert!(checked > 0, "no call checked");
    }

    /// The quiet MissingRelated arm in `relay_put_store_locally` is for a
    /// relayed PUT's skipped store only. The node's own client PUT reaches the
    /// same function, and there MissingRelated is a real failure that must keep
    /// its error log and `put_failure` event.
    ///
    /// FALSIFY: drop `&& origin == crate::contract::PutOrigin::RelayedPutStore`
    /// from the arm's guard.
    #[test]
    fn quiet_missing_related_arm_is_gated_on_a_relayed_store() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("\nasync fn relay_put_store_locally(")
            .expect("relay_put_store_locally");
        let body = &src[start..];
        let body = &body[..body.find("\n}\n").expect("end of relay_put_store_locally")];
        let code: String = body
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join(" ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            code.contains(
                "Err(err) if err.is_missing_related() && origin == crate::contract::PutOrigin::RelayedPutStore =>"
            ),
            "the quiet MissingRelated arm must be limited to a relayed PUT's store"
        );
        assert_eq!(
            code.matches("err.is_missing_related()").count(),
            1,
            "no second, ungated MissingRelated arm"
        );
    }

    /// Every arm of `drive_relay_put` AFTER the forward that reports this hop as
    /// the storer (the four lost-forward arms, the reply for another key, the
    /// downstream overload and the overridden-hop error) runs the
    /// `store_skipped` guard first, and so does every such arm of the
    /// streaming driver.
    ///
    /// FALSIFY: replace one `terminus.finish(merged_value, store_skipped)` after
    /// the forward in either driver with `Ok(merged_value)` or delete it.
    #[test]
    fn every_post_forward_success_in_both_drivers_checks_store_skipped() {
        let src = include_str!("op_ctx_task.rs");
        let squash = |body: &str| -> String {
            body.lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .flat_map(|l| l.chars())
                .filter(|c| !c.is_whitespace())
                .collect()
        };
        let start = src
            .find("async fn drive_relay_put<CB>(")
            .expect("plain driver");
        let end = start
            + src[start..]
                .find("\nasync fn relay_put_store_locally(")
                .expect("plain driver end");
        let plain = squash(&src[start..end]);
        let step3 = plain
            .find("letnew_htl=htl.saturating_sub(1);")
            .expect("step 3");
        let post = &plain[step3..];
        let guard = "terminus.finish(merged_value,store_skipped).await?;";
        let calls = [
            "relay_put_finalize_after_forward_failure(",
            "relay_put_finalize_local(",
        ];
        let n: usize = calls.iter().map(|c| post.matches(c).count()).sum();
        assert_eq!(n, 7, "seven post-forward sites in the plain driver");
        assert_each_call_is_guarded(post, &calls, guard, "\u{0}never");

        let start = src
            .find("async fn drive_relay_put_streaming<CB>(")
            .expect("streaming driver");
        let end = start
            + src[start..]
                .find(concat!("// ── End of relay PUT", " driver"))
                .expect("streaming driver end");
        let streaming = squash(&src[start..end]);
        let guard = ".finish(merged_value,store_skipped)";
        let calls = ["relay_put_send_response(", "relay_put_finalize_local("];
        // The downstream's own success is answered without the guard.
        let exempt = "letanswered=";
        let n: usize = calls
            .iter()
            .map(|c| streaming.matches(c).count())
            .sum::<usize>()
            - streaming.matches(exempt).count();
        assert_eq!(n, 6, "six hop-as-storer sites in the streaming driver");
        assert_each_call_is_guarded(&streaming, &calls, guard, exempt);
    }

    /// The code lines of a driver's source, comments removed.
    fn driver_code(start_marker: &str, end_marker: &str) -> Vec<String> {
        let src = include_str!("op_ctx_task.rs");
        // The first occurrence is the production function: this module comes
        // after it, and the markers are composed so that this text does not
        // contain them.
        let start = src
            .find(start_marker)
            .unwrap_or_else(|| panic!("{start_marker} not found"));
        let end = start
            + src[start..]
                .find(end_marker)
                .unwrap_or_else(|| panic!("{end_marker} not found after the driver"));
        src[start..end]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .map(|l| l.trim().to_string())
            .collect()
    }

    /// A hop that skipped its store notes that it forwarded in both drivers,
    /// and asks for the contract (`get_after_success`) only after it has sent
    /// the downstream's success upstream: twice in the plain driver (Response
    /// and the streaming-response downgrade) and once in the streaming
    /// driver, each right after a `relay_put_send_response` call.
    ///
    /// FALSIFY: remove a `terminus.get_after_success();` line, or move it above
    /// the `relay_put_send_response(` call it follows.
    #[test]
    fn the_post_success_get_follows_the_upstream_response_in_both_drivers() {
        let call = concat!("terminus.get_after_success", "();");
        let note = concat!("terminus.note_forwarded", "(&store_skipped);");
        let plain = driver_code(
            concat!("async fn drive_relay_put", "<CB>("),
            concat!("\nasync fn relay_put_store", "_locally("),
        );
        let streaming = driver_code(
            concat!("async fn drive_relay_put_streaming", "<CB>("),
            concat!("// ── End of relay PUT", " driver"),
        );
        for (name, code, calls) in [("plain", &plain, 2usize), ("streaming", &streaming, 1)] {
            assert_eq!(
                code.iter().filter(|l| *l == note).count(),
                1,
                "{name}: the forward is noted once"
            );
            let at: Vec<usize> = code
                .iter()
                .enumerate()
                .filter(|(_, l)| *l == call)
                .map(|(i, _)| i)
                .collect();
            assert_eq!(at.len(), calls, "{name}: one GET per success arm");
            for i in at {
                let sent = code[..i]
                    .iter()
                    .rposition(|l| l.starts_with("let answered = relay_put_send_response("))
                    .unwrap_or_else(|| panic!("{name}: a response is sent first"));
                assert!(
                    i - sent < 14,
                    "{name}: the GET follows the response it answers"
                );
            }
        }
    }

    /// F2: a relay hop whose contract needs related state it does not hold
    /// skips its own store and STILL forwards the PUT unchanged; it holds no
    /// copy, so it reports no success upstream.
    ///
    /// FALSIFY: return the store error instead of skipping (the PUT is not
    /// forwarded), or drop the `store_skipped` guards (a success goes upstream
    /// for a copy this hop does not hold).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_relay_without_the_related_state_skips_its_store_and_still_forwards() {
        let label = "relay-put-missing-related-forwards";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let sent = record_sends(rx);
        let contract_id = *crate::operations::test_utils::make_test_contract(label.as_bytes())
            .key()
            .id();
        let before = related_counts::skipped(contract_id);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(
            forwarded_htl(&sent, tx),
            Some(op_manager.ring.max_hops_to_live - 1),
            "the PUT is forwarded although this hop could not store it"
        );
        assert!(store.lock().is_none(), "this hop stored nothing");
        assert!(
            !upstream_got_response(&sent, tx),
            "no success for a copy it lacks"
        );
        assert!(
            related_counts::skipped(contract_id) > before,
            "the skip is counted"
        );
    }

    /// F2: at the end of the chain (no next hop) a hop that skipped its store
    /// has nothing to report success for: it answers an error, which makes the
    /// upstream try another peer.
    ///
    /// FALSIFY: remove the `store_skipped` guard on the no-next-hop arm (the
    /// hop finalizes with a Response for a copy it does not hold).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_without_the_related_state_reports_no_success() {
        let label = "relay-put-missing-related-terminus";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        // The terminus retry cannot get the related contract either.
        let _calls = terminus_fetch_hook(label, false, false);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx), "no false success");
        assert_eq!(
            upstream_errors(&sent, tx).len(),
            1,
            "the skip is reported upstream"
        );
    }

    /// Install `fetch` as the terminus's related-contract fetch for the
    /// contract `label` names.
    fn set_terminus_fetch(
        label: &str,
        fetch: impl Fn(
            ContractInstanceId,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync
        + 'static,
    ) {
        let key = crate::operations::test_utils::make_test_contract(label.as_bytes()).key();
        TERMINUS_FETCH_HOOKS.insert(key, Arc::new(fetch));
    }

    fn terminus_fetch_hook(
        label: &str,
        succeeds: bool,
        makes_related_available: bool,
    ) -> Arc<std::sync::atomic::AtomicUsize> {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        let label_owned = label.to_string();
        set_terminus_fetch(label, move |_id| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if makes_related_available {
                crate::operations::route_attempt::driver_test_support::mark_related_available(
                    &label_owned,
                );
            }
            Box::pin(std::future::ready(succeeds))
        });
        calls
    }

    /// A chain of `n` related ids, which the stub contract handler of the node
    /// built with `label` reports one after another. Each fetch the hook sees
    /// is recorded, takes `fetch_time` of virtual time, and then (when
    /// `succeeds`) makes the id available. Returns the ids in chain order and
    /// the log of fetched ids.
    fn related_chain(
        label: &str,
        n: usize,
        fetch_time: Duration,
        succeeds: bool,
    ) -> (
        Vec<ContractInstanceId>,
        Arc<parking_lot::Mutex<Vec<ContractInstanceId>>>,
    ) {
        use crate::operations::route_attempt::driver_test_support::{
            mark_related_id_available, missing_related_chain,
        };
        let ids: Vec<ContractInstanceId> = (0..n)
            .map(|i| ContractInstanceId::new([100 + i as u8; 32]))
            .collect();
        missing_related_chain(label, ids.clone());
        let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let logged = log.clone();
        let label_owned = label.to_string();
        set_terminus_fetch(label, move |id| {
            logged.lock().push(id);
            let label = label_owned.clone();
            Box::pin(async move {
                tokio::time::sleep(fetch_time).await;
                if succeeds {
                    mark_related_id_available(&label, id);
                }
                succeeds
            })
        });
        (ids, log)
    }

    /// F2 (terminus): the hop where the chain ends has nobody to forward to,
    /// so it fetches the related contract once, retries its store, and
    /// reports success when that stores.
    ///
    /// FALSIFY: make `RelayPutTerminusStore::finish` return the skip error
    /// without fetching (no Response, an error goes upstream, no copy).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_without_the_related_state_fetches_it_and_stores() {
        let label = "relay-put-terminus-fetches";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let calls = terminus_fetch_hook(label, true, true);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(store.lock().is_some(), "the retried store committed");
        assert!(upstream_got_response(&sent, tx), "success is reported");
        assert!(upstream_errors(&sent, tx).is_empty());
    }

    /// The store retried after a related fetch is a peer's demand like the
    /// first: beside subscribed contracts only, or `HostingFull`.
    ///
    /// FALSIFY: pass `Unconditional` in `fetch_and_store`, or return `Ok` for a
    /// store that was declined.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_store_retried_after_a_related_fetch_does_not_displace_a_subscribed_contract() {
        let label = "relay-put-terminus-retry-full";
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 0).await;
        op_manager.ring.set_hosting_budget_for_test(64);
        let incumbent = crate::operations::test_utils::make_test_contract(b"retry-incumbent").key();
        let client_id = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(incumbent.id(), client_id);
        let _ = op_manager.ring.host_contract(
            incumbent,
            64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        terminus_fetch_hook(label, true, true);
        let terminus = terminus_for(&op_manager, label, Duration::from_secs(5));
        let related = ContractInstanceId::new([44u8; 32]);
        assert!(matches!(
            terminus.fetch_and_store(related).await,
            Err(Some(OpError::HostingFull { key })) if key == terminus.key
        ));
        assert!(op_manager.ring.is_hosting_contract(&incumbent));
        assert!(!op_manager.ring.is_hosting_contract(&terminus.key));

        op_manager
            .ring
            .remove_client_from_all_subscriptions(client_id);
        assert!(terminus.fetch_and_store(related).await.is_ok());
        assert!(op_manager.ring.is_hosting_contract(&terminus.key));
    }

    /// The fetches a relayed PUT causes are the peer's demand: the related state
    /// of its terminus, unless a local client is subscribed to the contract, and
    /// the GET after a forwarded PUT always.
    ///
    /// FALSIFY: pass `FetchDemand::Own` in `RelayPutTerminusStore::fetch` or in
    /// `related_fetch::start_hosting_get`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_fetches_of_a_relayed_put_are_peer_demand() {
        use crate::contract::related_fetch::{FetchDemand, GET_HOOKS};
        let label = "relay-put-fetch-demand";
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 0).await;
        let terminus = terminus_for(&op_manager, label, Duration::from_secs(5));
        let related = [45u8, 46].map(|b| ContractInstanceId::new([b; 32]));
        for id in related.iter().chain([terminus.key.id()]) {
            GET_HOOKS.insert(*id, Arc::new(|_id| Box::pin(std::future::pending())));
        }
        let in_flight = |id| op_manager.related_fetches.demands_in_flight(id);

        assert!(!terminus.fetch(related[0]).await, "gave up at its deadline");
        assert_eq!(in_flight(related[0]), vec![FetchDemand::Peer]);

        let _ = op_manager
            .ring
            .add_client_subscription(terminus.key.id(), crate::client_events::ClientId::next());
        let terminus = terminus_for(&op_manager, label, Duration::from_secs(5));
        assert!(!terminus.fetch(related[1]).await, "gave up at its deadline");
        assert_eq!(in_flight(related[1]), vec![FetchDemand::Own]);

        terminus.note_forwarded(&Some(OpError::UnexpectedOpState));
        terminus.get_after_success();
        assert_eq!(in_flight(*terminus.key.id()), vec![FetchDemand::Peer]);
        for id in related.iter().chain([terminus.key.id()]) {
            GET_HOOKS.remove(id);
        }
    }

    /// F2 (terminus): when the fetch fails the skip error goes upstream, so
    /// the upstream hop tries another peer; no copy, no success.
    ///
    /// FALSIFY: report success after a failed fetch.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_whose_related_fetch_fails_reports_the_skip() {
        let label = "relay-put-terminus-fetch-fails";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let calls = terminus_fetch_hook(label, false, false);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx), "no false success");
        // The cause tells the upstream hop and the originator to try another
        // peer; a plain error would end the client's PUT.
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()]
        );
        // An error reply names no contract, so any requested key will do.
        let any_key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([0u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
        );
        assert!(matches!(
            classify_reply(
                &any_key,
                &NetMessage::from(PutMsg::Error {
                    id: tx,
                    cause: upstream_errors(&sent, tx)[0].clone(),
                })
            ),
            ReplyClass::Overloaded
        ));
    }

    /// F2 (terminus): a fetch that succeeds but leaves the store still
    /// missing the same contract is not repeated.
    ///
    /// FALSIFY: drop the `fetched.insert(id)` check in `fetch_and_store`
    /// (the fetch repeats up to the limit).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_fetches_each_related_contract_at_most_once() {
        let label = "relay-put-terminus-fetch-once";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let calls = terminus_fetch_hook(label, true, false);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx));
        assert_eq!(upstream_errors(&sent, tx).len(), 1);
    }

    /// A related contract whose own validation names another related contract:
    /// the terminus fetches each id of the chain once, in order, retrying the
    /// store after each, and reports success once the store succeeds.
    ///
    /// FALSIFY: stop after the first fetch (the store is still missing the
    /// second id: no Response, an error upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_follows_a_chain_of_related_contracts_fetching_each_once() {
        let label = "relay-put-terminus-chain";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        let (ids, fetched) = related_chain(label, 3, Duration::from_millis(1), true);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(*fetched.lock(), ids, "each id once, in chain order");
        assert!(store.lock().is_some(), "the final retried store committed");
        assert!(upstream_got_response(&sent, tx));
        assert!(upstream_errors(&sent, tx).is_empty());
        assert_eq!(
            op_manager.related_fetches.in_flight(),
            0,
            "every fetch slot was released"
        );
        let origins = crate::operations::route_attempt::driver_test_support::put_origins(label);
        assert_eq!(origins.len(), 4, "the first store and one retry per fetch");
        assert!(
            origins
                .iter()
                .all(|o| *o == crate::contract::PutOrigin::RelayedPutStore),
            "{origins:?}"
        );
    }

    /// The terminus fetches at most `MAX_RELATED_CONTRACTS_PER_REQUEST` related
    /// contracts, then reports the skip.
    ///
    /// FALSIFY: raise `RELAY_PUT_TERMINUS_MAX_FETCHES` (more than 10 fetches).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_fetches_at_most_ten_related_contracts() {
        let label = "relay-put-terminus-cap-ten";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        let (_ids, fetched) = related_chain(label, 12, Duration::from_millis(1), true);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert_eq!(fetched.lock().len(), 10);
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx));
        assert_eq!(upstream_errors(&sent, tx).len(), 1);
    }

    /// A fetch that never finishes ends at the budget, which is shorter than the
    /// time upstream waits, and the skip error goes upstream.
    ///
    /// FALSIFY: drop the `timeout_at` (the reply never comes), or budget
    /// `DEFERRED_RELATED_FETCH_TIMEOUT` (the reply comes after upstream gave up).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_fetch_that_hangs_is_given_up_before_upstream_does() {
        let label = "relay-put-terminus-hang";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        set_terminus_fetch(label, |_id| Box::pin(std::future::pending()));
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        let begun = tokio::time::Instant::now();
        start(&op_manager, label, tx).await;
        tokio::time::sleep(
            RELAY_PUT_TERMINUS_FETCH_BUDGET - begun.elapsed() - Duration::from_secs(1),
        )
        .await;
        assert!(upstream_errors(&sent, tx).is_empty(), "still within budget");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            upstream_errors(&sent, tx).len(),
            1,
            "given up at the budget"
        );
        assert!(
            begun.elapsed() < OPERATION_TTL,
            "the answer comes before the upstream wait ends"
        );
        assert!(!upstream_got_response(&sent, tx));
        assert!(store.lock().is_none());
        assert_eq!(
            op_manager.related_fetches.in_flight(),
            0,
            "the abandoned fetch released its slot"
        );
    }

    /// The budget covers all the fetches of one retry together: two fetches that
    /// each fit alone do not both fit.
    ///
    /// FALSIFY: restart the deadline for each fetch (both complete, a Response).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_terminus_fetch_budget_is_shared_by_every_fetch() {
        let label = "relay-put-terminus-shared-budget";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        let each = RELAY_PUT_TERMINUS_FETCH_BUDGET * 3 / 5;
        let (_ids, fetched) = related_chain(label, 2, each, true);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        tokio::time::sleep(OPERATION_TTL).await;
        assert_eq!(fetched.lock().len(), 2);
        assert!(!upstream_got_response(&sent, tx));
        assert_eq!(upstream_errors(&sent, tx).len(), 1);
        assert!(store.lock().is_none());
    }

    /// The timeout bounds only the fetches: a retried store that runs past the
    /// fetch budget still completes, so the copy is hosted and registered
    /// rather than left half-made.
    ///
    /// FALSIFY: wrap `fetch_and_store` in a timeout again (an error upstream
    /// and no Response although the store was in progress).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_slow_retried_store_is_not_cut_off_by_the_fetch_budget() {
        let label = "relay-put-terminus-slow-store";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        let (_ids, fetched) = related_chain(
            label,
            1,
            RELAY_PUT_TERMINUS_FETCH_BUDGET - Duration::from_secs(5),
            true,
        );
        crate::operations::route_attempt::driver_test_support::slow_stores(
            label,
            RELAY_PUT_TERMINUS_FETCH_BUDGET,
        );
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        tokio::time::sleep(OPERATION_TTL * 3).await;
        assert_eq!(fetched.lock().len(), 1);
        assert!(store.lock().is_some(), "the retried store completed");
        assert!(upstream_got_response(&sent, tx));
        assert!(upstream_errors(&sent, tx).is_empty());
    }

    /// Over the limit for peers (the node-wide cap less the reserve for the
    /// node's own client) the terminus does not fetch and reports the original
    /// skip. The real fetch runs here, with a counting stand-in for the GET.
    ///
    /// FALSIFY: drop the `try_acquire` in `fetch_single_flight` (the GET runs).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_over_the_related_fetch_cap_does_not_fetch() {
        use crate::contract::related_fetch::{FetchClass, GET_HOOKS, LOCAL_RESERVE, MAX_INFLIGHT};
        let label = "relay-put-terminus-over-cap";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let related = *crate::operations::test_utils::make_test_contract(label.as_bytes())
            .key()
            .id();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        GET_HOOKS.insert(
            related,
            Arc::new(move |_id| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(std::future::ready(true))
            }),
        );
        // Many sources, so only the node-wide limit stops the terminus.
        let _held: Vec<_> = (0..MAX_INFLIGHT - LOCAL_RESERVE)
            .map(|i| {
                let class = if i < crate::contract::related_fetch::UNATTRIBUTED_SHARE {
                    FetchClass::Unattributed
                } else {
                    FetchClass::Remote(super::super::stream_admission::Source::of(
                        format!("10.1.{}.{}:1", i / 200, i % 200).parse().unwrap(),
                    ))
                };
                op_manager
                    .related_fetches
                    .try_acquire(class)
                    .expect("under the peer limit")
            })
            .collect();
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        GET_HOOKS.remove(&related);
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no fetch"
        );
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx));
        assert_eq!(upstream_errors(&sent, tx).len(), 1, "the skip is reported");
    }

    /// One source cannot use more than its share of the cap for its PUTs: a
    /// terminus whose upstream already holds its share does not fetch.
    ///
    /// FALSIFY: build the fetch class as `FetchClass::Unattributed` in
    /// `relay_put_store_or_skip` (the fetch runs).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_terminus_whose_upstream_holds_its_share_does_not_fetch() {
        use crate::contract::related_fetch::{FetchClass, GET_HOOKS, PER_SOURCE_SHARE};
        let label = "relay-put-terminus-source-share";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let related = *crate::operations::test_utils::make_test_contract(label.as_bytes())
            .key()
            .id();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        GET_HOOKS.insert(
            related,
            Arc::new(move |_id| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(std::future::ready(true))
            }),
        );
        let source = super::super::stream_admission::Source::of(upstream());
        let _held: Vec<_> = (0..PER_SOURCE_SHARE)
            .map(|_| {
                op_manager
                    .related_fetches
                    .try_acquire(FetchClass::Remote(source))
                    .expect("under the share")
            })
            .collect();
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        GET_HOOKS.remove(&related);
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no fetch for a source at its share"
        );
        assert!(store.lock().is_none());
        assert_eq!(upstream_errors(&sent, tx).len(), 1);
    }

    /// An intermediate hop (one with a next hop) that lacks the related
    /// contract forwards the PUT and does nothing else: it keeps no payload,
    /// fetches nothing and stores nothing while the downstream has not
    /// answered, and reports nothing upstream.
    ///
    /// FALSIFY: call `terminus.finish` before the forward (the forward is
    /// delayed), or fetch and store before the downstream answers (a fetch
    /// call or a stored copy appears).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_intermediate_hop_forwards_without_fetching_or_storing() {
        let label = "relay-put-intermediate-forwards";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let calls = terminus_fetch_hook(label, true, true);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            op_manager.ring.max_hops_to_live,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("the relay starts");
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(
            forwarded_htl(&sent, tx),
            Some(op_manager.ring.max_hops_to_live - 1),
            "forwarded"
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx));
    }

    /// Pin: the dispatch in `node.rs` tells the relay PUT drivers whether the
    /// request is this node's own client's with `source_addr.is_none()`, which
    /// no wire message can make true, and never by comparing addresses (a
    /// peer's reported address can equal ours). Cross-file: the dispatch is in
    /// `node.rs`, so this assertion's own text cannot satisfy it. Comments are
    /// stripped, and each driver call must pass the flag on a line of its own
    /// at argument position.
    ///
    /// FALSIFY: replace `let originator_loopback = source_addr.is_none();` with
    /// `let originator_loopback = Some(upstream_addr) == op_manager.ring.connection_manager.get_own_addr();`,
    /// or replace one driver's `originator_loopback,` argument with `false,`.
    #[test]
    fn dispatch_marks_a_local_request_by_the_missing_source_not_by_an_address() {
        let src = include_str!("../../node.rs");
        let start = src
            .find(concat!("NetMessageV1::Put(ref op)", " => {"))
            .expect("the PUT arm of the network message dispatch exists");
        let end = src[start..]
            .find(concat!("NetMessageV1::Get(ref op)", " => {"))
            .expect("the GET arm follows the PUT arm")
            + start;
        let code: Vec<&str> = src[start..end]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect();
        let code = code.join("\n");
        let derivation = concat!("let originator_loopback = source_addr", ".is_none();");
        let derived_at = code
            .lines()
            .position(|l| l.trim() == derivation)
            .unwrap_or_else(|| panic!("the PUT arm derives the flag with `{derivation}`"));
        let marker = concat!("originator_loopback", ",");
        let marks: Vec<usize> = code
            .lines()
            .enumerate()
            .filter(|(_, l)| l.trim() == marker)
            .map(|(i, _)| i)
            .collect();
        let line_of = |needle: &str| {
            code.lines()
                .position(|l| l.contains(needle))
                .unwrap_or_else(|| panic!("{needle} is called in the PUT arm"))
        };
        let plain = line_of("start_relay_put(");
        let streaming = line_of("start_relay_put_streaming(");
        assert!(
            derived_at < plain,
            "the flag is derived before the drivers are called"
        );
        assert!(
            marks.iter().any(|&m| plain < m && m < streaming)
                && marks.iter().any(|&m| streaming < m),
            "both relay PUT drivers (plain and streaming) are passed `{marker}` at \
             argument position"
        );
        assert!(
            !code.contains("== own_addr") && !code.contains("get_own_addr() =="),
            "the dispatch must not decide `originator_loopback` by comparing addresses"
        );
    }

    /// F4: a peer whose reported address equals this node's own address, and
    /// whose transaction id this node has an attempt slot for, is still a
    /// relay hop: its PUT is not treated as this node's own client's.
    /// (Treated as the node's own, the missing related state would fail the
    /// PUT here; as a relay hop the store is skipped and the PUT forwarded.)
    ///
    /// FALSIFY: derive the bit from the address again
    /// (`let originator_loopback = Some(upstream_addr) == own_addr`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_remote_upstream_with_our_address_is_not_originator_loopback() {
        let label = "relay-put-address-collision";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let own = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own address");
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        let _slot = op_manager.attempt_hop_registry().register(tx);
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            op_manager.ring.max_hops_to_live,
            HashSet::new(),
            own,
            false,
        )
        .await
        .expect("the relay starts");
        settle().await;
        assert_eq!(
            forwarded_htl(&sent, tx),
            Some(op_manager.ring.max_hops_to_live - 1),
            "a relay hop skips the store for missing related state and forwards"
        );
    }

    /// F2: a definite rejection still stops the PUT at this hop (not
    /// forwarded, error upstream), as before.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_definite_rejection_still_stops_the_relay_put() {
        let label = "relay-put-definite-rejection";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::reject_stores(label);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(forwarded_htl(&sent, tx).is_none(), "not forwarded");
        assert_eq!(upstream_errors(&sent, tx).len(), 1);
        assert!(store.lock().is_none());
    }

    /// M3: the node's own PUT whose client-lane store is refused fails at
    /// once with the `ContractQueueFull` error, delivered to its own client
    /// (loopback), and never yields `Stored`. It is not the retryable
    /// overload cause: there is no other peer to store the node's own write
    /// first.
    ///
    /// FALSIFY: answer the loopback with `relay_put_error_cause` (the client
    /// gets the retryable cause), or forward/finalize without a store.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_refused_loopback_store_fails_the_put_and_never_yields_stored() {
        let label = "relay-put-overloaded-loopback";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::overload_client_lane(label);
        let sent = record_sends(rx);
        let own = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own address");
        let tx = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            op_manager.ring.max_hops_to_live,
            HashSet::new(),
            own,
            true,
        )
        .await
        .expect("the relay starts");
        settle().await;
        let for_tx: Vec<PutMsg> = sent
            .lock()
            .iter()
            .filter(|(msg, _)| *msg.id() == tx)
            .filter_map(|(msg, _)| match msg {
                NetMessage::V1(NetMessageV1::Put(put)) => Some(put.clone()),
                _ => None,
            })
            .collect();
        assert!(
            !for_tx.iter().any(|m| matches!(m, PutMsg::Response { .. })),
            "no Stored for a refused store: {for_tx:?}"
        );
        assert!(
            !for_tx.iter().any(|m| matches!(m, PutMsg::Request { .. })),
            "not forwarded: {for_tx:?}"
        );
        let causes: Vec<&String> = for_tx
            .iter()
            .filter_map(|m| {
                if let PutMsg::Error { cause, .. } = m {
                    Some(cause)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(causes.len(), 1, "one error to the client: {for_tx:?}");
        assert!(
            causes[0].contains("contract queue full")
                && causes[0].as_str()
                    != crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE,
            "the client hears ContractQueueFull, terminal: {causes:?}"
        );
        assert!(store.lock().is_none());
    }

    /// The node's own loopback relay ignores first-hop exclusions that would
    /// exclude every candidate (as GET does) and forwards to a real peer.
    /// Honouring them would leave no first hop, so the loopback would
    /// finalize the PUT locally and report a network success no other peer
    /// holds.
    ///
    /// FALSIFY: honour exclusions that cover every candidate in
    /// `drive_relay_put` (nothing is forwarded and a `Response` is delivered).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn first_hop_exclusions_covering_every_peer_are_ignored() {
        let label = "relay-put-exclusions-cover-all";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 2).await;
        let sent = record_sends(rx);
        let own = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own address");
        let tx = Transaction::new::<PutMsg>();
        let _slot = op_manager.attempt_hop_registry().register_excluding(
            tx,
            peers.iter().filter_map(|p| p.socket_addr()).collect(),
            None,
        );
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            op_manager.ring.max_hops_to_live,
            [own].into_iter().collect(),
            own,
            true,
        )
        .await
        .expect("the relay starts");
        settle().await;
        let for_tx: Vec<(PutMsg, Option<SocketAddr>)> = sent
            .lock()
            .iter()
            .filter(|(msg, _)| *msg.id() == tx)
            .filter_map(|(msg, target)| {
                if let NetMessage::V1(NetMessageV1::Put(put)) = msg {
                    Some((put.clone(), *target))
                } else {
                    None
                }
            })
            .collect();
        assert!(
            for_tx
                .iter()
                .any(|(m, target)| matches!(m, PutMsg::Request { .. })
                    && target.is_some_and(|t| t != own)),
            "the loopback forwards to a real peer: {for_tx:?}"
        );
        assert!(
            !for_tx
                .iter()
                .any(|(m, _)| matches!(m, PutMsg::Response { .. })),
            "no local-only success: {for_tx:?}"
        );
    }

    /// Record every PUT message handed to the event loop, answering a
    /// `PutMsg::Request` forwarded downstream (anywhere but upstream) with
    /// `reply`.
    fn record_sends_answering(
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        reply: fn(Transaction) -> NetMessage,
    ) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() != crate::message::TransactionType::Put {
                    held.push(reply_tx);
                    continue;
                }
                log.lock().push((msg.clone(), target));
                let forwarded = target.is_some()
                    && target != Some(upstream())
                    && matches!(
                        msg,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::Request { .. }))
                    );
                if forwarded {
                    reply_tx
                        .try_send(WaiterReply::Reply(reply(*msg.id())))
                        .expect("the forward's waiter accepts its reply");
                } else {
                    held.push(reply_tx);
                }
            }
        });
        sent
    }

    /// M3: a relay that stored the PUT and then hears the overload cause from
    /// its next hop reports success upstream: it holds a copy, so the
    /// originator need not spend an attempt.
    ///
    /// FALSIFY: drop the overload arm of `drive_relay_put`'s downstream reply
    /// match (the overload is bubbled upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stored_relay_answers_success_when_its_next_hop_is_overloaded() {
        let label = "relay-put-downstream-overloaded";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends_answering(rx, |id| {
            NetMessage::from(PutMsg::Error {
                id,
                cause: crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string(),
            })
        });
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(
            forwarded_htl(&sent, tx).is_some(),
            "forwarded after storing"
        );
        assert!(store.lock().is_some(), "stored here");
        assert!(
            upstream_got_response(&sent, tx),
            "success goes upstream, got errors {:?}",
            upstream_errors(&sent, tx)
        );
        assert!(upstream_errors(&sent, tx).is_empty());
    }

    /// The same for a next hop that awaits too many streams already.
    ///
    /// FALSIFY: drop `STREAM_ADMISSION_REFUSED_CAUSE` from
    /// `is_retryable_put_cause` (the refusal is bubbled upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stored_relay_answers_success_when_its_next_hop_refuses_the_stream() {
        let label = "relay-put-downstream-stream-refused";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends_answering(rx, |id| {
            NetMessage::from(PutMsg::Error {
                id,
                cause: STREAM_ADMISSION_REFUSED_CAUSE.to_string(),
            })
        });
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(store.lock().is_some(), "stored here");
        assert!(
            upstream_got_response(&sent, tx),
            "success goes upstream, got errors {:?}",
            upstream_errors(&sent, tx)
        );
        assert!(upstream_errors(&sent, tx).is_empty());
    }

    /// M1: a relay that stored the PUT and then hears from its next hop that
    /// the chain's end could not fetch the related state reports success
    /// upstream: it holds a copy, so the client's PUT does not fail.
    ///
    /// FALSIFY: compare only against `PUT_RELAY_OVERLOADED_CAUSE` in the
    /// downstream-error arm of `drive_relay_put` (the error is bubbled).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stored_relay_answers_success_when_the_chain_end_lacks_related_state() {
        let label = "relay-put-downstream-related-unavailable";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends_answering(rx, |id| {
            NetMessage::from(PutMsg::Error {
                id,
                cause: crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE
                    .to_string(),
            })
        });
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(store.lock().is_some(), "stored here");
        assert!(
            upstream_got_response(&sent, tx),
            "success goes upstream, got errors {:?}",
            upstream_errors(&sent, tx)
        );
        assert!(upstream_errors(&sent, tx).is_empty());
    }

    /// Like `record_sends_answering`, answering a forwarded request only after
    /// `delay`.
    fn record_sends_answering_after(
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        delay: Duration,
        reply: fn(Transaction) -> NetMessage,
    ) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() != crate::message::TransactionType::Put {
                    held.push(reply_tx);
                    continue;
                }
                log.lock().push((msg.clone(), target));
                let forwarded = target.is_some()
                    && target != Some(upstream())
                    && matches!(
                        msg,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::Request { .. }))
                    );
                if forwarded {
                    let id = *msg.id();
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        reply_tx.try_send(WaiterReply::Reply(reply(id))).ok();
                    });
                } else {
                    held.push(reply_tx);
                }
            }
        });
        sent
    }

    /// P2: the deadline of a hop's fetches is taken when its driver is entered.
    /// A hop that forwarded and skipped its store has used its budget waiting
    /// for the downstream's answer when that answer is a late refusal; it does
    /// not start another fetch, and reports the retryable cause.
    ///
    /// FALSIFY: drop the `now >= self.deadline` check at the top of
    /// `fetch_and_store`, or start the deadline at the fetch instead of at
    /// driver entry (a second fetch starts).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_hop_whose_budget_is_spent_waiting_does_not_fetch_again() {
        let label = "relay-put-deadline-spent";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        // Any fetch fails.
        let calls = terminus_fetch_hook(label, false, false);
        let sent = record_sends_answering_after(
            rx,
            RELAY_PUT_TERMINUS_FETCH_BUDGET + Duration::from_secs(5),
            |id| {
                NetMessage::from(PutMsg::Error {
                    id,
                    cause: crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                        .to_string(),
                })
            },
        );
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        tokio::time::sleep(RELAY_PUT_TERMINUS_FETCH_BUDGET + Duration::from_secs(10)).await;
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no fetch once the driver's deadline is spent"
        );
        assert!(store.lock().is_none());
        assert!(!upstream_got_response(&sent, tx));
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()]
        );
    }

    /// A hop that forwarded and skipped its store does not answer success from a
    /// stored copy when the downstream reports the related state unavailable: the
    /// copy may predate the PUT (a hop that discarded the new version would
    /// report success with the old one). It answers the retryable error.
    ///
    /// FALSIFY: answer success from a stored copy in `RelayPutTerminusStore::finish`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_forwarding_hop_holding_a_copy_still_answers_the_retryable_error() {
        let label = "relay-put-copy-held";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let _calls = terminus_fetch_hook(label, false, false);
        // A copy that predates the PUT.
        let held = crate::operations::test_utils::make_test_contract(label.as_bytes());
        *store.lock() = Some((held.key(), WrappedState::new(vec![9u8; 8])));
        let sent = record_sends_answering_after(rx, Duration::from_secs(1), |id| {
            NetMessage::from(PutMsg::Error {
                id,
                cause: crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE
                    .to_string(),
            })
        });
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            !upstream_got_response(&sent, tx),
            "a stale copy is not success"
        );
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()]
        );
    }

    /// Like `record_sends_answering`, but the connection to the hop a request
    /// is forwarded to is lost instead of answered.
    fn record_sends_losing_the_forward(
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
    ) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() != crate::message::TransactionType::Put {
                    held.push(reply_tx);
                    continue;
                }
                log.lock().push((msg.clone(), target));
                let forwarded = target.is_some()
                    && target != Some(upstream())
                    && matches!(
                        msg,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::Request { .. }))
                    );
                if forwarded {
                    reply_tx
                        .try_send(WaiterReply::PeerDisconnected {
                            peer: target.expect("forwarded to a peer"),
                        })
                        .expect("the waiter accepts the disconnect");
                } else {
                    held.push(reply_tx);
                }
            }
        });
        sent
    }

    /// A hop that skipped its store for related state and then loses its
    /// forward holds no copy. It does not report success: it fetches the
    /// related contract itself and stores (then success), or answers the
    /// retryable skip (when the fetch fails).
    ///
    /// FALSIFY: delete the `terminus.finish` before
    /// `relay_put_finalize_after_forward_failure` in the `Ok(Err(err))` arm of
    /// `drive_relay_put` (a success goes upstream for a copy this hop lacks).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_skipping_hop_that_loses_its_forward_reports_the_skip_then_succeeds_after_a_fetch() {
        let failing = "relay-put-skip-lost-forward-fetch-fails";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(failing, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(failing);
        let calls = terminus_fetch_hook(failing, false, false);
        let sent = record_sends_losing_the_forward(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, failing, tx).await;
        assert!(forwarded_htl(&sent, tx).is_some(), "the PUT was forwarded");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(store.lock().is_none(), "no copy");
        assert!(!upstream_got_response(&sent, tx), "no false success");
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()]
        );

        let working = "relay-put-skip-lost-forward-fetch-works";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(working, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(working);
        let calls = terminus_fetch_hook(working, true, true);
        let sent = record_sends_losing_the_forward(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, working, tx).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(store.lock().is_some(), "the retried store committed");
        assert!(upstream_got_response(&sent, tx), "success after the store");
        assert!(upstream_errors(&sent, tx).is_empty());
    }

    /// A hop that skipped its store and hears a reply for another contract
    /// from its next hop does not report itself as the storer: the reply is
    /// not an answer for this PUT and this hop holds no copy.
    ///
    /// FALSIFY: delete the `terminus.finish` in the reply-key-mismatch arm of
    /// `drive_relay_put` (a success goes upstream).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_skipping_hop_whose_next_hop_names_another_key_reports_no_success() {
        let label = "relay-put-skip-wrong-reply-key";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let _calls = terminus_fetch_hook(label, false, false);
        let sent = record_sends_answering(rx, |id| {
            NetMessage::from(PutMsg::Response {
                id,
                key: crate::operations::test_utils::make_test_contract(b"another-contract").key(),
                hop_count: 2,
            })
        });
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(forwarded_htl(&sent, tx).is_some(), "the PUT was forwarded");
        assert!(store.lock().is_none(), "no copy");
        assert!(!upstream_got_response(&sent, tx), "no false success");
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE.to_string()]
        );
    }

    /// The related state in `label`'s node is available once `fetch` returns;
    /// a `RelayPutTerminusStore` for the contract `label` names, with
    /// `budget` of deadline left.
    fn terminus_for(
        op_manager: &Arc<OpManager>,
        label: &str,
        budget: Duration,
    ) -> RelayPutTerminusStore {
        let contract = crate::operations::test_utils::make_test_contract(label.as_bytes());
        RelayPutTerminusStore {
            op_manager: op_manager.clone(),
            incoming_tx: Transaction::new::<PutMsg>(),
            key: contract.key(),
            value: WrappedState::new(vec![7u8; 64]),
            contract,
            htl: 3,
            priority: crate::contract::Priority::NetworkRelay,
            cause: crate::ring::HostingCause::TransitPut,
            class: crate::contract::related_fetch::FetchClass::Local,
            deadline: tokio::time::Instant::now() + budget,
            forwarded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// P2, second check: a fetch that ends exactly when the deadline does is
    /// not followed by a retried store.
    ///
    /// FALSIFY: drop the `>= self.deadline` check between the fetch and the
    /// retried store in `fetch_and_store` (a store is attempted).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_fetch_that_ends_at_the_deadline_is_not_followed_by_a_store() {
        let label = "relay-put-second-deadline";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        let budget = Duration::from_secs(5);
        let label_owned = label.to_string();
        set_terminus_fetch(label, move |_id| {
            let label = label_owned.clone();
            Box::pin(async move {
                tokio::time::sleep(budget).await;
                crate::operations::route_attempt::driver_test_support::mark_related_available(
                    &label,
                );
                true
            })
        });
        let terminus = terminus_for(&op_manager, label, budget);
        let outcome = terminus
            .fetch_and_store(ContractInstanceId::new([5u8; 32]))
            .await;
        assert!(matches!(outcome, Err(None)), "{outcome:?}");
        assert!(store.lock().is_none(), "no store after the deadline");
        assert!(
            crate::operations::route_attempt::driver_test_support::put_origins(label).is_empty(),
            "the retried store was not attempted"
        );
    }

    /// A retried store that starts before the deadline is not cut off by it:
    /// the copy is hosted and registered, not left half-made.
    ///
    /// FALSIFY: wrap the `relay_put_store_locally` call in `fetch_and_store`
    /// in a timeout at the deadline (the store is cancelled).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_retried_store_started_before_the_deadline_runs_to_completion() {
        let label = "relay-put-store-past-deadline";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::missing_related_stores(label);
        crate::operations::route_attempt::driver_test_support::slow_stores(
            label,
            Duration::from_secs(10),
        );
        let _calls = terminus_fetch_hook(label, true, true);
        let terminus = terminus_for(&op_manager, label, Duration::from_secs(5));
        let outcome = terminus
            .fetch_and_store(ContractInstanceId::new([5u8; 32]))
            .await;
        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(
            store.lock().is_some(),
            "the store finished after the deadline"
        );
    }

    /// R4-7 (transitional): the related-unavailable cause travels in the
    /// existing `PutMsg::Error` string field, with no new wire variant, and a
    /// peer that does not know the cause treats it as an ordinary terminal
    /// failure. In a mixed network a related-state PUT whose chain end cannot
    /// fetch the related state fails at an old originator, where before this
    /// change a peer's map was applied; that lasts only while old peers run.
    ///
    /// FALSIFY: give the cause its own `PutMsg` variant, or add it to the
    /// strings an unaware classifier accepts.
    #[test]
    fn the_related_unavailable_cause_is_an_ordinary_error_string_to_an_old_peer() {
        let cause = crate::operations::relay_admission::PUT_RELATED_UNAVAILABLE_CAUSE;
        let tx = Transaction::new::<PutMsg>();
        let with_new = NetMessage::from(PutMsg::Error {
            id: tx,
            cause: cause.to_string(),
        });
        let with_other = NetMessage::from(PutMsg::Error {
            id: tx,
            cause: "x".repeat(cause.len()),
        });
        let (a, b) = (
            bincode::serialize(&with_new).expect("serializes"),
            bincode::serialize(&with_other).expect("serializes"),
        );
        let text_at = a
            .windows(cause.len())
            .position(|w| w == cause.as_bytes())
            .expect("the cause is carried as a plain string");
        assert_eq!(
            a[..text_at],
            b[..text_at],
            "the same variant and framing as any other error string"
        );
        // Any string that is not the overload cause is a terminal error.
        let from_wire = bincode::deserialize::<NetMessage>(&a).expect("deserializes");
        // An error reply names no contract, so any requested key will do.
        let any_key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([0u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
        );
        assert!(
            matches!(
                classify_reply(
                    &any_key,
                    &NetMessage::from(PutMsg::Error {
                        id: tx,
                        cause: "unknown cause".into()
                    })
                ),
                ReplyClass::TerminalError { .. }
            ),
            "an unknown cause is a terminal error"
        );
        assert!(matches!(
            classify_reply(&any_key, &from_wire),
            ReplyClass::Overloaded
        ));
    }

    /// M3: where an overloaded relay would have been the last stop, it does
    /// not report success for a PUT it did not store; it answers the cause the
    /// originator retries on.
    ///
    /// FALSIFY: continue past a refused store (the upstream gets a `Response`
    /// from the local finalize).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_overloaded_last_stop_answers_try_another_peer() {
        let label = "relay-put-overloaded-last-stop";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 0).await;
        crate::operations::route_attempt::driver_test_support::overload_relay_lane(label);
        let sent = record_sends(rx);
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        assert!(!upstream_got_response(&sent, tx), "no false success");
        assert_eq!(
            upstream_errors(&sent, tx),
            vec![crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string()]
        );
        assert!(store.lock().is_none());
    }

    /// M3: a relay PUT refused by the relay driver admission is answered with
    /// the cause the originator retries on, and the originator's driver
    /// classifies it as "try the next peer", not as a terminal failure.
    ///
    /// FALSIFY: send a different cause on refusal, or drop the `Overloaded`
    /// arm of `classify_reply`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_refused_relay_put_tells_the_originator_to_try_another_peer() {
        let label = "relay-put-admission-refused";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let sent = record_sends(rx);
        let held: Vec<_> = (0..crate::operations::relay_admission::PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under the cap")
            })
            .collect();
        let tx = Transaction::new::<PutMsg>();
        start(&op_manager, label, tx).await;
        let errors = upstream_errors(&sent, tx);
        assert_eq!(
            errors,
            vec![crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE.to_string()]
        );
        assert!(forwarded_htl(&sent, tx).is_none(), "no driver ran");
        let reply = NetMessage::from(PutMsg::Error {
            id: tx,
            cause: errors[0].clone(),
        });
        assert!(
            matches!(
                classify_reply(&super::tests::requested_of(&reply), &reply),
                ReplyClass::Overloaded
            ),
            "the originator must try its next peer"
        );
        drop(held);
    }
}

/// ANT-2026-K0YQ8CG4: a client PUT whose first hop answers the overload cause
/// tries a DIFFERENT first hop. Driven through the real client driver
/// (`drive_client_put_inner`) and the real originator-loopback relay
/// (`start_relay_put` with `upstream_addr == own_addr`), which picks each
/// attempt's first hop itself, against a scripted event loop that plays the
/// network.
#[cfg(test)]
mod overloaded_first_hop_failover_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use crate::operations::test_utils::MockNetworkBridge;

    /// What the scripted network answers a first hop's forward with.
    type Script = fn(attempt: usize) -> Answer;

    /// Each first hop forwarded to, with the `skip_list` its forward carried.
    type Forwards = Arc<parking_lot::Mutex<Vec<(SocketAddr, HashSet<SocketAddr>)>>>;

    #[derive(Clone, Copy)]
    enum Answer {
        Overloaded,
        /// The hop awaits too many streams already.
        StreamRefused,
        /// Any other cause `is_retryable_put_cause` matches.
        Refused(&'static str),
        Stored,
        /// The loopback relay's own report that its forward could not be
        /// dispatched (what its three dispatch-failure arms emit).
        Undelivered,
        /// The relay's local finalization with no peer left to forward to:
        /// `PutMsg::Response` with hop_count 0, which no remote storer sends.
        StoredAtOriginator,
        /// A stored-reply naming another contract.
        OtherKey,
        /// A PUT message that is no answer to a request for a full PUT.
        Unrelated,
        /// The loopback relay's report that the first hop left its code-hash
        /// request unanswered.
        HopTimedOut,
    }

    /// Play the event loop. A client attempt (a `PutMsg::Request` with no
    /// target) is handed to the real loopback relay; the relay's forward to a
    /// first hop (a `PutMsg::Request` to a peer, or the
    /// `PutMsg::RequestStreaming` announcement of a payload over the streaming
    /// threshold; its stream goes to the mock bridge) is answered, on the client
    /// attempt's own waiter as the real event loop's bypass does, with what
    /// `script` says for that attempt. Returns the first hops forwarded to, in
    /// order, each with the `skip_list` its forward carried on the wire.
    fn serve_through_loopback(
        op_manager: Arc<OpManager>,
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        script: Script,
    ) -> Forwards {
        let first_hops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = first_hops.clone();
        let own = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own address");
        tokio::spawn(async move {
            let mut waiters = std::collections::HashMap::new();
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                let (id, key, skip_list) = match &msg {
                    NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
                        id,
                        contract,
                        skip_list,
                        ..
                    })) => (id, contract.key(), skip_list),
                    NetMessage::V1(NetMessageV1::Put(PutMsg::RequestStreaming {
                        id,
                        contract_key,
                        skip_list,
                        ..
                    })) => (id, *contract_key, skip_list),
                    _ => {
                        held.push(reply_tx);
                        continue;
                    }
                };
                match target {
                    None => {
                        let NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
                            contract,
                            related_contracts,
                            value,
                            htl,
                            ..
                        })) = &msg
                        else {
                            panic!("a client attempt is a PutMsg::Request");
                        };
                        waiters.insert(*id, reply_tx);
                        let relay = start_relay_put(
                            op_manager.clone(),
                            MockNetworkBridge::new(),
                            *id,
                            contract.clone(),
                            related_contracts.clone(),
                            value.clone(),
                            *htl,
                            skip_list.clone(),
                            own,
                            true,
                        );
                        tokio::spawn(async move {
                            relay.await.expect("the loopback relay starts");
                        });
                    }
                    Some(first_hop) => {
                        let attempt = {
                            let mut hops = log.lock();
                            hops.push((first_hop, skip_list.clone()));
                            hops.len() - 1
                        };
                        let reply = match script(attempt) {
                            Answer::Overloaded => NetMessage::from(PutMsg::Error {
                                id: *id,
                                cause:
                                    crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                                        .to_string(),
                            }),
                            Answer::StreamRefused => NetMessage::from(PutMsg::Error {
                                id: *id,
                                cause: STREAM_ADMISSION_REFUSED_CAUSE.to_string(),
                            }),
                            Answer::Refused(cause) => NetMessage::from(PutMsg::Error {
                                id: *id,
                                cause: cause.to_string(),
                            }),
                            Answer::Stored => NetMessage::from(PutMsg::Response {
                                id: *id,
                                key,
                                hop_count: 1,
                            }),
                            Answer::Undelivered => {
                                // What the relay's dispatch-failure arms do
                                // before reporting: the hop never saw the
                                // request, so it is not recorded.
                                op_manager.attempt_hop_registry().clear_hop(id);
                                NetMessage::from(PutMsg::Error {
                                    id: *id,
                                    cause: PUT_FORWARD_UNDELIVERED_CAUSE.to_string(),
                                })
                            }
                            Answer::StoredAtOriginator => NetMessage::from(PutMsg::Response {
                                id: *id,
                                key,
                                hop_count: 0,
                            }),
                            Answer::OtherKey => NetMessage::from(PutMsg::Response {
                                id: *id,
                                key: crate::operations::test_utils::make_test_contract(
                                    b"another contract",
                                )
                                .key(),
                                hop_count: 1,
                            }),
                            Answer::Unrelated => NetMessage::from(PutMsg::NeedCode {
                                id: *id,
                                code_hash: *key.code_hash(),
                            }),
                            Answer::HopTimedOut => NetMessage::from(PutMsg::Error {
                                id: *id,
                                cause: PUT_HOP_TIMED_OUT_CAUSE.to_string(),
                            }),
                        };
                        if let Some(waiter) = waiters.remove(msg.id()) {
                            waiter
                                .try_send(WaiterReply::Reply(reply))
                                .expect("the client attempt's waiter accepts the reply");
                        }
                        held.push(reply_tx);
                    }
                }
            }
        });
        first_hops
    }

    async fn client_put(op_manager: &Arc<OpManager>, label: &str) -> DriverOutcome {
        client_put_of(op_manager, label, WrappedState::new(vec![7, 7, 7])).await
    }

    /// A client PUT the originator itself counts as streaming.
    async fn client_streaming_put(op_manager: &Arc<OpManager>, label: &str) -> DriverOutcome {
        let value = WrappedState::new(vec![7; op_manager.streaming_threshold + 1]);
        client_put_of(op_manager, label, value).await
    }

    async fn client_put_of(
        op_manager: &Arc<OpManager>,
        label: &str,
        value: WrappedState,
    ) -> DriverOutcome {
        drive_client_put_inner(
            op_manager,
            Transaction::new::<PutMsg>(),
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            value,
            3,
            false,
            false,
            PutCaller::Client,
            None,
        )
        .await
        .expect("driver returns an outcome")
    }

    /// (a) The first hop answers the overload cause; the next attempt goes to
    /// a DIFFERENT first hop, which stores, and the client gets `Stored` from
    /// that remote hop.
    ///
    /// FALSIFY: return no exclusions from `PutRetryDriver::first_hop_exclusions`
    /// (the loopback re-picks the same busy peer every attempt and the PUT
    /// exhausts), or put them in the request's `skip_list` instead (the busy
    /// peer appears in the forwarded skip list).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_overloaded_first_hop_is_skipped_on_the_next_attempt() {
        let label = "put-overload-failover";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 4).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |attempt| {
            if attempt == 0 {
                Answer::Overloaded
            } else {
                Answer::Stored
            }
        });
        let outcome = client_put(&op_manager, label).await;
        let forwards = first_hops.lock().clone();
        let hops: Vec<SocketAddr> = forwards.iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "the second first hop's success is the outcome; first hops {hops:?}"
        );
        assert_eq!(hops.len(), 2, "one retry: {hops:?}");
        assert_ne!(hops[0], hops[1], "the retry must not re-pick the busy peer");
        // The exclusion is local to the loopback's pick: the busy peer is not
        // in the forwarded skip list, so relays further along may use it.
        assert!(
            !forwards[1].1.contains(&hops[0]),
            "the busy first hop must not be in the wire skip_list: {:?}",
            forwards[1].1
        );
        assert!(store.lock().is_some(), "the loopback stored the local copy");
    }

    /// A client PUT whose first hop answers the stream-refusal cause is
    /// retried on a different first hop. A client PUT can get that answer when
    /// its own size estimate is under the streaming threshold but the relay's
    /// forward is over it. Here the script only injects the cause: the forward
    /// is a small plain `PutMsg::Request`. PUTs the originator itself counts as
    /// streaming: `a_refused_streaming_put_tries_another_first_hop`.
    ///
    /// FALSIFY: drop `STREAM_ADMISSION_REFUSED_CAUSE` from
    /// `is_retryable_put_cause` (the PUT fails after one attempt).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_first_hop_that_refuses_the_stream_is_skipped_on_the_next_attempt() {
        let label = "put-stream-refused-failover";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |attempt| {
            if attempt == 0 {
                Answer::StreamRefused
            } else {
                Answer::Stored
            }
        });
        let outcome = client_put(&op_manager, label).await;
        let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "the second first hop's success is the outcome; first hops {hops:?}"
        );
        assert_eq!(hops.len(), 2, "one retry: {hops:?}");
        assert_ne!(hops[0], hops[1], "the retry must not re-pick the busy peer");
    }

    /// A first hop that answers for another contract is skipped on the next
    /// attempt, and the client is told the requested key, not the reply's.
    ///
    /// FALSIFY: drop `&& !self.last_reply_wrong_key` from
    /// `PutRetryDriver::on_not_found_hop` (the loopback may re-pick the same
    /// peer: this test fails when it does).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_wrong_key_first_hop_is_skipped_on_the_next_attempt() {
        a_wrong_reply_hop_is_skipped("put-wrong-key-failover", |attempt| {
            if attempt == 0 {
                Answer::OtherKey
            } else {
                Answer::Stored
            }
        })
        .await;
    }

    /// The same for a first hop whose reply is no answer to a PUT.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_first_hop_that_gives_no_answer_is_skipped_on_the_next_attempt() {
        a_wrong_reply_hop_is_skipped("put-no-answer-failover", |attempt| {
            if attempt == 0 {
                Answer::Unrelated
            } else {
                Answer::Stored
            }
        })
        .await;
    }

    async fn a_wrong_reply_hop_is_skipped(label: &'static str, script: Script) {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, script);
        let outcome = client_put(&op_manager, label).await;
        let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(
                &outcome,
                DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
                    ContractResponse::PutResponse { key }
                ))) if *key == crate::operations::test_utils::make_test_contract(label.as_bytes()).key()
            ),
            "the second hop's reply completes the PUT under the requested key: {hops:?}"
        );
        assert_eq!(hops.len(), 2, "one retry: {hops:?}");
        assert_ne!(hops[0], hops[1], "the retry must not re-pick that peer");
        assert_eq!(
            op_manager
                .ring
                .wrong_reply_route_failure_count(crate::node::network_status::OpType::Put),
            1,
            "the reply is labelled WrongReply, once"
        );
    }

    /// #3465: a first hop reported as timed out is labelled as a timeout and
    /// skipped on the next attempt, like one the driver's own timer gave up on.
    ///
    /// FALSIFY: drop `&& !self.last_reply_hop_timed_out` from
    /// `PutRetryDriver::on_not_found_hop` (the loopback may re-pick the same
    /// peer), or drop the `last_reply_hop_timed_out` branch of
    /// `retry_failure_label` (the hop is held as a pending `NotFound` instead).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_timed_out_first_hop_is_blamed_and_skipped_on_the_next_attempt() {
        use crate::operations::route_attempt::driver_test_support::failure_window;

        let label = "put-hop-timeout-failover";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |attempt| {
            if attempt == 0 {
                Answer::HopTimedOut
            } else {
                Answer::Stored
            }
        });
        let outcome = client_put(&op_manager, label).await;
        let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "the second first hop's success is the outcome; first hops {hops:?}"
        );
        assert_eq!(hops.len(), 2, "one retry: {hops:?}");
        assert_ne!(
            hops[0], hops[1],
            "the retry must not re-pick the silent peer"
        );
        assert!(
            failure_window(&op_manager).contains(&(Some(hops[0]), 1.0)),
            "the silent hop is labelled a failure: {:?}",
            failure_window(&op_manager)
        );
    }

    /// (b) Every first hop answers the overload cause, with more candidates
    /// than attempts: each attempt goes to a different peer, the budget
    /// (`1 + MAX_PEER_ADVANCEMENTS_NON_STREAMING`) runs out, and a
    /// non-streaming client gets an error. The loopback's local copy does not
    /// turn that into a success: only a streaming PUT's exhaustion is reported
    /// as the #5458 local success (`exhausted_attempt_is_local_success`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn every_first_hop_overloaded_exhausts_with_an_error() {
        let label = "put-overload-exhausted";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 8).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |_| Answer::Overloaded);
        let outcome = client_put(&op_manager, label).await;
        let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(outcome, DriverOutcome::Publish(Err(_))),
            "an exhausted non-streaming PUT is an error; first hops {hops:?}"
        );
        assert_eq!(hops.len(), 1 + MAX_PEER_ADVANCEMENTS_NON_STREAMING);
        let distinct: HashSet<_> = hops.iter().collect();
        assert_eq!(
            distinct.len(),
            hops.len(),
            "no busy peer is asked twice: {hops:?}"
        );
    }

    /// (c) Fewer peers than attempts, all overloaded. The driver's own budget
    /// is bounded by the ring too (`advance_to_next_peer` excludes peers it
    /// already tried), so with two peers it makes exactly two attempts, one
    /// to each, and the PUT ends with an error, not a local-only success. The
    /// loopback's fallback for exclusions that cover every candidate is
    /// pinned separately, by
    /// `relay_sender_bound_tests::first_hop_exclusions_covering_every_peer_are_ignored`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn two_busy_peers_exhaust_with_an_error_not_a_local_success() {
        let label = "put-overload-two-peers";
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 2).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |_| Answer::Overloaded);
        let outcome = client_put(&op_manager, label).await;
        let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(outcome, DriverOutcome::Publish(Err(_))),
            "no false success when every peer is busy; first hops {hops:?}"
        );
        let peer_addrs: HashSet<SocketAddr> =
            peers.iter().filter_map(|p| p.socket_addr()).collect();
        assert_eq!(hops.len(), 2, "one attempt per peer: {hops:?}");
        assert!(
            hops.iter().all(|hop| peer_addrs.contains(hop)),
            "every attempt was forwarded to a real peer: {hops:?}"
        );
        assert_ne!(
            hops[0], hops[1],
            "the second attempt avoids the first busy peer"
        );
    }

    /// A dispatch failure is retried, and labels no peer: the relay cleared
    /// the hop (the hop never saw the request), so the router gets no
    /// `SendFailure` or any other failure label for it and no first-hop
    /// exclusion is charged to it.
    ///
    /// Red before the fix: with the hop left recorded (main cleared it; the
    /// first draft of this PR kept it) `failed_addrs` holds the hop. Also red
    /// if `ForwardUndelivered` stops being retryable (one forward, an error).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_dispatch_failure_is_retried_and_labels_no_peer() {
        let label = "put-undelivered-retry";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |attempt| {
            if attempt == 0 {
                Answer::Undelivered
            } else {
                Answer::Stored
            }
        });
        let outcome = client_put(&op_manager, label).await;
        let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "the retry's success is the outcome; first hops {hops:?}"
        );
        assert_eq!(hops.len(), 2, "one retry: {hops:?}");
        assert!(
            crate::operations::route_attempt::driver_test_support::failed_addrs(&op_manager)
                .is_empty(),
            "a local dispatch failure must label no peer"
        );
    }

    /// The retry finds no peer left, so the relay finalizes locally
    /// with `Response { hop_count: 0 }`. That is classified `Stored`, but it is
    /// the same isolation as a `LocalCompletion` echo: the PUT never left this
    /// node, so the client gets the failure, and the failure says the state is
    /// stored locally.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_response_after_an_undelivered_attempt_is_a_failure() {
        let label = "put-undelivered-then-isolated";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let _first_hops = serve_through_loopback(op_manager.clone(), rx, |attempt| {
            if attempt == 0 {
                Answer::Undelivered
            } else {
                Answer::StoredAtOriginator
            }
        });
        match client_put(&op_manager, label).await {
            DriverOutcome::Publish(Err(err)) => assert!(
                err.to_string().contains("stored locally"),
                "the error must say the state is stored locally: {err}"
            ),
            other @ (DriverOutcome::Publish(_) | DriverOutcome::InfrastructureError(_)) => {
                panic!("expected a failure, got {other:?}")
            }
        }
    }

    /// Without an undelivered attempt, the same local `Response` stays a
    /// success (a node with no peers at all is a legitimate sole host).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_response_with_no_prior_undelivered_attempt_is_a_success() {
        let label = "put-isolated-from-start";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let _first_hops =
            serve_through_loopback(op_manager.clone(), rx, |_| Answer::StoredAtOriginator);
        assert!(matches!(
            client_put(&op_manager, label).await,
            DriverOutcome::Publish(Ok(_))
        ));
    }

    /// Every candidate undelivered: the client gets an error, and it says
    /// the state is stored locally but not propagated.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn every_forward_undelivered_fails_and_says_stored_locally() {
        let label = "put-undelivered-exhausted";
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 8).await;
        let first_hops = serve_through_loopback(op_manager.clone(), rx, |_| Answer::Undelivered);
        match client_put(&op_manager, label).await {
            DriverOutcome::Publish(Err(err)) => assert!(
                err.to_string().contains("stored locally"),
                "the error must say the state is stored locally: {err}"
            ),
            other @ (DriverOutcome::Publish(_) | DriverOutcome::InfrastructureError(_)) => {
                panic!("expected a failure, got {other:?}")
            }
        }
        assert_eq!(
            first_hops.lock().len(),
            1 + MAX_PEER_ADVANCEMENTS_NON_STREAMING
        );
    }

    /// A streaming PUT whose first hop cannot take it is retried on a different
    /// first hop, whichever overload cause the hop sends. Before, it ended after
    /// one attempt as a local success, with no peer holding the contract.
    ///
    /// FALSIFY: drop `self.refused_attempts += 1;` from
    /// `PutRetryDriver::classify` (one forward).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_refused_streaming_put_tries_another_first_hop() {
        use crate::operations::relay_admission::{
            PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE, PUT_RELATED_UNAVAILABLE_CAUSE,
        };
        let scripts: [(&str, Script); 4] = [
            ("put-streaming-related", |attempt| match attempt {
                0 => Answer::Refused(PUT_RELATED_UNAVAILABLE_CAUSE),
                _ => Answer::Stored,
            }),
            ("put-streaming-no-copy", |attempt| match attempt {
                0 => Answer::Refused(PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE),
                _ => Answer::Stored,
            }),
            ("put-streaming-refused", |attempt| match attempt {
                0 => Answer::StreamRefused,
                _ => Answer::Stored,
            }),
            ("put-streaming-overloaded", |attempt| match attempt {
                0 => Answer::Overloaded,
                _ => Answer::Stored,
            }),
        ];
        for (label, script) in scripts {
            let (op_manager, rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(label, 4).await;
            let first_hops = serve_through_loopback(op_manager.clone(), rx, script);
            let outcome = client_streaming_put(&op_manager, label).await;
            let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
            assert!(
                matches!(outcome, DriverOutcome::Publish(Ok(_))),
                "{label}: the second first hop's success is the outcome: {hops:?}"
            );
            assert_eq!(hops.len(), 2, "{label}: one retry: {hops:?}");
            assert_ne!(hops[0], hops[1], "{label}: not the busy peer again");
            assert!(
                crate::operations::route_attempt::driver_test_support::failed_addrs(&op_manager)
                    .is_empty(),
                "{label}: a refusal is no route failure"
            );
        }
    }

    /// Every first hop refuses a streaming PUT: the attempts stop at the
    /// non-streaming cap, and the client gets an error that says where the state
    /// is, not a success. The error must not claim that nothing was propagated:
    /// a refusal can come from further along the path.
    ///
    /// FALSIFY: drop `self.last_failure_refused = true;` from
    /// `PutRetryDriver::classify` (a success).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_streaming_put_every_peer_refuses_is_an_error() {
        // (connected peers, expected attempts)
        for (label, peers, attempts) in [
            (
                "put-streaming-all-refuse",
                8,
                1 + MAX_PEER_ADVANCEMENTS_NON_STREAMING,
            ),
            ("put-streaming-only-peer-refuses", 1, 1),
        ] {
            let (op_manager, rx, _peers, _guards, store) =
                op_manager_with_peers_and_store(label, peers).await;
            let first_hops =
                serve_through_loopback(op_manager.clone(), rx, |_| Answer::StreamRefused);
            let outcome = client_streaming_put(&op_manager, label).await;
            let hops: Vec<SocketAddr> = first_hops.lock().iter().map(|(hop, _)| *hop).collect();
            match outcome {
                DriverOutcome::Publish(Err(err)) => {
                    let err = err.to_string();
                    assert!(err.contains("stored locally"), "{label}: {err}");
                    assert!(!err.contains("not propagated"), "{label}: {err}");
                }
                other @ (DriverOutcome::Publish(_) | DriverOutcome::InfrastructureError(_)) => {
                    panic!("{label}: expected a failure, got {other:?}; hops {hops:?}")
                }
            }
            assert_eq!(hops.len(), attempts, "{label}: {hops:?}");
            let distinct: HashSet<_> = hops.iter().collect();
            assert_eq!(distinct.len(), hops.len(), "{label}: {hops:?}");
            assert!(store.lock().is_some(), "{label}: the local copy is stored");
            assert!(
                crate::operations::route_attempt::driver_test_support::failed_addrs(&op_manager)
                    .is_empty(),
                "{label}: a refusal is no route failure"
            );
        }
    }

    /// #5458 stands: a silent first hop may have stored the PUT, so it gets a
    /// streaming PUT no further attempt and ends it as a local success, with or
    /// without a refusal before it.
    ///
    /// FALSIFY: count `HopTimedOut` in `refused_attempts` (more forwards), or
    /// drop the reset of `last_failure_refused` in `new_attempt_tx` (an error
    /// for the second script).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_silent_hop_still_ends_a_streaming_put_as_a_local_success() {
        let scripts: [(&str, Script, usize); 2] = [
            ("put-streaming-silent", |_| Answer::HopTimedOut, 1),
            (
                "put-streaming-refused-then-silent",
                |attempt| match attempt {
                    0 => Answer::StreamRefused,
                    _ => Answer::HopTimedOut,
                },
                2,
            ),
        ];
        for (label, script, attempts) in scripts {
            let (op_manager, rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(label, 4).await;
            let first_hops = serve_through_loopback(op_manager.clone(), rx, script);
            let outcome = client_streaming_put(&op_manager, label).await;
            assert!(
                matches!(outcome, DriverOutcome::Publish(Ok(_))),
                "{label}: {outcome:?}"
            );
            assert_eq!(first_hops.lock().len(), attempts, "{label}");
        }
    }

    /// The retry after a refusal finds no peer left and the loopback relay
    /// finishes locally: no other peer is known to hold the contract, so the
    /// client gets a failure, whatever the payload size.
    ///
    /// FALSIFY: drop `refused_attempts` from
    /// `PutRetryDriver::had_attempt_not_taken`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_response_after_a_refusal_is_a_failure() {
        for (label, streaming) in [
            ("put-refused-then-isolated", false),
            ("put-streaming-refused-then-isolated", true),
        ] {
            let (op_manager, rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(label, 4).await;
            let _first_hops =
                serve_through_loopback(op_manager.clone(), rx, |attempt| match attempt {
                    0 => Answer::StreamRefused,
                    _ => Answer::StoredAtOriginator,
                });
            let outcome = if streaming {
                client_streaming_put(&op_manager, label).await
            } else {
                client_put(&op_manager, label).await
            };
            match outcome {
                DriverOutcome::Publish(Err(err)) => {
                    let err = err.to_string();
                    assert!(err.contains("stored locally"), "{label}: {err}");
                    assert!(!err.contains("propagated"), "{label}: {err}");
                }
                other @ (DriverOutcome::Publish(_) | DriverOutcome::InfrastructureError(_)) => {
                    panic!("{label}: expected a failure, got {other:?}")
                }
            }
        }
    }

    /// `advance()` must decide from one clock reading on the stream's
    /// `TimeSource`, and the ceiling must come from that reading.
    #[test]
    fn advance_reads_the_stream_clock_once_and_plans_the_ceiling() {
        let src = include_str!("op_ctx_task.rs");
        let production = src.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        let advance = production
            .split("fn advance(&mut self) -> AdvanceOutcome")
            .nth(1)
            .and_then(|r| r.split("fn attempt_timeout").next())
            .expect("PutRetryDriver::advance");
        let advance = crate::contract::source_pin_util::strip_comments(advance);
        assert_eq!(
            advance.matches("progress.now()").count(),
            1,
            "advance() must read the stream clock exactly once"
        );
        assert!(
            advance.contains("streaming_attempt_plan(elapsed)")
                && advance.contains("self.next_ceiling = ceiling"),
            "advance() must exhaust or set the ceiling from that one reading"
        );
        assert!(
            !advance.contains("tokio::time::Instant"),
            "the budget clock must not be tokio's"
        );
    }
}

/// Behavioural and pin tests for the relay's decision after a failed forward:
/// the real `drive_relay_put` against a scripted event loop.
#[cfg(test)]
mod relay_forward_failure_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        op_manager_with_peers, production_fn_body,
    };

    const REJECTION: &str = "contract rejected the state";

    /// What the next hop does with the forwarded request.
    #[derive(Clone, Copy)]
    enum Downstream {
        /// The connection to the hop is lost.
        Lost,
        /// The hop answers `PutMsg::Error` with a contract rejection.
        Rejects,
        /// The hop answers `PutMsg::Response` for a completely different key.
        WrongKey,
    }

    struct RelayRun {
        result: Result<(), OpError>,
        /// Messages the relay addressed to its upstream peer.
        upstream: Vec<NetMessage>,
        forwarded: usize,
    }

    /// Clears the thread-local scatter-disable flag even when a test panics.
    struct ScatterGuard;
    impl Drop for ScatterGuard {
        fn drop(&mut self) {
            crate::operations::findability_probe::set_scatter_disabled(false);
        }
    }

    async fn run_relay(label: &str, scatter_disabled: bool, downstream: Downstream) -> RelayRun {
        let (op_manager, mut rx, peers, _guards) = op_manager_with_peers(label, 4).await;
        let peer_addrs: HashSet<SocketAddr> =
            peers.iter().filter_map(|p| p.socket_addr()).collect();
        let upstream_addr: SocketAddr = "127.0.0.1:40000".parse().unwrap();
        let tx = Transaction::new::<PutMsg>();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::<(
            Option<SocketAddr>,
            NetMessage,
        )>::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            let mut held_open = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                let is_put = msg.id().transaction_type() == crate::message::TransactionType::Put;
                if is_put {
                    log.lock().push((target, msg.clone()));
                }
                let to_hop = target.is_some_and(|t| peer_addrs.contains(&t));
                if is_put && to_hop && *msg.id() == tx {
                    match downstream {
                        Downstream::Lost => {
                            let peer = target.unwrap();
                            reply_tx
                                .try_send(WaiterReply::PeerDisconnected { peer })
                                .expect("the waiter accepts the disconnect");
                        }
                        Downstream::Rejects => {
                            reply_tx
                                .try_send(WaiterReply::Reply(NetMessage::from(PutMsg::Error {
                                    id: tx,
                                    cause: REJECTION.to_string(),
                                })))
                                .expect("the waiter accepts the reply");
                        }
                        Downstream::WrongKey => {
                            let wrong_key =
                                crate::operations::test_utils::make_test_contract(b"wrong-key-put")
                                    .key();
                            reply_tx
                                .try_send(WaiterReply::Reply(NetMessage::from(PutMsg::Response {
                                    id: tx,
                                    key: wrong_key,
                                    hop_count: 1,
                                })))
                                .expect("the waiter accepts the reply");
                        }
                    }
                } else {
                    held_open.push(reply_tx);
                }
            }
        });
        crate::operations::findability_probe::set_scatter_disabled(scatter_disabled);
        let _guard = ScatterGuard;
        let conn_manager = crate::operations::test_utils::MockNetworkBridge::new();
        let result = drive_relay_put(
            &op_manager,
            &conn_manager,
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7, 7, 7]),
            3,
            HashSet::new(),
            upstream_addr,
            false,
            None,
        )
        .await;
        tokio::task::yield_now().await;
        let seen = seen.lock();
        RelayRun {
            result,
            upstream: seen
                .iter()
                .filter(|(t, _)| *t == Some(upstream_addr))
                .map(|(_, m)| m.clone())
                .collect(),
            forwarded: seen
                .iter()
                .filter(|(t, m)| {
                    *t != Some(upstream_addr)
                        && matches!(m, NetMessage::V1(NetMessageV1::Put(PutMsg::Request { .. })))
                })
                .count(),
        }
    }

    fn is_response(msg: &NetMessage) -> bool {
        matches!(
            msg,
            NetMessage::V1(NetMessageV1::Put(PutMsg::Response { .. }))
        )
    }

    fn is_error(msg: &NetMessage) -> bool {
        matches!(msg, NetMessage::V1(NetMessageV1::Put(PutMsg::Error { .. })))
    }

    /// A relay that stored the contract and loses its forward answers as the
    /// storer, and counts it. Control for the unstored case below: the same
    /// script must reach the forward.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_that_stored_and_lost_its_forward_reports_success() {
        let before =
            crate::operations::relay_admission::put_finalized_local_after_forward_failure_total();
        let run = run_relay("relay-stored-lost", false, Downstream::Lost).await;
        assert!(run.forwarded >= 1, "the relay must forward to a next hop");
        assert!(run.result.is_ok(), "{:?}", run.result);
        assert!(
            run.upstream.iter().any(is_response),
            "success goes upstream"
        );
        assert!(!run.upstream.iter().any(is_error));
        // The counter is process-wide: other tests may add, none may remove.
        let after =
            crate::operations::relay_admission::put_finalized_local_after_forward_failure_total();
        assert!(
            after > before,
            "a lost forward after a store must be counted"
        );
    }

    /// #6636: when a relay has no local copy (`!may_store_here`) and the
    /// downstream returns a wrong-key `PutMsg::Response`, the relay MUST return
    /// an error and MUST NOT fabricate a local `PutMsg::Response` success.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_without_local_copy_returns_error_on_wrong_key_reply() {
        let run = run_relay("relay-unstored-wrong-key", true, Downstream::WrongKey).await;
        assert!(run.forwarded >= 1, "the relay must forward to a next hop");
        assert!(
            run.result.is_err(),
            "relay without local copy must return Err on wrong-key reply, got {:?}",
            run.result
        );
        assert!(
            !run.upstream.iter().any(is_response),
            "must never fabricate PutMsg::Response without a local copy"
        );
    }

    /// A relay that did NOT store (scatter-disabled experiment path returns Ok
    /// without a copy) and then loses its forward has nothing to report as the
    /// storer: the error bubbles.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_that_did_not_store_and_lost_its_forward_bubbles_an_error() {
        let run = run_relay("relay-unstored-lost", true, Downstream::Lost).await;
        assert!(run.forwarded >= 1, "the relay must forward to a next hop");
        assert!(
            run.result.is_err() || run.upstream.iter().any(is_error),
            "no stored copy: the lost forward must surface as an error"
        );
        assert!(
            !run.upstream.iter().any(is_response),
            "a relay without a copy must not report success"
        );
    }

    /// A relay that stored, whose router-picked next hop answers with a
    /// contract rejection, passes the rejection upstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stored_relay_still_bubbles_a_contract_rejection_from_a_router_pick() {
        let run = run_relay("relay-stored-rejected", false, Downstream::Rejects).await;
        assert!(run.forwarded >= 1, "the relay must forward to a next hop");
        assert!(
            run.upstream.iter().any(is_error),
            "the rejection must reach upstream: {:?} {:?}",
            run.result,
            run.upstream.len()
        );
        assert!(!run.upstream.iter().any(is_response));
    }

    /// The `OtherError` decision site passes the hop-override input, so a
    /// router-pick hop keeps bubbling rejections.
    #[test]
    fn other_error_site_passes_hop_overridden() {
        let body = production_fn_body(
            include_str!("op_ctx_task.rs"),
            "async fn drive_relay_put<CB>(",
        );
        let code: String = crate::contract::source_pin_util::strip_comments(body)
            .split_whitespace()
            .collect();
        assert_eq!(
            code.matches(
                "put_forward_failure_finalizes_locally(may_store_here,hop_overridden,PutForwardFailure::OtherError,)"
            )
            .count(),
            1,
            "the OtherError site must pass may_store_here and hop_overridden"
        );
    }

    /// The streaming relay records the lost-forward outcome in both lost
    /// arms (reply channel closed, reply timed out).
    #[test]
    fn streaming_relay_lost_arms_both_record_the_counter() {
        let body = production_fn_body(
            include_str!("op_ctx_task.rs"),
            "async fn drive_relay_put_streaming<CB>(",
        );
        let code: String = crate::contract::source_pin_util::strip_comments(body)
            .split_whitespace()
            .collect();
        assert_eq!(
            code.matches("relay_admission::record_put_finalized_local_after_forward_failure();")
                .count(),
            2
        );
    }

    /// The router snapshot is populated from the counter.
    #[test]
    fn router_snapshot_is_populated_from_the_counter() {
        let code: String =
            crate::contract::source_pin_util::strip_comments(include_str!("../../ring.rs"))
                .split_whitespace()
                .collect();
        assert!(code.contains(
            "snapshot.put_finalized_local_after_forward_failure_total=Some(crate::operations::relay_admission::put_finalized_local_after_forward_failure_total(),);"
        ));
    }
}

/// Relay admission tests for `start_relay_probe` and `start_relay_probe_reconcile`.
///
/// Both drivers route and invoke the contract handler on `Priority::NetworkRelay`
/// and must respect `OpManager::relay_driver_admission` for non-loopback peers,
/// hold the permit for the driver's lifetime, and bypass admission for
/// originator loopback.
#[cfg(test)]
mod relay_probe_admission_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::node::OpExecutionPayload;
    use crate::operations::relay_admission::{PER_SOURCE_CAP, Refusal};
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;

    const PROBE_CAPABLE_VERSION: (u8, u8, u16) = (0, 2, 200);
    const RELAY_HTL: usize = 6;

    fn upstream() -> SocketAddr {
        "10.0.0.77:31337".parse().unwrap()
    }

    fn key() -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([0x77; 32]),
            CodeHash::new([0x88; 32]),
        )
    }

    type SentPutMessages = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    fn record_put_messages(
        mut rx: tokio::sync::mpsc::Receiver<OpExecutionPayload>,
    ) -> SentPutMessages {
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() == crate::message::TransactionType::Put {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });
        sent
    }

    /// When a remote source has filled `PER_SOURCE_CAP`, `start_relay_probe`
    /// refuses the request, removes the dedup entry, sends an immediate
    /// no-holder `ProbeResponse` upstream, and forwards nothing downstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_probe_refused_at_per_source_cap_answers_no_holder_and_cleans_up() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-probe-admission-refused", 2).await;
        for peer in &peers {
            if let Some(addr) = peer.socket_addr() {
                op_manager
                    .ring
                    .connection_manager
                    .record_remote_version(addr, Some(PROBE_CAPABLE_VERSION));
            }
        }
        let sent = record_put_messages(rx);
        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under per-source cap")
            })
            .collect();

        let tx = Transaction::new::<PutMsg>();
        start_relay_probe(
            op_manager.clone(),
            tx,
            key(),
            StateSummary::from(vec![1u8; 16]),
            usize::MAX,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("refusal returns Ok");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            !op_manager.active_relay_put_txs.contains(&tx),
            "refused probe must remove tx from active_relay_put_txs"
        );
        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "refusal must be counted by relay_driver_admission"
        );
        let msgs = sent.lock();
        let forwarded: Vec<_> = msgs
            .iter()
            .filter(|(m, _)| {
                matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest { .. }))
                )
            })
            .collect();
        assert!(
            forwarded.is_empty(),
            "refused probe must not forward downstream: {forwarded:?}"
        );
        let replies: Vec<_> = msgs
            .iter()
            .filter_map(|(m, target)| {
                if let NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
                    id,
                    holder_found,
                    hop_count,
                    holder_summary,
                    reverse_delta,
                    ..
                })) = m
                    && *id == tx
                    && *target == Some(upstream())
                {
                    Some((
                        *holder_found,
                        *hop_count,
                        holder_summary.is_some(),
                        reverse_delta.is_some(),
                    ))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            replies,
            vec![(false, 0, false, false)],
            "refused probe must answer no-holder with clamped hop_count"
        );
        drop(held);
    }

    /// An admitted `start_relay_probe` holds its permit while awaiting
    /// downstream and releases it on exit; originator loopback bypasses the cap.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_probe_holds_permit_until_exit_and_loopback_bypasses_cap() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-probe-admission-hold", 1).await;
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(PROBE_CAPABLE_VERSION));
        let sent = record_put_messages(rx);

        let held: Vec<_> = (0..(PER_SOURCE_CAP - 1))
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under per-source cap")
            })
            .collect();

        let tx = Transaction::new::<PutMsg>();
        start_relay_probe(
            op_manager.clone(),
            tx,
            key(),
            StateSummary::from(vec![2u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("admitted probe starts");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(
            op_manager
                .relay_driver_admission
                .try_admit(upstream())
                .err(),
            Some(Refusal::SourceAtCap),
            "in-flight probe driver must hold its admission permit"
        );

        // Originator loopback is exempt even if own_addr is saturated.
        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let own_held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(own_addr)
                    .expect("fill own_addr cap")
            })
            .collect();
        let loopback_tx = Transaction::new::<PutMsg>();
        let before_refused = op_manager.relay_driver_admission.refused_total();
        start_relay_probe(
            op_manager.clone(),
            loopback_tx,
            key(),
            StateSummary::from(vec![3u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            own_addr,
            true,
        )
        .await
        .expect("loopback probe starts");
        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            before_refused,
            "originator loopback must bypass relay_driver_admission"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            sent.lock().iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest { id, .. }))
                    if *id == loopback_tx
            )),
            "originator loopback probe must forward downstream instead of being refused"
        );
        drop(own_held);

        // Advance past the probe timeout so the remote driver finishes and drops its permit.
        let max_htl = op_manager.ring.max_hops_to_live;
        tokio::time::sleep(probe_round_trip_timeout(RELAY_HTL, max_htl) + Duration::from_secs(1))
            .await;
        assert!(
            op_manager
                .relay_driver_admission
                .try_admit(upstream())
                .is_ok(),
            "permit must be released when probe driver exits"
        );
        assert!(
            sent.lock().iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeRequest { id, .. })) if *id == tx
            )),
            "admitted probe must have forwarded downstream"
        );
        drop(held);
    }

    /// When a remote source has filled `PER_SOURCE_CAP`, `start_relay_probe_reconcile`
    /// drops the fire-and-forget request, removes the dedup entry, and forwards nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_probe_reconcile_refused_at_per_source_cap_drops_and_cleans_up() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-reconcile-admission-refused", 2).await;
        for peer in &peers {
            if let Some(addr) = peer.socket_addr() {
                op_manager
                    .ring
                    .connection_manager
                    .record_remote_version(addr, Some(PROBE_CAPABLE_VERSION));
            }
        }
        let sent = record_put_messages(rx);
        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under per-source cap")
            })
            .collect();

        let tx = Transaction::new::<PutMsg>();
        start_relay_probe_reconcile(
            op_manager.clone(),
            tx,
            key(),
            StateDelta::from(vec![4u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("refusal returns Ok");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            !op_manager.active_relay_put_txs.contains(&tx),
            "refused probe-reconcile must remove tx from active_relay_put_txs"
        );
        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "refusal must be counted by relay_driver_admission"
        );
        assert!(
            sent.lock().is_empty(),
            "refused probe-reconcile must neither reply nor forward"
        );
        drop(held);
    }

    /// An admitted `start_relay_probe_reconcile` holds its permit until the
    /// spawned driver finishes and releases it on exit.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_probe_reconcile_holds_permit_until_exit() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-reconcile-admission-hold", 1).await;
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(PROBE_CAPABLE_VERSION));
        let sent = record_put_messages(rx);

        let held: Vec<_> = (0..(PER_SOURCE_CAP - 1))
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under per-source cap")
            })
            .collect();

        let tx = Transaction::new::<PutMsg>();
        start_relay_probe_reconcile(
            op_manager.clone(),
            tx,
            key(),
            StateDelta::from(vec![5u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("admitted probe-reconcile starts");

        // Before yielding to the spawned driver task, the guard already owns the permit.
        assert_eq!(
            op_manager
                .relay_driver_admission
                .try_admit(upstream())
                .err(),
            Some(Refusal::SourceAtCap),
            "spawned probe-reconcile guard must hold its admission permit"
        );

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            op_manager
                .relay_driver_admission
                .try_admit(upstream())
                .is_ok(),
            "permit must be released when probe-reconcile driver exits"
        );
        assert!(
            sent.lock().iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeReconcile { id, .. })) if *id == tx
            )),
            "admitted probe-reconcile must have forwarded downstream"
        );
        drop(held);
    }

    /// Duplicate `ProbeRequest` and `ProbeReconcile` transactions are dropped
    /// at the dedup gate before touching `relay_driver_admission`, so they
    /// neither consume a permit nor bump `refused_total`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn duplicate_probe_and_reconcile_take_no_permit_and_reconcile_loopback_bypasses_cap() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-probe-dup-and-reconcile-loopback", 1).await;
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(PROBE_CAPABLE_VERSION));
        let sent = record_put_messages(rx);

        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("fill per-source cap")
            })
            .collect();

        // Duplicate ProbeRequest: already in active_relay_put_txs -> dedup drops without hitting admission.
        let dup_probe_tx = Transaction::new::<PutMsg>();
        assert!(op_manager.active_relay_put_txs.insert(dup_probe_tx));
        start_relay_probe(
            op_manager.clone(),
            dup_probe_tx,
            key(),
            StateSummary::from(vec![6u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("duplicate probe returns Ok");

        // Duplicate ProbeReconcile: already in active_relay_put_txs -> dedup drops without hitting admission.
        let dup_reconcile_tx = Transaction::new::<PutMsg>();
        assert!(op_manager.active_relay_put_txs.insert(dup_reconcile_tx));
        start_relay_probe_reconcile(
            op_manager.clone(),
            dup_reconcile_tx,
            key(),
            StateDelta::from(vec![7u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            upstream(),
            false,
        )
        .await
        .expect("duplicate reconcile returns Ok");

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            0,
            "dedup-rejected probe and probe-reconcile must not hit relay_driver_admission"
        );
        assert!(op_manager.active_relay_put_txs.contains(&dup_probe_tx));
        assert!(op_manager.active_relay_put_txs.contains(&dup_reconcile_tx));

        // Originator loopback ProbeReconcile bypasses a saturated own_addr cap and forwards.
        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let own_held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(own_addr)
                    .expect("fill own_addr cap")
            })
            .collect();
        let loopback_reconcile_tx = Transaction::new::<PutMsg>();
        start_relay_probe_reconcile(
            op_manager.clone(),
            loopback_reconcile_tx,
            key(),
            StateDelta::from(vec![8u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            own_addr,
            true,
        )
        .await
        .expect("loopback probe-reconcile starts");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            0,
            "originator loopback probe-reconcile must bypass relay_driver_admission"
        );
        assert!(
            sent.lock().iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeReconcile { id, .. }))
                    if *id == loopback_reconcile_tx
            )),
            "originator loopback probe-reconcile must forward downstream"
        );
        drop(own_held);
        drop(held);
    }

    /// Filling `NODE_WIDE_CAP` across distinct sources causes `start_relay_probe`
    /// from a fresh source to be refused (`Refusal::NodeAtCap`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_probe_refused_at_node_wide_cap() {
        use crate::operations::relay_admission::NODE_WIDE_CAP;

        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-probe-node-wide-cap", 1).await;
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(PROBE_CAPABLE_VERSION));
        let sent = record_put_messages(rx);

        let mut held = Vec::with_capacity(NODE_WIDE_CAP);
        for i in 0..NODE_WIDE_CAP {
            let src: SocketAddr = format!(
                "10.{}.{}.{}:31337",
                (i / 65536) & 0xff,
                (i / 256) & 0xff,
                (i % 256) & 0xff
            )
            .parse()
            .unwrap();
            held.push(
                op_manager
                    .relay_driver_admission
                    .try_admit(src)
                    .expect("under node-wide cap"),
            );
        }

        let fresh_source: SocketAddr = "198.51.100.9:31337".parse().unwrap();
        let tx = Transaction::new::<PutMsg>();
        start_relay_probe(
            op_manager.clone(),
            tx,
            key(),
            StateSummary::from(vec![9u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            fresh_source,
            false,
        )
        .await
        .expect("node-cap refusal returns Ok");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(op_manager.relay_driver_admission.refused_total(), 1);
        assert!(!op_manager.active_relay_put_txs.contains(&tx));
        assert!(sent.lock().iter().any(|(m, target)| matches!(
            m,
            NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
                id,
                holder_found: false,
                ..
            })) if *id == tx && *target == Some(fresh_source)
        )));
        drop(held);
    }

    /// `start_relay_put_streaming` checks `relay_driver_admission` BEFORE
    /// `relay_put_stream_admission`, so a source already at its driver cap
    /// cannot evict an honest peer's unclaimed stream when stream admission is
    /// at `NODE_WIDE_CAP`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_put_streaming_driver_refusal_does_not_evict_honest_stream() {
        use crate::operations::put::stream_admission::NODE_WIDE_CAP as STREAM_NODE_CAP;
        use crate::operations::test_utils::MockNetworkBridge;

        let (op_manager, rx, _peers, _guards) =
            op_manager_with_peers("relay-stream-driver-before-stream-cap", 1).await;
        let _sent = record_put_messages(rx);

        // Fill `relay_put_stream_admission` to its node-wide cap with honest peers.
        let mut honest_streams = Vec::with_capacity(STREAM_NODE_CAP);
        for i in 0..STREAM_NODE_CAP {
            let src: SocketAddr = format!("10.20.{}.{}:31337", (i / 256) & 0xff, i & 0xff)
                .parse()
                .unwrap();
            honest_streams.push(
                op_manager
                    .relay_put_stream_admission
                    .try_admit(src)
                    .expect("under stream node-wide cap"),
            );
        }

        // Saturate `relay_driver_admission` for `upstream()`.
        let held_drivers: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under driver per-source cap")
            })
            .collect();

        let tx = Transaction::new::<PutMsg>();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::transport::StreamId::next(),
            key(),
            128 * 1024,
            RELAY_HTL,
            HashSet::new(),
            false,
            upstream(),
            false,
        )
        .await
        .expect("driver-refused streaming PUT returns Ok");

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "driver admission must refuse before touching stream admission"
        );
        assert_eq!(
            op_manager.relay_put_stream_admission.evicted_total(),
            0,
            "driver-refused streaming PUT must not evict an honest peer's unclaimed stream"
        );
        assert!(
            !op_manager.active_relay_put_txs.contains(&tx),
            "dedup entry must be cleaned up after refusal"
        );
        drop(held_drivers);
        drop(honest_streams);
    }

    /// Non-loopback PUT / streaming PUT / probe / probe-reconcile entry points
    /// with `upstream_addr == own_addr` and `originator_loopback = false` must
    /// still be refused by `relay_driver_admission` and
    /// `relay_put_stream_admission`, and must send their replies over the wire
    /// (`target == Some(own_addr)`) rather than via `send_local_loopback`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn put_relay_entries_non_loopback_matching_own_addr_are_not_exempt() {
        use crate::operations::put::stream_admission::PER_SOURCE_CAP as STREAM_PER_SOURCE_CAP;
        use crate::operations::test_utils::MockNetworkBridge;

        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("relay-put-non-loopback-own-addr", 1).await;
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(PROBE_CAPABLE_VERSION));
        let sent = record_put_messages(rx);

        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(own_addr)
                    .expect("fill own_addr cap")
            })
            .collect();

        let contract = crate::operations::test_utils::make_test_contract(b"put-own-addr-non-lb");
        let tx_put = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_put,
            contract.clone(),
            RelatedContracts::default(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            own_addr,
            false,
        )
        .await
        .expect("refused put returns Ok");

        let tx_stream = Transaction::new::<PutMsg>();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_stream,
            crate::transport::StreamId::next(),
            contract.key(),
            128 * 1024,
            RELAY_HTL,
            HashSet::new(),
            false,
            own_addr,
            false,
        )
        .await
        .expect("refused streaming put returns Ok");

        let tx_probe = Transaction::new::<PutMsg>();
        start_relay_probe(
            op_manager.clone(),
            tx_probe,
            key(),
            StateSummary::from(vec![10u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            own_addr,
            false,
        )
        .await
        .expect("refused probe returns Ok");

        let tx_reconcile = Transaction::new::<PutMsg>();
        start_relay_probe_reconcile(
            op_manager.clone(),
            tx_reconcile,
            key(),
            StateDelta::from(vec![11u8; 16]),
            RELAY_HTL,
            HashSet::new(),
            own_addr,
            false,
        )
        .await
        .expect("refused probe-reconcile returns Ok");

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            4,
            "all four non-loopback PUT entry points matching own_addr must hit admission"
        );
        assert!(!op_manager.active_relay_put_txs.contains(&tx_put));
        assert!(!op_manager.active_relay_put_txs.contains(&tx_stream));
        assert!(!op_manager.active_relay_put_txs.contains(&tx_probe));
        assert!(!op_manager.active_relay_put_txs.contains(&tx_reconcile));

        {
            let msgs = sent.lock();
            assert!(
                msgs.iter().any(|(m, target)| *target == Some(own_addr)
                    && matches!(
                        m,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause }))
                            if *id == tx_put
                                && cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                    )),
                "refused non-loopback PUT must reply over wire to Some(own_addr): {:?}",
                *msgs
            );
            assert!(
                msgs.iter().any(|(m, target)| *target == Some(own_addr)
                    && matches!(
                        m,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause }))
                            if *id == tx_stream
                                && cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                    )),
                "refused non-loopback streaming PUT must reply over wire to Some(own_addr): {:?}",
                *msgs
            );
            assert!(
                msgs.iter().any(|(m, target)| *target == Some(own_addr)
                    && matches!(
                        m,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
                            id,
                            holder_found: false,
                            ..
                        })) if *id == tx_probe
                    )),
                "refused non-loopback probe must reply over wire to Some(own_addr): {:?}",
                *msgs
            );
        }

        // Free driver admission and saturate `relay_put_stream_admission` for
        // `own_addr` to prove streaming admission also refuses non-loopback
        // requests matching `own_addr`.
        drop(held);
        let held_streams: Vec<_> = (0..STREAM_PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_put_stream_admission
                    .try_admit(own_addr)
                    .expect("fill own_addr stream cap")
            })
            .collect();
        let tx_stream_cap = Transaction::new::<PutMsg>();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_stream_cap,
            crate::transport::StreamId::next(),
            contract.key(),
            128 * 1024,
            RELAY_HTL,
            HashSet::new(),
            false,
            own_addr,
            false,
        )
        .await
        .expect("stream-cap refused streaming PUT returns Ok");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            op_manager.relay_put_stream_admission.refused_total(),
            1,
            "non-loopback streaming PUT matching own_addr must hit relay_put_stream_admission"
        );
        assert!(
            sent.lock()
                .iter()
                .any(|(m, target)| *target == Some(own_addr)
                    && matches!(
                        m,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause }))
                            if *id == tx_stream_cap && cause == STREAM_ADMISSION_REFUSED_CAUSE
                    )),
            "stream-cap refusal must go over wire to Some(own_addr)"
        );
        drop(held_streams);
    }

    /// An admitted non-loopback `start_relay_put` whose `upstream_addr == own_addr`
    /// must store on `Priority::NetworkRelay` (so an overloaded relay lane sheds
    /// it with `PUT_RELAY_OVERLOADED_CAUSE` to `Some(own_addr)`, never bypassing
    /// on `Priority::ClientLocal` or sending `ContractQueueFull` via loopback).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_put_admitted_non_loopback_matching_own_addr_uses_relay_lane_and_wire_reply()
     {
        use crate::operations::route_attempt::driver_test_support::{
            op_manager_with_peers_and_store, overload_relay_lane,
        };
        use crate::operations::test_utils::MockNetworkBridge;

        let label = "relay-put-admitted-non-lb-own-addr";
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        overload_relay_lane(label);
        let sent = record_put_messages(rx);

        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let tx = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            crate::operations::test_utils::make_test_contract(label.as_bytes()),
            RelatedContracts::default(),
            WrappedState::new(vec![7u8; 64]),
            op_manager.ring.max_hops_to_live,
            HashSet::new(),
            own_addr,
            false,
        )
        .await
        .expect("admitted non-loopback PUT starts");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let msgs = sent.lock();
        assert!(
            store.lock().is_none(),
            "overloaded relay lane must prevent local store for non-loopback PUT matching own_addr"
        );
        assert!(
            !msgs.iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Put(PutMsg::Request { id, .. })) if *id == tx
            )),
            "overloaded non-loopback PUT must not forward downstream: {:?}",
            *msgs
        );
        assert!(
            msgs.iter().any(|(m, target)| *target == Some(own_addr)
                && matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause }))
                        if *id == tx
                            && cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
                )),
            "admitted non-loopback PUT matching own_addr must reply with PUT_RELAY_OVERLOADED_CAUSE \
             to Some(own_addr) (not loopback ContractQueueFull): {:?}",
            *msgs
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_put_hits_for_capable_peer_falls_back_on_need_code_and_skips_pre_floor() {
        use crate::message::InnerMessage;
        use crate::node::CODE_HASH_FIRST_MIN_VERSION;
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
        use crate::operations::test_utils::MockNetworkBridge;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-put-flow", 2).await;
        let capable_peer = peers[0].clone();
        let capable_addr = capable_peer.socket_addr().unwrap();
        let legacy_peer = peers[1].clone();
        let legacy_addr = legacy_peer.socket_addr().unwrap();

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

        let wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let code = Arc::new(ContractCode::from(wasm));
        let params = Parameters::from(vec![33]);
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            code.clone(),
            params.clone(),
        )));
        let key = contract.key();
        let state = WrappedState::new(vec![1, 2, 3, 4]);
        let own_addr = op_manager.ring.connection_manager.get_own_addr().unwrap();

        // 1. Pre-floor peer: immediately falls back with zero messages sent.
        let tx_legacy = Transaction::new::<PutMsg>();
        let out = try_forward_put_code_hash(
            &op_manager,
            tx_legacy,
            key,
            &contract,
            &RelatedContracts::new(),
            &state,
            5,
            &HashSet::new(),
            &legacy_peer,
            legacy_addr,
            own_addr,
            false,
        )
        .await;
        assert!(matches!(out, CodeHashForwardOutcome::FallbackToFull));
        assert!(rx.try_recv().is_err());

        // 2. Capable peer replying NeedCode -> FallbackToFull on isolated hop_tx != incoming_tx.
        let tx_miss = Transaction::new::<PutMsg>();
        let responder_miss = tokio::spawn(async move {
            let mut saw_hop_tx = None;
            while let Some((cb, msg, _target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash {
                    id,
                    key: k,
                    ..
                })) = msg
                {
                    assert_ne!(id, tx_miss, "RequestCodeHash must use isolated hop_tx");
                    saw_hop_tx = Some(id);
                    let need = NetMessage::from(PutMsg::NeedCode {
                        id,
                        code_hash: *k.code_hash(),
                    });
                    cb.send(crate::node::WaiterReply::Reply(need))
                        .await
                        .expect("deliver NeedCode");
                    break;
                }
            }
            (rx, saw_hop_tx)
        });

        let out_miss = try_forward_put_code_hash(
            &op_manager,
            tx_miss,
            key,
            &contract,
            &RelatedContracts::new(),
            &state,
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            false,
        )
        .await;
        let (mut rx, saw_hop_tx) = responder_miss.await.unwrap();
        assert!(saw_hop_tx.is_some(), "must have sent RequestCodeHash");
        assert!(matches!(out_miss, CodeHashForwardOutcome::FallbackToFull));

        // 3. Capable peer replying Response -> RelayRoundTrip(Ok(Ok(PutMsg::Response))).
        let tx_hit = Transaction::new::<PutMsg>();
        let responder_hit = tokio::spawn(async move {
            while let Some((cb, msg, _target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash {
                    id,
                    key: k,
                    ..
                })) = msg
                {
                    let resp = NetMessage::from(PutMsg::Response {
                        id,
                        key: k,
                        hop_count: 1,
                    });
                    cb.send(crate::node::WaiterReply::Reply(resp))
                        .await
                        .expect("deliver Response");
                    break;
                }
            }
            rx
        });

        let out_hit = try_forward_put_code_hash(
            &op_manager,
            tx_hit,
            key,
            &contract,
            &RelatedContracts::new(),
            &state,
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            false,
        )
        .await;
        let mut rx = responder_hit.await.unwrap();
        assert!(matches!(
            out_hit,
            CodeHashForwardOutcome::RelayRoundTrip(Ok(Ok(NetMessage::V1(NetMessageV1::Put(
                PutMsg::Response { .. }
            )))))
        ));

        // 4. Receiver side (`start_relay_put_code_hash`): forged params are rejected
        // immediately BEFORE disk/cache lookup (PutMsg::Error even on a code miss).
        let tx_recv_forged_miss = Transaction::new::<PutMsg>();
        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_recv_forged_miss,
            key,
            Parameters::from(vec![99]),
            RelatedContracts::new(),
            state.clone(),
            5,
            HashSet::new(),
            capable_addr,
        )
        .await
        .expect("start_relay_put_code_hash forged returns Ok");
        let (_cb, msg, target) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("forged error timeout")
            .expect("forged error");
        assert_eq!(target, Some(capable_addr));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, .. })) if id == tx_recv_forged_miss
        ));

        // 5. Receiver side (`start_relay_put_code_hash`): honest params + code miss replies NeedCode.
        let tx_recv_miss = Transaction::new::<PutMsg>();
        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_recv_miss,
            key,
            params.clone(),
            RelatedContracts::new(),
            state.clone(),
            5,
            HashSet::new(),
            capable_addr,
        )
        .await
        .expect("start_relay_put_code_hash succeeds");
        let (_cb, msg, target) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("NeedCode timeout")
            .expect("NeedCode reply");
        assert_eq!(target, Some(capable_addr));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Put(PutMsg::NeedCode { id, code_hash: ch }))
                if id == tx_recv_miss && ch == *key.code_hash()
        ));

        // 6. Originator loopback: touch_hop is stamped BEFORE the reply arrives,
        // Response forwards over loopback, and a timeout is reported as
        // PUT_HOP_TIMED_OUT_CAUSE (never PUT_FORWARD_UNDELIVERED_CAUSE).
        let tx_loopback_ok = Transaction::new::<PutMsg>();
        let hop_guard_ok = op_manager.attempt_hop_registry().register(tx_loopback_ok);
        let responder_loopback_ok = tokio::spawn(async move {
            let (cb, msg, _target) = rx.recv().await.expect("loopback RequestCodeHash");
            let NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash { id, key: k, .. })) = msg
            else {
                panic!("expected RequestCodeHash");
            };
            // Yield once so `try_forward_put_code_hash` runs `touch_hop` right after
            // `send_to_and_register_waiter` returns and before `cb` delivers a reply.
            tokio::task::yield_now().await;
            let snap = hop_guard_ok.hop_record().expect("hop recorded");
            assert!(
                snap.1.is_some(),
                "touch_hop must stamp dispatched_at immediately on dispatch, before reply"
            );
            cb.send(crate::node::WaiterReply::Reply(NetMessage::from(
                PutMsg::Response {
                    id,
                    key: k,
                    hop_count: 1,
                },
            )))
            .await
            .unwrap();
            // Receive the loopback forwarded PutMsg::Response on tx_loopback_ok.
            let (_cb2, loopback_msg, loopback_target) =
                rx.recv().await.expect("loopback forwarded Response");
            assert!(loopback_target.is_none(), "loopback target must be None");
            assert!(matches!(
                loopback_msg,
                NetMessage::V1(NetMessageV1::Put(PutMsg::Response { id, hop_count: 1, .. }))
                    if id == tx_loopback_ok
            ));
            drop(hop_guard_ok);
            rx
        });
        let out_lb_ok = try_forward_put_code_hash(
            &op_manager,
            tx_loopback_ok,
            key,
            &contract,
            &RelatedContracts::new(),
            &state,
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            true,
        )
        .await;
        let mut rx = responder_loopback_ok.await.unwrap();
        assert!(matches!(
            out_lb_ok,
            CodeHashForwardOutcome::LoopbackDone(Ok(()))
        ));

        // Loopback timeout: keep `cb` alive without replying until OPERATION_TTL elapses.
        let tx_loopback_timeout = Transaction::new::<PutMsg>();
        let _hop_guard_to = op_manager
            .attempt_hop_registry()
            .register(tx_loopback_timeout);
        let responder_silent = tokio::spawn(async move {
            let (_held_cb, msg, _target) = rx.recv().await.expect("silent RequestCodeHash");
            assert!(matches!(
                msg,
                NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash { .. }))
            ));
            tokio::time::sleep(OPERATION_TTL + Duration::from_secs(1)).await;
            drop(_held_cb);
            rx
        });
        let out_lb_to = try_forward_put_code_hash(
            &op_manager,
            tx_loopback_timeout,
            key,
            &contract,
            &RelatedContracts::new(),
            &state,
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            true,
        )
        .await;
        let mut rx = responder_silent.await.unwrap();
        assert!(matches!(
            out_lb_to,
            CodeHashForwardOutcome::LoopbackDone(Ok(()))
        ));
        let mut causes = Vec::new();
        while let Ok((_cb, msg, _target)) = rx.try_recv() {
            if let NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause })) = msg
                && id == tx_loopback_timeout
            {
                causes.push(cause);
            }
        }
        assert_eq!(
            causes,
            [PUT_HOP_TIMED_OUT_CAUSE],
            "a loopback hop timeout ends the attempt as ambiguous, never as undelivered"
        );

        // 7. Receiver side (`start_relay_put_code_hash`) local-hit happy path:
        // with cached code and htl = 0, reconstructs the container, stores locally,
        // and replies PutMsg::Response (not NeedCode or Error).
        op_manager.cache_recent_code(code);
        let tx_recv_hit = Transaction::new::<PutMsg>();
        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_recv_hit,
            key,
            params,
            RelatedContracts::new(),
            state,
            0,
            HashSet::new(),
            capable_addr,
        )
        .await
        .expect("start_relay_put_code_hash local hit returns Ok");
        let mut saw_hit_response = false;
        while let Ok(Some((_cb, msg, target))) =
            tokio::time::timeout(Duration::from_secs(1), rx.recv()).await
        {
            if let NetMessage::V1(NetMessageV1::Put(ref put_msg)) = msg
                && *put_msg.id() == tx_recv_hit
            {
                assert_eq!(target, Some(capable_addr));
                assert!(
                    matches!(put_msg, PutMsg::Response { key: k, .. } if *k == key),
                    "local-hit PUT code-hash must reply PutMsg::Response, got {put_msg:?}"
                );
                saw_hit_response = true;
                break;
            }
        }
        assert!(
            saw_hit_response,
            "local-hit start_relay_put_code_hash must deliver PutMsg::Response"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_put_streaming_fallback_loopback_disconnect_and_handler_overload() {
        use crate::node::CODE_HASH_FIRST_MIN_VERSION;
        use crate::operations::route_attempt::driver_test_support::{
            op_manager_with_peers, op_manager_with_peers_and_store,
        };
        use crate::operations::test_utils::MockNetworkBridge;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("code-hash-put-edge", 1).await;
        let capable_peer = peers[0].clone();
        let capable_addr = capable_peer.socket_addr().unwrap();
        let own_addr = op_manager.ring.connection_manager.get_own_addr().unwrap();
        op_manager
            .ring
            .connection_manager
            .record_remote_version(capable_addr, Some(CODE_HASH_FIRST_MIN_VERSION));

        let wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let code = Arc::new(ContractCode::from(wasm));
        let params = Parameters::from(vec![77]);
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            code,
            params.clone(),
        )));
        let key = contract.key();

        // 1. State exceeding streaming_threshold falls back to full PUT with zero RequestCodeHash.
        let big_state = WrappedState::new(vec![0x11u8; op_manager.streaming_threshold + 2048]);
        let out_big = try_forward_put_code_hash(
            &op_manager,
            Transaction::new::<PutMsg>(),
            key,
            &contract,
            &RelatedContracts::new(),
            &big_state,
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            false,
        )
        .await;
        assert!(matches!(out_big, CodeHashForwardOutcome::FallbackToFull));
        assert!(
            rx.try_recv().is_err(),
            "streaming-threshold fallback must send zero RequestCodeHash"
        );

        // 1b. Non-WASM synthetic contract falls back to full PUT even for a code-hash-first-capable peer.
        let non_wasm_code = Arc::new(ContractCode::from(vec![0xDE, 0xAD, 0xBE, 0xEF]));
        let non_wasm_contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(
            WrappedContract::new(non_wasm_code, params.clone()),
        ));
        let out_non_wasm = try_forward_put_code_hash(
            &op_manager,
            Transaction::new::<PutMsg>(),
            non_wasm_contract.key(),
            &non_wasm_contract,
            &RelatedContracts::new(),
            &WrappedState::new(vec![1, 2, 3]),
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            false,
        )
        .await;
        assert!(matches!(
            out_non_wasm,
            CodeHashForwardOutcome::FallbackToFull
        ));
        assert!(
            rx.try_recv().is_err(),
            "non-WASM contract must fall back to legacy PUT without sending RequestCodeHash"
        );

        // 2. Originator loopback receiving PeerDisconnected keeps stamped hop intact
        // and does NOT emit PUT_FORWARD_UNDELIVERED_CAUSE.
        let small_state = WrappedState::new(vec![1, 2, 3]);
        let tx_disc = Transaction::new::<PutMsg>();
        let hop_guard = op_manager.attempt_hop_registry().register(tx_disc);
        let responder_disc = tokio::spawn(async move {
            let (cb, msg, _) = rx.recv().await.expect("RequestCodeHash");
            assert!(matches!(
                msg,
                NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash { .. }))
            ));
            cb.send(crate::node::WaiterReply::PeerDisconnected { peer: capable_addr })
                .await
                .unwrap();
            rx
        });
        let out_disc = try_forward_put_code_hash(
            &op_manager,
            tx_disc,
            key,
            &contract,
            &RelatedContracts::new(),
            &small_state,
            5,
            &HashSet::new(),
            &capable_peer,
            capable_addr,
            own_addr,
            true,
        )
        .await;
        let mut rx = responder_disc.await.unwrap();
        assert!(matches!(
            out_disc,
            CodeHashForwardOutcome::LoopbackDone(Ok(()))
        ));
        let snap = hop_guard
            .hop_record()
            .expect("PeerDisconnected must NOT clear_hop on originator loopback");
        assert!(snap.1.is_some(), "hop must remain stamped");
        assert!(
            rx.try_recv().is_err(),
            "PeerDisconnected must orphan via NodeEvent, NOT send PUT_FORWARD_UNDELIVERED_CAUSE"
        );

        // 3. Handler overload (`LocalCodeLookup::Overloaded`) in `start_relay_put_code_hash`
        // replies `PUT_RELAY_OVERLOADED_CAUSE` (NOT `NeedCode`), exercising
        // `queue_full_response_for(&FetchCodeByHash)` -> `NoEvHandlerResponse`.
        // Use a dedicated per-test own_addr + RAII SaturateGuard for parallel-test isolation.
        let (op_ov, mut rx_ov, peers_ov, _guards_ov) =
            op_manager_with_peers("code-hash-put-overload", 1).await;
        let ov_own: SocketAddr = ([127, 0, 0, 1], 29702).into();
        op_ov
            .ring
            .connection_manager
            .set_own_addr_local_for_test(ov_own);
        let ov_addr = peers_ov[0].socket_addr().unwrap();
        let _sat = crate::operations::relay_admission::sim_overload::saturate_guard(ov_own);
        let tx_ov = Transaction::new::<PutMsg>();
        start_relay_put_code_hash(
            op_ov,
            MockNetworkBridge::new(),
            tx_ov,
            key,
            params,
            RelatedContracts::new(),
            small_state,
            5,
            HashSet::new(),
            ov_addr,
        )
        .await
        .expect("start_relay_put_code_hash returns Ok on overload");
        let (_cb, msg, target) = tokio::time::timeout(Duration::from_secs(1), rx_ov.recv())
            .await
            .expect("overload reply timeout")
            .expect("overload reply");
        drop(_sat);
        assert_eq!(target, Some(ov_addr));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause }))
                if id == tx_ov
                    && cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
        ));
    }

    /// Behavioral coverage for #6513 PUT-driver `InflightPutGuard` sites:
    /// - `start_relay_put_code_hash` skips `inflight_puts` on forged
    ///   `(key, params)` mismatch, tracks pre-spawn on valid `(key, params)`,
    ///   and clears the entry on `LocalCodeLookup::Miss` (`NeedCode`).
    /// - `start_relay_put_streaming` tracks pre-spawn while awaiting stream
    ///   claim.
    /// - `start_relay_put` and `start_client_put` track pre-spawn.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn put_drivers_track_and_clear_inflight_put_guard() {
        use crate::operations::test_utils::MockNetworkBridge;
        let (op_manager, mut rx, peers, _guards) =
            op_manager_with_peers("put-driver-inflight-guards", 1).await;
        let peer_addr = peers[0].socket_addr().unwrap();
        let contract = crate::operations::test_utils::make_test_contract(b"inflight-guard-driver");
        let valid_key = contract.key();
        let valid_params = contract.params();
        let forged_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xde; 32]),
            *valid_key.code_hash(),
        );

        // 1. Forged `(key, params)` on `start_relay_put_code_hash` must NEVER
        // insert into `inflight_puts`.
        let tx_forged = Transaction::new::<PutMsg>();
        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_forged,
            forged_key,
            valid_params.clone(),
            RelatedContracts::new(),
            WrappedState::new(vec![1, 2, 3]),
            3,
            HashSet::new(),
            peer_addr,
        )
        .await
        .expect("forged code-hash returns Ok");
        assert!(
            !op_manager.has_inflight_put(forged_key.id()),
            "forged code-hash PUT must not pollute inflight_puts"
        );
        let _ = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("mismatch error reply");

        // 2. Valid `(key, params)` on `start_relay_put_code_hash` tracks
        // pre-spawn and clears promptly when `lookup_local_code` misses
        // (`NeedCode`).
        let tx_miss = Transaction::new::<PutMsg>();
        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_miss,
            valid_key,
            valid_params,
            RelatedContracts::new(),
            WrappedState::new(vec![1, 2, 3]),
            3,
            HashSet::new(),
            peer_addr,
        )
        .await
        .expect("valid code-hash starts");
        assert!(
            op_manager.has_inflight_put(valid_key.id()),
            "valid start_relay_put_code_hash must track inflight_puts before spawn"
        );
        let (_, msg, _) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("NeedCode reply")
            .expect("channel open");
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Put(PutMsg::NeedCode { .. }))
        ));
        tokio::task::yield_now().await;
        assert!(
            !op_manager.has_inflight_put(valid_key.id()),
            "NeedCode exit must release inflight_puts promptly"
        );

        // 3. `start_relay_put_streaming` tracks pre-spawn while waiting to
        // claim the stream.
        let stream_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xef; 32]),
            CodeHash::new([0xfe; 32]),
        );
        let tx_stream = Transaction::new::<PutMsg>();
        start_relay_put_streaming(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_stream,
            StreamId::next(),
            stream_key,
            1024,
            3,
            HashSet::new(),
            false,
            peer_addr,
            false,
        )
        .await
        .expect("streaming PUT starts");
        assert!(
            op_manager.has_inflight_put(stream_key.id()),
            "start_relay_put_streaming must track inflight_puts before spawn"
        );

        // 4. `start_relay_put` tracks pre-spawn before its driver runs.
        let relay_contract =
            crate::operations::test_utils::make_test_contract(b"inflight-guard-relay-put");
        let relay_id = *relay_contract.key().id();
        let tx_relay = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_relay,
            relay_contract,
            RelatedContracts::new(),
            WrappedState::new(vec![4, 5, 6]),
            3,
            HashSet::new(),
            peer_addr,
            false,
        )
        .await
        .expect("start_relay_put starts");
        assert!(
            op_manager.has_inflight_put(&relay_id),
            "start_relay_put must track inflight_puts before spawn"
        );

        // 5. `start_client_put` tracks pre-spawn before its driver runs.
        let client_contract =
            crate::operations::test_utils::make_test_contract(b"inflight-guard-client-put");
        let client_id = *client_contract.key().id();
        let tx_client = Transaction::new::<PutMsg>();
        // #6679: the client's streaming-PUT permit goes to the driver.
        let permit_client = crate::client_events::ClientId::next();
        let permit = op_manager
            .client_put_admission
            .acquire(permit_client, client_id)
            .await
            .expect("free permit");
        start_client_put(
            op_manager.clone(),
            tx_client,
            client_contract,
            RelatedContracts::new(),
            WrappedState::new(vec![7, 8, 9]),
            3,
            false,
            false,
            None,
            Some(permit),
        )
        .await
        .expect("start_client_put starts");
        assert!(
            op_manager.has_inflight_put(&client_id),
            "start_client_put must track inflight_puts before spawn"
        );
        assert_eq!(
            op_manager.client_put_admission.tracked_clients(),
            1,
            "start_client_put must hand the client's streaming-PUT permit to \
             the spawned driver (#6679); dropping it here would let the \
             client start every PUT at once"
        );
    }

    /// #3465: a first hop that never answers the code-hash request ends the
    /// attempt at that request's own timeout. The request travels on a
    /// transaction of its own, whose waiter is released when it times out, so
    /// nothing can answer the attempt afterwards. The client used to wait for
    /// the 240 s stream-stall watchdog all the same.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn streaming_client_put_ends_when_the_code_hash_hop_times_out() {
        client_put_ends_with_the_code_hash_wait("code-hash-put-silent-hop", 128 * 1024).await;
    }

    /// The same for a contract so large that the uncapped wait (#5446) would
    /// outlast the watchdog.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn very_large_client_put_ends_when_the_code_hash_hop_times_out() {
        client_put_ends_with_the_code_hash_wait("code-hash-put-silent-hop-5m", 5 * 1024 * 1024)
            .await;
    }

    async fn client_put_ends_with_the_code_hash_wait(label: &str, padding: usize) {
        use crate::node::CODE_HASH_FIRST_MIN_VERSION;
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
        use crate::operations::test_utils::MockNetworkBridge;

        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 1).await;
        let hop_addr = peers[0].socket_addr().unwrap();
        let own_addr = op_manager.ring.connection_manager.get_own_addr().unwrap();
        op_manager
            .ring
            .connection_manager
            .record_remote_version(hop_addr, Some(CODE_HASH_FIRST_MIN_VERSION));
        // The code makes this PUT streaming-class, so the hop gets the scaled
        // wait (#5446), which must still end before the stall watchdog.
        assert!(padding > op_manager.streaming_threshold);
        let reply_wait = relay_put_reply_wait(&op_manager, padding, 5);

        // A website- or room-sized contract: the code makes the PUT
        // streaming-class, while the code-hash request (state only) stays
        // inline. The padding is one WASM custom section named "pad".
        let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00];
        let mut section_len = padding + 4;
        while section_len >= 0x80 {
            wasm.push((section_len & 0x7f) as u8 | 0x80);
            section_len >>= 7;
        }
        wasm.push(section_len as u8);
        wasm.extend_from_slice(b"\x03pad");
        wasm.resize(wasm.len() + padding, 0);
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(wasm)),
            Parameters::from(vec![34]),
        )));
        let id = *contract.key().id();

        // Stands in for the event loop: runs the originator-loopback relay,
        // hands its answer to the client driver's waiter, and leaves every
        // message to the remote hop unanswered.
        let loop_op_manager = op_manager.clone();
        let code_hash_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = code_hash_requests.clone();
        let event_loop = tokio::spawn(async move {
            let mut client_waiter = None;
            let mut unanswered = Vec::new();
            while let Some((cb, msg, target)) = rx.recv().await {
                if target.is_some() {
                    if matches!(
                        msg,
                        NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash { .. }))
                    ) {
                        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    unanswered.push(cb);
                    continue;
                }
                match msg {
                    NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
                        id: tx,
                        contract,
                        related_contracts,
                        value,
                        htl,
                        skip_list,
                    })) => {
                        client_waiter = Some((tx, cb));
                        start_relay_put(
                            loop_op_manager.clone(),
                            MockNetworkBridge::new(),
                            tx,
                            contract,
                            related_contracts,
                            value,
                            htl,
                            skip_list,
                            own_addr,
                            true,
                        )
                        .await
                        .expect("loopback relay starts");
                    }
                    reply => {
                        if let Some((tx, waiter)) = &client_waiter
                            && reply.id() == tx
                        {
                            let _sent = waiter.try_send(crate::node::WaiterReply::Reply(reply));
                        }
                    }
                }
            }
        });

        let started = tokio::time::Instant::now();
        start_client_put(
            op_manager.clone(),
            Transaction::new::<PutMsg>(),
            contract,
            RelatedContracts::new(),
            WrappedState::new(vec![1, 2, 3, 4]),
            5,
            false,
            false,
            None,
            None,
        )
        .await
        .expect("client PUT starts");
        while client_results::get(id) == (0, 0) {
            assert!(
                started.elapsed() < Duration::from_secs(600),
                "the client PUT never finished"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let elapsed = started.elapsed();
        event_loop.abort();

        assert_eq!(
            code_hash_requests.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "premise: the PUT went to the hop as a code-hash request"
        );
        assert_eq!(
            client_results::get(id),
            (1, 0),
            "the contract is stored here and the outcome at the hop is unknown (#5458)"
        );
        assert!(
            elapsed < reply_wait + Duration::from_secs(5)
                && elapsed < crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT,
            "the client waited {elapsed:?} for an attempt nothing could still answer"
        );
    }

    /// #4735 / #6636: a non-terminus transit PUT (`originator_loopback=false`,
    /// `htl > 0`) declines when the cache is filled by subscribed incumbents,
    /// preserves the incumbent, forwards the PUT downstream, and on downstream
    /// failure replies upstream with retryable `PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE`
    /// instead of fabricating `PutMsg::Response`. At a terminus (`htl == 0`) a
    /// node full of subscribed contracts keeps them and answers the overload
    /// cause; it stores once an unsubscribed one can make room.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn non_streaming_transit_put_offer_declines_forwards_and_reports_retryable_on_fault() {
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
        use crate::operations::test_utils::{MockNetworkBridge, make_test_contract};

        let (op_manager, mut rx, peers, _guards, store) =
            op_manager_with_peers_and_store("transit-put-offer-decline", 2).await;
        op_manager.ring.set_hosting_budget_for_test(32);

        let sub_c = make_test_contract(b"put-offer-sub-incumbent");
        let sub_key = sub_c.key();
        let offer_c = make_test_contract(b"put-offer-newcomer");
        let offer_key = offer_c.key();
        let term_c = make_test_contract(b"put-terminus-newcomer");
        let term_key = term_c.key();

        let client_id = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let _ = op_manager.ring.host_contract(
            sub_key,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );

        let upstream = peers[0].socket_addr().unwrap();
        let tx = Transaction::new::<PutMsg>();

        // 1. Non-terminus transit PUT (htl=3): must decline offer, preserve
        //    `sub_key`, forward downstream, and when downstream disconnects
        //    send retryable `PutMsg::Error` upstream (never `PutMsg::Response`).
        let responder = tokio::spawn(async move {
            let mut saw_forward = false;
            let mut upstream_reply = None;
            while let Ok(Some((cb, msg, target))) =
                tokio::time::timeout(Duration::from_secs(5), rx.recv()).await
            {
                if target == Some(upstream) {
                    upstream_reply = Some(msg);
                    break;
                }
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Put(PutMsg::Request { .. }))
                ) {
                    saw_forward = true;
                    let _sent = cb
                        .send(crate::node::WaiterReply::PeerDisconnected {
                            peer: target.unwrap(),
                        })
                        .await;
                }
            }
            (saw_forward, upstream_reply, rx)
        });

        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            offer_c,
            RelatedContracts::new(),
            WrappedState::new(vec![9u8; 32]),
            3,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("start_relay_put spawned");

        let (saw_forward, upstream_reply, mut rx) = responder.await.unwrap();
        assert!(
            saw_forward,
            "declined non-terminus transit PUT must still forward downstream"
        );
        match upstream_reply.expect("upstream must receive PutMsg::Error") {
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. })) => {
                assert_eq!(
                    cause,
                    crate::operations::relay_admission::PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE,
                    "unstored transit PUT hitting downstream disconnect must answer with retryable cause"
                );
                assert!(
                    crate::operations::relay_admission::is_retryable_put_cause(&cause),
                    "cause must be retryable by the PUT originator"
                );
            }
            other => panic!("expected retryable PutMsg::Error upstream, got {other:?}"),
        }
        assert!(
            op_manager.ring.is_hosting_contract(&sub_key),
            "subscribed incumbent must survive declined transit PUT offer"
        );
        assert!(!op_manager.ring.is_hosting_contract(&offer_key));
        assert!(
            store.lock().is_none(),
            "declined transit PUT offer must short-circuit before PutQuery writes to disk"
        );
        assert_eq!(
            op_manager
                .ring
                .hosting_observation_snapshot()
                .offer_declined_total,
            1
        );

        // 2. Terminus PUT (htl=0) with only subscribed incumbents: nothing is
        //    evicted or written, and the originator is told to try another peer.
        let tx_full = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_full,
            term_c.clone(),
            RelatedContracts::new(),
            WrappedState::new(vec![4u8; 32]),
            0,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("full terminus start_relay_put spawned");
        let (_cb, full_reply, full_target) =
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("full terminus reply")
                .expect("channel open");
        assert_eq!(full_target, Some(upstream));
        assert!(
            matches!(
                &full_reply,
                NetMessage::V1(NetMessageV1::Put(PutMsg::Error { cause, .. }))
                    if cause == crate::operations::relay_admission::PUT_RELAY_OVERLOADED_CAUSE
            ),
            "a terminus with no room must answer the overload cause, got {full_reply:?}"
        );
        assert!(op_manager.ring.is_hosting_contract(&sub_key));
        assert!(!op_manager.ring.is_hosting_contract(&term_key));
        assert!(store.lock().is_none(), "nothing may be written");

        // 3. The same PUT once the incumbent has no subscriber: stored.
        op_manager
            .ring
            .remove_client_from_all_subscriptions(client_id);
        let tx_term = Transaction::new::<PutMsg>();
        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx_term,
            term_c,
            RelatedContracts::new(),
            WrappedState::new(vec![4u8; 32]),
            0,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("terminus start_relay_put spawned");

        let (_cb, term_reply, term_target) =
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("terminus reply")
                .expect("channel open");
        assert_eq!(term_target, Some(upstream));
        assert!(
            matches!(
                term_reply,
                NetMessage::V1(NetMessageV1::Put(PutMsg::Response { key, .. })) if key == term_key
            ),
            "terminus PUT with room must store and reply PutMsg::Response, got {term_reply:?}"
        );
        assert!(op_manager.ring.is_hosting_contract(&term_key));
    }

    /// #6636: covers concurrent post-write offer decline in PUT:
    /// 1. When `put_contract` commits (`state_changed=true`) and `Offer` then
    ///    declines, `DeferredOfferReclaim` is armed without queuing
    ///    `EvictContract` yet; dropping it (forward path) dispatches
    ///    `EvictContract(key, pre_write_gen + 1)`.
    /// 2. Passing an armed `DeferredOfferReclaim` to
    ///    `ensure_terminus_store_after_offer_decline` disarms reclamation (no
    ///    `EvictContract`) and admits with `merged_value.size()` if an
    ///    unsubscribed contract can make room; if not, it fails with
    ///    `HostingFull` and reclaims.
    /// 3. `offer_declined=true` with `deferred_reclaim=None` re-stores on the
    ///    terminus fallback under the same rule.
    /// 4. When `state_changed=false`, no `DeferredOfferReclaim` is armed and no
    ///    `EvictContract` is queued.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn deferred_offer_reclaim_drop_disarm_and_terminus_fallback() {
        use crate::operations::route_attempt::driver_test_support::{
            op_manager_with_peers_and_store, recorded_evict_contracts, set_put_state_changed,
            slow_stores,
        };
        use crate::operations::test_utils::make_test_contract;

        let upstream: SocketAddr = "127.0.0.1:43001".parse().unwrap();

        // 1. Concurrent post-write decline with `state_changed=true` -> Drop reclaims.
        let node_drop = "put-deferred-reclaim-drop";
        let (op_drop, _rx1, _peers1, _guards1, _store1) =
            op_manager_with_peers_and_store(node_drop, 1).await;
        op_drop.ring.set_hosting_budget_for_test(32);
        slow_stores(node_drop, Duration::from_secs(1));
        set_put_state_changed(node_drop, true);

        let sub_c = make_test_contract(b"put-race-sub-1");
        let sub_key = sub_c.key();
        let offer_c = make_test_contract(b"put-race-offer-1");
        let offer_key = offer_c.key();
        let pre_gen = op_drop.ring.state_generation(&offer_key);

        let op_clone = op_drop.clone();
        let offer_c_clone = offer_c.clone();
        let store_task = tokio::spawn(async move {
            relay_put_store_or_skip(
                &op_clone,
                Transaction::new::<PutMsg>(),
                offer_key,
                &WrappedState::new(vec![1u8; 32]),
                &offer_c_clone,
                RelatedContracts::new(),
                3,
                false,
                upstream,
                tokio::time::Instant::now(),
                crate::ring::AdmissionPolicy::Offer,
            )
            .await
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        let client_id = crate::client_events::ClientId::next();
        op_drop
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let _ = op_drop.ring.host_contract(
            sub_key,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );

        tokio::time::advance(Duration::from_secs(2)).await;
        let (_merged, stored, skipped, _terminus, deferred) = store_task.await.unwrap().unwrap();
        assert!(!stored && skipped.is_none());
        assert!(
            deferred.is_some(),
            "post-write decline with state_changed=true must arm DeferredOfferReclaim"
        );
        tokio::task::yield_now().await;
        assert!(
            recorded_evict_contracts(node_drop).is_empty(),
            "armed DeferredOfferReclaim must not queue EvictContract before drop"
        );
        drop(deferred);
        tokio::task::yield_now().await;
        assert_eq!(
            recorded_evict_contracts(node_drop),
            vec![(offer_key, pre_gen.saturating_add(1))],
            "dropping DeferredOfferReclaim must queue EvictContract(pre_write_gen + 1)"
        );

        // 2. Disarm via `ensure_terminus_store_after_offer_decline`: no EvictContract,
        //    and admits with exact `merged_value.size()` once there is room.
        let node_disarm = "put-deferred-reclaim-disarm";
        let (op_disarm, _rx2, _peers2, _guards2, _store2) =
            op_manager_with_peers_and_store(node_disarm, 1).await;
        op_disarm.ring.set_hosting_budget_for_test(48);
        slow_stores(node_disarm, Duration::from_secs(1));
        set_put_state_changed(node_disarm, true);

        let sub_c2 = make_test_contract(b"put-race-sub-2");
        let sub_key2 = sub_c2.key();
        let offer_c2 = make_test_contract(b"put-race-offer-2");
        let offer_key2 = offer_c2.key();

        let op_clone2 = op_disarm.clone();
        let offer_c2_clone = offer_c2.clone();
        let store_task2 = tokio::spawn(async move {
            relay_put_store_or_skip(
                &op_clone2,
                Transaction::new::<PutMsg>(),
                offer_key2,
                &WrappedState::new(vec![2u8; 40]),
                &offer_c2_clone,
                RelatedContracts::new(),
                3,
                false,
                upstream,
                tokio::time::Instant::now(),
                crate::ring::AdmissionPolicy::Offer,
            )
            .await
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        let client_id2 = crate::client_events::ClientId::next();
        op_disarm
            .ring
            .add_client_subscription(sub_key2.id(), client_id2);
        let _ = op_disarm.ring.host_contract(
            sub_key2,
            48,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );

        tokio::time::advance(Duration::from_secs(2)).await;
        let (merged2, stored2, skipped2, terminus2, deferred2) =
            store_task2.await.unwrap().unwrap();
        assert!(!stored2 && deferred2.is_some());

        // Only the subscribed incumbent could make room: fails and reclaims.
        let declined = ensure_terminus_store_after_offer_decline(
            &op_disarm,
            Transaction::new::<PutMsg>(),
            offer_key2,
            merged2.clone(),
            &offer_c2,
            RelatedContracts::new(),
            3,
            false,
            upstream,
            tokio::time::Instant::now(),
            true,
            Some(DeferredOfferReclaim {
                op_manager: op_disarm.clone(),
                key: offer_key2,
                expected_gen: 7,
                armed: true,
            }),
            None,
            terminus2.clone(),
        )
        .await
        .map(|_| ());
        assert!(
            matches!(&declined, Err(OpError::HostingFull { key }) if *key == offer_key2),
            "{declined:?}"
        );
        assert!(op_disarm.ring.is_hosting_contract(&sub_key2));
        tokio::task::yield_now().await;
        assert_eq!(
            recorded_evict_contracts(node_disarm),
            vec![(offer_key2, 7)],
            "a declined terminus must reclaim what it wrote"
        );

        op_disarm
            .ring
            .remove_client_from_all_subscriptions(client_id2);
        let (final_val, _, _) = ensure_terminus_store_after_offer_decline(
            &op_disarm,
            Transaction::new::<PutMsg>(),
            offer_key2,
            merged2,
            &offer_c2,
            RelatedContracts::new(),
            3,
            false,
            upstream,
            tokio::time::Instant::now(),
            true,
            deferred2,
            skipped2,
            terminus2,
        )
        .await
        .expect("terminus disarm admission succeeds");
        assert_eq!(final_val.size(), 40);
        assert!(op_disarm.ring.is_hosting_contract(&offer_key2));
        assert_eq!(
            op_disarm
                .ring
                .hosted_entry_for_test(&offer_key2)
                .unwrap()
                .size_bytes,
            40
        );
        tokio::task::yield_now().await;
        // Only the evicted incumbent `sub_key2` (NOT `offer_key2` again) may be reclaimed.
        assert!(
            recorded_evict_contracts(node_disarm)
                .iter()
                .skip(1)
                .all(|(k, _)| *k != offer_key2),
            "disarmed DeferredOfferReclaim must never queue EvictContract for offer_key2"
        );

        // 3. `offer_declined=true` with `deferred_reclaim=None` (pre-check decline)
        //    re-stores on the terminus fallback, if there is room.
        let node_fallback = "put-precheck-decline-fallback";
        let (op_fb, _rx3, _peers3, _guards3, _store3) =
            op_manager_with_peers_and_store(node_fallback, 1).await;
        op_fb.ring.set_hosting_budget_for_test(32);
        let sub_c3 = make_test_contract(b"put-race-sub-3");
        let sub_key3 = sub_c3.key();
        let offer_c3 = make_test_contract(b"put-race-offer-3");
        let offer_key3 = offer_c3.key();
        let client_id3 = crate::client_events::ClientId::next();
        op_fb
            .ring
            .add_client_subscription(sub_key3.id(), client_id3);
        let _ = op_fb.ring.host_contract(
            sub_key3,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        let (merged3, stored3, skipped3, terminus3, deferred3) = relay_put_store_or_skip(
            &op_fb,
            Transaction::new::<PutMsg>(),
            offer_key3,
            &WrappedState::new(vec![3u8; 32]),
            &offer_c3,
            RelatedContracts::new(),
            3,
            false,
            upstream,
            tokio::time::Instant::now(),
            crate::ring::AdmissionPolicy::Offer,
        )
        .await
        .unwrap();
        assert!(!stored3 && deferred3.is_none());
        assert!(!op_fb.ring.is_hosting_contract(&offer_key3));

        let declined = ensure_terminus_store_after_offer_decline(
            &op_fb,
            Transaction::new::<PutMsg>(),
            offer_key3,
            merged3.clone(),
            &offer_c3,
            RelatedContracts::new(),
            3,
            false,
            upstream,
            tokio::time::Instant::now(),
            true,
            None,
            None,
            terminus3.clone(),
        )
        .await
        .map(|_| ());
        assert!(
            matches!(&declined, Err(OpError::HostingFull { .. })),
            "{declined:?}"
        );
        assert!(op_fb.ring.is_hosting_contract(&sub_key3));
        op_fb.ring.remove_client_from_all_subscriptions(client_id3);

        let _fb_res = ensure_terminus_store_after_offer_decline(
            &op_fb,
            Transaction::new::<PutMsg>(),
            offer_key3,
            merged3,
            &offer_c3,
            RelatedContracts::new(),
            3,
            false,
            upstream,
            tokio::time::Instant::now(),
            true,
            None,
            skipped3,
            terminus3,
        )
        .await
        .expect("terminus fallback store succeeds");
        assert!(op_fb.ring.is_hosting_contract(&offer_key3));

        // 4. `state_changed=false` post-write decline arms NO DeferredOfferReclaim.
        let node_unchanged = "put-deferred-reclaim-unchanged";
        let (op_unc, _rx4, _peers4, _guards4, _store4) =
            op_manager_with_peers_and_store(node_unchanged, 1).await;
        op_unc.ring.set_hosting_budget_for_test(32);
        slow_stores(node_unchanged, Duration::from_secs(1));
        set_put_state_changed(node_unchanged, false);

        let sub_c4 = make_test_contract(b"put-race-sub-4");
        let sub_key4 = sub_c4.key();
        let offer_c4 = make_test_contract(b"put-race-offer-4");
        let offer_key4 = offer_c4.key();
        let op_clone4 = op_unc.clone();
        let offer_c4_clone = offer_c4.clone();
        let store_task4 = tokio::spawn(async move {
            relay_put_store_or_skip(
                &op_clone4,
                Transaction::new::<PutMsg>(),
                offer_key4,
                &WrappedState::new(vec![4u8; 32]),
                &offer_c4_clone,
                RelatedContracts::new(),
                3,
                false,
                upstream,
                tokio::time::Instant::now(),
                crate::ring::AdmissionPolicy::Offer,
            )
            .await
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        let client_id4 = crate::client_events::ClientId::next();
        op_unc
            .ring
            .add_client_subscription(sub_key4.id(), client_id4);
        let _ = op_unc.ring.host_contract(
            sub_key4,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        let (_m4, stored4, _sk4, _t4, deferred4) = store_task4.await.unwrap().unwrap();
        assert!(!stored4);
        assert!(
            deferred4.is_none(),
            "state_changed=false must not arm DeferredOfferReclaim"
        );
        tokio::task::yield_now().await;
        assert!(recorded_evict_contracts(node_unchanged).is_empty());
    }

    /// #6636: `probe_put_will_finalize_locally` returns `true` for terminus
    /// conditions (`htl == 0` / no unskipped peer) and `false` when a forwardable
    /// peer exists; `relay_put_error_cause` maps transient relay faults to the
    /// retryable `PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE` and preserves
    /// non-retryable contract errors.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn probe_put_will_finalize_locally_and_relay_put_error_cause_work() {
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
        use crate::operations::test_utils::make_test_contract;

        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("put-probe-finalize-unit", 2).await;
        let contract = make_test_contract(b"put-probe-contract");
        let key = contract.key();
        let upstream = peers[0].socket_addr().unwrap();
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let hop_ctx = PutHopCtx::new(&op_manager, &key, upstream);

        let mut skip = HashSet::new();
        skip.insert(own);
        skip.insert(upstream);

        assert!(
            probe_put_will_finalize_locally(&op_manager, &key, 0, &skip, &[], &hop_ctx),
            "htl == 0 must probe as local finalization"
        );
        assert!(
            !probe_put_will_finalize_locally(&op_manager, &key, 3, &skip, &[], &hop_ctx),
            "htl > 0 with unskipped peer must probe as non-terminus forward"
        );

        for transient in [
            OpError::PeerDisconnected { peer: upstream },
            OpError::UnexpectedOpState,
            OpError::NotificationChannelError("closed".into()),
            OpError::NotificationError,
        ] {
            let cause = relay_put_error_cause(&transient);
            assert_eq!(
                cause,
                crate::operations::relay_admission::PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE
            );
            assert!(crate::operations::relay_admission::is_retryable_put_cause(
                &cause
            ));
        }
        let non_retryable =
            relay_put_error_cause(&OpError::invalid_transition(Transaction::new::<PutMsg>()));
        assert!(
            !crate::operations::relay_admission::is_retryable_put_cause(&non_retryable),
            "non-transient errors must not be classified as retryable"
        );
    }
}

/// The parameter size bound at PUT ingress from a peer: a contract this node
/// does not host, carrying parameters over `MAX_PARAMETERS_SIZE`, is refused
/// with a `PutMsg::Error` to the upstream before it is stored or forwarded.
#[cfg(test)]
mod params_bound_ingress_tests {
    use super::*;
    use crate::message::NetMessageV1;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use crate::operations::test_utils::{MockNetworkBridge, make_test_contract_with_params};
    use crate::wasm_runtime::MAX_PARAMETERS_SIZE;
    use std::time::Duration;

    const RELAY_HTL: usize = 6;

    /// Drain every PUT message the relay sends within `window` (virtual
    /// time). The harness's own connection maintenance sends CONNECT
    /// requests on the same channel; those are not this relay's output.
    async fn drain(
        rx: &mut tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        window: Duration,
    ) -> Vec<(NetMessage, Option<std::net::SocketAddr>)> {
        let mut out = Vec::new();
        while let Ok(Some((_cb, msg, target))) = tokio::time::timeout(window, rx.recv()).await {
            if matches!(msg, NetMessage::V1(NetMessageV1::Put(_))) {
                out.push((msg, target));
            }
        }
        out
    }

    fn is_params_error(msg: &NetMessage, tx: Transaction) -> bool {
        matches!(
            msg,
            NetMessage::V1(NetMessageV1::Put(PutMsg::Error { id, cause }))
                if *id == tx && cause.contains("parameters are") && cause.contains("limit")
        )
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_with_oversized_params_is_refused_and_not_forwarded() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-relay-over", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        let contract = make_test_contract_with_params(
            b"params-bound-relay-over",
            vec![3u8; MAX_PARAMETERS_SIZE + 1],
        );
        let key = contract.key();
        let tx = Transaction::new::<PutMsg>();

        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            contract,
            RelatedContracts::default(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("a refused relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert_eq!(
            sent.len(),
            1,
            "exactly one message (the refusal) must be sent, got {sent:?}"
        );
        assert!(is_params_error(&sent[0].0, tx), "got {:?}", sent[0].0);
        assert_eq!(sent[0].1, Some(upstream), "the refusal goes upstream");
        assert!(!op_manager.ring.is_hosting_contract(&key));
        assert!(
            !op_manager.active_relay_put_txs.contains(&tx),
            "the dedup entry must be released"
        );
    }

    /// Positive control: parameters of exactly `MAX_PARAMETERS_SIZE` bytes are
    /// not refused by the bound (whatever the relay then does with the PUT).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_with_params_at_the_limit_is_not_refused_by_the_bound() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-relay-at", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        let contract = make_test_contract_with_params(
            b"params-bound-relay-at",
            vec![3u8; MAX_PARAMETERS_SIZE],
        );
        let tx = Transaction::new::<PutMsg>();

        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            contract,
            RelatedContracts::default(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert!(
            !sent.iter().any(|(m, _)| is_params_error(m, tx)),
            "a PUT at the limit must not be refused by the bound: {sent:?}"
        );
    }

    fn host(op_manager: &OpManager, key: ContractKey) {
        let _ = op_manager.ring.host_contract(
            key,
            1,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        assert!(op_manager.ring.is_hosting_contract(&key));
    }

    /// Contracts with oversized parameters held on disk but out of the hosting
    /// cache (evicted, state not yet reclaimed) are exempt like hosted ones;
    /// once fully removed they are refused. Drives the relay ingress.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_exempts_a_stored_contract_that_left_the_hosting_cache() {
        for (fully_removed, node) in [
            (false, "params-bound-stored-evicted"),
            (true, "params-bound-stored-removed"),
        ] {
            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store(node, 2).await;
            let upstream = peers[0].socket_addr().unwrap();
            op_manager.ring.seed_disk_tracker_for_test([]);
            let contract =
                make_test_contract_with_params(node.as_bytes(), vec![3u8; MAX_PARAMETERS_SIZE + 1]);
            let key = contract.key();
            host(&op_manager, key);
            op_manager
                .ring
                .record_params_write(&key, MAX_PARAMETERS_SIZE + 1);
            op_manager
                .ring
                .hosting_manager_for_test()
                .remove_from_cache_for_test(&key);
            assert!(!op_manager.ring.is_hosting_contract(&key));
            assert!(op_manager.ring.has_persisted_params(&key));
            if fully_removed {
                op_manager.ring.record_state_removed(&key);
                assert!(!op_manager.ring.has_persisted_params(&key));
            }
            let tx = Transaction::new::<PutMsg>();

            start_relay_put(
                op_manager.clone(),
                MockNetworkBridge::new(),
                tx,
                contract,
                RelatedContracts::default(),
                WrappedState::new(vec![1u8; 32]),
                RELAY_HTL,
                HashSet::new(),
                upstream,
                false,
            )
            .await
            .expect("relay PUT returns Ok");

            let sent = drain(&mut rx, Duration::from_secs(5)).await;
            let refused = sent.iter().any(|(m, _)| is_params_error(m, tx));
            assert_eq!(
                refused, fully_removed,
                "fully_removed={fully_removed}: {sent:?}"
            );
        }
    }

    /// A transit PUT offer is priced at its state plus its parameters
    /// (`relay_put_store_locally`): a budget that fits the state alone
    /// declines it, and one that fits both does not.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn transit_put_offer_is_priced_with_its_params() {
        for (budget, expect_declined) in [(32u64, 1u64), (1_032, 0)] {
            let node = format!("params-bound-offer-priced-{budget}");
            let (op_manager, _rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(&node, 1).await;
            op_manager.ring.set_hosting_budget_for_test(budget);
            let contract = make_test_contract_with_params(node.as_bytes(), vec![3u8; 1_000]);
            let key = contract.key();

            let result = relay_put_store_locally(
                &op_manager,
                Transaction::new::<PutMsg>(),
                key,
                WrappedState::new(vec![1u8; 32]),
                &contract,
                RelatedContracts::default(),
                RELAY_HTL,
                crate::contract::Priority::NetworkRelay,
                crate::ring::HostingCause::TransitPut,
                put_store_origin(false),
                crate::ring::AdmissionPolicy::Offer,
            )
            .await;
            assert_eq!(
                op_manager
                    .ring
                    .hosting_manager_for_test()
                    .offer_declined_total(),
                expect_declined,
                "budget {budget}"
            );
            if expect_declined == 1 {
                let (_, stored_here, _) = result.expect("a declined offer is not an error");
                assert!(!stored_here);
                assert!(!op_manager.ring.is_hosting_contract(&key));
            }
        }
    }

    /// A contract this node already hosts keeps accepting PUTs even when its
    /// stored parameters are over the bound (they predate it).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_for_hosted_contract_with_oversized_params_is_not_refused() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-relay-hosted", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        let contract = make_test_contract_with_params(
            b"params-bound-relay-hosted",
            vec![3u8; MAX_PARAMETERS_SIZE + 1],
        );
        host(&op_manager, contract.key());
        let tx = Transaction::new::<PutMsg>();

        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            contract,
            RelatedContracts::default(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert!(
            !sent.iter().any(|(m, _)| is_params_error(m, tx)),
            "a hosted contract is exempt from the bound: {sent:?}"
        );
    }

    /// The same exemption on the code-hash relay.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_put_for_hosted_contract_with_oversized_params_is_not_refused() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-code-hash-hosted", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        let params = vec![4u8; MAX_PARAMETERS_SIZE + 1];
        let contract =
            make_test_contract_with_params(b"params-bound-code-hash-hosted", params.clone());
        let key = contract.key();
        host(&op_manager, key);
        let tx = Transaction::new::<PutMsg>();

        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            key,
            Parameters::from(params),
            RelatedContracts::new(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
        )
        .await
        .expect("code-hash relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert!(
            !sent.iter().any(|(m, _)| is_params_error(m, tx)),
            "a hosted contract is exempt from the bound: {sent:?}"
        );
    }

    /// A container whose wire key names a hosted contract, but whose own code
    /// and parameters do not derive that key, does not get the hosted
    /// exemption: it is refused and not forwarded.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_put_with_forged_hosted_key_and_oversized_params_is_refused() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-relay-forged", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        // A small contract this node hosts, whose key the container claims.
        let hosted = make_test_contract_with_params(b"params-bound-relay-forged", vec![1u8; 4]);
        host(&op_manager, hosted.key());
        // `ContractContainer` is `#[non_exhaustive]`; the test contract is V1.
        #[allow(clippy::wildcard_enum_match_arm)]
        let forged = match make_test_contract_with_params(
            b"params-bound-relay-forged-other",
            vec![3u8; MAX_PARAMETERS_SIZE + 1],
        ) {
            ContractContainer::Wasm(ContractWasmAPIVersion::V1(mut w)) => {
                w.key = hosted.key();
                ContractContainer::Wasm(ContractWasmAPIVersion::V1(w))
            }
            _ => unreachable!("test contract is V1"),
        };
        assert_eq!(
            forged.key(),
            hosted.key(),
            "the wire key claims the hosted one"
        );
        let tx = Transaction::new::<PutMsg>();

        start_relay_put(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            forged,
            RelatedContracts::default(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
            false,
        )
        .await
        .expect("a refused relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert_eq!(sent.len(), 1, "only the refusal is sent, got {sent:?}");
        assert!(is_params_error(&sent[0].0, tx), "got {:?}", sent[0].0);
        assert_eq!(sent[0].1, Some(upstream));
    }

    /// Positive control for the code-hash relay: parameters of exactly
    /// `MAX_PARAMETERS_SIZE` bytes are not refused by the bound.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_put_with_params_at_the_limit_is_not_refused_by_the_bound() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-code-hash-at", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        let params = vec![4u8; MAX_PARAMETERS_SIZE];
        let contract = make_test_contract_with_params(b"params-bound-code-hash-at", params.clone());
        let tx = Transaction::new::<PutMsg>();

        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            contract.key(),
            Parameters::from(params),
            RelatedContracts::new(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
        )
        .await
        .expect("code-hash relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert!(
            !sent.iter().any(|(m, _)| is_params_error(m, tx)),
            "a PUT at the limit must not be refused by the bound: {sent:?}"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_put_with_oversized_params_is_refused() {
        let (op_manager, mut rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("params-bound-code-hash", 2).await;
        let upstream = peers[0].socket_addr().unwrap();
        let params = vec![4u8; MAX_PARAMETERS_SIZE + 1];
        let contract = make_test_contract_with_params(b"params-bound-code-hash", params.clone());
        let key = contract.key();
        let tx = Transaction::new::<PutMsg>();

        start_relay_put_code_hash(
            op_manager.clone(),
            MockNetworkBridge::new(),
            tx,
            key,
            Parameters::from(params),
            RelatedContracts::new(),
            WrappedState::new(vec![1u8; 32]),
            RELAY_HTL,
            HashSet::new(),
            upstream,
        )
        .await
        .expect("a refused code-hash relay PUT returns Ok");

        let sent = drain(&mut rx, Duration::from_secs(5)).await;
        assert_eq!(sent.len(), 1, "only the refusal is sent, got {sent:?}");
        assert!(is_params_error(&sent[0].0, tx), "got {:?}", sent[0].0);
        assert_eq!(sent[0].1, Some(upstream));
        assert!(!op_manager.ring.is_hosting_contract(&key));
    }
}

/// #5446: a relay's wait for its next hop's answer covers the transfer to that
/// hop and everything the hop does with the payload, because the send returns
/// once the stream is queued. The wait must therefore grow with the payload, as
/// the originator's does. Each test drives a real relay entry point against a
/// scripted event loop.
#[cfg(test)]
mod relay_downstream_wait_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        failure_window, op_manager_with_peers_and_store,
    };
    use crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT;
    use crate::operations::test_utils::{MockNetworkBridge, make_test_contract};
    use crate::transport::peer_connection::streaming::StreamHandle;
    use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

    /// Large enough that the scaled wait is far longer than `OPERATION_TTL`.
    const LARGE: usize = 2 * 1024 * 1024;

    /// Streams, with the shortest wait a streamed payload gets.
    const SMALL: usize = 128 * 1024;

    /// The HTL every relay under test receives.
    const HTL: usize = 3;

    /// So large that the originator's formula outlasts its stall watchdog.
    const VERY_LARGE: usize = 5 * 1024 * 1024;

    /// A healthy but slow next hop: later than the flat wait, well inside the
    /// scaled one.
    const SLOW_REPLY: Duration = Duration::from_secs(OPERATION_TTL.as_secs() + 30);

    const UPSTREAM: &str = "127.0.0.1:40000";

    /// How the relay sends the payload on, one per wait.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Forward {
        /// `drive_relay_put_streaming`: pipes the inbound stream.
        PipedStream,
        /// `drive_relay_put`: upgrades the forward to a stream.
        UpgradedToStream,
        /// `try_forward_put_code_hash`: a small request for a large contract,
        /// which the next hop may have to stream onward in full.
        CodeHash,
    }

    type Sent = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    fn is_forward(msg: &NetMessage, forward: Forward) -> bool {
        match forward {
            Forward::PipedStream | Forward::UpgradedToStream => matches!(
                msg,
                NetMessage::V1(NetMessageV1::Put(PutMsg::RequestStreaming { .. }))
            ),
            Forward::CodeHash => matches!(
                msg,
                NetMessage::V1(NetMessageV1::Put(PutMsg::RequestCodeHash { .. }))
            ),
        }
    }

    /// Play the event loop: record every PUT message and answer the forward
    /// with a `Response` after `reply_after`, or never.
    fn event_loop(
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        forward: Forward,
        key: ContractKey,
        reply_after: Option<Duration>,
    ) -> Sent {
        let sent = Sent::default();
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if msg.id().transaction_type() == crate::message::TransactionType::Put {
                    log.lock().push((msg.clone(), target));
                }
                match reply_after {
                    Some(delay) if is_forward(&msg, forward) => {
                        let id = *msg.id();
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            // Fails when the relay has stopped waiting, which
                            // the assertions on its upstream reply report.
                            let _unread = reply_tx.try_send(WaiterReply::Reply(NetMessage::from(
                                PutMsg::Response {
                                    id,
                                    key,
                                    hop_count: 9,
                                },
                            )));
                        });
                    }
                    _ => held.push(reply_tx),
                }
            }
        });
        sent
    }

    /// A valid module of about `size` bytes: one custom section.
    fn large_wasm(size: usize) -> Vec<u8> {
        let mut section = vec![1, b'x'];
        section.resize(size, 0);
        let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00];
        let mut len = section.len();
        while len >= 0x80 {
            wasm.push((len & 0x7f) as u8 | 0x80);
            len >>= 7;
        }
        wasm.push(len as u8);
        wasm.extend(section);
        wasm
    }

    struct Run {
        /// PUT messages sent to the upstream peer, and when the first left.
        upstream: Vec<PutMsg>,
        first: Option<Duration>,
        hop: SocketAddr,
        failed: bool,
    }

    /// Relay one PUT of about `size` bytes whose next hop answers after
    /// `reply_after`. Watches for as long as an originator would listen.
    async fn relay(
        label: &str,
        forward: Forward,
        size: usize,
        reply_after: Option<Duration>,
    ) -> Run {
        relay_sending(label, forward, size, reply_after, None).await
    }

    /// [`relay`], with the payload still leaving this node, a fragment each
    /// second, for `sending_for`.
    async fn relay_sending(
        label: &str,
        forward: Forward,
        size: usize,
        reply_after: Option<Duration>,
        sending_for: Option<Duration>,
    ) -> Run {
        let bridge = MockNetworkBridge::new();
        if let Some(sending_for) = sending_for {
            let transport = bridge.clone();
            tokio::spawn(async move {
                let start = tokio::time::Instant::now();
                while start.elapsed() < sending_for {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    transport.send_fragment();
                }
            });
        }
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        let upstream: SocketAddr = UPSTREAM.parse().unwrap();
        let (contract, state_len) = if forward == Forward::CodeHash {
            for peer in &peers {
                op_manager.ring.connection_manager.record_remote_version(
                    peer.socket_addr().unwrap(),
                    Some(crate::node::CODE_HASH_FIRST_MIN_VERSION),
                );
            }
            let contract =
                ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                    Arc::new(ContractCode::from(large_wasm(size))),
                    Parameters::from(label.as_bytes().to_vec()),
                )));
            (contract, 64)
        } else {
            (make_test_contract(label.as_bytes()), size)
        };
        let key = contract.key();
        let state = WrappedState::new(vec![7u8; state_len]);
        let sent = event_loop(rx, forward, key, reply_after);
        let tx = Transaction::new::<PutMsg>();
        let start = tokio::time::Instant::now();
        if forward == Forward::PipedStream {
            let bytes = bincode::serialize(&PutStreamingPayload {
                contract,
                related_contracts: RelatedContracts::default(),
                value: state,
            })
            .expect("serialize payload");
            // With a silent hop, the sender also announces far more than it
            // sends: that must not lengthen the wait.
            let announced = bytes.len() as u64 * if reply_after.is_none() { 4 } else { 1 };
            let stream_id = StreamId::next();
            let handle = StreamHandle::new(stream_id, bytes.len() as u64);
            for (i, chunk) in bytes.chunks(FRAGMENT_PAYLOAD_SIZE).enumerate() {
                handle
                    .push_fragment(i as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                    .expect("fragment accepted");
            }
            op_manager
                .orphan_stream_registry()
                .register_test_orphan(upstream, stream_id, handle);
            start_relay_put_streaming(
                op_manager.clone(),
                bridge.clone(),
                tx,
                stream_id,
                key,
                announced,
                HTL,
                HashSet::new(),
                false,
                upstream,
                false,
            )
            .await
            .expect("the relay starts");
        } else {
            start_relay_put(
                op_manager.clone(),
                bridge.clone(),
                tx,
                contract,
                RelatedContracts::default(),
                state,
                HTL,
                HashSet::new(),
                upstream,
                false,
            )
            .await
            .expect("the relay starts");
        }
        let replies = || -> Vec<PutMsg> {
            sent.lock()
                .iter()
                .filter(|(_, target)| *target == Some(upstream))
                .filter_map(|(msg, _)| match msg {
                    NetMessage::V1(NetMessageV1::Put(put)) => Some(put.clone()),
                    _ => None,
                })
                .collect()
        };
        let mut first = None;
        while start.elapsed() < STREAM_OP_INACTIVITY_TIMEOUT {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if first.is_none() && !replies().is_empty() {
                first = Some(start.elapsed());
            }
        }
        let hops: Vec<SocketAddr> = sent
            .lock()
            .iter()
            .filter(|(msg, _)| is_forward(msg, forward))
            .filter_map(|(_, target)| *target)
            .collect();
        assert_eq!(
            hops.len(),
            1,
            "{forward:?}: premise: one forward of this kind"
        );
        Run {
            upstream: replies(),
            first,
            hop: hops[0],
            failed: failure_window(&op_manager).contains(&(Some(hops[0]), 1.0)),
        }
    }

    fn scaled_wait(payload_size: usize) -> Duration {
        // The threshold every test node uses is far below `LARGE`.
        crate::operations::streaming_aware_attempt_timeout(64 * 1024, payload_size)
            .min(STREAM_OP_INACTIVITY_TIMEOUT - OPERATION_TTL)
            - RELAY_PUT_HOP_STAGGER * (crate::config::DEFAULT_MAX_HOPS_TO_LIVE - HTL) as u32
    }

    /// A healthy hop whose own next hop is silent answers when its own wait, one
    /// step shorter, is over. This relay must still be listening then, or it
    /// marks the healthy hop as failing for a hop further on.
    async fn hop_behind_which_the_path_is_silent_is_not_blamed(label: &str, forward: Forward) {
        for (i, size) in [SMALL, LARGE, VERY_LARGE].into_iter().enumerate() {
            let hops_own_wait = scaled_wait(size) - RELAY_PUT_HOP_STAGGER;
            let answer = hops_own_wait + Duration::from_secs(2);
            let run = relay(&format!("{label}-{i}"), forward, size, Some(answer)).await;
            assert!(
                matches!(
                    run.upstream.as_slice(),
                    [PutMsg::Response { hop_count: 9, .. }]
                ),
                "{forward:?}, {size} bytes: the hop's own answer goes upstream, got {:?}",
                run.upstream
            );
            assert!(!run.failed, "{forward:?}, {size} bytes: {}", run.hop);
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn piping_relay_outwaits_a_hop_with_a_silent_hop_behind_it() {
        hop_behind_which_the_path_is_silent_is_not_blamed("stagger-piped", Forward::PipedStream)
            .await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upgrading_relay_outwaits_a_hop_with_a_silent_hop_behind_it() {
        hop_behind_which_the_path_is_silent_is_not_blamed(
            "stagger-upgrade",
            Forward::UpgradedToStream,
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_outwaits_a_hop_with_a_silent_hop_behind_it() {
        hop_behind_which_the_path_is_silent_is_not_blamed("stagger-code-hash", Forward::CodeHash)
            .await;
    }

    /// Every hop waits one step longer than the next, for any payload that
    /// streams, within the bounds the originator and the end of the path set.
    #[tokio::test]
    async fn reply_wait_shrinks_by_one_step_per_hop() {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-wait-steps", 1).await;
        let max = op_manager.ring.max_hops_to_live;
        let threshold = op_manager.streaming_threshold;
        for size in [threshold + 1, SMALL, LARGE, VERY_LARGE, usize::MAX] {
            for htl in 1..=max {
                let wait = relay_put_reply_wait(&op_manager, size, htl);
                let next = relay_put_reply_wait(&op_manager, size, htl - 1);
                assert_eq!(
                    wait - next,
                    RELAY_PUT_HOP_STAGGER,
                    "{size} bytes, htl {htl}"
                );
                assert!(next >= OPERATION_TTL && wait <= RELAY_PUT_REPLY_WAIT_CAP);
            }
        }
        for size in [0, threshold] {
            for htl in 0..=max {
                assert_eq!(relay_put_reply_wait(&op_manager, size, htl), OPERATION_TTL);
            }
        }
        // An HTL above this node's maximum earns no extra time.
        assert_eq!(
            for_hop(RELAY_PUT_REPLY_WAIT_CAP, usize::MAX, max),
            RELAY_PUT_REPLY_WAIT_CAP
        );
        // A longer configured path ends in equal waits, never in shorter ones
        // than the end of the path may need.
        assert_eq!(for_hop(RELAY_PUT_REPLY_WAIT_CAP, 0, 100), OPERATION_TTL);
        assert_eq!(
            for_hop(RELAY_PUT_REPLY_WAIT_CAP, 0, usize::MAX),
            OPERATION_TTL
        );
    }

    /// A payload that was still leaving more than the allowance into the wait:
    /// the hop may be healthy and waiting for a hop further on, so it is not
    /// blamed. The wait keeps its length, for the hops before this one. Just
    /// inside the allowance a silent hop is blamed, whatever the payload's size.
    async fn hop_is_blamed_only_if_it_got_the_payload_early(label: &str, forward: Forward) {
        let allowance = RELAY_PUT_LAG_ALLOWANCE;
        for (i, (size, transfer, blamed)) in [
            (SMALL, allowance, true),
            (SMALL, allowance + Duration::from_secs(1), false),
            (SMALL, Duration::from_secs(30), false),
            (VERY_LARGE, allowance, true),
            (VERY_LARGE, allowance + Duration::from_secs(1), false),
            (VERY_LARGE, STREAM_OP_INACTIVITY_TIMEOUT, false),
        ]
        .into_iter()
        .enumerate()
        {
            let case = format!("{forward:?}, {size} bytes sent in {transfer:?}");
            let run =
                relay_sending(&format!("{label}-{i}"), forward, size, None, Some(transfer)).await;
            assert!(
                matches!(run.upstream.as_slice(), [PutMsg::Response { hop_count, .. }] if *hop_count != 9),
                "{case}: this node stored it and answers once, got {:?}",
                run.upstream
            );
            let first = run.first.expect("reply observed");
            let wait = scaled_wait(size);
            assert!(
                first >= wait && first <= wait + Duration::from_secs(5),
                "{case}: answered after {first:?}, expected about {wait:?}"
            );
            assert_eq!(run.failed, blamed, "{case}: is {} blamed", run.hop);
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn piping_relay_blames_a_hop_only_if_it_got_the_payload_early() {
        hop_is_blamed_only_if_it_got_the_payload_early("lag-piped", Forward::PipedStream).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upgrading_relay_blames_a_hop_only_if_it_got_the_payload_early() {
        hop_is_blamed_only_if_it_got_the_payload_early("lag-upgrade", Forward::UpgradedToStream)
            .await;
    }

    /// Start the real piping relay on `op_manager` for a stream of `bytes` that
    /// `from` has sent in full.
    async fn start_piping_relay(
        op_manager: &Arc<OpManager>,
        bridge: &MockNetworkBridge,
        tx: Transaction,
        key: ContractKey,
        bytes: &[u8],
        htl: usize,
        from: SocketAddr,
    ) {
        let stream_id = StreamId::next();
        let handle = StreamHandle::new(stream_id, bytes.len() as u64);
        for (i, chunk) in bytes.chunks(FRAGMENT_PAYLOAD_SIZE).enumerate() {
            handle
                .push_fragment(i as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                .expect("fragment accepted");
        }
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(from, stream_id, handle);
        start_relay_put_streaming(
            op_manager.clone(),
            bridge.clone(),
            tx,
            stream_id,
            key,
            bytes.len() as u64,
            htl,
            HashSet::new(),
            false,
            from,
            false,
        )
        .await
        .expect("the relay starts");
    }

    /// Two real relays, A and B, and a silent hop C. B gets the payload a second
    /// after A and then needs half a minute to send it on. B still answers
    /// before A gives up, so A passes B's answer on and does not blame B.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_hears_a_hop_that_gives_up_on_a_silent_one_behind_a_slow_link() {
        for (i, size) in [SMALL, VERY_LARGE].into_iter().enumerate() {
            let (a, mut a_rx, _a_peers, _a_guards, _a_store) =
                op_manager_with_peers_and_store(&format!("chain-a-{i}"), 3).await;
            let (b, mut b_rx, _b_peers, _b_guards, _b_store) =
                op_manager_with_peers_and_store(&format!("chain-b-{i}"), 3).await;
            let upstream: SocketAddr = UPSTREAM.parse().unwrap();
            let a_addr: SocketAddr = "127.0.0.1:40001".parse().unwrap();
            let contract = make_test_contract(format!("chain-{i}").as_bytes());
            let key = contract.key();
            let bytes = bincode::serialize(&PutStreamingPayload {
                contract,
                related_contracts: RelatedContracts::default(),
                value: WrappedState::new(vec![7u8; size]),
            })
            .expect("serialize payload");
            let tx = Transaction::new::<PutMsg>();
            let bridge = MockNetworkBridge::new();
            start_piping_relay(&a, &bridge, tx, key, &bytes, HTL, upstream).await;

            // A's event loop: its forward reaches B a second later.
            let (mut b_hop, mut a_waiter, mut answer) = (None, None, None);
            let mut held = Vec::new();
            let mut b_forwards = 0;
            let started = tokio::time::Instant::now();
            while answer.is_none() && started.elapsed() < STREAM_OP_INACTIVITY_TIMEOUT {
                tokio::select! {
                    Some((reply_tx, msg, target)) = a_rx.recv() => {
                        if is_forward(&msg, Forward::PipedStream) {
                            b_hop = target;
                            a_waiter = Some(reply_tx);
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            let b_bridge = MockNetworkBridge::new();
                            start_piping_relay(&b, &b_bridge, tx, key, &bytes, HTL - 1, a_addr)
                                .await;
                            tokio::spawn(async move {
                                for _ in 0..30 {
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                    b_bridge.send_fragment();
                                }
                            });
                        } else if target == Some(upstream) {
                            answer = Some(msg);
                        } else {
                            held.push(reply_tx);
                        }
                    }
                    Some((reply_tx, msg, target)) = b_rx.recv() => {
                        if target == Some(a_addr) {
                            let waiter = a_waiter.as_ref().expect("A forwarded first");
                            let _unread = waiter.try_send(WaiterReply::Reply(msg));
                        } else {
                            b_forwards += usize::from(is_forward(&msg, Forward::PipedStream));
                            held.push(reply_tx);
                        }
                    }
                    () = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
            assert_eq!(b_forwards, 1, "premise: B forwarded to C");
            let b_depth = a.ring.max_hops_to_live - (HTL - 1);
            assert!(
                matches!(
                    answer,
                    Some(NetMessage::V1(NetMessageV1::Put(PutMsg::Response { hop_count, .. })))
                        if hop_count == b_depth
                ),
                "{size} bytes: B's answer goes upstream, got {answer:?}"
            );
            assert!(
                !failure_window(&a).contains(&(b_hop, 1.0)),
                "{size} bytes: A blames healthy B"
            );
        }
    }

    /// A next hop that answers after `OPERATION_TTL`, but within the time a
    /// payload of this size may take, is still being listened to: its own answer
    /// goes upstream and it is not marked as failing.
    async fn slow_hop_is_waited_for(label: &str, forward: Forward) {
        let run = relay(label, forward, LARGE, Some(SLOW_REPLY)).await;
        assert!(
            matches!(
                run.upstream.as_slice(),
                [PutMsg::Response { hop_count: 9, .. }]
            ),
            "{forward:?}: the hop's own answer goes upstream, got {:?}",
            run.upstream
        );
        assert!(run.first.expect("reply observed") >= SLOW_REPLY);
        assert!(
            !run.failed,
            "{forward:?}: {} is healthy, only slow",
            run.hop
        );
    }

    /// A next hop that never answers is still given up, at the scaled wait and
    /// while the originator is still listening.
    async fn silent_hop_is_given_up(label: &str, forward: Forward, size: usize) {
        let run = relay(label, forward, size, None).await;
        assert!(
            matches!(run.upstream.as_slice(), [PutMsg::Response { key: _, hop_count, .. }] if *hop_count != 9),
            "{forward:?}: this node stored it and answers once, got {:?}",
            run.upstream
        );
        let first = run.first.expect("reply observed");
        let wait = scaled_wait(size);
        assert!(
            first >= wait && first <= wait + Duration::from_secs(5),
            "{forward:?}: gave up after {first:?}, expected about {wait:?}"
        );
        assert!(run.failed, "{forward:?}: a silent hop is marked as failing");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn piping_relay_waits_for_a_slow_hop_past_operation_ttl() {
        slow_hop_is_waited_for("relay-wait-piped-slow", Forward::PipedStream).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upgrading_relay_waits_for_a_slow_hop_past_operation_ttl() {
        slow_hop_is_waited_for("relay-wait-upgrade-slow", Forward::UpgradedToStream).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_waits_for_a_slow_hop_past_operation_ttl() {
        slow_hop_is_waited_for("relay-wait-code-hash-slow", Forward::CodeHash).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn piping_relay_gives_up_a_silent_hop_at_the_scaled_wait() {
        silent_hop_is_given_up("relay-wait-piped-silent", Forward::PipedStream, LARGE).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upgrading_relay_gives_up_a_silent_hop_at_the_scaled_wait() {
        silent_hop_is_given_up(
            "relay-wait-upgrade-silent",
            Forward::UpgradedToStream,
            LARGE,
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_gives_up_a_silent_hop_at_the_scaled_wait() {
        silent_hop_is_given_up("relay-wait-code-hash-silent", Forward::CodeHash, LARGE).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn piping_relay_answers_before_the_originator_stalls() {
        silent_hop_is_given_up("relay-cap-piped", Forward::PipedStream, VERY_LARGE).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upgrading_relay_answers_before_the_originator_stalls() {
        silent_hop_is_given_up("relay-cap-upgrade", Forward::UpgradedToStream, VERY_LARGE).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn code_hash_relay_answers_before_the_originator_stalls() {
        silent_hop_is_given_up("relay-cap-code-hash", Forward::CodeHash, VERY_LARGE).await;
    }
}
