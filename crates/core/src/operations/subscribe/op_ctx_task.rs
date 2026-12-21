//! Task-per-transaction SUBSCRIBE drivers.
//!
//! Each entry point — client-initiated, executor auto-subscribe,
//! renewal, relay — owns its routing state in task locals. There is
//! no `ops.subscribe` DashMap; per-node dedup is enforced via
//! `OpManager.active_relay_subscribe_txs`.
//!
//! # Architecture
//!
//! 1. [`super::prepare_initial_request`] decides target peer vs
//!    local-completion vs give-up.
//! 2. Network target: loop calls [`OpCtx::send_and_await`][ocx] with
//!    a **fresh `Transaction` per attempt** (required by
//!    `send_and_await`'s single-use-per-tx contract). Replies route
//!    via the SUBSCRIBE bypass in `handle_pure_network_message_v1`.
//! 3. `Subscribed` → delivers via `result_router_tx` keyed by
//!    `client_tx`.
//! 4. `NotFound` → breadth retry → fresh k_closest → exhaustion.
//! 5. `send_and_await` timeout → treated as peer timeout.
//!
//! # Client-visible tx vs per-attempt tx
//!
//! - **`client_tx`**: allocated once by the WS handler, registered
//!   with `ch_outbound.waiting_for_transaction_result`, delivered to
//!   via `result_router_tx`. Never passed to `send_and_await`.
//! - **`attempt_tx`**: fresh per retry. Used for the wire Request,
//!   the `OpCtx`, and the `pending_op_results` callback slot.
//!
//! The split is mandatory: `OpCtx::send_and_await` fires once per
//! Transaction.
//!
//! [ocx]: crate::operations::OpCtx::send_and_await

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use freenet_stdlib::client_api::{ContractResponse, ErrorKind, HostResponse};
use freenet_stdlib::prelude::ContractInstanceId;

use crate::client_events::HostResult;
use crate::config::{GlobalExecutor, GlobalRng, OPERATION_TTL};
use crate::message::{NetMessage, NetMessageV1, Transaction};
use crate::node::OpManager;
use crate::operations::{OpError, VisitedPeers};
use crate::ring::{PeerKeyLocation, RingError};

use crate::operations::op_ctx::reply_key_matches_request;

use super::{
    InitialRequest, InterestOwner, MAX_BREADTH, MAX_RETRIES, RETRY_BASE_DELAY, SubscribeMsg,
    SubscribeMsgResult, complete_local_subscription, prepare_initial_request,
};

/// Advertised hosts a SUBSCRIBE terminus forwards to before giving up
/// (hosting redesign piece C, invariant 5). The relay is single-shot, so
/// the consult likewise forwards to just the closest advertised host.
const TERMINAL_CONSULT_HOSTS: usize = 1;

/// Start a client-initiated subscribe, returning as soon as the task has
/// been spawned (mirrors legacy `subscribe_with_id` timing).
///
/// The caller must have already registered a result waiter for `client_tx`
/// via `op_manager.ch_outbound.waiting_for_transaction_result` or
/// `waiting_for_subscription_result`. This function does NOT touch the
/// waiter; it only drives the ring/network side and publishes the terminal
/// result to `result_router_tx` keyed by `client_tx`.
///
/// Returns `Ok(client_tx)` once the task has been spawned. The spawned task
/// owns the rest of the subscribe lifetime.
pub(crate) async fn start_client_subscribe(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_tx: Transaction,
) -> Result<Transaction, OpError> {
    // Phase 7 egress self-block (#4300): refuse to originate a
    // SUBSCRIBE for a contract this node has banned, BEFORE spawning
    // the driver, so we don't register interest in something we have
    // decided to reject. Mirrors the receive-side `SubscribeMsg::Request`
    // drop in node.rs (PR #4299). The client gets a typed
    // `ContractBanned` error.
    crate::operations::reject_if_contract_banned(&op_manager, &instance_id)?;

    tracing::debug!(
        tx = %client_tx,
        contract = %instance_id,
        "subscribe: spawning client-initiated task"
    );

    // Spawn the driver. The task is fire-and-forget from this function's
    // perspective — failures are delivered to the client via
    // `result_router_tx`, not via the return value of this function, to
    // match legacy `request_subscribe` behaviour (it pushes the op via
    // `notify_op_change` and returns `Ok(())` immediately, letting the
    // event loop drive the rest).
    //
    // Not registered with `BackgroundTaskMonitor`: per the decision tree
    // in `.claude/rules/code-style.md` under "WHEN spawning tasks with
    // `GlobalExecutor::spawn`", the monitor is for tasks that must run
    // for the node's lifetime. This driver is per-transaction and
    // terminates on its own via one of:
    //
    //   1. Happy path: `send_and_await` returns a terminal reply, loop exits.
    //   2. Exhaustion path: `advance_to_next_peer` returns `None`, loop exits.
    //   3. Per-attempt timeout: each `send_and_await` is wrapped in
    //      `tokio::time::timeout(OPERATION_TTL, ...)`; a timed-out attempt
    //      advances to the next peer or falls into the exhaustion path.
    //   4. `OpCtx::send_and_await` infrastructure error (executor channel
    //      closed / receiver dropped): surfaces as `DriverOutcome::InfrastructureError`
    //      and exits via `deliver_outcome`.
    //
    // Amplification ceiling: the WS SUBSCRIBE request path enforces
    // `contract::executor::MAX_SUBSCRIPTIONS_PER_CLIENT` upstream via
    // `notify_contract_handler(RegisterSubscriberListener)` →
    // `runtime.rs:623` (Executor::register_subscription), which rejects
    // the registration BEFORE `subscribe_with_id` is called. A client
    // that tries to open more than `MAX_SUBSCRIPTIONS_PER_CLIENT`
    // in-flight subscribes gets a `SubscriberLimit` error from the
    // contract handler and never reaches this spawn site. In-flight
    // task count is therefore bounded by
    // `num_clients * MAX_SUBSCRIPTIONS_PER_CLIENT`, not unbounded.
    //
    // Leak detection: if the driver somehow gets stuck without exiting
    // any of the four paths above, `test_pending_op_results_bounded`
    // (which watches `pending_op_inserts - pending_op_removes`) will
    // flag the leak during simulation tests. Because every
    // `send_and_await` attempt both inserts (via `handle_op_execution`)
    // and removes (via `release_pending_op_slot`) a `pending_op_results`
    // slot, a stuck task would show up as a widening insert/remove gap.
    // Atomic admission gate + counter bump (closes the drain race
    // window). See `OpManager::admit_client_op` for the race
    // analysis. The guard is held for the lifetime of the spawned
    // driver. (`run_client_subscribe` is also called inline from
    // PUT's blocking_subscribe path; that caller is already counted
    // under PUT's guard, so we attach the guard only at the spawned
    // entry, not inside `run_client_subscribe`.)
    let inflight_guard = match op_manager.admit_client_op() {
        Some(g) => g,
        None => return Err(OpError::NodeShuttingDown),
    };
    GlobalExecutor::spawn(async move {
        let _inflight_guard = inflight_guard;
        run_client_subscribe(op_manager, instance_id, client_tx).await;
    });

    Ok(client_tx)
}

/// Drive a client-initiated subscribe to completion and publish the result
/// to `result_router_tx` keyed by `client_tx`.
///
/// Runs inside a spawned task. Never panics — any error is converted into
/// a `HostResult::Err` and delivered through `result_router_tx`.
///
/// `pub(crate)` so PUT's driver can `.await` this inline for
/// blocking-subscribe children without spawning a separate task.
pub(crate) async fn run_client_subscribe(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_tx: Transaction,
) {
    // `is_renewal=false` here is hard-wired: every caller of this entry
    // point is a fresh client-style subscribe (WS, sub-op fallback) that
    // needs the responder to send state. Renewals call
    // [`run_renewal_subscribe`] directly, which goes through
    // [`drive_client_subscribe_inner`] with `is_renewal=true` AND a
    // different delivery path (returned outcome instead of
    // `result_router_tx`).
    let outcome = drive_client_subscribe(
        op_manager.clone(),
        instance_id,
        client_tx,
        /* is_renewal */ false,
        InterestOwner::Clients,
        /* first_hop */ None,
        &[],
    )
    .await;
    deliver_outcome(&op_manager, client_tx, instance_id, outcome);
}

/// Outcome of a renewal subscribe (`ring::connection_maintenance`).
///
/// Renewals do not deliver through `result_router_tx`; the renewal task
/// owns its own outcome observation for backoff bookkeeping
/// (`SubscriptionRecoveryGuard`) and `subscription_renewal_outcome`
/// telemetry. This enum carries the three semantic buckets the renewal
/// site needs to distinguish:
///
/// - [`Self::Success`]: a `Subscribed` reply was received (or local
///   completion) — record success, clear backoff.
/// - [`Self::Failed`]: subscribe could not complete (no peers, exhausted
///   retries, downstream errors) — record failure, apply backoff. The
///   `reason` field is opaque telemetry text — DO NOT parse it.
/// - [`Self::ChannelCongestion`]: a notification-channel error was
///   raised. Both [`OpError::NotificationError`] and
///   [`OpError::NotificationChannelError`] route here. Treated as a
///   local resource issue, NOT a protocol failure — clear pending mark
///   without penalising the contract on backoff.
///
/// Note on the channel-congestion bucket: the legacy `ring.rs` renewal
/// site only matched [`OpError::NotificationChannelError`] for the
/// no-penalty arm. The driver renewal driver also routes
/// [`OpError::NotificationError`] (returned from
/// [`mpsc::Sender::send`]'s `Err(SendError(_))` via [`OpError::from`])
/// into [`Self::ChannelCongestion`] because both indicate the same
/// underlying condition (a bounded notification channel could not
/// accept the operation). Treating them differently was a legacy
/// asymmetry, not a load-bearing distinction.
#[derive(Debug)]
pub(crate) enum RenewalOutcome {
    Success,
    Failed { reason: String },
    ChannelCongestion,
}

/// Drive a renewal subscribe to completion and return the outcome directly
/// instead of routing through `result_router_tx` / `SessionActor`.
///
/// Reuses [`drive_client_subscribe_inner`] with `is_renewal=true` so the
/// wire request, retry loop, and local-completion path are identical to
/// the client-initiated driver. The only divergence is delivery: results
/// are returned to the caller for backoff bookkeeping and renewal-cycle
/// telemetry rather than published via `send_client_result`.
///
/// # Congestion semantics
///
/// The legacy renewal site at `ring.rs::connection_maintenance` used
/// `notify_op_change_nonblocking` to fail-fast under congestion of the
/// 2048-cap event-loop notification channel. The driver renewal
/// driver dispatches each attempt through `OpCtx::send_to_and_await`,
/// which uses the separate `op_execution_sender` channel; that channel
/// has its own bound and behaviour, so the legacy fail-fast contract no
/// longer applies at this layer.
///
/// Two safeguards bound the blast radius:
///
/// 1. Each renewal runs in its own spawned task — a blocked
///    `op_execution_sender.send().await` only stalls that one renewal
///    task, not the renewal-spawning loop in `connection_maintenance`.
///    The spawn loop continues to honour the per-tick channel-capacity
///    backpressure check on `notifications_sender` (see
///    `RENEWAL_DEFER_CAPACITY_FRACTION` / `RENEWAL_STOP_CAPACITY_FRACTION`).
///
/// 2. The renewal-spawn site wraps this future in a
///    `tokio::time::timeout` matching the renewal cycle interval, so a
///    stuck driver can't outlive its `mark_subscription_pending` mark
///    and accumulate behind successive cycles.
///
/// `op_execution_sender` failures surface as `OpError::NotificationError`
/// (from `From<SendError<_>>`) and route into
/// [`RenewalOutcome::ChannelCongestion`] — see [`classify_renewal_result`].
pub(crate) async fn run_renewal_subscribe(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    renewal_tx: Transaction,
) -> RenewalOutcome {
    // #4440 proposal 1 — root-satisfied short-circuit.
    //
    // If this node is the body-holding subscription root for the contract (it
    // hosts the body AND no connected neighbor is closer to the contract's ring
    // location), it has no peer closer than itself to subscribe to. Renewing an
    // upstream subscription would route the wire `Subscribe::Request` greedily
    // toward the contract, dead-end at this node, and be retried every cycle —
    // and at scale that loop is the renewal storm (in prod it also shows up as
    // the renewal task overrunning its cycle deadline).
    //
    // A root has no use for an UPSTREAM subscription: hosting, eviction
    // protection, and UPDATE delivery are all decoupled from the
    // `active_subscriptions` lease (UPDATEs route to whoever is closest — this
    // node — and fan out to interested peers independently of the lease). So the
    // root takes a dedicated "root-satisfied" path: send NO wire request,
    // deliver NO client result, and return `Success`. The renewal-loop's
    // `SubscriptionRecoveryGuard::complete(true)` then clears the pending mark
    // and resets the subscription backoff with success semantics.
    //
    // Lease handling — CONDITIONAL on genuine, time-bounded interest:
    //
    //   * Root that is `contract_in_use` (has a local client subscription or a
    //     downstream subscriber — both time-bounded, see `contract_in_use`):
    //     refresh the LOCAL `active_subscriptions` lease. This is purely local
    //     (extends an expiry in a local map — no wire traffic) and keeps the
    //     root-satisfied path cheap at scale. Without it, an in-use root whose
    //     lease lapsed would be re-selected by `contracts_needing_renewal()` on
    //     EVERY 30s cycle (the client-subscription / local-access paths fire
    //     whenever there is no live lease), consuming a
    //     `MAX_RECOVERY_ATTEMPTS_PER_INTERVAL` batch slot every cycle and
    //     starving real (non-root) wire renewals. Refreshing moves the in-use
    //     root onto the normal ~6-minute lease-expiry cadence, and because the
    //     interest signals are time-bounded the lease cannot self-perpetuate
    //     past the interest.
    //
    //   * Root that is NOT `contract_in_use`: DO NOT refresh. Refreshing an
    //     `is_subscribed`-only lease unconditionally would be an UNBOUNDED
    //     retention exemption — it would locally keep a no-interest root's
    //     lease (and thus the contract) alive indefinitely, defeating the
    //     `contract_in_use` gate that `contracts_needing_renewal` section 1 now
    //     applies (that section renews a soon-to-expire lease only while in
    //     use). That is exactly the unbounded-`is_subscribed` retention the
    //     `contract_in_use` rustdoc and the AGENTS.md time-bounded-exemption
    //     rule forbid. Letting the lease lapse is correct: a no-interest root
    //     then drops out of the renewal set entirely (no live active sub for
    //     path 1; no client sub/recent access for paths 2/3), bounded and
    //     quiet.
    //
    // This is NOT `complete_local_subscription`, whose semantics differ (it
    // emits `LocalSubscribeComplete` and registers client interest); the
    // root-satisfied path is deliberately distinct — a conditional local lease
    // refresh plus a clean `Success`.
    if let Some(key) = op_manager
        .ring
        .body_holding_subscription_root_key(&instance_id)
    {
        // Only refresh the local lease when the root has genuine, time-bounded
        // interest; otherwise let it lapse so the no-interest root leaves the
        // renewal set (see rationale above). Local-only; never any wire traffic.
        if op_manager.ring.contract_in_use(&key) {
            op_manager.ring.subscribe(key);
            // As any completed renewal does: a client registered without the
            // clients' refcount (its own subscribe failed) gets it here.
            // Idempotent, and a no-op with no client registered.
            super::take_subscribe_interest(&op_manager, key, InterestOwner::Clients, true).await;
        }
        // A root has no upstream to be registered with, so a provisional
        // mark (#2524) is moot here. Left set, the lease would be due on every
        // tick and, sorted first, take ordinary renewals' batch slots.
        op_manager.ring.set_subscription_provisional(&key, false);
        op_manager.ring.record_renewal_terminus_satisfied();
        // Simulation-test observability (no-op in production — see
        // `topology_registry::record_renewal_terminus_satisfied`).
        if let Some(addr) = op_manager.ring.connection_manager.get_own_addr() {
            crate::ring::topology_registry::record_renewal_terminus_satisfied(addr);
        }
        tracing::debug!(
            tx = %renewal_tx,
            contract = %key,
            phase = "renewal_terminus_satisfied",
            "subscribe renewal: node is the body-holding subscription root; \
             satisfying renewal locally without an upstream request (#4440)"
        );
        return RenewalOutcome::Success;
    }

    // Not a body-holding root: renew normally over the wire. Record the
    // wire-attempt for simulation-test observability (no-op in production).
    //
    // This counts a renewal *entering the wire-renewal driver*, not a request
    // confirmed on the wire — it is the upper bound on wire renewals for this
    // contract this cycle. For an isolated / not-yet-joined node the driver may
    // bail before sending (e.g. `PeerNotJoined` / no candidates), so the counter
    // can over-count actual wire sends in those edge cases. That is fine for the
    // test's purpose: the storm signature is "a body-holding root entering the
    // wire path at all", and the counter being non-zero for a non-root host is
    // exactly the stoppage-guard signal the test asserts.
    if let Some(addr) = op_manager.ring.connection_manager.get_own_addr() {
        crate::ring::topology_registry::record_renewal_wire_attempt(addr);
    }

    let downstream = op_manager
        .ring
        .downstream_subscriber_peers_by_id(&instance_id);
    let excluded_peers: Vec<std::net::SocketAddr> = downstream
        .iter()
        .filter_map(|pk| {
            op_manager
                .ring
                .connection_manager
                .get_peer_by_pub_key(&pk.0)
                .and_then(|pkl| pkl.socket_addr())
        })
        .collect();
    let hosting_neighbors: Vec<_> = op_manager
        .neighbor_hosting
        .neighbors_with_contract_id(&instance_id)
        .into_iter()
        .filter(|pk| !downstream.iter().any(|d| d.0 == *pk))
        .collect();
    let first_hop = op_manager.ring.most_keyward_routable_hosting_neighbor(
        &instance_id,
        &hosting_neighbors,
        None,
    );

    let result = drive_client_subscribe_inner(
        &op_manager,
        instance_id,
        renewal_tx,
        /* is_renewal */ true,
        InterestOwner::Clients,
        first_hop,
        &excluded_peers,
    )
    .await;
    classify_renewal_result(result)
}

/// Pure classifier mapping `drive_client_subscribe_inner`'s result into
/// [`RenewalOutcome`]. Factored out so the wildcard `OpError` arm has
/// direct unit-test coverage — without this a future `OpError` variant
/// representing local resource pressure could silently land in
/// [`RenewalOutcome::Failed`] (penalising the contract on backoff and
/// reopening the #3763 storm regression vector).
fn classify_renewal_result(result: Result<DriverOutcome, OpError>) -> RenewalOutcome {
    let infra_err = match result {
        Ok(DriverOutcome::Publish(Ok(_))) | Ok(DriverOutcome::SkipAlreadyDelivered) => {
            return RenewalOutcome::Success;
        }
        Ok(DriverOutcome::Publish(Err(host_err))) => {
            return RenewalOutcome::Failed {
                reason: host_err.to_string(),
            };
        }
        Ok(DriverOutcome::InfrastructureError(err)) | Err(err) => err,
    };

    // Wildcard intentional: every other OpError variant maps to the
    // same renewal-failure bucket. Future variants should default to
    // `Failed` unless they represent local resource pressure (in
    // which case extend the channel-congestion arm explicitly AND add
    // a unit test in `classify_renewal_result_*` below).
    #[allow(clippy::wildcard_enum_match_arm)]
    match infra_err {
        OpError::NotificationError | OpError::NotificationChannelError(_) => {
            RenewalOutcome::ChannelCongestion
        }
        other => RenewalOutcome::Failed {
            reason: other.to_string(),
        },
    }
}

/// Drive an executor-initiated SUBSCRIBE (`executor::subscribe`) to
/// completion and return the outcome directly to the caller via the
/// function return value.
///
/// The executor's `subscribe()` (in `contract::executor::runtime`) calls
/// this in place of the legacy `op_request(SubscribeContract)` →
/// `notify_op_change` mediator path. Like
/// [`run_renewal_subscribe`], delivery happens through the return type
/// instead of through `result_router_tx` / `SessionActor`: the executor
/// is an internal caller with no client waiter to publish to.
///
/// # Local-hit handling
///
/// Unlike [`drive_client_subscribe_inner`], this entry point pre-checks
/// the local-completion case via [`prepare_initial_request`] and handles
/// it inline (interest registration + `op_manager.completed(tx)`). It
/// deliberately does NOT call [`complete_local_subscription`], which
/// would emit `NodeEvent::LocalSubscribeComplete` and trip the
/// standalone-parent branch in `p2p_protoc.rs` that publishes a result
/// keyed on `executor_tx` to `result_router_tx`. The executor has no
/// client waiter for `executor_tx`, so the publish would consume a
/// `result_router_tx` slot and trigger a "no waiting clients" warning.
/// Renewals avoid this via the `is_renewal` short-circuit in the
/// handler (`p2p_protoc.rs:2072`); executor auto-subscribes avoid it
/// here.
///
/// # Network-hit handling
///
/// For the non-local case, delegate to [`drive_client_subscribe_inner`]
/// with `is_renewal=false` so the wire request, retry loop, and
/// per-attempt telemetry are identical to the client-initiated driver.
/// The responder sends full state because executor auto-subscribes are
/// not renewals — the executor invokes them when a contract is first
/// being put / updated and needs the responder to acknowledge with
/// state.
///
/// # Returns
///
/// `Ok(())` on a successful subscribe (network or local).
/// `Err(ExecutorSubscribeError)` on exhaustion / infrastructure
/// failure. The executor wraps the error into
/// `ExecutorError::other(...)` at the call site.
pub(crate) async fn run_executor_subscribe(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    executor_tx: Transaction,
) -> Result<(), ExecutorSubscribeError> {
    // Pre-check local hit so we can skip the
    // `NodeEvent::LocalSubscribeComplete` round-trip (see rustdoc).
    match prepare_initial_request(
        &op_manager,
        executor_tx,
        instance_id,
        /* is_renewal */ false,
        /* first_hop */ None,
        &[],
        // A pre-check: the network case re-selects in the inner driver, which
        // is the decision that routes.
        crate::router::dataset::DecisionLog::Unlogged,
    )
    .await
    {
        Ok(InitialRequest::LocallyComplete { key }) => {
            tracing::debug!(
                %key,
                tx = %executor_tx,
                "executor subscribe: local hit, completing inline"
            );
            // The interest side effect of `complete_local_subscription`,
            // taken for the delegate. Skip the `LocalSubscribeComplete`
            // event because the executor has no client waiter on
            // `executor_tx`.
            super::take_subscribe_interest(&op_manager, key, InterestOwner::Delegate, false).await;
            op_manager.completed(executor_tx);
            return Ok(());
        }
        Ok(InitialRequest::NoHostingPeers) => {
            return Err(ExecutorSubscribeError::Infra(
                RingError::NoHostingPeers(instance_id).into(),
            ));
        }
        Ok(InitialRequest::PeerNotJoined) => {
            return Err(ExecutorSubscribeError::Infra(
                RingError::PeerNotJoined.into(),
            ));
        }
        Ok(InitialRequest::NetworkRequest { .. }) => {
            // Network case falls through to the inner driver, which
            // re-runs `prepare_initial_request` itself. The double
            // call is benign — the function is read-only against
            // the ring + state store, and the second call sees the
            // same ring state because `executor_tx` doesn't move
            // between calls. If state changes between the two
            // calls and the second observes a local hit, the inner
            // driver's `complete_local_subscription` would emit
            // `LocalSubscribeComplete`, but that's a transient race
            // (single result-router slot, no client waiter) and
            // self-heals on next executor invocation.
        }
        Err(err) => return Err(ExecutorSubscribeError::Infra(err)),
    }

    let result = drive_client_subscribe_inner(
        &op_manager,
        instance_id,
        executor_tx,
        /* is_renewal */ false,
        InterestOwner::Delegate,
        /* first_hop */ None,
        &[],
    )
    .await;
    classify_executor_subscribe_result(result)
}

/// Outcome of an executor-driven subscribe, carrying the structured
/// failure cause separately from infrastructure errors. The executor's
/// `subscribe()` wraps both into `ExecutorError::other`, but the
/// distinction matters for any future caller that wants to discriminate
/// "couldn't reach a peer" from "local notification channel closed".
///
/// Modelled as a separate enum (rather than reusing
/// `OpError::NotificationChannelError`) so the wire-level exhaustion
/// case has a meaningful name in the taxonomy.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ExecutorSubscribeError {
    /// Wire-level exhaustion (driver retried + gave up, or remote peer
    /// rejected with NotFound). Carries the underlying client-error
    /// text for telemetry / logging.
    #[error("executor subscribe: network exhausted: {0}")]
    NetworkExhausted(String),
    /// Local infrastructure failure surfaced by
    /// [`drive_client_subscribe_inner`] (e.g.,
    /// [`OpError::NotificationError`], peer-not-joined, ring error).
    #[error("executor subscribe: {0}")]
    Infra(#[source] OpError),
}

/// Pure classifier mapping `drive_client_subscribe_inner`'s result into
/// `Result<(), ExecutorSubscribeError>` for executor-side delivery.
/// Factored out so the conversion has direct unit-test coverage.
fn classify_executor_subscribe_result(
    result: Result<DriverOutcome, OpError>,
) -> Result<(), ExecutorSubscribeError> {
    match result {
        Ok(DriverOutcome::Publish(Ok(_))) | Ok(DriverOutcome::SkipAlreadyDelivered) => Ok(()),
        Ok(DriverOutcome::Publish(Err(host_err))) => Err(ExecutorSubscribeError::NetworkExhausted(
            host_err.to_string(),
        )),
        Ok(DriverOutcome::InfrastructureError(err)) | Err(err) => {
            Err(ExecutorSubscribeError::Infra(err))
        }
    }
}

/// Outcome of the driver, carrying an explicit signal for "local completion
/// already published to the router, no follow-up `result_router_tx` send
/// needed". Using an enum here instead of piggybacking on `OpManager::is_completed`
/// makes the skip condition explicit and unshareable with any other path
/// that might happen to mark the same tx completed (review finding M3).
enum DriverOutcome {
    /// The driver produced a `HostResult` that must be published via
    /// `result_router_tx`.
    Publish(HostResult),
    /// Local completion already published via
    /// `NodeEvent::LocalSubscribeComplete` inside
    /// `complete_local_subscription`. The driver must NOT publish a
    /// second result for this tx — doing so would duplicate the
    /// `HostResponse::ContractResponse(SubscribeResponse)` the
    /// `LocalSubscribeComplete` handler already pushed.
    SkipAlreadyDelivered,
    /// A genuine infrastructure failure escaped the driver loop
    /// (e.g., executor channel closed, unexpected reply variant).
    /// `deliver_outcome` converts this into a synthesized client error.
    InfrastructureError(OpError),
}

impl std::fmt::Debug for DriverOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Publish(res) => f
                .debug_tuple("Publish")
                .field(&crate::util::bounded_debug::HostResultSummary(res))
                .finish(),
            Self::SkipAlreadyDelivered => f.write_str("SkipAlreadyDelivered"),
            Self::InfrastructureError(err) => {
                f.debug_tuple("InfrastructureError").field(err).finish()
            }
        }
    }
}

/// The inner driver: returns a [`DriverOutcome`] describing how the
/// subscribe terminated and whether the delivery side-effect has already
/// been applied.
async fn drive_client_subscribe(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_tx: Transaction,
    is_renewal: bool,
    interest: InterestOwner,
    first_hop: Option<PeerKeyLocation>,
    excluded_peers: &[std::net::SocketAddr],
) -> DriverOutcome {
    match drive_client_subscribe_inner(
        &op_manager,
        instance_id,
        client_tx,
        is_renewal,
        interest,
        first_hop,
        excluded_peers,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(err) => DriverOutcome::InfrastructureError(err),
    }
}

async fn drive_client_subscribe_inner(
    op_manager: &Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_tx: Transaction,
    is_renewal: bool,
    // Who owns the local interest a completed subscribe takes. A renewal
    // takes the clients' (idempotent) but not a delegate's.
    interest: InterestOwner,
    first_hop: Option<PeerKeyLocation>,
    excluded_peers: &[std::net::SocketAddr],
) -> Result<DriverOutcome, OpError> {
    // Anchor monotonic local start time on `client_tx` at driver entry (#6514)
    // and hold it for the whole run, so `SubscribeTimeout`, the one event this
    // driver emits on `client_tx` that reads it, reports the real duration
    // past the start-time map's retention. `SubscribeSuccess` and
    // `SubscribeNotFound` come from the inbound reply, keyed on the attempt tx,
    // so they measure one attempt, not the whole subscribe.
    let _tx_start_pin = op_manager.ring.pin_tx_start(client_tx);
    // Decide: local-completion, give up, or send to the network.
    // `prepare_initial_request` uses `client_tx` for its visited-peers
    // bloom filter seed and telemetry; this is fine because the bloom
    // filter is per-attempt-first-peer only and telemetry correlates on
    // the client-visible tx (matching legacy behaviour for the first
    // attempt).
    // Retain the directed holder (if any) so the post-Subscribed body fetch can
    // be routed THROUGH it rather than greedily. A greedy sub-op GET toward the
    // key could dead-end at the same close non-hosting cluster the migration is
    // resolving, leaving this peer subscribed-but-bodyless. `None` for ordinary
    // (non-directed) subscribes, which keep the greedy fetch.
    let directed_holder = first_hop.clone();
    // Originator NotFound backoff and coalescing (#6782). Renewals and
    // directed subscribes are sent by a node that already knows the contract
    // exists, so they are neither gated nor recorded. The lease is held for
    // the rest of this function or until the outcome is known, whichever is
    // first, so a follower wakes only after this subscribe has recorded (or
    // cleared) its outcome, and does not wait out the post-subscribe
    // finalisation.
    let gated = !is_renewal && directed_holder.is_none();
    let mut flight_lease = if gated {
        match originator_gate(op_manager, instance_id).await {
            Ok(lease) => lease,
            Err(remaining) => {
                return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                    cause: crate::operations::not_found_backoff::suppressed_cause(
                        &instance_id,
                        remaining,
                    )
                    .into(),
                }
                .into())));
            }
        }
    } else {
        None
    };
    let initial = prepare_initial_request(
        op_manager,
        client_tx,
        instance_id,
        is_renewal,
        first_hop,
        excluded_peers,
        crate::router::dataset::DecisionLog::Joinable(
            crate::node::network_status::OpType::Subscribe,
        ),
    )
    .await?;

    let (target_peer, target_addr, mut visited, mut alternatives, htl, via_bootstrap_gateway) =
        match initial {
            InitialRequest::LocallyComplete { key } => {
                // Local completion reuses the existing helper. It publishes
                // via `NodeEvent::LocalSubscribeComplete` → `result_router_tx`,
                // so the driver MUST NOT deliver a second time — return
                // `SkipAlreadyDelivered` to explicitly signal that to
                // `deliver_outcome`.
                complete_local_subscription(op_manager, client_tx, key, is_renewal, interest)
                    .await?;
                return Ok(DriverOutcome::SkipAlreadyDelivered);
            }
            InitialRequest::NoHostingPeers => {
                return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                    cause: format!("no remote peers available for subscription to {instance_id}")
                        .into(),
                }
                .into())));
            }
            InitialRequest::PeerNotJoined => {
                return Err(RingError::PeerNotJoined.into());
            }
            InitialRequest::NetworkRequest {
                target,
                target_addr,
                visited,
                alternatives,
                htl,
                via_bootstrap_gateway,
            } => (
                target,
                target_addr,
                visited,
                alternatives,
                htl,
                via_bootstrap_gateway,
            ),
        };

    tracing::debug!(
        tx = %client_tx,
        contract = %instance_id,
        target = %target_addr,
        "subscribe: initial target selected, entering retry loop"
    );

    // Initial state for the retry loop. The first iteration uses
    // `target_peer` (as the current target) from `prepare_initial_request`;
    // subsequent attempts pull from `advance_to_next_peer`.
    //
    // `prepare_initial_request` has already emitted a
    // `NetEventLog::subscribe_request` event keyed on `client_tx` for the
    // first attempt (mirroring legacy behaviour). Subsequent attempts
    // re-emit inside the loop using the per-attempt tx so retries are
    // visible in the event log (review finding L4).
    let mut tried_peers: HashSet<std::net::SocketAddr> = excluded_peers.iter().copied().collect();
    tried_peers.insert(target_addr);
    let mut retries: usize = 0;
    let mut attempts_at_hop: usize = 1;
    let mut current_target: PeerKeyLocation = target_peer;
    let mut current_target_addr: std::net::SocketAddr = target_addr;
    // Whether `current_target` is the empty-ring bootstrap gateway (#2524).
    let mut target_via_bootstrap = via_bootstrap_gateway;
    let mut is_first_attempt = true;

    // Renewal task budget (issue #4350). `recover_orphaned_subscriptions`
    // wraps each renewal task in an outer cancel deadline
    // (`Ring::renewal_outer_cancel`); before this fix the driver's per-attempt
    // wait used the global `OPERATION_TTL` (60 s) while the outer deadline was
    // only 25 s, so a peer replying between 25 s and 60 s was killed by the
    // outer cancel mid-`await`, discarding the in-flight reply onto the
    // already-dropped renewal receiver.
    //
    // The renewal path now gives itself a total budget
    // (`Ring::RENEWAL_TASK_BUDGET`, 20 s) and clamps EACH attempt's timeout to
    // the budget remaining until that deadline. This bounds not just the first
    // attempt but every retry: no attempt can still be awaiting when the outer
    // cancel fires, so a slow peer produces at most one clean, in-task timeout
    // per cycle (clean failure + telemetry on the exhaustion branch below)
    // instead of a mid-await cancellation that discards an in-flight reply. The
    // outer cancel is sized (in `renewal_outer_cancel`) to also clear the
    // driver's post-loop `release_pending_op_slot` cleanup. Client / executor /
    // directed subscribes have no outer cancel deadline and keep `OPERATION_TTL`
    // with no budget (`renewal_deadline = None`).
    let renewal_deadline =
        is_renewal.then(|| tokio::time::Instant::now() + crate::ring::Ring::RENEWAL_TASK_BUDGET);

    // Labels every non-success attempt for the router (#5657). Each attempt is
    // sent straight to `current_target_addr` (`send_to_and_await`), so
    // `current_target` IS the attempted peer. NotFounds are held until the
    // subscribe resolves: a later `Subscribed` proves the contract exists and
    // turns them into failures; any other exit drops the recorder and applies
    // `ambiguous_not_found_policy` (not trained). Renewals are deliberately NOT
    // started as "contract known to exist" even though the renewer holds it:
    // see the NotFound arm for why their NotFounds are structural.
    let mut recorder = crate::operations::route_attempt::RouteAttemptRecorder::new(
        op_manager.ring.clone(),
        instance_id,
        crate::node::network_status::OpType::Subscribe,
        crate::operations::route_attempt::AttemptOrigin::Originator,
    );

    // Whether every attempt of this search was answered NotFound (#6782).
    let mut absence = crate::operations::not_found_backoff::AbsenceEvidence::default();

    loop {
        // For renewals, clamp this attempt's wait to the budget remaining until
        // the task deadline (capped at `RENEWAL_PER_ATTEMPT_TIMEOUT`). When the
        // remaining budget is too small to complete a useful round-trip, stop
        // cleanly and let the next recovery cycle retry rather than starting an
        // attempt that the outer cancel would cut short. Non-renewal paths use
        // the global `OPERATION_TTL`.
        let attempt_timeout = match renewal_deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining < crate::ring::Ring::RENEWAL_MIN_ATTEMPT_BUDGET {
                    tracing::debug!(
                        tx = %client_tx,
                        contract = %instance_id,
                        retries,
                        remaining_ms = remaining.as_millis() as u64,
                        "subscribe renewal: task budget exhausted; stopping before outer cancel"
                    );
                    return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                        cause: format!(
                            "renewal to {instance_id} ran out of task budget after {} rounds",
                            retries + 1
                        )
                        .into(),
                    }
                    .into())));
                }
                let has_other_routable_peer = is_first_attempt
                    && directed_holder.is_some()
                    && op_manager
                        .ring
                        .connection_manager
                        .get_connections_by_location()
                        .values()
                        .flatten()
                        .any(|c| {
                            c.location.socket_addr().is_some_and(|addr| {
                                addr != current_target_addr && !excluded_peers.contains(&addr)
                            })
                        });
                let cap = if has_other_routable_peer {
                    // Cap preferred co-host attempt at half the renewal budget so
                    // descended ring alternatives still get a turn if it stalls.
                    crate::ring::Ring::RENEWAL_TASK_BUDGET / 2
                } else {
                    crate::ring::Ring::RENEWAL_PER_ATTEMPT_TIMEOUT
                };
                remaining.min(cap)
            }
            None => OPERATION_TTL,
        };

        // Fresh attempt tx: single-use-per-tx for send_and_await.
        let attempt_tx = Transaction::new::<SubscribeMsg>();

        tracing::debug!(
            tx = %client_tx,
            attempt_tx = %attempt_tx,
            target = %current_target_addr,
            retries,
            attempts_at_hop,
            "subscribe: sending attempt"
        );

        // Per-attempt telemetry (review finding L4). `prepare_initial_request`
        // emits the first-attempt event on `client_tx`; every retry after
        // that emits on the fresh `attempt_tx` so the event log captures
        // the full retry chain.
        if !is_first_attempt {
            if let Some(event) = crate::tracing::NetEventLog::subscribe_request(
                &attempt_tx,
                &op_manager.ring,
                instance_id,
                current_target.clone(),
                htl,
            ) {
                op_manager
                    .ring
                    .register_events(either::Either::Left(event))
                    .await;
            }
        }
        is_first_attempt = false;

        let request = SubscribeMsg::Request {
            id: attempt_tx,
            instance_id,
            htl,
            visited: visited.clone(),
            is_renewal,
        };

        // Dispatch via `send_to_and_await` so the Request reaches `current_target_addr`
        // on the wire instead of looping back to `process_message` as a local
        // `InboundMessage`. The local short-circuit would synthesize a success
        // reply when the contract is cached locally (e.g., after a prior GET),
        // but the home node would never see the request and never register us
        // as a downstream subscriber — so subsequent UPDATE broadcasts would
        // never reach this peer. See issue #3838 and the doc comment on
        // `OpCtx::send_to_and_await`.
        let mut ctx = op_manager.op_ctx(attempt_tx);
        // Capture wall-clock at send for routing-prediction telemetry. The
        // winning attempt's `request_sent_at` paired with the time of
        // terminal-reply arrival feeds the router's
        // `response_start_time_estimator` via `RouteOutcome::Success`.
        // `tokio::time::Instant` is auto-paused in test builds with
        // `start_paused(true)`, so simulation tests see virtual elapsed
        // time rather than wall-clock — matches the rest of
        // `crates/core/`'s timing primitives.
        let request_sent_at = tokio::time::Instant::now();
        // Every SUBSCRIBE attempt goes straight to `current_target_addr`, a
        // remote peer (a node with none ends at `NoHostingPeers` before this
        // loop), so each one counts as absence evidence. GET differs: its
        // loopback relay may answer without forwarding (`GetRetryDriver::
        // on_attempt_hop`).
        absence.attempt_sent();
        let round_trip = tokio::time::timeout(
            attempt_timeout,
            ctx.send_to_and_await(current_target_addr, NetMessage::from(request)),
        )
        .await;

        // Release the per-attempt `pending_op_results` slot before any
        // retry or return. Without this emission entries would only be
        // reclaimed by the 60 s periodic sweep of closed senders
        // (p2p_protoc.rs:960-987), which lags the real completion by
        // several seconds per attempt and causes the
        // `test_pending_op_results_bounded` regression guard to flag a
        // leak. We emit the event regardless of outcome (success, wire
        // error, timeout) because the inserted callback slot is keyed
        // only on `attempt_tx` — its lifetime matches the attempt, not
        // the reply classification.
        //
        // `release_pending_op_slot` uses a timeout-wrapped `send().await`
        // rather than `try_send` so the cleanup survives transient
        // notification-channel backpressure (review finding M1). We are
        // inside a spawned task, not an event loop, so `send().await` is
        // within the channel-safety rules.
        op_manager.release_pending_op_slot(attempt_tx).await;

        let reply = match round_trip {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => {
                // `send_and_await` infrastructure failure (executor
                // channel closed, receiver dropped). Distinct from a
                // wire-level `NotFound` for observability purposes:
                // emit a structured `outcome=wire_error` field so log
                // analytics can tell them apart. Retry behaviour is
                // the same as NotFound — from "should we try another
                // peer?" the answer is yes — so the downstream logic
                // is shared (review finding T-4).
                tracing::warn!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    target = %current_target_addr,
                    retries,
                    attempts_at_hop,
                    outcome = "wire_error",
                    error = %err,
                    "subscribe: send_and_await failed; advancing to next peer"
                );
                // Only a dropped connection TO THE ATTEMPTED PEER is its doing;
                // a `NotificationError` is a local callback drop, and a
                // disconnect of some other peer is not this target's fault.
                let own_target_disconnected = matches!(
                    &err,
                    OpError::PeerDisconnected { peer } if *peer == current_target_addr
                );
                recorder.record_attempt(
                    Some(&current_target),
                    crate::operations::route_attempt::AttemptFailure::SendFailure,
                    own_target_disconnected,
                );
                match advance_to_next_peer(
                    op_manager,
                    &instance_id,
                    &mut visited,
                    &mut tried_peers,
                    &mut alternatives,
                    &mut retries,
                    &mut attempts_at_hop,
                )
                .await
                {
                    Some((next_target, next_addr)) => {
                        current_target = next_target;
                        // Retries come from ring selection, never the
                        // bootstrap fallback.
                        target_via_bootstrap = false;
                        current_target_addr = next_addr;
                        // Phase 2b spin-loop guard (#3808): pace retries
                        // with a small jittered delay before re-sending.
                        // Without this the driver re-issues immediately on
                        // each reply, burning the whole retry budget at
                        // network speed against a contract no peer hosts.
                        sleep_before_retry().await;
                        continue;
                    }
                    None => {
                        if gated {
                            // Inconclusive by construction (this attempt got
                            // no NotFound); counted as such.
                            crate::operations::not_found_backoff::record_if_conclusive(
                                op_manager,
                                instance_id,
                                &absence,
                            );
                        }
                        return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                            cause: format!(
                                "subscribe to {instance_id} failed after {} rounds (last peer error: {err})",
                                retries + 1
                            )
                            .into(),
                        }
                        .into())));
                    }
                }
            }
            Err(_) => {
                // `attempt_timeout` elapsed without the peer producing a
                // terminal reply (`OPERATION_TTL` for client/executor/directed
                // subscribes; for renewals, the remaining task budget clamped
                // at `RENEWAL_PER_ATTEMPT_TIMEOUT` — see #4350). Distinct from
                // `wire_error` (which is
                // an infrastructure failure on the executor/send side)
                // and from `not_found` (a legitimate wire-level
                // response). `outcome=timeout` (review finding T-4).
                tracing::warn!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    target = %current_target_addr,
                    retries,
                    attempts_at_hop,
                    outcome = "timeout",
                    // This path really is a fixed `attempt_timeout` deadline,
                    // so the kind is constant here — but it must still be
                    // emitted, or a filter on `timeout_kind` silently drops
                    // every subscribe/renewal timeout from the
                    // `outcome="timeout"` stream. Uses the shared label rather
                    // than a duplicated literal so the two cannot drift.
                    timeout_kind = crate::operations::op_ctx::TimeoutCause::Deadline.label(),
                    timeout_secs = attempt_timeout.as_secs(),
                    is_renewal,
                    "subscribe: attempt timed out; advancing to next peer"
                );
                // A renewal clamps the attempt deadline to its remaining task
                // budget (at most `RENEWAL_PER_ATTEMPT_TIMEOUT`, 20 s, below
                // `OPERATION_TTL`). Expiry of OUR shortened budget says nothing
                // about the peer, which the relay chain still grants the full
                // `OPERATION_TTL`, so only a full-length deadline is labelled.
                let full_length_deadline = attempt_timeout >= OPERATION_TTL;
                recorder.record_attempt(
                    Some(&current_target),
                    crate::operations::route_attempt::AttemptFailure::Timeout,
                    full_length_deadline,
                );
                match advance_to_next_peer(
                    op_manager,
                    &instance_id,
                    &mut visited,
                    &mut tried_peers,
                    &mut alternatives,
                    &mut retries,
                    &mut attempts_at_hop,
                )
                .await
                {
                    Some((next_target, next_addr)) => {
                        current_target = next_target;
                        // Retries come from ring selection, never the
                        // bootstrap fallback.
                        target_via_bootstrap = false;
                        current_target_addr = next_addr;
                        // Phase 2b spin-loop guard (#3808): pace retries
                        // with a small jittered delay before re-sending.
                        // Without this the driver re-issues immediately on
                        // each reply, burning the whole retry budget at
                        // network speed against a contract no peer hosts.
                        sleep_before_retry().await;
                        continue;
                    }
                    None => {
                        if gated {
                            // Inconclusive by construction (this attempt got
                            // no NotFound); counted as such.
                            crate::operations::not_found_backoff::record_if_conclusive(
                                op_manager,
                                instance_id,
                                &absence,
                            );
                        }
                        // #3445: emit a terminal telemetry event so a
                        // timed-out client subscribe is no longer invisible
                        // on the dashboard. Keyed on `client_tx` (the same
                        // tx the originating `subscribe_request` was keyed
                        // on) so the request pairs with this outcome.
                        if let Some(event) = crate::tracing::NetEventLog::subscribe_timeout(
                            &client_tx,
                            &op_manager.ring,
                            instance_id,
                            retries + 1,
                        ) {
                            op_manager
                                .ring
                                .register_events(either::Either::Left(event))
                                .await;
                        }
                        return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                            cause: format!(
                                "subscribe to {instance_id} timed out after {} rounds",
                                retries + 1
                            )
                            .into(),
                        }
                        .into())));
                    }
                }
            }
        };

        // Classify the terminal reply.
        let reply_class = classify_reply(&instance_id, &reply);
        match reply_class {
            ReplyClass::Subscribed { key } => {
                let time_to_response_start = request_sent_at.elapsed();
                tracing::info!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    contract = %key,
                    target = %current_target_addr,
                    retries,
                    attempts_at_hop,
                    outcome = "subscribed",
                    "subscribe: subscribed"
                );

                // Feed the routing-prediction model on the client-initiated
                // SUBSCRIBE success path. The legacy `subscribe.rs::outcome()`
                // emitted `ContractOpSuccess { first_response_time, payload_size: 0,
                // payload_transfer_time: ZERO }` so the router's
                // `response_start_time_estimator` learned from every successful
                // subscribe (payload_size==0 deliberately skips
                // `transfer_rate_estimator`). The migration of this
                // path stopped emitting any RouteEvent at all, leaving the
                // response-time estimator with zero observations from
                // client-initiated subscribes. Restore that feedback so the
                // peer dashboard's Response Time chart populates again.
                // Not existence proof (#5657): a `Subscribed` carries no state.
                // Its NotFounds are left to `ambiguous_not_found_policy()`.
                let contract_location = crate::ring::Location::from(&key);
                let route_event = crate::router::RouteEvent {
                    peer: current_target.clone(),
                    contract_location,
                    outcome: crate::router::RouteOutcome::Success {
                        time_to_response_start,
                        payload_size: 0,
                        payload_transfer_time: std::time::Duration::ZERO,
                    },
                    op_type: Some(crate::node::network_status::OpType::Subscribe),
                };
                if let Some(log_event) = crate::tracing::NetEventLog::route_event(
                    &client_tx,
                    &op_manager.ring,
                    &route_event,
                ) {
                    op_manager
                        .ring
                        .register_events(either::Either::Left(log_event))
                        .await;
                }
                op_manager.ring.routing_finished(route_event);
                // The contract exists: end any NotFound backoff for it, and
                // release waiting SUBSCRIBEs before the finalisation below.
                op_manager.ring.not_found_backoff().clear(&instance_id);
                drop(flight_lease.take());
                // Run originator-side finalization. This is the single
                // place that owns the post-Subscribed side effects:
                // upstream-peer registration (#3874), lease install,
                // backoff clear, contract-body fetch (#4223), neighbor
                // announce, and local-interest bookkeeping. Keeping all
                // of it inside `finalize_originator_subscribe` lets the
                // executor-subscribe entry (`run_executor_subscribe`)
                // and any future driver entry inherit the same shape
                // by calling the same helper.
                super::finalize_originator_subscribe(
                    op_manager,
                    key,
                    current_target_addr,
                    is_renewal,
                    interest,
                    directed_holder.clone(),
                    target_via_bootstrap,
                )
                .await;
                return Ok(DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
                    ContractResponse::SubscribeResponse {
                        key,
                        subscribed: true,
                    },
                ))));
            }
            ReplyClass::NotFound | ReplyClass::WrongKey => {
                // Wire-level NotFound from a legitimate peer response, or a
                // reply for another contract (labelled as the peer's
                // misbehaviour below, otherwise handled the same).
                // Distinct from `wire_error` (executor/send failure)
                // and `timeout` (no terminal reply at all), so log
                // analytics can count "contract not found at this
                // peer" separately from infrastructure issues (review
                // finding T-4).
                tracing::debug!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    target = %current_target_addr,
                    retries,
                    attempts_at_hop,
                    outcome = "not_found",
                    "subscribe: NotFound from peer; advancing to next peer"
                );
                // Renewal NotFounds are never labelled: a renewal is sent by a
                // node that already hosts the contract, and every hop marks
                // its upstream chain in the visited bloom, so when the renewer
                // is itself the best (or only) host near the key a NotFound is
                // the structural result of the requester being excluded, not a
                // routing failure of this peer.
                // A wrong-key reply is the peer's own misbehaviour whether or
                // not we are renewing, so it stays attributable.
                let wrong_key = matches!(reply_class, ReplyClass::WrongKey);
                if !wrong_key {
                    absence.not_found_reply();
                }
                recorder.record_attempt(
                    Some(&current_target),
                    if wrong_key {
                        crate::operations::route_attempt::AttemptFailure::WrongReply
                    } else {
                        crate::operations::route_attempt::AttemptFailure::NotFound
                    },
                    wrong_key || !is_renewal,
                );
                match advance_to_next_peer(
                    op_manager,
                    &instance_id,
                    &mut visited,
                    &mut tried_peers,
                    &mut alternatives,
                    &mut retries,
                    &mut attempts_at_hop,
                )
                .await
                {
                    Some((next_target, next_addr)) => {
                        current_target = next_target;
                        // Retries come from ring selection, never the
                        // bootstrap fallback.
                        target_via_bootstrap = false;
                        current_target_addr = next_addr;
                        // Phase 2b spin-loop guard (#3808): pace retries
                        // with a small jittered delay before re-sending.
                        // Without this the driver re-issues immediately on
                        // each reply, burning the whole retry budget at
                        // network speed against a contract no peer hosts.
                        sleep_before_retry().await;
                        continue;
                    }
                    None => {
                        if gated {
                            crate::operations::not_found_backoff::record_if_conclusive(
                                op_manager,
                                instance_id,
                                &absence,
                            );
                            // Outcome recorded: release waiting SUBSCRIBEs now.
                            drop(flight_lease.take());
                        }
                        return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                            cause: format!(
                                "contract {instance_id} not found after exhaustive search"
                            )
                            .into(),
                        }
                        .into())));
                    }
                }
            }
            ReplyClass::Unexpected => {
                tracing::warn!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    "subscribe: unexpected terminal reply"
                );
                return Err(OpError::UnexpectedOpState);
            }
        }
    }
}

/// The #6782 gate for a non-renewal, non-directed originator SUBSCRIBE.
///
/// `Err(remaining)`: the network reported this key NotFound within the
/// backoff window, so answer NotFound without sending anything.
///
/// `Ok(Some(lease))`: no other SUBSCRIBE for the key is in flight. This one
/// walks the network and holds the key's flight until the lease drops (the
/// driver drops it as soon as the outcome is recorded).
///
/// `Ok(None)`: walk without a lease. Either the contract is held locally (it
/// exists, so there is nothing to coalesce), or this call waited for an
/// in-flight SUBSCRIBE (at most `FOLLOWER_WAIT_MAX`) and nothing was recorded
/// when it ended. Waiters then walk in parallel rather than queue behind one
/// another.
///
/// The backoff is checked again after taking the lease: a leader can record
/// and release between the first check and `join`, and without the second
/// check this call would walk straight after a fresh NotFound.
///
/// Cancellation safe: a cancelled follower holds nothing, and a cancelled
/// leader's lease drop wakes its followers.
async fn originator_gate(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
) -> Result<Option<crate::operations::not_found_backoff::FlightLease<'_>>, Duration> {
    use crate::operations::not_found_backoff::{
        FOLLOWER_WAIT_MAX, Flight, LocalPresence, answer_follower_from_leader, local_presence,
        suppress_if_recently_not_found, wait_for_leader,
    };
    if let Some(remaining) = suppress_if_recently_not_found(op_manager, instance_id).await {
        return Err(remaining);
    }
    match op_manager
        .ring
        .not_found_backoff()
        .flights()
        .join(instance_id)
    {
        Flight::Leader(lease) => {
            if let Some(remaining) = suppress_if_recently_not_found(op_manager, instance_id).await {
                return Err(remaining);
            }
            Ok(Some(lease))
        }
        Flight::Follower(rx) => {
            // Taken before any store query: a record that lands during one
            // is still ours to share.
            let mark = op_manager.ring.not_found_backoff().mark();
            if local_presence(op_manager, instance_id).await == LocalPresence::Held {
                return Ok(None);
            }
            wait_for_leader(rx, FOLLOWER_WAIT_MAX).await;
            if let Some(remaining) = suppress_if_recently_not_found(op_manager, instance_id).await {
                return Err(remaining);
            }
            // The leader may have recorded without arming the key: share its
            // answer rather than walk (see `answer_follower_from_leader`).
            match answer_follower_from_leader(op_manager, instance_id, mark).await {
                Some(remaining) => Err(remaining),
                None => Ok(None),
            }
        }
    }
}

/// Classification of a terminal reply delivered to `send_and_await`.
#[derive(Debug)]
enum ReplyClass {
    Subscribed {
        key: freenet_stdlib::prelude::ContractKey,
    },
    NotFound,
    /// A `Subscribed` that names a contract other than the one requested.
    /// Handled like `NotFound` (try the next peer), labelled as a failure.
    WrongKey,
    /// Any reply that shouldn't be a terminal for the originator
    /// (e.g., a `Request`, `Unsubscribe`, or `ForwardingAck`). These
    /// indicate a classification bug upstream and are surfaced as errors.
    Unexpected,
}

/// `requested` is the contract the request was for. A `Subscribed` for any
/// other key is a failed attempt (classified like a peer that could not serve
/// the request), so the caller advances to the next candidate and nothing is
/// installed under the reply's key.
fn classify_reply(requested: &ContractInstanceId, msg: &NetMessage) -> ReplyClass {
    match msg {
        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response { result, .. })) => {
            match result {
                SubscribeMsgResult::Subscribed { key }
                    if !reply_key_matches_request(requested, key) =>
                {
                    tracing::warn!(
                        requested = %requested,
                        reply_key = %key,
                        "subscribe: reply key differs from the requested key; treating as a failed attempt"
                    );
                    ReplyClass::WrongKey
                }
                SubscribeMsgResult::Subscribed { key } => ReplyClass::Subscribed { key: *key },
                SubscribeMsgResult::NotFound => ReplyClass::NotFound,
            }
        }
        _ => ReplyClass::Unexpected,
    }
}

/// Advance the task-local routing state to the next peer to try
/// (NotFound + alternatives-exhausted logic).
///
/// Thin wrapper around [`advance_to_next_peer_impl`] that binds the
/// `fresh_candidates` hook to `op_manager.ring.k_closest_potentially_hosting`.
/// Splitting the bind out keeps the retry decision logic unit-testable
/// without needing a full `OpManager` + `Ring` setup (review finding
/// Testing #2).
async fn advance_to_next_peer(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    visited: &mut VisitedPeers,
    tried_peers: &mut HashSet<std::net::SocketAddr>,
    alternatives: &mut Vec<PeerKeyLocation>,
    retries: &mut usize,
    attempts_at_hop: &mut usize,
) -> Option<(PeerKeyLocation, std::net::SocketAddr)> {
    advance_to_next_peer_impl(
        instance_id,
        visited,
        tried_peers,
        alternatives,
        retries,
        attempts_at_hop,
        |instance_id, visited| {
            let own_loc = op_manager.ring.connection_manager.own_location().location();
            op_manager.ring.descended_k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Joinable(
                    crate::node::network_status::OpType::Subscribe,
                ),
                instance_id,
                visited,
                MAX_BREADTH,
                own_loc,
            )
        },
    )
}

/// Core decision logic, parameterized on a `fresh_candidates` hook so
/// tests can drive it without a real `Ring`.
///
/// Priority:
/// 1. If `attempts_at_hop < MAX_BREADTH` and `alternatives` is non-empty,
///    take the next alternative (breadth retry at the same hop, FIFO
///    order to match legacy `handle_op_response`).
/// 2. Otherwise, if `retries < MAX_RETRIES`, call `fresh_candidates` with
///    the accumulated `visited` filter, reset `attempts_at_hop` to 1,
///    and increment `retries`.
/// 3. Otherwise, return `None` (exhausted).
///
/// Mutates all state references on a successful advance. The hook is a
/// synchronous `Fn` rather than `async fn` because the real
/// `k_closest_potentially_hosting` is also synchronous; this keeps the
/// signature simple and `impl`-backed. No `.await` inside the body means
/// the whole decision function can be a plain (non-async) fn.
fn advance_to_next_peer_impl<F>(
    instance_id: &ContractInstanceId,
    visited: &mut VisitedPeers,
    tried_peers: &mut HashSet<std::net::SocketAddr>,
    alternatives: &mut Vec<PeerKeyLocation>,
    retries: &mut usize,
    attempts_at_hop: &mut usize,
    mut fresh_candidates: F,
) -> Option<(PeerKeyLocation, std::net::SocketAddr)>
where
    F: FnMut(&ContractInstanceId, &VisitedPeers) -> Vec<PeerKeyLocation>,
{
    // 1. Breadth retry at the same hop. Use FIFO (`remove(0)`) to match the
    //    legacy `handle_op_response` ordering (`subscribe.rs:949, 1821`).
    //    `alternatives` is built in closest-first order by
    //    `k_closest_potentially_hosting`, so FIFO means we try the best
    //    candidate we have not yet tried. LIFO (`pop()`) would iterate in
    //    reverse-distance order and diverge from legacy routing behaviour.
    if *attempts_at_hop < MAX_BREADTH {
        while !alternatives.is_empty() {
            let candidate = alternatives.remove(0);
            if let Some(addr) = candidate.socket_addr() {
                if tried_peers.contains(&addr) || visited.probably_visited(addr) {
                    continue;
                }
                tried_peers.insert(addr);
                visited.mark_visited(addr);
                *attempts_at_hop += 1;
                tracing::debug!(
                    %instance_id,
                    target = %addr,
                    attempts_at_hop = *attempts_at_hop,
                    "subscribe: breadth retry with next alternative"
                );
                return Some((candidate, addr));
            }
        }
    }

    // 2. Fresh k_closest round.
    if *retries < MAX_RETRIES {
        *retries += 1;
        *attempts_at_hop = 1;
        let mut fresh = fresh_candidates(instance_id, visited);
        while !fresh.is_empty() {
            let candidate = fresh.remove(0);
            if let Some(addr) = candidate.socket_addr() {
                if tried_peers.contains(&addr) || visited.probably_visited(addr) {
                    continue;
                }
                tried_peers.insert(addr);
                visited.mark_visited(addr);
                // Rest of `fresh` becomes the new alternatives pool for
                // subsequent breadth retries at this new hop.
                *alternatives = fresh;
                tracing::debug!(
                    %instance_id,
                    target = %addr,
                    retries = *retries,
                    "subscribe: fresh k_closest round found new target"
                );
                return Some((candidate, addr));
            }
            // Skip candidate without socket addr, try next from fresh.
        }
        tracing::debug!(
            %instance_id,
            retries = *retries,
            "subscribe: fresh k_closest round returned no usable candidates"
        );
    }

    // 3. Exhausted.
    None
}

/// Compute the jittered inter-attempt delay for one subscribe retry.
///
/// Applies ±20% random jitter to [`RETRY_BASE_DELAY`] using [`GlobalRng`]
/// (deterministic under the simulation harness) so synchronised retry
/// waves across many clients are spread out. Pulled out as a pure
/// function so the jitter bounds are unit-testable without a runtime.
fn jittered_retry_delay() -> Duration {
    // Sample in [0.8, 1.2): at least the ±20% the retry/backoff rule
    // mandates. `random_range` over an f64 range is half-open, so the
    // realised multiplier never reaches 1.2 exactly — still well within
    // the "at least ±20%" requirement and below the 1s plain-sleep cap.
    let factor: f64 = GlobalRng::random_range(0.8..1.2);
    RETRY_BASE_DELAY.mul_f64(factor)
}

/// Sleep the jittered inter-attempt delay before the next subscribe
/// attempt.
///
/// `tokio::time::sleep` is auto-paused in test builds with
/// `start_paused(true)` (the same primitive this file already uses for
/// `request_sent_at`), so simulation tests advance virtual time rather
/// than blocking on a wall clock. The delay is bounded well under 1s
/// ([`RETRY_BASE_DELAY`] = 50ms × <1.2), which the retry/backoff rule
/// explicitly exempts from the interruptible-sleep requirement: there is
/// no per-attempt cancellation signal in this task-per-tx driver, and a
/// sub-100ms sleep cannot meaningfully delay task teardown.
async fn sleep_before_retry() {
    tokio::time::sleep(jittered_retry_delay()).await;
}

/// Publish the driver's outcome to the client, routing on the explicit
/// [`DriverOutcome`] variant rather than inferring delivery state from
/// [`OpManager::is_completed`].
///
/// - [`DriverOutcome::Publish`] routes the contained `HostResult` through
///   [`OpManager::send_client_result`], which both pushes to
///   `result_router_tx` and emits `NodeEvent::TransactionCompleted(client_tx)`
///   so `p2p_protoc`'s `tx_to_client` table is reclaimed.
/// - [`DriverOutcome::SkipAlreadyDelivered`] is a deliberate no-op:
///   `complete_local_subscription` has already delivered the result via
///   `NodeEvent::LocalSubscribeComplete`, and a second send would
///   publish a duplicate `HostResponse::ContractResponse(SubscribeResponse)`
///   to the client.
/// - [`DriverOutcome::InfrastructureError`] is converted into a
///   synthesized client-facing `HostResult::Err` and then published via
///   `send_client_result`. This path is for errors that do not fit the
///   user-visible error shape (e.g., `OpError::NotificationError` from
///   `send_and_await`) — everything else the driver builds an explicit
///   `DriverOutcome::Publish(Err(...))` for.
///
/// Dashboard op_stats success classifier (issue #4010). Extracted so the
/// success/failure mapping per `DriverOutcome` variant has direct unit
/// coverage; `deliver_outcome` itself takes an `OpManager` which is
/// expensive to construct in tests.
fn classify_subscribe_outcome_for_op_stats(outcome: &DriverOutcome) -> bool {
    matches!(
        outcome,
        DriverOutcome::Publish(Ok(_)) | DriverOutcome::SkipAlreadyDelivered
    )
}

fn deliver_outcome(
    op_manager: &OpManager,
    client_tx: Transaction,
    instance_id: ContractInstanceId,
    outcome: DriverOutcome,
) {
    // Dashboard op_stats SUBSCRIBE counter (issue #4010). The legacy
    // `report_result` recording path is bypassed for driver
    // terminal replies (see `node::record_op_result` rustdoc), so
    // every terminal outcome must be recorded here.
    //
    // Sub-operation gate: `run_client_subscribe` is also the entry point
    // for sub-op SUBSCRIBE spawned by PUT/GET (`maybe_subscribe_child`)
    // and `start_subscription_request`, both of which create a child tx
    // via `Transaction::new_child_of`. Those are background plumbing,
    // not user-initiated SUBSCRIBE attempts; counting them would inflate
    // the user-facing dashboard counter every time a PUT/GET completes.
    if !client_tx.is_sub_operation() {
        let success = classify_subscribe_outcome_for_op_stats(&outcome);
        crate::node::network_status::record_op_result(
            crate::node::network_status::OpType::Subscribe,
            success,
        );
    }

    match outcome {
        DriverOutcome::Publish(result) => {
            op_manager.send_client_result(client_tx, result);
        }
        DriverOutcome::SkipAlreadyDelivered => {
            tracing::debug!(
                tx = %client_tx,
                "subscribe: local completion already published; \
                 skipping result_router_tx"
            );
        }
        DriverOutcome::InfrastructureError(err) => {
            tracing::warn!(
                tx = %client_tx,
                contract = %instance_id,
                error = %err,
                "subscribe: infrastructure error; \
                 publishing synthesized client error"
            );
            let synthesized: HostResult = Err(ErrorKind::OperationError {
                cause: format!("subscribe failed: {err}").into(),
            }
            .into());
            op_manager.send_client_result(client_tx, synthesized);
        }
    }
}

// ── Relay SUBSCRIBE driver ───────────────────────────────────────────────────

/// Counter: relay SUBSCRIBE drivers currently in flight. Decremented in
/// the RAII guard on driver exit. Diagnostic for `FREENET_MEMORY_STATS`.
pub static RELAY_SUBSCRIBE_INFLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total relay SUBSCRIBE drivers ever spawned on this node.
pub static RELAY_SUBSCRIBE_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total relay SUBSCRIBE drivers that exited (any path).
pub static RELAY_SUBSCRIBE_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: duplicate inbound `SubscribeMsg::Request` rejected by the
/// per-node dedup gate (`active_relay_subscribe_txs`).
pub static RELAY_SUBSCRIBE_DEDUP_REJECTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: number of times `start_relay_subscribe` was invoked. Used by
/// structural pin tests to prove the dispatch gate routes fresh inbound
/// `SubscribeMsg::Request` through the driver rather than
/// legacy `handle_op_request`.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_SUBSCRIBE_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Spawn a relay driver for a fresh inbound
/// `SubscribeMsg::Request`.
///
/// The driver owns local-hit response + single downstream forward +
/// upstream bubble-up in its task locals.
///
/// Notable omissions:
///
/// - `ForwardingAck` is NOT emitted — the ack shares `incoming_tx`
///   with the reply and would satisfy upstream's capacity-1
///   `pending_op_results` waiter before the real `Response`.
/// - Cross-peer retries are NOT attempted at the relay — the relay
///   breadth/retry loop was the memory-explosion amplifier (see
///   `project_1454_phase5_memory.md`). Originator owns retry.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_subscribe(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    visited: VisitedPeers,
    is_renewal: bool,
    upstream_addr: std::net::SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    #[cfg(any(test, feature = "testing"))]
    RELAY_SUBSCRIBE_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    if !op_manager.active_relay_subscribe_txs.insert(incoming_tx) {
        RELAY_SUBSCRIBE_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            %instance_id,
            %upstream_addr,
            phase = "relay_subscribe_dedup_reject",
            "SUBSCRIBE relay: duplicate Request for in-flight tx, replying NotFound"
        );
        // Emit an immediate `NotFound` back to the rejected upstream so
        // its `send_to_and_await` returns fast instead of stalling the
        // full `OPERATION_TTL` (60 s). Silently dropping the duplicate
        // loses the upstream's retry budget and produces a spurious
        // "this contract is unreachable" verdict even when the winning
        // driver fulfills the subscription. The reply uses a fresh
        // `OpCtx` scoped to `incoming_tx` — the fire-and-forget send
        // does not touch the winning driver's `pending_op_results`
        // slot (that slot is keyed on the attempt_tx the WINNER
        // forwarded downstream, not on `incoming_tx` at this node).
        // Forward depth at this dedup-rejecting node = max_htl - htl.
        // The winning in-flight driver will report its own (possibly
        // deeper) hop_count to upstream — but for this rejected duplicate
        // path the upstream sees this node's depth, which is correct from
        // the duplicate's perspective.
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        let response = NetMessage::from(SubscribeMsg::Response {
            id: incoming_tx,
            instance_id,
            result: SubscribeMsgResult::NotFound,
            hop_count,
        });
        let mut ctx = op_manager.op_ctx(incoming_tx);
        if let Err(err) = ctx.send_fire_and_forget(upstream_addr, response).await {
            tracing::debug!(
                tx = %incoming_tx,
                %upstream_addr,
                error = %err,
                "SUBSCRIBE relay: dedup-reject NotFound send failed"
            );
        }
        return Ok(());
    }

    let dedup_guard = RelaySubscribeDedupGuard::new(&op_manager, incoming_tx);

    // Bound the relay drivers one source may have in flight, and the node's
    // total. Held for the driver's lifetime via `RelaySubscribeInflightGuard`.
    // Originator loopback is exempt. Taken after the dedup gate so a duplicate
    // takes no slot. `dedup_guard` keeps `incoming_tx` in
    // `active_relay_subscribe_txs` across the refusal send and cleans it up on
    // return or panic.
    let driver_permit = if originator_loopback {
        None
    } else {
        match op_manager
            .relay_driver_admission
            .try_admit_logged(upstream_addr, "subscribe")
        {
            Ok(permit) => Some(permit),
            Err(_refusal) => {
                let max_htl = op_manager.ring.max_hops_to_live;
                let hop_count = max_htl.saturating_sub(htl.min(max_htl));
                if let Err(err) = relay_subscribe_send_response(
                    &op_manager,
                    incoming_tx,
                    instance_id,
                    SubscribeMsgResult::NotFound,
                    upstream_addr,
                    hop_count,
                )
                .await
                {
                    tracing::debug!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        error = %err,
                        "SUBSCRIBE relay: admission-refusal NotFound send failed"
                    );
                }
                return Ok(());
            }
        }
    };

    // Construct the guard IMMEDIATELY after admission so a panic in any
    // intervening work (fmt-allocating logs, future OOM) cannot leak
    // the dedup-set entry or admission permit. The guard's Drop clears both;
    // without the guard, there is no TTL and no recovery path. (Review M3,
    // skeptical #3932.)
    RELAY_SUBSCRIBE_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_SUBSCRIBE_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    dedup_guard.disarm();
    let guard = RelaySubscribeInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    // Routing/hosting attribution (Group C): count this as a genuine relayed
    // SUBSCRIBE (past the dedup and admission gates). Recorded AFTER the
    // inflight guard so the guard sits immediately before attribution (the
    // #3932 leak-safety invariant). Exclude the originator-loopback case
    // (`originator_loopback == true`, passed explicitly from
    // `source_addr.is_none()` in `node.rs`), so counting it would not inflate
    // `relayed_subscribes_total` with own subscribes.
    if !originator_loopback {
        crate::node::network_status::record_relayed_subscribe();
    }

    tracing::debug!(
        tx = %incoming_tx,
        %instance_id,
        htl,
        %upstream_addr,
        is_renewal,
        phase = "relay_subscribe_start",
        "SUBSCRIBE relay: spawning driver"
    );

    GlobalExecutor::spawn(run_relay_subscribe(
        guard,
        op_manager,
        incoming_tx,
        instance_id,
        htl,
        visited,
        is_renewal,
        upstream_addr,
        originator_loopback,
    ));
    Ok(())
}

/// Pre-spawn RAII guard for `active_relay_subscribe_txs`.
///
/// Constructed immediately after `active_relay_subscribe_txs.insert(incoming_tx)`
/// and disarmed when ownership transfers into `RelaySubscribeInflightGuard`.
/// Holds the dedup entry across refusal cleanup `.await`s and removes it on
/// early return, cancellation, or panic.
struct RelaySubscribeDedupGuard<'a> {
    op_manager: &'a OpManager,
    incoming_tx: Transaction,
    armed: bool,
}

impl<'a> RelaySubscribeDedupGuard<'a> {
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

impl Drop for RelaySubscribeDedupGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.op_manager
                .active_relay_subscribe_txs
                .remove(&self.incoming_tx);
        }
    }
}

/// RAII guard that decrements `RELAY_SUBSCRIBE_INFLIGHT`, bumps
/// `RELAY_SUBSCRIBE_COMPLETED_TOTAL`, removes the driver's
/// `incoming_tx` from `active_relay_subscribe_txs`, and releases its relay
/// driver admission permit on drop.
struct RelaySubscribeInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    _driver_permit: Option<crate::operations::relay_admission::RelayDriverPermit>,
}

impl Drop for RelaySubscribeInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_subscribe_txs
            .remove(&self.incoming_tx);
        RELAY_SUBSCRIBE_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_SUBSCRIBE_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_relay_subscribe(
    guard: RelaySubscribeInflightGuard,
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    visited: VisitedPeers,
    is_renewal: bool,
    upstream_addr: std::net::SocketAddr,
    originator_loopback: bool,
) {
    let _guard = guard;

    if let Err(err) = drive_relay_subscribe(
        &op_manager,
        incoming_tx,
        instance_id,
        htl,
        visited,
        is_renewal,
        upstream_addr,
        originator_loopback,
    )
    .await
    {
        tracing::warn!(
            tx = %incoming_tx,
            %instance_id,
            error = %err,
            phase = "relay_subscribe_error",
            "SUBSCRIBE relay: driver returned error, sending compensating NotFound"
        );
        // Send a compensating NotFound upstream (mirroring `drive_relay_get`)
        // so the upstream peer advances immediately instead of waiting out
        // `OPERATION_TTL` and recording an attributable timeout.
        let max_htl = op_manager.ring.max_hops_to_live;
        let hop_count = max_htl.saturating_sub(htl.min(max_htl));
        if let Err(reply_err) = relay_subscribe_send_response(
            &op_manager,
            incoming_tx,
            instance_id,
            SubscribeMsgResult::NotFound,
            upstream_addr,
            hop_count,
        )
        .await
        {
            tracing::debug!(
                tx = %incoming_tx,
                %upstream_addr,
                error = %reply_err,
                "SUBSCRIBE relay: compensating NotFound send failed"
            );
        }
    }

    // Release the pending_op_results slot at driver exit for non-loopback
    // relays. Same reasoning as GET/PUT relay — `send_to_and_await` leaves a
    // closed sender in the slot that only the 60s sweep would reclaim without
    // this explicit release; skipping loopback avoids disturbing a local
    // originator's waiter.
    if !originator_loopback {
        tokio::task::yield_now().await;
        op_manager.release_pending_op_slot(incoming_tx).await;
    }
}

/// Drive a fresh inbound relay `SubscribeMsg::Request`: fast-path on
/// local contract hit, otherwise forward to the closest potentially
/// hosting peer and bubble the Response upstream.
///
/// # Intentional signal drop: `PeerHealthTracker` on downstream timeout
///
/// The legacy relay Request arm attached a `SubscribeStats {
/// target_peer, contract_location, request_sent_at }` to the
/// `AwaitingResponse` state so that downstream timeouts (reported via
/// `handle_abort`) fed `PeerHealthTracker` and the failure estimator.
/// The driver DROPS this signal on the relay node: on
/// `send_to_and_await` timeout we bubble `NotFound` upstream and exit
/// without touching `PeerHealthTracker`.
///
/// This is deliberate for slice A. Cross-peer retry at the relay was
/// the phase-5 memory-explosion amplifier (see `project_1454_phase5_memory.md`
/// and PR #3896's fix stack) — the driver design moves ALL
/// cross-peer retry to the originator's client-init driver. The
/// originator's `send_to_and_await` timeout path there is the correct
/// site for peer-health updates; reporting them at a relay that does
/// not retry adds no actionable signal and makes the symmetry with
/// GET/PUT/UPDATE slice A harder to reason about.
///
/// Follow-up: if peer-health reporting at the relay becomes necessary
/// for other reasons (e.g. targeting a specific slow peer cluster
/// without originating traffic), extend `OpCtx::send_to_and_await`
/// to emit a stat update on `Err(_elapsed)` via a hook rather than
/// reintroducing the signal on each relay driver.
// NAMING LANDMINE: "relay" is a fossil of the hollow-relay firefight (#3763). This
// driver IS the standalone SUBSCRIBE hop, the one genuinely hollow relay, being
// retired as subscribe folds into GET/PUT (a routed GET/PUT is itself demand, so
// those peers HOST rather than relay). Slated for removal/rename by piece D (chain
// peers become real hosts). Do not name new code "relay".
// See .claude/rules/hosting-invariants.md terminology + epic #4642.
#[allow(clippy::too_many_arguments)]
async fn drive_relay_subscribe(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    visited: VisitedPeers,
    is_renewal: bool,
    upstream_addr: std::net::SocketAddr,
    originator_loopback: bool,
) -> Result<(), OpError> {
    // The sender writes `htl`, so bound it by this node's own limit before
    // anything reads it, as the GET relay does (ANT-2026-QLQ8OSNJ). The visited
    // bloom alone does not stop a long walk.
    let htl = htl.min(op_manager.ring.max_hops_to_live);
    // Counts at most one unadmitted cause for this request when it ends.
    let mut unadmitted = super::UnadmittedRecorder::new(op_manager);
    let mut deferred_local_key: Option<freenet_stdlib::prelude::ContractKey> = None;

    tracing::info!(
        tx = %incoming_tx,
        %instance_id,
        htl,
        %upstream_addr,
        is_renewal,
        phase = "relay_subscribe_request",
        "SUBSCRIBE relay: processing Request"
    );

    // Step 1: Local-hit fast path (only waits up to CONTRACT_WAIT_TIMEOUT_MS
    // when a PUT for `instance_id` is actually in flight on this node, #6513).
    match super::wait_for_inflight_put_for_relay(
        op_manager,
        instance_id,
        super::CONTRACT_WAIT_TIMEOUT_MS,
        originator_loopback,
    )
    .await?
    {
        super::LocalContractWait::Found(key) => {
            // An unlinked copy (e.g. a Tier-0 GET cache) held by a relay
            // that is farther from the key than its requester must not trap
            // the requester's subscribe when a strictly closer routable peer
            // exists: forward keyward first and fall back to hosting this
            // local copy only if the keyward search returns NotFound (#6841).
            let defer_unlinked_local_hit = !originator_loopback
                && htl > 0
                && !super::has_connected_upstream_interest(op_manager, &key)
                && !op_manager.ring.is_subscription_root(&key)
                && op_manager
                    .ring
                    .connection_manager
                    .own_location()
                    .location()
                    .is_some_and(|own_loc| {
                        let key_loc = crate::ring::Location::from(&key);
                        let requester_closer = op_manager
                            .ring
                            .connection_manager
                            .get_peer_by_addr(upstream_addr)
                            .is_some_and(|pkl| {
                                crate::ring::is_strictly_closer(pkl.location(), own_loc, key_loc)
                            });
                        if !requester_closer {
                            return false;
                        }
                        let mut skip = visited.clone().with_transaction(&incoming_tx);
                        if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
                            skip.mark_visited(own_addr);
                        }
                        skip.mark_visited(upstream_addr);
                        op_manager
                            .ring
                            .has_strictly_closer_routable_peer(&key, skip, own_loc)
                    });
            if defer_unlinked_local_hit {
                tracing::debug!(
                    tx = %incoming_tx,
                    contract = %key,
                    %upstream_addr,
                    is_renewal,
                    phase = "relay_subscribe_local_hit_deferred",
                    "SUBSCRIBE relay: local copy unlinked and requester is closer; routing keyward first"
                );
                deferred_local_key = Some(key);
            } else {
                tracing::info!(
                    tx = %incoming_tx,
                    contract = %key,
                    is_renewal,
                    phase = "relay_subscribe_local_hit",
                    "SUBSCRIBE relay: local copy found, becoming host"
                );
                // Local-hit storer arm: the node holds the state and the code, so
                // host formation is local. Admit and register FIRST and answer
                // `Subscribed` only if that succeeded, so the requester is never
                // told it is subscribed by a node that registered nothing; the
                // network-bound formation and announce run AFTER the reply (the
                // forward-before-handler-work rule; the work before the reply is
                // one contract-handler query, the local cache write, and the
                // handler read when the subscriber is new). A node that cannot
                // admit the contract treats the request as a local miss and routes
                // it onward below, except on lane overload, which answers
                // `NotFound` without forwarding like the overload arm below. The
                // relay driver path does not know the requester's
                // `TransportPublicKey`; the addr-based fallback in
                // `register_downstream_subscriber_if_hosted` is adequate for relay
                // hops.
                let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
                let local = super::finalize_host_subscribe_local(
                    op_manager,
                    key,
                    upstream_addr,
                    Some(upstream_addr),
                    originator_loopback,
                    &incoming_tx,
                    " (driver relay local hit)",
                )
                .await;
                match local {
                    Ok(pending) => {
                        let send_result = relay_subscribe_send_response(
                            op_manager,
                            incoming_tx,
                            instance_id,
                            SubscribeMsgResult::Subscribed { key },
                            upstream_addr,
                            hop_count,
                        )
                        .await;
                        super::announce_local_host(op_manager, &key, pending).await;
                        // The requester is now our downstream, which is demand.
                        // Our copy may be a transit PUT store with no link toward
                        // the key (design §5d(b)): link it now, by re-rooting or by
                        // subscribing to a closer co-host, instead of waiting ~6 min
                        // for this lease's renewal, during which every update the
                        // requester sends stays on it and us (#6841). A no-op for
                        // the root or a host that already has an upstream; rate
                        // limited per requester and node-wide. A loopback is our
                        // own client, handled by the client subscribe path.
                        if !originator_loopback && send_result.is_ok() {
                            op_manager.spawn_local_hit_reroot(key, upstream_addr);
                        }
                        return send_result;
                    }
                    Err(cause @ super::UnadmittedCause::LaneOverload) if !originator_loopback => {
                        unadmitted.note(cause);
                        return relay_subscribe_send_response(
                            op_manager,
                            incoming_tx,
                            instance_id,
                            SubscribeMsgResult::NotFound,
                            upstream_addr,
                            hop_count,
                        )
                        .await;
                    }
                    Err(cause) => {
                        unadmitted.note(cause);
                        tracing::debug!(
                            tx = %incoming_tx,
                            contract = %key,
                            ?cause,
                            phase = "relay_subscribe_local_hit_not_hosted",
                            "SUBSCRIBE relay: local copy not admitted, routing onward"
                        );
                    }
                }
            }
        }
        super::LocalContractWait::HandlerOverloaded if !originator_loopback => {
            let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
            tracing::debug!(
                tx = %incoming_tx,
                %instance_id,
                %upstream_addr,
                phase = "relay_subscribe_handler_overloaded",
                "SUBSCRIBE relay: contract handler relay lane full, replying NotFound"
            );
            return relay_subscribe_send_response(
                op_manager,
                incoming_tx,
                instance_id,
                SubscribeMsgResult::NotFound,
                upstream_addr,
                hop_count,
            )
            .await;
        }
        super::LocalContractWait::HandlerOverloaded | super::LocalContractWait::Missing => {}
    }

    // ── Step 2: HTL / candidate selection ────────────────────────────────
    if htl == 0 {
        tracing::warn!(
            tx = %incoming_tx,
            contract = %instance_id,
            htl = 0,
            phase = "relay_subscribe_not_found",
            "SUBSCRIBE relay: HTL exhausted"
        );
        // HTL=0 path: the request traversed the full max_htl forward hops
        // to reach us. hop_count = max_htl - 0 = max_htl.
        let hop_count = op_manager.ring.max_hops_to_live;
        if let Some(event) = crate::tracing::NetEventLog::subscribe_not_found(
            &incoming_tx,
            &op_manager.ring,
            instance_id,
            Some(hop_count),
        ) {
            op_manager
                .ring
                .register_events(either::Either::Left(event))
                .await;
        }
        return relay_subscribe_send_response(
            op_manager,
            incoming_tx,
            instance_id,
            SubscribeMsgResult::NotFound,
            upstream_addr,
            hop_count,
        )
        .await;
    }

    // Restore hash keys after deserialization + mark ourselves + upstream
    // as visited so we never loop back.
    let own_addr = op_manager.ring.connection_manager.peer_addr()?;
    let mut new_visited = visited.with_transaction(&incoming_tx);
    new_visited.mark_visited(own_addr);
    new_visited.mark_visited(upstream_addr);

    let own_loc = op_manager.ring.connection_manager.own_location().location();
    let mut candidates = op_manager.ring.descended_k_closest_potentially_hosting(
        crate::router::dataset::DecisionLog::Joinable(
            crate::node::network_status::OpType::Subscribe,
        ),
        &instance_id,
        &new_visited,
        MAX_BREADTH,
        own_loc,
    );

    if candidates.is_empty() {
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        if let Some(key) = deferred_local_key
            && let Some(res) = try_host_local_subscribe_hit(
                op_manager,
                incoming_tx,
                instance_id,
                key,
                upstream_addr,
                originator_loopback,
                hop_count,
                &mut unadmitted,
            )
            .await
        {
            return res;
        }
        // True no-candidate terminus: every connection is already in the
        // visited set (otherwise `k_closest` would have returned it), so a
        // consult here would be a no-op — any advertised host is a visited
        // connection the consult's skip-list excludes. Report NotFound.
        tracing::warn!(
            tx = %incoming_tx,
            contract = %instance_id,
            phase = "relay_subscribe_not_found",
            "SUBSCRIBE relay: no closer peers to forward"
        );
        // No-candidates exhaustion: hop_count = max_htl - htl (this relay's depth).
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        // Nothing beyond us has it. If a remote requester holds it, become its
        // host instead of answering NotFound (§5d(b), #5846).
        if !originator_loopback
            && let Some(key) =
                recover_from_stranded_requester(op_manager, incoming_tx, instance_id, upstream_addr)
                    .await
        {
            return host_recovered_contract(
                op_manager,
                incoming_tx,
                key,
                upstream_addr,
                hop_count,
                &mut unadmitted,
            )
            .await;
        }
        if let Some(event) = crate::tracing::NetEventLog::subscribe_not_found(
            &incoming_tx,
            &op_manager.ring,
            instance_id,
            Some(hop_count),
        ) {
            op_manager
                .ring
                .register_events(either::Either::Left(event))
                .await;
        }
        return relay_subscribe_send_response(
            op_manager,
            incoming_tx,
            instance_id,
            SubscribeMsgResult::NotFound,
            upstream_addr,
            hop_count,
        )
        .await;
    }

    let next_hop = candidates.remove(0);
    let Some(next_addr) = next_hop.socket_addr() else {
        tracing::error!(
            tx = %incoming_tx,
            %instance_id,
            target_pub_key = %next_hop.pub_key(),
            "SUBSCRIBE relay: next hop has no socket address"
        );
        // Forward-failure at THIS relay; same depth as no-candidates.
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        if let Some(key) = deferred_local_key
            && let Some(res) = try_host_local_subscribe_hit(
                op_manager,
                incoming_tx,
                instance_id,
                key,
                upstream_addr,
                originator_loopback,
                hop_count,
                &mut unadmitted,
            )
            .await
        {
            return res;
        }
        return relay_subscribe_send_response(
            op_manager,
            incoming_tx,
            instance_id,
            SubscribeMsgResult::NotFound,
            upstream_addr,
            hop_count,
        )
        .await;
    };
    new_visited.mark_visited(next_addr);

    // Labels this relay's downstream attempts for the local router (#5657).
    // Dropped when this function returns, which settles a NotFound that no
    // consult overturned via `ambiguous_not_found_policy`.
    let mut recorder = crate::operations::route_attempt::RouteAttemptRecorder::new(
        op_manager.ring.clone(),
        instance_id,
        crate::node::network_status::OpType::Subscribe,
        crate::operations::route_attempt::AttemptOrigin::Relay,
    );

    // ── Step 3: Forward the single greedy routing hop, await Response ─────
    // When deferring an unlinked local copy (#6841), cap the keyward wait well
    // below the 20 s renewal budget and 60 s client TTL so a timed-out forward
    // can still fall back and return Subscribed before the requester gives up.
    const DEFERRED_LOCAL_HIT_FORWARD_TIMEOUT: std::time::Duration =
        std::time::Duration::from_secs(5);
    let forward_timeout = if deferred_local_key.is_some() {
        DEFERRED_LOCAL_HIT_FORWARD_TIMEOUT
    } else {
        OPERATION_TTL
    };
    let outcome = relay_subscribe_forward_once(
        op_manager,
        incoming_tx,
        instance_id,
        htl,
        &new_visited,
        is_renewal,
        next_hop,
        next_addr,
        originator_loopback,
        forward_timeout,
        &mut recorder,
    )
    .await;

    // ── Step 4: Terminal advertisement consult (piece C, invariant 5) ─────
    // Like GET, the SUBSCRIBE relay forwards a SINGLE greedy hop toward the
    // key and does NOT retry its other neighbors (the same fan-out cap that
    // GET enforces with MAX_RELAY_RETRIES=1). If that hop returns NotFound,
    // the closest advertised host may be a neighbor the cap skipped — one hop
    // off the routing path. Before declaring a dead-end, consult the host
    // advertisements our neighbors broadcast and try that host.
    //
    // Bounded and NOT the removed per-hop fan-out: forwards ONLY to an
    // already-advertised host (nothing pushed/cached), a local lookup gates
    // it so a truly-absent contract triggers zero extra forward, and it is a
    // single extra forward whose Subscribed reply ends the search.
    // `consult_outcome`: None = no consult ran; Some(true) = a consulted host
    // returned Subscribed; Some(false) = a consult ran but did not subscribe.
    // The terminal-consult telemetry is recorded AFTER the upstream send
    // succeeds (below), never here — a consult that subscribed but whose
    // fire-and-forget reply then fails leaves the requester to time out, so it
    // did NOT close the dead-end (Codex P2 — record after delivery).
    // `finalize_info` (Fix A): the `(key, responder)` to run host-formation with
    // AFTER the Subscribed ACK is bubbled upstream. `None` when the outcome was
    // not Subscribed (nothing to become a host of).
    // `empty_search`: see [`search_exhausted`]; it gates the stranded-holder
    // recovery below.
    #[allow(clippy::type_complexity)]
    let (result, bubble_hop_count, consult_outcome, finalize_info, empty_search): (
        SubscribeMsgResult,
        usize,
        Option<bool>,
        Option<(freenet_stdlib::prelude::ContractKey, PeerKeyLocation)>,
        bool,
    ) = match outcome {
        SubscribeForwardOutcome::Subscribed {
            key,
            hop_count,
            responder,
        } => (
            SubscribeMsgResult::Subscribed { key },
            hop_count,
            None,
            Some((key, responder)),
            search_exhausted(ForwardKind::Subscribed, None),
        ),
        SubscribeForwardOutcome::NotFound { hop_count } => {
            let visited_snapshot = new_visited.clone();
            let consult = crate::operations::consult_advertised_hosts(
                op_manager,
                &instance_id,
                TERMINAL_CONSULT_HOSTS,
                move |addr| visited_snapshot.probably_visited(addr),
            );
            match consult.into_iter().next() {
                Some((consult_hop, consult_addr)) => {
                    new_visited.mark_visited(consult_addr);
                    tracing::debug!(
                        tx = %incoming_tx,
                        %instance_id,
                        target = %consult_addr,
                        "SUBSCRIBE relay: consulting advertised host off routing path after \
                         downstream NotFound"
                    );
                    crate::router::dataset::record_bypass(
                        crate::node::network_status::OpType::Subscribe,
                        crate::ring::Location::from(&instance_id),
                        &consult_hop,
                        crate::router::dataset::UncapturedReason::TerminalConsult,
                    );
                    let consult_outcome = relay_subscribe_forward_once(
                        op_manager,
                        incoming_tx,
                        instance_id,
                        htl,
                        &new_visited,
                        is_renewal,
                        consult_hop,
                        consult_addr,
                        originator_loopback,
                        forward_timeout,
                        &mut recorder,
                    )
                    .await;
                    let consult_kind = consult_outcome.kind();
                    match consult_outcome {
                        SubscribeForwardOutcome::Subscribed {
                            key,
                            hop_count,
                            responder,
                        } => (
                            SubscribeMsgResult::Subscribed { key },
                            hop_count,
                            Some(true),
                            Some((key, responder)),
                            search_exhausted(ForwardKind::NotFound, Some(consult_kind)),
                        ),
                        SubscribeForwardOutcome::NotFound { hop_count } => (
                            SubscribeMsgResult::NotFound,
                            hop_count,
                            Some(false),
                            None,
                            search_exhausted(ForwardKind::NotFound, Some(consult_kind)),
                        ),
                        SubscribeForwardOutcome::Failed { hop_count } => (
                            SubscribeMsgResult::NotFound,
                            hop_count,
                            Some(false),
                            None,
                            search_exhausted(ForwardKind::NotFound, Some(consult_kind)),
                        ),
                    }
                }
                None => {
                    // No advertised host to try: the downstream NotFound stands.
                    (
                        SubscribeMsgResult::NotFound,
                        hop_count,
                        Some(false),
                        None,
                        search_exhausted(ForwardKind::NotFound, None),
                    )
                }
            }
        }
        SubscribeForwardOutcome::Failed { hop_count } => {
            // The greedy routing forward received NO reply (timeout / send
            // failure / unexpected variant). Consulting would install a new
            // waiter on the reused tx that a late reply from the timed-out
            // peer could satisfy (Codex P2), so bubble NotFound WITHOUT
            // consulting — the same outcome as before the consult existed.
            (
                SubscribeMsgResult::NotFound,
                hop_count,
                None,
                None,
                search_exhausted(ForwardKind::Failed, None),
            )
        }
    };

    let mut consult_outcome = consult_outcome;
    // If we deferred an unlinked local copy to check keyward peers first and
    // the search did not subscribe (NotFound or Failed), fall back to hosting
    // our local copy (#6841).
    if let Some(key) = deferred_local_key
        && !matches!(result, SubscribeMsgResult::Subscribed { .. })
    {
        if let Some(consult_resolved) = consult_outcome.take() {
            crate::operations::record_terminal_consult_outcome(consult_resolved);
        }
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        if let Some(res) = try_host_local_subscribe_hit(
            op_manager,
            incoming_tx,
            instance_id,
            key,
            upstream_addr,
            originator_loopback,
            hop_count,
            &mut unadmitted,
        )
        .await
        {
            return res;
        }
    }

    // The search beyond us came back empty. If a remote requester holds the
    // contract, become its host instead of answering NotFound (§5d(b), #5846).
    if empty_search
        && !originator_loopback
        && let Some(key) =
            recover_from_stranded_requester(op_manager, incoming_tx, instance_id, upstream_addr)
                .await
    {
        // The consult (if one ran) still did not find a host.
        if let Some(consult_resolved) = consult_outcome.take() {
            crate::operations::record_terminal_consult_outcome(consult_resolved);
        }
        let hop_count = op_manager.ring.max_hops_to_live.saturating_sub(htl);
        return host_recovered_contract(
            op_manager,
            incoming_tx,
            key,
            upstream_addr,
            hop_count,
            &mut unadmitted,
        )
        .await;
    }

    let send_result = relay_subscribe_send_response(
        op_manager,
        incoming_tx,
        instance_id,
        result,
        upstream_addr,
        bubble_hop_count,
    )
    .await;

    // Forward-Upstream-Before-Contract-Handling-Work (Fix A / operations.md):
    // become a real subscribed host ONLY AFTER the Subscribed ACK is on the wire.
    // `finalize_host_subscribe` fetches the body via the `responder` directed
    // target (register-after-state), registers the requester as our downstream,
    // installs our lease, and announces — on fetch-fail it registers NOTHING (no
    // phantom). Deferring it past the send keeps the ≤ CONTRACT_WAIT_TIMEOUT_MS
    // fetch off the upstream critical path so multi-hop chains don't stack
    // timeouts.
    if let Some((key, responder)) = finalize_info {
        // The upstream already has `Subscribed`: nothing to undo if this
        // registers nothing (the requester's renewal retries).
        let formation = super::finalize_host_subscribe(
            op_manager,
            key,
            upstream_addr,
            Some(upstream_addr),
            Some(responder),
            originator_loopback,
            &incoming_tx,
            " (driver relay registration on Response)",
        )
        .await;
        match formation {
            super::HostFormation::Unadmitted(cause) => unadmitted.note(cause),
            // Registered here, so an earlier local-hit refusal is moot.
            super::HostFormation::Registered => unadmitted.clear(),
            super::HostFormation::FetchFailed => {}
        }
    }

    // Record the terminal-consult outcome only AFTER the upstream response
    // send: a consult that subscribed but whose reply failed to send did NOT
    // close the dead-end for the requester (it will time out), so it counts as
    // still-not-found (Codex P2).
    if let Some(consult_resolved) = consult_outcome {
        crate::operations::record_terminal_consult_outcome(consult_resolved && send_result.is_ok());
    }

    send_result
}

/// What one forward of this relay's search came back with, for
/// [`search_exhausted`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ForwardKind {
    Subscribed,
    NotFound,
    /// No reply: timeout, send failure, or an unexpected variant.
    Failed,
}

/// Whether this relay's search beyond itself came back EMPTY, which is the
/// only time the stranded-holder recovery may run (#5846). True when the
/// greedy forward answered a clean NotFound and the terminal consult either
/// had no advertised host to try or that host also answered NotFound. False
/// whenever any peer we asked did not answer: a host may still exist there,
/// and recovering would form a second mesh component next to it.
///
/// This sees only the replies THIS relay received. A NotFound can itself hide
/// a deeper timeout or HTL exhaustion, since the wire has nothing finer; that
/// residual is documented on `crate::ring::stranded_recovery`.
fn search_exhausted(greedy: ForwardKind, consult: Option<ForwardKind>) -> bool {
    matches!(
        (greedy, consult),
        (ForwardKind::NotFound, None | Some(ForwardKind::NotFound))
    )
}

impl SubscribeForwardOutcome {
    fn kind(&self) -> ForwardKind {
        match self {
            Self::Subscribed { .. } => ForwardKind::Subscribed,
            Self::NotFound { .. } => ForwardKind::NotFound,
            Self::Failed { .. } => ForwardKind::Failed,
        }
    }
}

/// Outcome of a single SUBSCRIBE relay forward, normalized so the driver can
/// decide whether to fall back to the terminal advertisement consult
/// (hosting redesign piece C).
enum SubscribeForwardOutcome {
    /// Downstream (or a consulted host) subscribed us. Host-formation
    /// (`finalize_host_subscribe`: fetch → register the requester as our
    /// downstream → announce) is DEFERRED to the caller and runs AFTER the
    /// Subscribed ACK is bubbled upstream (Fix A), so the fetch never stalls the
    /// upstream forward. `responder` is the peer that answered Subscribed (it
    /// holds the body) — the directed fetch target passed to
    /// `finalize_host_subscribe`.
    Subscribed {
        key: freenet_stdlib::prelude::ContractKey,
        hop_count: usize,
        responder: PeerKeyLocation,
    },
    /// Downstream cleanly answered NotFound (a reply WAS received). Safe to
    /// fall back to the terminal advertisement consult on the reused tx.
    NotFound { hop_count: usize },
    /// The forward received NO reply (timeout / send-failure) or an
    /// unexpected variant. The awaited peer may reply late on the reused tx,
    /// so the caller MUST bubble NotFound WITHOUT consulting (Codex P2).
    Failed { hop_count: usize },
}

/// Forward a `SubscribeMsg::Request` to a single target, await the reply, and
/// classify it into [`SubscribeForwardOutcome`]. On a Subscribed reply it
/// carries the responding `next_hop` out as `SubscribeForwardOutcome::Subscribed
/// { responder }` so the CALLER can run host-formation (`finalize_host_subscribe`)
/// AFTER bubbling the ACK upstream (Fix A) — this function does NOT itself
/// register, subscribe, or announce (avoiding the #3763 storm and keeping the
/// ≤2s body fetch off the upstream critical path). Feeds the router the observed
/// outcome. Does NOT bubble upstream — the caller owns that and may retry via the
/// consult on a NotFound.
#[allow(clippy::too_many_arguments)]
async fn relay_subscribe_forward_once(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    htl: usize,
    new_visited: &VisitedPeers,
    is_renewal: bool,
    next_hop: PeerKeyLocation,
    next_addr: std::net::SocketAddr,
    originator_loopback: bool,
    forward_timeout: std::time::Duration,
    recorder: &mut crate::operations::route_attempt::RouteAttemptRecorder,
) -> SubscribeForwardOutcome {
    let new_htl = htl.saturating_sub(1);
    // Forward-failure / unexpected-variant depth for THIS relay.
    let our_depth = op_manager.ring.max_hops_to_live.saturating_sub(htl);

    if let Some(event) = crate::tracing::NetEventLog::subscribe_request(
        &incoming_tx,
        &op_manager.ring,
        instance_id,
        next_hop.clone(),
        new_htl,
    ) {
        op_manager
            .ring
            .register_events(either::Either::Left(event))
            .await;
    }

    tracing::debug!(
        tx = %incoming_tx,
        %instance_id,
        peer_addr = %next_addr,
        htl = new_htl,
        phase = "relay_subscribe_forward",
        "SUBSCRIBE relay: forwarding to next hop"
    );

    let forward = NetMessage::from(SubscribeMsg::Request {
        id: incoming_tx,
        instance_id,
        htl: new_htl,
        visited: new_visited.clone(),
        is_renewal,
    });

    let mut ctx = op_manager.op_ctx(incoming_tx);
    let round_trip =
        tokio::time::timeout(forward_timeout, ctx.send_to_and_await(next_addr, forward)).await;

    // Release the pending_op_results slot installed by send_to_and_await.
    // Mirrors PUT/GET relay: the upstream fire-and-forget reply would
    // otherwise leak a slot entry per driver run. Skip in originator loopback
    // so an originator's waiter slot is never disturbed.
    if !originator_loopback {
        op_manager.release_pending_op_slot(incoming_tx).await;
    }

    let reply = match round_trip {
        Ok(Ok(reply)) => reply,
        Ok(Err(err)) => {
            tracing::warn!(
                tx = %incoming_tx,
                %instance_id,
                target = %next_addr,
                error = %err,
                "SUBSCRIBE relay: send_to_and_await failed"
            );
            // Same gate as the client path: a local callback drop
            // (`NotificationError`) or a disconnect of some other peer is not
            // this hop's doing.
            let own_hop_disconnected = matches!(
                &err,
                OpError::PeerDisconnected { peer } if *peer == next_addr
            );
            recorder.record_attempt(
                Some(&next_hop),
                crate::operations::route_attempt::AttemptFailure::SendFailure,
                own_hop_disconnected,
            );
            // No reply — do NOT consult on the reused tx (Codex P2).
            return SubscribeForwardOutcome::Failed {
                hop_count: our_depth,
            };
        }
        Err(_elapsed) => {
            let full_ttl_wait = forward_timeout >= OPERATION_TTL;
            tracing::warn!(
                tx = %incoming_tx,
                %instance_id,
                target = %next_addr,
                timeout_secs = forward_timeout.as_secs(),
                "SUBSCRIBE relay: downstream timed out"
            );
            // Labelled only when this relay waited the full `OPERATION_TTL`.
            // When deferring an unlinked local hit (`DEFERRED_LOCAL_HIT_FORWARD_TIMEOUT`),
            // the shorter 5 s wait lets the local copy answer before the caller's
            // budget expires and must not blame the downstream peer as a route failure.
            // When `forward_timeout >= OPERATION_TTL`, label even for renewals.
            recorder.record_attempt(
                Some(&next_hop),
                crate::operations::route_attempt::AttemptFailure::Timeout,
                full_ttl_wait,
            );
            // Timed out with no reply — do NOT consult on the reused tx (Codex P2).
            return SubscribeForwardOutcome::Failed {
                hop_count: our_depth,
            };
        }
    };

    match reply {
        // A `Subscribed` for another contract is a failed attempt, not a
        // success to bubble upstream or to form a host from.
        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            result: SubscribeMsgResult::Subscribed { key },
            ..
        })) if !reply_key_matches_request(&instance_id, &key) => {
            tracing::warn!(
                tx = %incoming_tx,
                %instance_id,
                reply_key = %key,
                target = %next_addr,
                phase = "relay_subscribe_reply_key_mismatch",
                "SUBSCRIBE relay: downstream replied for a different key; treating as NotFound"
            );
            recorder.record_attempt(
                Some(&next_hop),
                crate::operations::route_attempt::AttemptFailure::WrongReply,
                // Attributable even for a renewal: only NotFound is exempt.
                true,
            );
            SubscribeForwardOutcome::NotFound {
                hop_count: our_depth,
            }
        }
        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            result: SubscribeMsgResult::Subscribed { key },
            hop_count: downstream_hop_count,
            ..
        })) => {
            // Host-formation is DEFERRED to the caller (Fix A): it bubbles this
            // `Subscribed` upstream FIRST, THEN calls `finalize_host_subscribe`
            // (fetch the body via the `responder` directed target → register the
            // requester as our downstream → announce; register-after-state, on
            // fetch-fail registers NOTHING so no phantom). Running the ≤2s fetch
            // here — before the upstream forward — would stall the ACK and stack
            // ~20s across a 10-hop chain (operations.md forward-before-contract-
            // handling invariant). THIS hop forwarded because it did NOT hold the
            // contract, so it becomes a real host only after fetching from the
            // responder that just proved it holds the body.
            tracing::info!(
                tx = %incoming_tx,
                contract = %key,
                phase = "relay_subscribe_bubble",
                "SUBSCRIBE relay: downstream Subscribed; bubbling upstream"
            );
            // Not existence proof (#5657): a `Subscribed` carries no state, so
            // the greedy hop's NotFound is left to `ambiguous_not_found_policy()`
            // even when a consulted host then subscribes.
            crate::operations::record_relay_route_event(
                op_manager,
                next_hop.clone(),
                crate::ring::Location::from(&key),
                crate::router::RouteOutcome::SuccessUntimed,
                crate::node::network_status::OpType::Subscribe,
            );
            SubscribeForwardOutcome::Subscribed {
                key,
                hop_count: downstream_hop_count,
                responder: next_hop,
            }
        }
        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            result: SubscribeMsgResult::NotFound,
            hop_count: downstream_hop_count,
            ..
        })) => {
            // Downstream peer answered NotFound: routing via it did not
            // deliver this contract. This used to be recorded as
            // `SuccessUntimed` ("the peer behaved well"), which trained the
            // failure model on positive labels for dead-ends (#5657). It is a
            // routing failure; the recorder labels it once this relay's search
            // resolves (see `ambiguous_not_found_policy`). It never reaches
            // peer_health.
            tracing::debug!(
                tx = %incoming_tx,
                %instance_id,
                phase = "relay_subscribe_bubble_not_found",
                "SUBSCRIBE relay: downstream NotFound"
            );
            // Not for renewals: the renewer hosts the contract and sits in the
            // visited bloom, so a NotFound on its behalf can be the structural
            // result of that exclusion (see `drive_client_subscribe_inner`).
            recorder.record_attempt(
                Some(&next_hop),
                crate::operations::route_attempt::AttemptFailure::NotFound,
                !is_renewal,
            );
            SubscribeForwardOutcome::NotFound {
                hop_count: downstream_hop_count,
            }
        }
        other => {
            // Unexpected reply variant: unclear whether it's a local bug or
            // peer misbehaviour. Do NOT record a route event; the helper
            // invariant is one event per unambiguous attribution.
            tracing::warn!(
                tx = %incoming_tx,
                %instance_id,
                reply_variant = ?std::mem::discriminant(&other),
                "SUBSCRIBE relay: unexpected reply variant; treating as NotFound"
            );
            // Anomalous reply — treat as Failed so we do NOT consult on the
            // reused tx (only a CLEAN downstream NotFound is safe to fall back
            // from). Codex P2.
            SubscribeForwardOutcome::Failed {
                hop_count: our_depth,
            }
        }
    }
}

/// Send `SubscribeMsg::Response` upstream (fire-and-forget: upstream
/// relay awaits via its own `send_to_and_await`, no reply expected).
///
/// `hop_count` is the forward-path depth to embed in the Response. For a
/// relay that fulfilled locally (this node hosts the contract), pass
/// `max_htl - incoming_htl`. For an HTL-exhaustion / no-candidates /
/// forward-failure relay, pass that same `max_htl - incoming_htl` (it's
/// the depth at which this relay reported the failure). For a relay
/// bubbling a downstream Response upstream, pass the downstream's
/// `hop_count` verbatim — relays do NOT increment on the return path.
async fn relay_subscribe_send_response(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    result: SubscribeMsgResult,
    upstream_addr: std::net::SocketAddr,
    hop_count: usize,
) -> Result<(), OpError> {
    let response = NetMessage::from(SubscribeMsg::Response {
        id: incoming_tx,
        instance_id,
        result,
        hop_count,
    });
    let mut ctx = op_manager.op_ctx(incoming_tx);
    ctx.send_fire_and_forget(upstream_addr, response).await
}

/// Stranded-holder recovery, design §5d(b) (#5846): the search beyond this
/// peer found no host, so if the REQUESTER holds the contract, pull its state
/// back with a GET aimed at it and return the key, so the caller answers
/// `Subscribed` and becomes the requester's host.
///
/// do NOT turn this into a push or a state-carrying PUT — see
/// `.claude/rules/hosting-invariants.md` (invariant 4 and the
/// holding-driven-placement-push anti-pattern). It runs only inside a
/// subscribe the requester sent (real demand), only toward the key, only from a
/// requester that advertises hosting the contract, and under a receiving-side
/// rate limit. The gate and the limit live in `crate::ring::stranded_recovery`,
/// whose module doc explains why each condition is load-bearing.
///
/// Returns `None` whenever any condition fails or the state does not arrive;
/// the caller then answers NotFound exactly as before this recovery existed.
///
/// The fetch happens BEFORE the relay answers upstream, the deliberate
/// exception to operations.md's "forward upstream before contract-handling
/// work": the answer is `Subscribed` only if we hold the state (a host must
/// not claim to host before it can serve, invariant 1), and the key it
/// carries comes from the fetched contract. It does not stack across a chain:
/// only the hop whose requester holds the contract recovers.
async fn recover_from_stranded_requester(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    upstream_addr: std::net::SocketAddr,
) -> Option<freenet_stdlib::prelude::ContractKey> {
    use crate::ring::stranded_recovery::decide;

    let (inputs, requester) = stranded_recovery_inputs(op_manager, instance_id, upstream_addr);
    if let Err(reason) = decide(&inputs) {
        tracing::debug!(
            tx = %incoming_tx,
            %instance_id,
            requester = %upstream_addr,
            ?reason,
            "SUBSCRIBE: no stranded-holder recovery"
        );
        return None;
    }
    // `decide` only passes a connected requester.
    let requester = requester?;

    use crate::ring::stranded_recovery::FETCH_DEADLINE;
    let own_addr = op_manager.ring.connection_manager.get_own_addr();
    let limiter = &op_manager.ring.stranded_recovery_limiter;
    let fetch_slot = match limiter.try_admit(upstream_addr, instance_id) {
        Ok(slot) => slot,
        Err(refusal) => {
            tracing::info!(
                tx = %incoming_tx,
                %instance_id,
                requester = %upstream_addr,
                ?refusal,
                "SUBSCRIBE: stranded-holder recovery refused; answering NotFound"
            );
            if let Some(addr) = own_addr {
                crate::ring::topology_registry::record_stranded_recovery_refused(addr, refusal);
            }
            return None;
        }
    };

    // Ask the requester and nobody else (routing toward the key just found
    // nothing), and wait for the GET's own outcome rather than a fixed window:
    // a large state can take longer than `CONTRACT_WAIT_TIMEOUT_MS`, and giving
    // up early would leave the GET to finish in the background, host the copy
    // with no downstream, and send the holder on to pull it again from its next
    // neighbour. The fetch task holds `fetch_slot`, is cancelled at
    // `FETCH_DEADLINE`, and records a failure (the pair's backoff) before it
    // releases the slot, so no retry slips in between; the outer timeout below
    // is only a backstop for a wedged task.
    let failure_limiter = op_manager.ring.stranded_recovery_limiter.clone();
    let (_get_tx, outcome_rx) = crate::operations::get::op_ctx_task::start_pinned_sub_op_get(
        op_manager,
        instance_id,
        requester,
        FETCH_DEADLINE,
        move |found| {
            if !found {
                failure_limiter.record_failed_fetch(upstream_addr, instance_id);
            }
        },
        fetch_slot,
    );
    let outcome = tokio::time::timeout(FETCH_DEADLINE + Duration::from_secs(10), outcome_rx).await;
    use crate::operations::get::op_ctx_task::SubOpGetOutcome;
    // `failure` is a fixed label: it goes to the central telemetry collector,
    // and a free-form cause can carry a peer's address.
    let (key, failure, detail) = match outcome {
        Ok(Ok(SubOpGetOutcome::Found(_))) => {
            // Stranded-holder recovery only admits a connected remote requester.
            match super::has_contract_for_relay(op_manager, instance_id, false).await {
                Ok(super::LocalContractWait::Found(key)) => (Some(key), None, String::new()),
                Ok(super::LocalContractWait::Missing) => (None, Some("not_stored"), String::new()),
                Ok(super::LocalContractWait::HandlerOverloaded) => {
                    (None, Some("handler_overloaded"), String::new())
                }
                Err(err) => (None, Some("store_lookup"), err.to_string()),
            }
        }
        Ok(Ok(SubOpGetOutcome::NotFound(cause)))
            if cause == crate::operations::get::op_ctx_task::PINNED_FETCH_DEADLINE_CAUSE =>
        {
            (None, Some("deadline"), cause)
        }
        Ok(Ok(SubOpGetOutcome::NotFound(cause))) => (None, Some("not_found"), cause),
        Ok(Ok(SubOpGetOutcome::Infra(err))) => (None, Some("infra"), err.to_string()),
        Ok(Err(_)) => (None, Some("task_lost"), String::new()),
        Err(_) => (None, Some("backstop"), String::new()),
    };
    if key.is_none() {
        // Found by the GET but not in the store (the task counted it as found),
        // or no outcome at all: back off here too.
        limiter.record_failed_fetch(upstream_addr, instance_id);
    }
    let result = if key.is_some() {
        "recovered"
    } else {
        "fetch_failed"
    };
    tracing::info!(
        tx = %incoming_tx,
        %instance_id,
        requester = %upstream_addr,
        result,
        failure = failure.unwrap_or(""),
        detail,
        "SUBSCRIBE: no host beyond us; stranded-holder recovery from the requester (§5d(b))"
    );
    // Only admitted recoveries reach here, so the limiter bounds this event.
    // Refusals are logged above but not sent: they are not bounded.
    crate::tracing::telemetry::send_standalone_event(
        "stranded_recovery",
        serde_json::json!({
            "contract": instance_id.to_string(),
            "result": result,
            "failure": failure,
        }),
    );
    if key.is_some() {
        if let Some(addr) = own_addr {
            crate::ring::topology_registry::record_stranded_recovery(addr);
        }
    }
    key
}

/// Read the live inputs of the stranded-holder recovery gate for a subscribe
/// from `upstream_addr`, plus the requester itself when it is a connected ring
/// peer. Split out so the wiring (which live state feeds which input) is
/// unit-testable apart from the fetch.
pub(crate) fn stranded_recovery_inputs(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    upstream_addr: std::net::SocketAddr,
) -> (
    crate::ring::stranded_recovery::RecoveryInputs,
    Option<PeerKeyLocation>,
) {
    // `None` for our own client's subscribe, which node.rs drives through this
    // driver with our own address as the requester.
    let requester = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(upstream_addr);
    let requester_advertises = requester.as_ref().is_some_and(|peer| {
        op_manager
            .neighbor_hosting
            .neighbors_with_contract_id(&instance_id)
            .contains(peer.pub_key())
    });
    let inputs = crate::ring::stranded_recovery::RecoveryInputs {
        own_location: op_manager.ring.connection_manager.own_location().location(),
        requester_location: requester.as_ref().map(|peer| peer.location()),
        requester_advertises,
        banned: op_manager.ring.contract_ban_list.is_banned(&instance_id),
        contract_location: crate::ring::Location::from(&instance_id),
    };
    (inputs, requester)
}

/// Answer `Subscribed` for a contract [`recover_from_stranded_requester`] just
/// pulled from the requester, become its host, and re-root it toward the key.
///
/// The state is already local, so `finalize_host_subscribe`'s fetch is a no-op
/// and no directed holder is passed: the requester is our DOWNSTREAM here, not
/// an upstream to fetch from. Registering it as downstream gives this peer real
/// demand, which is what entitles the follow-up re-root (§5d(b): "the process
/// recurses").
async fn host_recovered_contract(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: freenet_stdlib::prelude::ContractKey,
    upstream_addr: std::net::SocketAddr,
    hop_count: usize,
    unadmitted: &mut super::UnadmittedRecorder<'_>,
) -> Result<(), OpError> {
    let formation = super::finalize_host_subscribe(
        op_manager,
        key,
        upstream_addr,
        Some(upstream_addr),
        None,
        false,
        &incoming_tx,
        " (stranded-holder recovery)",
    )
    .await;
    match formation {
        super::HostFormation::Unadmitted(cause) => unadmitted.note(cause),
        super::HostFormation::Registered => unadmitted.clear(),
        super::HostFormation::FetchFailed => {}
    }
    let hosted = formation == super::HostFormation::Registered;
    if !hosted {
        // Nothing was registered (contract not admitted): answer as if the
        // recovery had not run, and start no re-root, which needs the demand
        // that the registration provides.
        return relay_subscribe_send_response(
            op_manager,
            incoming_tx,
            *key.id(),
            SubscribeMsgResult::NotFound,
            upstream_addr,
            hop_count,
        )
        .await;
    }
    let send_result = relay_subscribe_send_response(
        op_manager,
        incoming_tx,
        *key.id(),
        SubscribeMsgResult::Subscribed { key },
        upstream_addr,
        hop_count,
    )
    .await;
    op_manager.spawn_stranded_recovery_reroot(key);
    send_result
}

/// Fallback host path for a deferred unlinked local copy when keyward
/// search finds no host (#6841).
#[allow(clippy::too_many_arguments)]
async fn try_host_local_subscribe_hit(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    instance_id: ContractInstanceId,
    key: freenet_stdlib::prelude::ContractKey,
    upstream_addr: std::net::SocketAddr,
    originator_loopback: bool,
    hop_count: usize,
    unadmitted: &mut super::UnadmittedRecorder<'_>,
) -> Option<Result<(), OpError>> {
    let local = super::finalize_host_subscribe_local(
        op_manager,
        key,
        upstream_addr,
        Some(upstream_addr),
        originator_loopback,
        &incoming_tx,
        " (driver relay deferred local hit)",
    )
    .await;
    match local {
        Ok(pending) => {
            let send_result = relay_subscribe_send_response(
                op_manager,
                incoming_tx,
                instance_id,
                SubscribeMsgResult::Subscribed { key },
                upstream_addr,
                hop_count,
            )
            .await;
            super::announce_local_host(op_manager, &key, pending).await;
            if !originator_loopback && send_result.is_ok() {
                op_manager.spawn_local_hit_reroot(key, upstream_addr);
            }
            Some(send_result)
        }
        Err(cause @ super::UnadmittedCause::LaneOverload) if !originator_loopback => {
            unadmitted.note(cause);
            Some(
                relay_subscribe_send_response(
                    op_manager,
                    incoming_tx,
                    instance_id,
                    SubscribeMsgResult::NotFound,
                    upstream_addr,
                    hop_count,
                )
                .await,
            )
        }
        Err(cause) => {
            unadmitted.note(cause);
            tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                ?cause,
                phase = "relay_subscribe_local_hit_not_hosted",
                "SUBSCRIBE relay: deferred local copy not admitted"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::NetMessageV1;
    use crate::operations::connect::ConnectMsg;

    fn fresh_tx() -> Transaction {
        Transaction::new::<SubscribeMsg>()
    }

    /// `start_client_subscribe` must acquire a `ClientOpGuard` before
    /// the `GlobalExecutor::spawn` and move it into the spawned
    /// future. Note: `run_client_subscribe` itself does NOT install
    /// the guard, because PUT's blocking-subscribe path calls it
    /// inline (already counted under PUT's guard). The guard
    /// therefore lives at the spawn site, not inside the function.
    /// See sibling pin in `put/op_ctx_task.rs` for the shutdown-drain
    /// rationale.
    #[test]
    fn start_client_subscribe_acquires_inflight_guard_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_subscribe(")
            .expect("start_client_subscribe must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_subscribe must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("op_manager.admit_client_op()"),
            "start_client_subscribe must call op_manager.admit_client_op() \
             before GlobalExecutor::spawn (atomic admission gate + \
             counter bump; closes the Codex r2 TOCTOU)."
        );
        assert!(
            before_spawn.contains("OpError::NodeShuttingDown"),
            "start_client_subscribe must early-return OpError::NodeShuttingDown \
             on a refused admission."
        );
        let spawned = &src[entry + after_spawn..];
        let block_end = spawned
            .find("\n    Ok(client_tx)")
            .expect("start_client_subscribe must return Ok(client_tx)");
        let spawn_block = &spawned[..block_end];
        assert!(
            spawn_block.contains("let _inflight_guard = inflight_guard;"),
            "the ClientOpGuard must be moved into the spawned future."
        );
    }

    /// Phase 7 egress self-block pin (#4300). `start_client_subscribe`
    /// MUST reject a banned contract BEFORE spawning the driver, so we
    /// don't register interest in a contract we have decided to reject.
    /// Mirrors the receive-side `subscribe_dispatch_gates_banned_contracts`
    /// pin in `ring/contract_ban_list.rs`. See the sibling pin in
    /// `put/op_ctx_task.rs` for the full rationale.
    #[test]
    fn start_client_subscribe_gates_banned_contracts_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_subscribe(")
            .expect("start_client_subscribe must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_subscribe must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("reject_if_contract_banned"),
            "start_client_subscribe must call reject_if_contract_banned() \
             before GlobalExecutor::spawn so a banned contract's SUBSCRIBE \
             is rejected with a typed error instead of registering interest \
             (#4300 egress self-block)."
        );
    }

    /// The instance id the request was for, read from the reply envelope
    /// (a normal reply carries the requested id there).
    fn envelope_instance(msg: &NetMessage) -> ContractInstanceId {
        match msg {
            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                instance_id, ..
            })) => *instance_id,
            _ => ContractInstanceId::new([0u8; 32]),
        }
    }

    /// A `Subscribed` carrying another key is a failed attempt, never a
    /// success: the driver advances and installs nothing under that key.
    #[test]
    fn classify_reply_subscribed_for_another_key_is_wrong_key() {
        use freenet_stdlib::prelude::{CodeHash, ContractKey};
        let requested = ContractInstanceId::new([3u8; 32]);
        let other = ContractKey::from_id_and_code(
            ContractInstanceId::new([8u8; 32]),
            CodeHash::new([4u8; 32]),
        );
        let msg = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            id: fresh_tx(),
            instance_id: requested,
            result: SubscribeMsgResult::Subscribed { key: other },
            hop_count: 0,
        }));
        assert!(matches!(
            classify_reply(&requested, &msg),
            ReplyClass::WrongKey
        ));
    }

    /// Source pins: the originator classifies against the requested id, and
    /// the relay checks the key before it bubbles a `Subscribed` upstream or
    /// credits the hop.
    #[test]
    fn reply_key_comparison_is_applied_by_every_subscribe_consumer() {
        let src = include_str!("op_ctx_task.rs");
        let src = src.split("#[cfg(test)]").next().expect("production source");
        // Comments stripped, so commented-out code does not satisfy a pin.
        let src = crate::contract::source_pin_util::strip_comments(src);
        let src = src.as_str();
        assert!(
            src.contains("classify_reply(&instance_id, &reply)"),
            "the originator must classify against the requested instance id"
        );
        let classify = &src[src
            .find("fn classify_reply(requested: &ContractInstanceId")
            .expect("classify_reply")..];
        assert!(
            classify[..classify.find("\n}\n").unwrap()]
                .contains("reply_key_matches_request(requested, key)"),
            "classify_reply must compare the reply key with the requested key"
        );
        let relay = &src[src
            .find("async fn relay_subscribe_forward_once(")
            .expect("relay forward")..];
        let relay = &relay[..relay.find("\n}\n").unwrap()];
        let guard = relay
            .find("reply_key_matches_request(&instance_id, &key)")
            .expect("the relay must compare the reply key");
        let credit = relay
            .find("RouteOutcome::SuccessUntimed")
            .expect("the relay credits a successful hop");
        assert!(guard < credit, "the comparison must come before the credit");
    }

    #[test]
    fn classify_reply_subscribed() {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([3u8; 32]),
            CodeHash::new([4u8; 32]),
        );
        let tx = fresh_tx();
        let msg = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            id: tx,
            instance_id: *key.id(),
            result: SubscribeMsgResult::Subscribed { key },
            hop_count: 0,
        }));
        match classify_reply(&envelope_instance(&msg), &msg) {
            ReplyClass::Subscribed { key: got } => assert_eq!(got, key),
            other @ (ReplyClass::NotFound | ReplyClass::WrongKey | ReplyClass::Unexpected) => {
                panic!("expected Subscribed, got {other:?}")
            }
        }
    }

    #[test]
    fn classify_reply_not_found() {
        let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([4u8; 32]);
        let tx = fresh_tx();
        let msg = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
            id: tx,
            instance_id,
            result: SubscribeMsgResult::NotFound,
            hop_count: 0,
        }));
        assert!(matches!(
            classify_reply(&envelope_instance(&msg), &msg),
            ReplyClass::NotFound
        ));
    }

    /// Regression pin: the SUBSCRIBE bubble-up path MUST preserve the
    /// wire-carried `hop_count` from the downstream Response unchanged.
    /// A regression that synthesised 0 here (or dropped the field) would
    /// silently collapse the storer's forward-path depth at every relay,
    /// defeating the whole PR.  The bincode-roundtrip test in
    /// `subscribe/tests.rs` catches the wire format only; this pin tests
    /// that destructuring the message keeps the field intact and that the
    /// classifier doesn't conditionally reject based on `hop_count`.
    #[test]
    fn classify_reply_preserves_hop_count_subscribed() {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([3u8; 32]),
            CodeHash::new([4u8; 32]),
        );
        for hc in [0_usize, 1, 4, 10, 64] {
            let tx = fresh_tx();
            let msg = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                id: tx,
                instance_id: *key.id(),
                result: SubscribeMsgResult::Subscribed { key },
                hop_count: hc,
            }));
            assert!(
                matches!(
                    classify_reply(&envelope_instance(&msg), &msg),
                    ReplyClass::Subscribed { .. }
                ),
                "Subscribed with hop_count={hc} must still classify"
            );
            // Destructure the message to assert the field was preserved.
            match msg {
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    hop_count: got,
                    ..
                })) => assert_eq!(got, hc, "Subscribed hop_count preserved ({hc})"),
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn classify_reply_preserves_hop_count_not_found() {
        let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([4u8; 32]);
        for hc in [0_usize, 1, 4, 10, 64] {
            let tx = fresh_tx();
            let msg = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                id: tx,
                instance_id,
                result: SubscribeMsgResult::NotFound,
                hop_count: hc,
            }));
            assert!(
                matches!(
                    classify_reply(&envelope_instance(&msg), &msg),
                    ReplyClass::NotFound
                ),
                "NotFound with hop_count={hc} must still classify"
            );
            match msg {
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    hop_count: got,
                    ..
                })) => assert_eq!(got, hc, "NotFound hop_count preserved ({hc})"),
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn classify_reply_unexpected_for_request() {
        // A `Request` arriving as a "reply" is structurally wrong — it's
        // what the ORIGINATOR sends, not receives. The classifier must
        // flag it so the caller can surface an error rather than silently
        // retry.
        let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([5u8; 32]);
        let tx = fresh_tx();
        let msg = NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
            id: tx,
            instance_id,
            htl: 5,
            visited: super::VisitedPeers::new(&tx),
            is_renewal: false,
        }));
        assert!(matches!(
            classify_reply(&envelope_instance(&msg), &msg),
            ReplyClass::Unexpected
        ));
    }

    #[test]
    fn classify_reply_unexpected_for_non_subscribe_variant() {
        // An arbitrary non-subscribe message in the reply slot indicates
        // a routing bug upstream; classifier must surface it.
        let tx = Transaction::new::<ConnectMsg>();
        let msg = NetMessage::V1(NetMessageV1::Aborted(tx));
        assert!(matches!(
            classify_reply(&envelope_instance(&msg), &msg),
            ReplyClass::Unexpected
        ));
    }

    // ──────────────────────────────────────────────────────────────
    // Retry-logic coverage for `advance_to_next_peer_impl` (review
    // finding Testing #2). The impl is parameterized on a
    // `fresh_candidates` closure so these tests can drive it without
    // building a full `OpManager` + `Ring`. Each test pins one
    // distinct transition in the retry decision tree.
    // ──────────────────────────────────────────────────────────────

    /// Helper: construct a synthetic `PeerKeyLocation` with a
    /// predictable socket address. Uses `PeerKeyLocation::random()` for
    /// the `pub_key` (cached per-thread so it's cheap) and then
    /// overrides the address with one we control so test assertions
    /// can match on it. The actual location is derived from the
    /// address by the ring code, which is irrelevant for these tests —
    /// `advance_to_next_peer_impl` only looks at `socket_addr()`.
    fn peer_at(addr: &str) -> PeerKeyLocation {
        let mut p = PeerKeyLocation::random();
        p.set_addr(addr.parse().expect("valid socket addr"));
        p
    }

    fn contract_id() -> ContractInstanceId {
        ContractInstanceId::new([9u8; 32])
    }

    #[test]
    fn advance_breadth_retry_returns_next_alternative_fifo() {
        // Setup: three alternatives, none tried yet, attempts_at_hop
        // below MAX_BREADTH, retries at 0. The helper should pop the
        // FIRST alternative (FIFO — closest-first) and return it.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        let a = peer_at("10.0.0.1:1001");
        let b = peer_at("10.0.0.2:1002");
        let c = peer_at("10.0.0.3:1003");
        let a_addr = a.socket_addr().unwrap();
        let mut alternatives = vec![a.clone(), b.clone(), c.clone()];
        let mut retries = 0usize;
        let mut attempts_at_hop = 1usize;

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |_, _| panic!("breadth retry path must not call fresh_candidates"),
        );

        let (picked, picked_addr) = result.expect("breadth retry should return an alternative");
        assert_eq!(picked_addr, a_addr, "must pick FIRST alternative (FIFO)");
        assert_eq!(picked.socket_addr(), Some(a_addr));
        assert_eq!(attempts_at_hop, 2, "attempts_at_hop must increment");
        assert_eq!(retries, 0, "retries must not change on breadth retry");
        assert_eq!(alternatives.len(), 2, "one alternative consumed");
        assert!(tried_peers.contains(&a_addr));
        assert!(visited.probably_visited(a_addr));
    }

    #[test]
    fn advance_breadth_retry_skips_already_visited() {
        // Setup: first alternative is already in visited bloom; helper
        // must skip it and take the next one.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let a = peer_at("10.0.0.1:1001");
        let b = peer_at("10.0.0.2:1002");
        let a_addr = a.socket_addr().unwrap();
        let b_addr = b.socket_addr().unwrap();
        visited.mark_visited(a_addr); // A was already tried earlier
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        tried_peers.insert(a_addr);
        let mut alternatives = vec![a, b];
        let mut retries = 0usize;
        let mut attempts_at_hop = 1usize;

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |_, _| panic!("should find B before falling through"),
        );

        let (_, picked_addr) = result.expect("should pick B after skipping A");
        assert_eq!(picked_addr, b_addr);
        assert!(alternatives.is_empty(), "both A and B consumed");
    }

    #[test]
    fn advance_fresh_round_triggered_when_alternatives_exhausted() {
        // Setup: alternatives empty, attempts_at_hop below MAX_BREADTH.
        // The impl should bypass the breadth branch (nothing to pop)
        // and call `fresh_candidates`, resetting attempts_at_hop to 1
        // and incrementing retries.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        let mut alternatives: Vec<PeerKeyLocation> = Vec::new();
        let mut retries = 0usize;
        let mut attempts_at_hop = 1usize;

        let fresh_peer = peer_at("10.0.0.5:1005");
        let fresh_addr = fresh_peer.socket_addr().unwrap();
        let mut fresh_calls = 0;

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |got_id, _got_visited| {
                fresh_calls += 1;
                assert_eq!(got_id, &contract_id(), "passes through instance_id");
                vec![fresh_peer.clone()]
            },
        );

        assert_eq!(
            fresh_calls, 1,
            "fresh_candidates must be called exactly once"
        );
        let (_, picked_addr) = result.expect("fresh round should find a peer");
        assert_eq!(picked_addr, fresh_addr);
        assert_eq!(retries, 1, "retries incremented on fresh round");
        assert_eq!(
            attempts_at_hop, 1,
            "attempts_at_hop reset to 1 on fresh round"
        );
    }

    #[test]
    fn advance_fresh_round_after_max_breadth_hit() {
        // Setup: attempts_at_hop at MAX_BREADTH (the breadth guard
        // rejects further breadth retries even with alternatives
        // available). The impl must immediately fall through to the
        // fresh_candidates branch.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        // Alternatives are present, but breadth is already exhausted.
        let unused_alt = peer_at("10.0.0.1:1001");
        let mut alternatives = vec![unused_alt.clone()];
        let mut retries = 0usize;
        let mut attempts_at_hop = MAX_BREADTH;

        let fresh_peer = peer_at("10.0.0.5:1005");
        let fresh_addr = fresh_peer.socket_addr().unwrap();

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |_, _| vec![fresh_peer.clone()],
        );

        let (_, picked_addr) = result.expect("fresh round should run");
        assert_eq!(picked_addr, fresh_addr);
        // The unused alt must still be in `alternatives` OR have been
        // replaced by the remainder of `fresh` — check that we did NOT
        // consume it via the breadth branch.
        assert_eq!(retries, 1, "went through fresh round, not breadth");
        assert_eq!(attempts_at_hop, 1, "attempts_at_hop reset by fresh round");
    }

    #[test]
    fn advance_exhausted_after_max_retries() {
        // Setup: retries at MAX_RETRIES, no alternatives. Both guards
        // reject; helper must return None.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        let mut alternatives: Vec<PeerKeyLocation> = Vec::new();
        let mut retries = MAX_RETRIES;
        let mut attempts_at_hop = 1usize;

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |_, _| panic!("fresh_candidates must not be called when retries == MAX"),
        );

        assert!(result.is_none(), "exhausted case returns None");
        assert_eq!(retries, MAX_RETRIES, "retries unchanged when exhausted");
    }

    #[test]
    fn advance_exhausted_when_fresh_round_returns_empty() {
        // Setup: below MAX_RETRIES, alternatives empty. fresh_candidates
        // returns empty Vec (e.g., the ring has no candidates left after
        // accounting for visited filter). Helper must return None AND
        // have incremented retries.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        let mut alternatives: Vec<PeerKeyLocation> = Vec::new();
        let mut retries = 0usize;
        let mut attempts_at_hop = 1usize;

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |_, _| Vec::new(),
        );

        assert!(result.is_none());
        assert_eq!(
            retries, 1,
            "retries incremented even though fresh round was empty \
             — the round was 'attempted', it just found nothing"
        );
    }

    #[test]
    fn advance_fresh_round_leftover_becomes_new_alternatives() {
        // Setup: fresh_candidates returns 3 peers; helper picks the
        // first, and the remaining 2 MUST be written back to
        // `alternatives` so subsequent breadth retries can use them.
        let id = contract_id();
        let tx = fresh_tx();
        let mut visited = VisitedPeers::new(&tx);
        let mut tried_peers: HashSet<std::net::SocketAddr> = HashSet::new();
        let mut alternatives: Vec<PeerKeyLocation> = Vec::new();
        let mut retries = 0usize;
        let mut attempts_at_hop = 1usize;

        let p1 = peer_at("10.0.0.1:1001");
        let p2 = peer_at("10.0.0.2:1002");
        let p3 = peer_at("10.0.0.3:1003");
        let p1_addr = p1.socket_addr().unwrap();
        let p2_addr = p2.socket_addr().unwrap();
        let p3_addr = p3.socket_addr().unwrap();

        let result = advance_to_next_peer_impl(
            &id,
            &mut visited,
            &mut tried_peers,
            &mut alternatives,
            &mut retries,
            &mut attempts_at_hop,
            |_, _| vec![p1.clone(), p2.clone(), p3.clone()],
        );

        let (_, picked) = result.expect("fresh round returns first candidate");
        assert_eq!(picked, p1_addr);
        assert_eq!(
            alternatives.len(),
            2,
            "rest of fresh becomes new alternatives"
        );
        let alt_addrs: Vec<_> = alternatives
            .iter()
            .filter_map(|p| p.socket_addr())
            .collect();
        assert!(alt_addrs.contains(&p2_addr));
        assert!(alt_addrs.contains(&p3_addr));
    }

    // ── Relay SUBSCRIBE driver structural pin tests. Anchor on
    // the `start_relay_subscribe` entry-point fn so module-level
    // docs referencing variant names don't contaminate the scan.

    fn relay_section(src: &str) -> &str {
        let start = src
            .find("pub(crate) async fn start_relay_subscribe(")
            .expect("start_relay_subscribe not found");
        let end = src
            .find("\n#[cfg(test)]")
            .expect("test module marker not found");
        &src[start..end]
    }

    /// Pin: dispatch entry must insert into `active_relay_subscribe_txs`
    /// BEFORE spawning. Same dedup-gate-ordering invariant as GET/PUT/
    /// UPDATE — without this, duplicate inbound `SubscribeMsg::Request`
    /// for an in-flight tx would spawn redundant drivers.
    #[test]
    fn start_relay_subscribe_checks_dedup_gate() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_section(src);
        let window_start = relay
            .find("pub(crate) async fn start_relay_subscribe(")
            .expect("entry-point not found");
        let spawn_pos = relay[window_start..]
            .find("GlobalExecutor::spawn(run_relay_subscribe(")
            .expect("spawn site not found")
            + window_start;
        let insert_pos = relay[window_start..]
            .find("active_relay_subscribe_txs.insert(incoming_tx)")
            .expect("dedup insert site not found")
            + window_start;
        assert!(
            insert_pos < spawn_pos,
            "active_relay_subscribe_txs.insert MUST happen before GlobalExecutor::spawn"
        );
    }

    /// Pin: dedup rejection must emit `SubscribeMsgResult::NotFound`
    /// back to the rejected upstream. Silently dropping the duplicate
    /// request stalls the upstream's `send_to_and_await` for the full
    /// `OPERATION_TTL` (60 s), wasting its retry budget.
    #[test]
    fn dedup_rejection_emits_not_found_reply() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_section(src);
        let after_insert = relay
            .split("active_relay_subscribe_txs.insert(incoming_tx)")
            .nth(1)
            .expect("dedup insert site not found");
        // Look at the body between the insert and the early return.
        let window_end = after_insert
            .find("return Ok(())")
            .expect("early return after dedup-reject not found");
        let window = &after_insert[..window_end];
        assert!(
            window.contains("SubscribeMsgResult::NotFound"),
            "dedup-reject path must emit SubscribeMsgResult::NotFound to \
             the rejected upstream so its send_to_and_await returns fast"
        );
        assert!(
            window.contains("send_fire_and_forget"),
            "dedup-reject NotFound must be sent via send_fire_and_forget \
             (not send_to_and_await — upstream's own waiter owns its slot)"
        );
    }

    /// Pin: dedup rejection must bump `RELAY_SUBSCRIBE_DEDUP_REJECTS`.
    #[test]
    fn dedup_rejection_increments_counter() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_section(src);
        let after_insert = relay
            .split("active_relay_subscribe_txs.insert(incoming_tx)")
            .nth(1)
            .expect("dedup insert site not found");
        let window = &after_insert[..500.min(after_insert.len())];
        assert!(
            window.contains("RELAY_SUBSCRIBE_DEDUP_REJECTS.fetch_add"),
            "dedup gate must increment RELAY_SUBSCRIBE_DEDUP_REJECTS on rejection"
        );
    }

    /// Pin: RAII guard must clear `active_relay_subscribe_txs` + bump
    /// completion counters on drop.
    #[test]
    fn raii_guard_clears_dedup_set_on_drop() {
        let src = include_str!("op_ctx_task.rs");
        let drop_start = src
            .find("impl Drop for RelaySubscribeInflightGuard")
            .expect("RelaySubscribeInflightGuard Drop impl not found");
        let drop_body = &src[drop_start..drop_start + 600];
        assert!(
            drop_body.contains("active_relay_subscribe_txs"),
            "RelaySubscribeInflightGuard::drop must remove from active_relay_subscribe_txs"
        );
        assert!(
            drop_body.contains("RELAY_SUBSCRIBE_INFLIGHT.fetch_sub"),
            "RelaySubscribeInflightGuard::drop must decrement RELAY_SUBSCRIBE_INFLIGHT"
        );
        assert!(
            drop_body.contains("RELAY_SUBSCRIBE_COMPLETED_TOTAL.fetch_add"),
            "RelaySubscribeInflightGuard::drop must increment RELAY_SUBSCRIBE_COMPLETED_TOTAL"
        );
    }

    /// Pin: driver forwards downstream via `send_to_and_await` — SUBSCRIBE
    /// relay IS req/response. Fire-and-forget here would lose the reply.
    #[test]
    fn drive_relay_subscribe_forwards_via_send_to_and_await() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        assert!(
            driver_src.contains("ctx.send_to_and_await("),
            "drive_relay_subscribe must forward downstream via send_to_and_await"
        );
    }

    /// Piece C (invariant 5): after the SUBSCRIBE relay's single greedy
    /// routing forward returns NotFound, it must consult neighbor host
    /// advertisements and try an off-path advertised host BEFORE bubbling the
    /// dead-end upstream. The consult must fire AFTER a forward (not in the
    /// no-candidates branch, where it would be a no-op — every connection is
    /// already visited there), and must record the outcome.
    #[test]
    fn relay_subscribe_terminus_consults_advertised_hosts() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        // Clip the driver + the extracted forward helper (both precede
        // `relay_subscribe_send_response`).
        let region_end = src[driver_start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .expect("driver body end not found")
            + driver_start;
        let region = &src[driver_start..region_end];
        let forward_pos = region
            .find("relay_subscribe_forward_once(")
            .expect("drive_relay_subscribe must forward via relay_subscribe_forward_once");
        let consult_pos = region.find("consult_advertised_hosts").expect(
            "drive_relay_subscribe must consult advertised hosts (hosting redesign \
             piece C, invariant 5)",
        );
        assert!(
            forward_pos < consult_pos,
            "the consult must fire AFTER the greedy routing forward (as a NotFound \
             fallback), not in the no-candidates branch where it would be a no-op"
        );
        assert!(
            region.contains("SubscribeForwardOutcome::NotFound"),
            "the consult must be gated on the forward returning NotFound"
        );
        assert!(
            region.contains("record_terminal_consult_outcome"),
            "drive_relay_subscribe must record the terminal consult outcome"
        );
    }

    /// Piece C P2 (Codex): the consult reuses `incoming_tx`, so it must run
    /// ONLY after a CLEAN downstream NotFound — never after a forward that got
    /// no reply (timeout / send-failure), whose late reply could satisfy the
    /// consult waiter. Pin that timeout/send-failure map to a distinct
    /// `Failed` outcome that bubbles NotFound without consulting.
    #[test]
    fn relay_subscribe_consult_skipped_after_failed_forward() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let end = src[start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .expect("region end not found")
            + start;
        let region = &src[start..end];
        // The forward helper distinguishes a no-reply Failed outcome.
        assert!(
            region.contains("SubscribeForwardOutcome::Failed"),
            "relay_subscribe_forward_once must return a distinct Failed outcome for \
             timeout / send-failure so the consult is not reached on the reused tx"
        );
        // The top-level Failed arm bubbles NotFound WITHOUT calling the consult.
        let outer_failed = region
            .find("SubscribeForwardOutcome::Failed { hop_count } => {")
            .expect("driver must handle the top-level Failed outcome explicitly");
        let consult_pos = region
            .find("consult_advertised_hosts")
            .expect("driver must consult on the clean-NotFound path");
        assert!(
            outer_failed > consult_pos,
            "the top-level Failed arm must come after (be separate from) the \
             NotFound consult arm — Failed must not consult"
        );
    }

    /// Pin: relay forward must reuse `incoming_tx`. Minting a fresh tx
    /// at each hop was the phase-5 GET 3^HTL amplifier.
    #[test]
    fn drive_relay_subscribe_reuses_incoming_tx_on_forward() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        let forward_pos = driver_src
            .find("SubscribeMsg::Request {")
            .expect("forward SubscribeMsg::Request not found in driver");
        let forward_window = &driver_src[forward_pos..forward_pos + 400];
        assert!(
            forward_window.contains("id: incoming_tx"),
            "relay forward must reuse incoming_tx"
        );
        assert!(
            !forward_window.contains("Transaction::new::<SubscribeMsg>()"),
            "relay forward must NOT mint a fresh Transaction"
        );
    }

    /// Pin: relay upstream reply MUST use `send_fire_and_forget`.
    /// Upstream's own `send_to_and_await` owns the reply slot.
    #[test]
    fn relay_subscribe_send_response_is_fire_and_forget() {
        let src = include_str!("op_ctx_task.rs");
        let fn_start = src
            .find("async fn relay_subscribe_send_response(")
            .expect("relay_subscribe_send_response not found");
        let fn_end = src[fn_start..]
            .find("\n}\n")
            .expect("function body end not found")
            + fn_start;
        let fn_src = &src[fn_start..fn_end];
        assert!(
            fn_src.contains("send_fire_and_forget"),
            "relay_subscribe_send_response must use send_fire_and_forget for the upstream response"
        );
    }

    /// Pin: relay driver MUST NOT emit `ForwardingAck`. The ack would
    /// share `incoming_tx` with the reply and satisfy upstream's
    /// capacity-1 `pending_op_results` waiter before the real Response.
    #[test]
    fn relay_subscribe_does_not_emit_forwarding_ack() {
        let src = include_str!("op_ctx_task.rs");
        let relay = relay_section(src);
        assert!(
            !relay.contains("SubscribeMsg::ForwardingAck {"),
            "relay SUBSCRIBE driver must NOT construct a ForwardingAck — \
             sharing incoming_tx with the reply collides with upstream's waiter"
        );
    }

    /// Pin (REWRITTEN for step 10 §1b, register-after-state): the relay driver
    /// MUST reach host-formation via `finalize_host_subscribe` on BOTH the
    /// local-hit and downstream-Subscribed paths. `finalize_host_subscribe`
    /// fetches state BEFORE registering the requester as a downstream subscriber,
    /// so a stateless relay never creates a phantom (`contract_in_use &&
    /// !contract_state_present`). The driver must NOT call the bare
    /// `register_downstream_subscriber(` directly — that registered demand before
    /// any state was held, the dominant #4404/#4612 phantom generator. Missing
    /// the registration entirely would break UPDATE propagation to the original
    /// requester.
    #[test]
    fn relay_subscribe_becomes_host_via_finalize_on_both_paths() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        // Strip line comments so doc strings that mention the bare call-site as a
        // negative constraint do not trip the substring scan.
        let stripped: String = driver_src
            .lines()
            .map(|line| match line.find("//") {
                Some(idx) => &line[..idx],
                None => line,
            })
            .collect::<Vec<_>>()
            .join("\n");
        let hits = stripped.matches("finalize_host_subscribe").count();
        assert!(
            hits >= 2,
            "driver must reach host-formation via finalize_host_subscribe on BOTH \
             local-hit and downstream-Subscribed paths (found {hits})"
        );
        assert!(
            !stripped.contains("register_downstream_subscriber_if_hosted(")
                && !stripped.contains("add_downstream_subscriber("),
            "relay driver must NOT register a downstream subscriber itself \
             (register-before-fetch = phantom); host-formation must go through \
             finalize_host_subscribe (fetch-then-register, step 10 §1b)"
        );
    }

    /// Pin (REWRITTEN for step 10 §1b): the relay driver becomes a real
    /// subscribed host, but ONLY through `finalize_host_subscribe`, which fetches
    /// state FIRST. So the driver body must NOT install a lease, clear the
    /// pending request, or announce hosting DIRECTLY (bare `ring.subscribe(` /
    /// `complete_subscription_request(` / `announce_contract_hosted(`) — those
    /// must be reached via the fetch-gated `finalize_host_subscribe` helper so
    /// they can never run before state is held. This replaces the pre-step-10
    /// "a relay is not itself a subscriber" guard, whose intent is superseded by
    /// piece D (chain hops are real hosts); the register-after-state ordering
    /// inside the helper is pinned separately by
    /// `finalize_host_subscribe_fetches_before_register` in subscribe.rs.
    #[test]
    fn relay_subscribe_host_formation_is_fetch_gated_via_finalize() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let driver_end = src[driver_start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .expect("driver body end not found")
            + driver_start;
        let driver_src = &src[driver_start..driver_end];
        // Strip line comments so doc strings that mention these call-sites
        // as negative constraints do not trip the substring scan.
        let stripped: String = driver_src
            .lines()
            .map(|line| match line.find("//") {
                Some(idx) => &line[..idx],
                None => line,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !stripped.contains("ring.subscribe("),
            "relay driver must NOT call ring.subscribe directly — go through \
             finalize_host_subscribe (fetch-then-host)"
        );
        assert!(
            !stripped.contains("complete_subscription_request"),
            "relay driver must NOT call complete_subscription_request directly — \
             go through finalize_host_subscribe"
        );
        assert!(
            !stripped.contains("announce_contract_hosted"),
            "relay driver must NOT call announce_contract_hosted directly — go \
             through finalize_host_subscribe (announce is state-gated there)"
        );
    }

    /// Pin (review Fix 4): on the FORWARDED relay path
    /// (`relay_subscribe_forward_once`), the `finalize_host_subscribe` call must
    /// pass the responding downstream (`next_hop`) as the directed body-fetch
    /// holder, NOT a greedy `None`. The downstream just answered `Subscribed`, so
    /// it holds the body; a greedy fetch toward the key could dead-end at a
    /// closer non-hosting peer, leaving this hop registering nothing yet still
    /// bubbling `Subscribed` upstream — a chain hole that drops updates.
    #[test]
    fn relay_subscribe_forwarded_finalize_passes_directed_holder() {
        let src = include_str!("op_ctx_task.rs");
        // Fix A moved the forwarded-path finalize OUT of relay_subscribe_forward_once
        // and INTO drive_relay_subscribe, AFTER the upstream send. It runs on the
        // `finalize_info = Some((key, responder))` captured from the outcome, and
        // passes that `responder` as the directed fetch holder.
        let start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let end = src[start..]
            .find("\nasync fn relay_subscribe_forward_once(")
            .map(|off| start + off)
            .expect("relay_subscribe_forward_once anchor must follow drive_relay_subscribe");
        let body = &src[start..end];
        // The forwarded finalize (guarded by `if let Some((key, responder))`) must
        // pass `Some(responder)` as the directed holder, NOT a greedy `None`.
        assert!(
            body.contains("Some(responder)"),
            "the forwarded finalize_host_subscribe (post-send, in drive_relay_subscribe) must \
             pass Some(responder) — the peer that just answered Subscribed — as the directed \
             fetch holder (review Fix 4), not a greedy None"
        );
        // The responder is carried out of the forward via the Subscribed outcome.
        let fwd_start = src
            .find("async fn relay_subscribe_forward_once(")
            .expect("relay_subscribe_forward_once not found");
        let fwd_end = src[fwd_start..]
            .find("\nasync fn relay_subscribe_send_response(")
            .map(|off| fwd_start + off)
            .expect("relay_subscribe_send_response anchor must follow forward_once");
        let fwd = &src[fwd_start..fwd_end];
        assert!(
            fwd.contains("responder: next_hop"),
            "relay_subscribe_forward_once must carry the responding `next_hop` out in the \
             Subscribed outcome so the deferred finalize can direct its fetch through it"
        );
    }

    /// The recovery runs only on an EMPTY search (#5846): every peer this relay
    /// asked answered NotFound. Any unanswered forward (greedy or consult)
    /// means a host may still exist, so no recovery.
    #[test]
    fn search_is_exhausted_only_when_every_asked_peer_answered_not_found() {
        use ForwardKind::{Failed, NotFound, Subscribed};
        let cases = [
            ((NotFound, None), true),
            ((NotFound, Some(NotFound)), true),
            ((NotFound, Some(Failed)), false),
            ((NotFound, Some(Subscribed)), false),
            ((Failed, None), false),
            ((Subscribed, None), false),
        ];
        for ((greedy, consult), expected) in cases {
            assert_eq!(
                search_exhausted(greedy, consult),
                expected,
                "greedy={greedy:?} consult={consult:?}"
            );
        }
    }

    /// Pin (#5846, stranded-holder recovery): `drive_relay_subscribe` tries the
    /// recovery only where the search beyond it came back EMPTY: at the
    /// no-candidate terminus, and after the forward when `search_exhausted`
    /// (every peer asked answered a clean NotFound). A timeout is not an empty
    /// search, since a host may still exist, so recovering there could split
    /// the contract into two meshes. And the recovered host answers
    /// `Subscribed` only after host formation succeeded, with NO directed
    /// holder: the requester is its downstream, not an upstream to fetch from.
    #[test]
    fn stranded_recovery_runs_only_on_an_empty_search_and_answers_after_finalizing() {
        let src = include_str!("op_ctx_task.rs");
        let body_of = |sig: &str| {
            let start = src.find(sig).unwrap_or_else(|| panic!("{sig} not found"));
            let end = start + src[start..].find("\n}\n").expect("fn end");
            &src[start..end]
        };
        let relay = body_of("async fn drive_relay_subscribe(");
        let calls: Vec<usize> = relay
            .match_indices("recover_from_stranded_requester(op_manager")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            calls.len(),
            2,
            "recovery must be tried at exactly the two empty-search sites"
        );
        let no_candidates = relay
            .find("if candidates.is_empty() {")
            .expect("no-candidate terminus");
        assert!(
            calls[0] > no_candidates,
            "first recovery belongs to the no-candidate terminus"
        );
        let gate = relay
            .match_indices("if empty_search")
            .map(|(i, _)| i)
            .find(|i| {
                let line_start = relay[..*i].rfind('\n').map_or(0, |n| n + 1);
                relay[line_start..*i].trim().is_empty()
            })
            .expect("the post-forward recovery must be gated on `if empty_search`");
        let open = gate + relay[gate..].find('{').expect("block");
        assert!(
            relay[gate..open].contains("!originator_loopback"),
            "the post-forward recovery must also require `!originator_loopback`"
        );
        let mut depth = 0usize;
        let mut close = open;
        for (i, c) in relay[open..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        close = open + i;
                        break;
                    }
                }
                _ => {}
            }
        }
        assert!(
            calls[1] > gate && calls[1] < close,
            "the post-forward recovery must sit inside the `if empty_search` gate"
        );
        assert!(
            relay.contains(
                "let (result, bubble_hop_count, consult_outcome, finalize_info, empty_search)"
            ),
            "empty_search must be the value the outcome match computes"
        );
        // Each arm passes its own outcome to `search_exhausted`, in match
        // order: greedy Subscribed; consult Subscribed / NotFound / Failed (all
        // after a greedy NotFound); no consult target; greedy Failed.
        let kinds: Vec<&str> = relay
            .match_indices("search_exhausted(ForwardKind::")
            .map(|(i, m)| {
                let rest = &relay[i + m.len()..];
                &rest[..rest.find(')').expect("call closes")]
            })
            .collect();
        assert_eq!(
            kinds,
            vec![
                "Subscribed, None",
                "NotFound, Some(consult_kind",
                "NotFound, Some(consult_kind",
                "NotFound, Some(consult_kind",
                "NotFound, None",
                "Failed, None",
            ],
            "every arm of the outcome match must take its empty-search value from \
             `search_exhausted` with its own outcome"
        );

        let host = body_of("async fn host_recovered_contract(");
        let finalize = host
            .find("finalize_host_subscribe(")
            .expect("becomes a host");
        let not_hosted = host
            .find("if !hosted")
            .expect("must branch on the host-formation result");
        let subscribed = host
            .find("SubscribeMsgResult::Subscribed")
            .expect("answers Subscribed");
        assert!(
            finalize < not_hosted && not_hosted < subscribed,
            "answer Subscribed only AFTER host formation succeeded"
        );
        assert!(
            host[not_hosted..subscribed].contains("SubscribeMsgResult::NotFound"),
            "a recovery that registered nothing must answer NotFound, not Subscribed"
        );
        let args = &host[finalize..];
        let args = &args[..args.find(".await").expect("awaited")];
        assert!(
            args.contains("Some(upstream_addr),\n        None,"),
            "finalize_host_subscribe must get NO directed holder on the recovery path: \
             {args}"
        );
        assert!(
            host.lines()
                .any(|l| l.trim() == "op_manager.spawn_stranded_recovery_reroot(key);"),
            "the new host must re-root toward the key (§5d(b): the process recurses), \
             as a statement, not in a comment"
        );
        let finalize_at = host
            .find("finalize_host_subscribe(")
            .expect("becomes a host");
        let reroot_at = host
            .find("op_manager.spawn_stranded_recovery_reroot(key);")
            .expect("re-roots");
        assert!(
            finalize_at < reroot_at,
            "re-root only after host formation: before it the holder is not yet our \
             downstream, so the reconcile gate sees no demand and skips the re-root"
        );
        let recover = body_of("async fn recover_from_stranded_requester(");
        let squashed: String = recover.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            squashed.contains(
                "FETCH_DEADLINE,move|found|{if!found{failure_limiter.record_failed_fetch(upstream_addr,instance_id);}},fetch_slot,)"
            ),
            "the fetch slot must be moved into the fetch task, so it lives exactly as \
             long as the fetch, and a failed fetch must record its backoff from \
             inside the task, before the slot is released"
        );
        assert!(
            recover.contains("send_standalone_event(\n        \"stranded_recovery\""),
            "each admitted recovery must emit the `stranded_recovery` telemetry event, \
             the fleet's only view of this mechanism"
        );
    }

    /// Pin (review Fix A / operations.md "Forward Upstream Before Contract-Handling
    /// Work on Relay Paths"): both SUBSCRIBE relay arms (local-hit and forwarded)
    /// must send the `Subscribed` ACK upstream BEFORE calling
    /// `finalize_host_subscribe`. `finalize_host_subscribe`'s body fetch can take
    /// up to `CONTRACT_WAIT_TIMEOUT_MS`; running it before the upstream forward
    /// would stall the ACK and stack ~20s across a 10-hop chain. Analogous to
    /// GET's `relay_driver_forwards_upstream_before_caching_on_found_response`.
    #[test]
    fn relay_subscribe_forwards_response_before_finalize_host_subscribe() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_subscribe(")
            .expect("drive_relay_subscribe not found");
        let end = src[start..]
            .find("\nasync fn relay_subscribe_forward_once(")
            .map(|off| start + off)
            .expect("relay_subscribe_forward_once anchor must follow drive_relay_subscribe");
        let body = &src[start..end];
        // Local hit: the node holds state and code, so host formation is local
        // and runs BEFORE the reply (the requester is never told `Subscribed`
        // by a node that registered nothing); the network-bound announce runs
        // AFTER the reply (forward-before-handler-work).
        let local = body
            .find("finalize_host_subscribe_local(")
            .expect("the local-hit arm must form the host locally");
        let reply = body[local..]
            .find("SubscribeMsgResult::Subscribed { key }")
            .map(|o| local + o)
            .expect("the local-hit arm must answer Subscribed");
        let announce = body[local..]
            .find("announce_local_host(")
            .map(|o| local + o)
            .expect("the local-hit arm must announce");
        assert!(
            local < reply && reply < announce,
            "local hit: finalize_host_subscribe_local, then the Subscribed reply, then the announce"
        );
        assert!(
            body[local..reply].contains("Ok(pending) =>"),
            "the local-hit reply must be gated on a successful host formation"
        );
        // #6841: a host that answers from its local copy has just gained a
        // downstream; if it is stranded it must re-root toward the key now, not
        // at its lease renewal ~6 min later. The call sits in the success arm,
        // after the announce, as a statement.
        let arm_end = body[announce..]
            .find("Err(cause @ super::UnadmittedCause::LaneOverload)")
            .map(|o| announce + o)
            .expect("the local-hit failure arms follow the success arm");
        assert!(
            body[announce..arm_end]
                .lines()
                .any(|l| l.trim() == "op_manager.spawn_local_hit_reroot(key, upstream_addr);"),
            "the local-hit success arm must link a stranded host after the announce (#6841)"
        );
        assert!(
            body[announce..arm_end].contains("if !originator_loopback && send_result.is_ok() {"),
            "the local-hit link must skip a loopback (our own client) and a failed reply"
        );
        // Forwarded: the downstream already answered, so `Subscribed` goes
        // upstream FIRST and the (possibly network-bound) fetch follows.
        let forwarded = body
            .find("super::finalize_host_subscribe(")
            .expect("the forwarded arm must finalize");
        assert!(
            body[..forwarded]
                .rfind("relay_subscribe_send_response(")
                .is_some_and(|i| i > announce),
            "the forwarded arm must send the Subscribed ACK before finalize_host_subscribe (Fix A)"
        );
    }

    // ── classify_renewal_result tests ────────────────────────────────────
    //
    // The renewal classifier is the load-bearing decision point for
    // backoff bookkeeping. Misclassification of a transient channel error
    // as `Failed` would penalise the contract on backoff and reopen the
    // #3763 storm regression vector. These tests pin the mapping so a
    // future `OpError` variant can't silently land in the wrong bucket.

    #[test]
    fn classify_renewal_result_publish_ok_is_success() {
        use freenet_stdlib::client_api::{ContractResponse, HostResponse};
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([1u8; 32]),
            CodeHash::new([2u8; 32]),
        );
        let result = Ok(DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
            ContractResponse::SubscribeResponse {
                key,
                subscribed: true,
            },
        ))));
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::Success
        ));
    }

    #[test]
    fn classify_renewal_result_skip_already_delivered_is_success() {
        let result = Ok(DriverOutcome::SkipAlreadyDelivered);
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::Success
        ));
    }

    #[test]
    fn classify_renewal_result_publish_err_is_failed() {
        let host_err: freenet_stdlib::client_api::ClientError =
            freenet_stdlib::client_api::ErrorKind::OperationError {
                cause: "downstream peer rejected".into(),
            }
            .into();
        let result = Ok(DriverOutcome::Publish(Err(host_err)));
        match classify_renewal_result(result) {
            RenewalOutcome::Failed { reason } => {
                assert!(
                    reason.contains("downstream peer rejected"),
                    "reason should include the host-error cause; got: {reason}"
                );
            }
            RenewalOutcome::Success | RenewalOutcome::ChannelCongestion => {
                panic!("expected Failed, got non-Failed variant")
            }
        }
    }

    #[test]
    fn classify_renewal_result_notification_error_is_channel_congestion() {
        let result = Ok(DriverOutcome::InfrastructureError(
            OpError::NotificationError,
        ));
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::ChannelCongestion
        ));
    }

    #[test]
    fn classify_renewal_result_notification_channel_error_is_channel_congestion() {
        let result = Ok(DriverOutcome::InfrastructureError(
            OpError::NotificationChannelError("channel full".into()),
        ));
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::ChannelCongestion
        ));
    }

    #[test]
    fn classify_renewal_result_outer_err_notification_is_channel_congestion() {
        // `drive_client_subscribe_inner` propagates `OpError` via `?` from
        // `prepare_initial_request` / `complete_local_subscription`. A
        // NotificationError surfaced through the outer Err path must also
        // bucket into ChannelCongestion (not Failed) — otherwise renewals
        // racing the ring-update channel get an unwarranted backoff.
        let result: Result<DriverOutcome, OpError> = Err(OpError::NotificationError);
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::ChannelCongestion
        ));
    }

    #[test]
    fn classify_renewal_result_unexpected_op_state_is_failed() {
        // Any OpError that is NOT a notification-channel error maps to
        // Failed. Picking UnexpectedOpState as a representative.
        let result: Result<DriverOutcome, OpError> = Err(OpError::UnexpectedOpState);
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::Failed { .. }
        ));
    }

    #[test]
    fn classify_renewal_result_ring_error_no_hosting_peers_is_failed() {
        // Mirrors the "no remote peers available" exhaustion path in
        // `drive_client_subscribe_inner`. Must apply backoff (Failed),
        // not the no-penalty congestion bucket.
        let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([7u8; 32]);
        let result: Result<DriverOutcome, OpError> =
            Err(OpError::RingError(RingError::NoHostingPeers(instance_id)));
        assert!(matches!(
            classify_renewal_result(result),
            RenewalOutcome::Failed { .. }
        ));
    }

    /// #4440 proposal 1 — root-satisfied short-circuit pin.
    ///
    /// `run_renewal_subscribe` MUST check whether this node is the body-holding
    /// subscription root for the contract and, if so, take the root-satisfied
    /// path — return `RenewalOutcome::Success` WITHOUT calling
    /// `drive_client_subscribe_inner` (no wire `Subscribe::Request`). A future
    /// refactor that drops this check or moves it after the wire send would
    /// silently reintroduce the renewal storm; this source-scrape pin fails the
    /// build if that happens. (Behavioural coverage is the simulation test
    /// `test_subscription_root_renewal_does_not_storm`; an equivalent unit test
    /// would need a fully-built multi-peer Ring, hence the source pin — same
    /// approach as `migration_counter_sites_present`.)
    #[test]
    fn run_renewal_subscribe_short_circuits_body_holding_root() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn run_renewal_subscribe(")
            .expect("run_renewal_subscribe must exist");
        let drive_at = src[entry..]
            .find("drive_client_subscribe_inner(")
            .expect("run_renewal_subscribe must still drive the wire renewal in the non-root case");
        let before_drive = &src[entry..entry + drive_at];

        let predicate_at = before_drive
            .find("body_holding_subscription_root_key(&instance_id)")
            .expect(
                "run_renewal_subscribe must check body_holding_subscription_root_key \
                 BEFORE driving a wire renewal (the storm short-circuit)",
            );
        assert!(
            before_drive[predicate_at..].contains("return RenewalOutcome::Success;"),
            "the body-holding-root branch must return RenewalOutcome::Success (root-satisfied \
             path) WITHOUT falling through to the wire renewal driver"
        );
        assert!(
            before_drive[predicate_at..].contains("record_renewal_terminus_satisfied()"),
            "the root-satisfied path must record the renewal_terminus_satisfied counter"
        );
        let branch = &before_drive[predicate_at..];
        assert!(
            branch.contains("op_manager.ring.subscribe(key)"),
            "the root-satisfied path must be able to refresh the LOCAL lease so an in-use \
             root is not re-selected for renewal every maintenance cycle: a lapsed lease \
             plus a client subscription / recent local access re-selects the root on every \
             30s cycle and can starve real wire renewals"
        );
        assert!(
            branch.contains("contract_in_use(&key)"),
            "the local lease refresh MUST be gated on contract_in_use — an unconditional \
             refresh of an is_subscribed-only lease is an unbounded retention exemption \
             (contracts_needing_renewal section 1 renews a soon-to-expire lease only while \
             contract_in_use, so an unconditional local refresh would keep a no-interest \
             root's lease alive behind that gate), violating the contract_in_use rustdoc + \
             AGENTS.md time-bounded-exemption rule"
        );
        // The short-circuit must NOT reuse complete_local_subscription (different
        // semantics — it emits LocalSubscribeComplete and was the wrong vehicle
        // in an earlier draft). The dedicated path returns Success directly.
        let branch = &before_drive[predicate_at..];
        assert!(
            !branch.contains("complete_local_subscription"),
            "the root-satisfied path must be dedicated, not reuse complete_local_subscription"
        );
    }

    // ── classify_executor_subscribe_result tests ─────────────────────
    //
    // Executor auto-subscribe delivers Result<(), OpError> directly.
    // These pin the mapping so a future `OpError` / `DriverOutcome`
    // shape change can't silently shift the executor's success
    // criterion.

    #[test]
    fn classify_executor_subscribe_publish_ok_is_ok() {
        use freenet_stdlib::client_api::{ContractResponse, HostResponse};
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([8u8; 32]),
            CodeHash::new([9u8; 32]),
        );
        let result = Ok(DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
            ContractResponse::SubscribeResponse {
                key,
                subscribed: true,
            },
        ))));
        assert!(classify_executor_subscribe_result(result).is_ok());
    }

    #[test]
    fn classify_executor_subscribe_skip_already_delivered_is_ok() {
        let result = Ok(DriverOutcome::SkipAlreadyDelivered);
        assert!(classify_executor_subscribe_result(result).is_ok());
    }

    #[test]
    fn classify_executor_subscribe_publish_err_is_network_exhausted() {
        let host_err: freenet_stdlib::client_api::ClientError =
            freenet_stdlib::client_api::ErrorKind::OperationError {
                cause: "downstream peer rejected".into(),
            }
            .into();
        let result = Ok(DriverOutcome::Publish(Err(host_err)));
        match classify_executor_subscribe_result(result) {
            Err(ExecutorSubscribeError::NetworkExhausted(reason)) => {
                assert!(
                    reason.contains("downstream peer rejected"),
                    "reason should include host-error cause; got: {reason}"
                );
            }
            Ok(_) | Err(ExecutorSubscribeError::Infra(_)) => {
                panic!("expected NetworkExhausted variant")
            }
        }
    }

    #[test]
    fn classify_executor_subscribe_infrastructure_error_is_infra() {
        let result = Ok(DriverOutcome::InfrastructureError(
            OpError::NotificationError,
        ));
        match classify_executor_subscribe_result(result) {
            Err(ExecutorSubscribeError::Infra(OpError::NotificationError)) => {}
            other => panic!("expected Infra(NotificationError), got {other:?}"),
        }
    }

    #[test]
    fn classify_executor_subscribe_outer_err_propagates_as_infra() {
        let result: Result<DriverOutcome, OpError> = Err(OpError::UnexpectedOpState);
        match classify_executor_subscribe_result(result) {
            Err(ExecutorSubscribeError::Infra(OpError::UnexpectedOpState)) => {}
            other => panic!("expected Infra(UnexpectedOpState), got {other:?}"),
        }
    }

    // ── run_executor_subscribe body pin tests ─────────────────────────
    //
    // Behavioral end-to-end tests of `run_executor_subscribe` would
    // require spinning a full `OpManager` (no shared test fixture
    // exists), which is non-trivial for a unit-test layer. Pin tests
    // below substitute by asserting the load-bearing source-level
    // invariants — most importantly that the `LocallyComplete` arm
    // does NOT call `complete_local_subscription` (which would emit
    // `NodeEvent::LocalSubscribeComplete` and trip the
    // standalone-parent branch in `p2p_protoc.rs` that publishes a
    // result keyed on `executor_tx` to `result_router_tx` with no
    // client waiter).

    #[test]
    fn run_executor_subscribe_locally_complete_skips_local_subscribe_complete_event() {
        let src = include_str!("op_ctx_task.rs");
        let body = src
            .split("pub(crate) async fn run_executor_subscribe(")
            .nth(1)
            .expect("run_executor_subscribe must exist")
            .split(
                "
}",
            )
            .next()
            .expect("closing brace of run_executor_subscribe");
        // Strip line comments so doc strings that mention the absent
        // helper as a negative constraint do not trip the substring
        // scan.
        let stripped: String = body
            .lines()
            .map(|line| match line.find("//") {
                Some(idx) => &line[..idx],
                None => line,
            })
            .collect::<Vec<_>>()
            .join("\n");
        // Locally-complete branch must NOT delegate to the helper that
        // emits the local-completion event. Compose the needle at
        // runtime so the test itself doesn't trip the scan.
        let helper = ["complete_local_", "subscription"].concat();
        assert!(
            !stripped.contains(&helper),
            "run_executor_subscribe must NOT call the local-completion \
             helper on the LocallyComplete branch — would publish a \
             result for executor_tx that has no client waiter. Handle \
             interest registration + op_manager.completed inline."
        );
        // Locally-complete branch must still register local interest
        // and complete the op (replaces the side effects of
        // complete_local_subscription).
        assert!(
            stripped
                .split_whitespace()
                .collect::<String>()
                .contains("take_subscribe_interest(&op_manager,key,InterestOwner::Delegate,false)"),
            "run_executor_subscribe LocallyComplete arm must register \
             local interest for the delegate (mirrors complete_local_subscription \
             side effect)"
        );
        assert!(
            body.contains("op_manager.completed("),
            "run_executor_subscribe LocallyComplete arm must call \
             op_manager.completed() to drop the under_progress slot"
        );
    }

    #[test]
    fn run_executor_subscribe_no_hosting_peers_maps_to_infra_ring_error() {
        let src = include_str!("op_ctx_task.rs");
        let body = src
            .split("pub(crate) async fn run_executor_subscribe(")
            .nth(1)
            .expect("run_executor_subscribe must exist")
            .split(
                "
}",
            )
            .next()
            .expect("closing brace of run_executor_subscribe");
        // Both PeerNotJoined and NoHostingPeers must wrap as
        // `ExecutorSubscribeError::Infra(...)` so the executor's
        // `subscribe()` sees a structured failure cause rather than
        // an opaque string.
        assert!(
            body.contains("RingError::NoHostingPeers"),
            "run_executor_subscribe must surface NoHostingPeers via \
             RingError::NoHostingPeers"
        );
        assert!(
            body.contains("RingError::PeerNotJoined"),
            "run_executor_subscribe must surface PeerNotJoined via \
             RingError::PeerNotJoined"
        );
        assert!(
            body.contains("ExecutorSubscribeError::Infra"),
            "run_executor_subscribe early-return error branches must \
             wrap as ExecutorSubscribeError::Infra(...)"
        );
    }

    /// Issue #4010: `deliver_outcome` must record the SUBSCRIBE outcome
    /// to the dashboard `op_stats.subscribes` counter (the driver
    /// bypass at `handle_pure_network_message_v1` skips the legacy
    /// `report_result` recording path), and it must NOT record sub-op
    /// SUBSCRIBE attempts (those are background plumbing spawned by
    /// PUT/GET, not user-initiated subscribes).
    ///
    /// Source-level regression pin: `deliver_outcome` must call
    /// `record_op_result(OpType::Subscribe, ...)` and gate the call on
    /// `!client_tx.is_sub_operation()`. Walks brace depth from the
    /// opening `{` so the test does not depend on any nearby section
    /// comments staying named the same.
    #[test]
    fn deliver_outcome_records_subscribe_op_result() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "fn deliver_outcome(");

        assert!(
            body.contains("record_op_result"),
            "deliver_outcome must call record_op_result so the dashboard \
             SUBSCRIBE counter advances on driver terminal replies. \
             Issue #4010."
        );
        assert!(
            body.contains("OpType::Subscribe"),
            "record_op_result inside deliver_outcome must be passed \
             OpType::Subscribe (not Get/Put/Update)."
        );
        assert!(
            body.contains("!client_tx.is_sub_operation()"),
            "deliver_outcome must gate record_op_result on \
             `!client_tx.is_sub_operation()` (note the leading `!`) so \
             sub-op SUBSCRIBE spawned by PUT/GET \
             (`maybe_subscribe_child`, `start_subscription_request`) \
             does not inflate the user-facing dashboard counter. \
             A flipped guard would silently re-introduce the inflation \
             reported by Codex review. Issue #4010."
        );
    }

    /// Issue #4010 negative-path pin: renewal subscribes
    /// (`run_renewal_subscribe`) and executor auto-subscribes
    /// (`run_executor_subscribe`) MUST NOT call `deliver_outcome` or
    /// `record_op_result` directly. They have their own return-value
    /// delivery paths and are background traffic that would inflate the
    /// user-facing dashboard counter (renewals fire every 2 minutes per
    /// active subscription).
    #[test]
    fn renewal_and_executor_subscribe_do_not_record_op_stats() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);

        let renewal_body = extract_fn_body(prod, "pub(crate) async fn run_renewal_subscribe(");
        assert!(
            !renewal_body.contains("deliver_outcome"),
            "run_renewal_subscribe must NOT route through deliver_outcome \
             — that would record renewals against the dashboard SUBSCRIBE \
             counter. Issue #4010."
        );
        assert!(
            !renewal_body.contains("record_op_result"),
            "run_renewal_subscribe must NOT call record_op_result. \
             Issue #4010."
        );

        let executor_body = extract_fn_body(prod, "pub(crate) async fn run_executor_subscribe(");
        assert!(
            !executor_body.contains("deliver_outcome"),
            "run_executor_subscribe must NOT route through deliver_outcome \
             — that would record executor auto-subscribes against the \
             dashboard SUBSCRIBE counter. Issue #4010."
        );
        assert!(
            !executor_body.contains("record_op_result"),
            "run_executor_subscribe must NOT call record_op_result. \
             Issue #4010."
        );
    }

    /// Pure-function unit test: `classify_subscribe_outcome_for_op_stats`
    /// covers every `DriverOutcome` variant. Pins the success/failure
    /// mapping against accidental `success: !success` flips and against
    /// dropping `SkipAlreadyDelivered` from the success arm (which would
    /// silently undercount local-hit subscribes). Issue #4010.
    #[test]
    fn classify_subscribe_outcome_covers_all_variants() {
        use freenet_stdlib::client_api::{ContractResponse, ErrorKind, HostResponse};
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([8u8; 32]),
        );
        let publish_ok = DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
            ContractResponse::SubscribeResponse {
                key,
                subscribed: true,
            },
        )));
        let publish_err = DriverOutcome::Publish(Err(ErrorKind::OperationError {
            cause: "synthetic".into(),
        }
        .into()));
        let skip = DriverOutcome::SkipAlreadyDelivered;
        let infra = DriverOutcome::InfrastructureError(OpError::UnexpectedOpState);

        assert!(classify_subscribe_outcome_for_op_stats(&publish_ok));
        assert!(!classify_subscribe_outcome_for_op_stats(&publish_err));
        assert!(classify_subscribe_outcome_for_op_stats(&skip));
        assert!(!classify_subscribe_outcome_for_op_stats(&infra));
    }

    /// Regression for the peer-dashboard prediction-graph data-collection
    /// regression: the client-initiated SUBSCRIBE driver must emit a
    /// `RouteEvent` carrying `RouteOutcome::Success { time_to_response_start,
    /// payload_size: 0, payload_transfer_time: ZERO }` on the Subscribed
    /// terminal branch. Before this fix the driver emitted NO route event
    /// at all on the originator's success path (the relay branch did, but
    /// the originator did not), so the router's
    /// `response_start_time_estimator` saw zero observations from
    /// client-initiated subscribes — contributing to the
    /// Failure-Probability-only peer-dashboard regression.
    #[test]
    fn drive_client_subscribe_inner_emits_timed_success_on_subscribed() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "async fn drive_client_subscribe_inner(");

        // Send-time capture must precede the round-trip await and MUST
        // use `tokio::time::Instant` — `std::time::Instant` is banned in
        // `crates/core/` by Rule Lint (see .claude/rules/code-style.md)
        // and would not virtualize under `start_paused(true)` in DST
        // simulation tests.
        assert!(
            body.contains("let request_sent_at = tokio::time::Instant::now();"),
            "drive_client_subscribe_inner must capture request_sent_at via \
             tokio::time::Instant::now() before send_to_and_await; without \
             this the Subscribed branch has no time_to_response_start for \
             the router."
        );

        // Subscribed branch must build a timed RouteOutcome::Success with
        // payload_size=0 (matches the legacy `subscribe.rs::outcome()`
        // semantics — SUBSCRIBE has no payload, so transfer_rate_estimator
        // is intentionally not fed).
        let subscribed_pos = body
            .find("ReplyClass::Subscribed { key }")
            .expect("Subscribed arm must exist");
        let after = &body[subscribed_pos..];
        assert!(
            after.contains("RouteOutcome::Success")
                && after.contains("time_to_response_start")
                && after.contains("payload_size: 0")
                && after.contains("payload_transfer_time: std::time::Duration::ZERO"),
            "Subscribed branch must build RouteOutcome::Success with \
             time_to_response_start + payload_size: 0 + payload_transfer_time: ZERO. \
             Emitting nothing leaves the router's response-time estimator \
             with zero observations from client-initiated subscribes."
        );
        assert!(
            after.contains("op_manager.ring.routing_finished("),
            "Subscribed branch must hand the RouteEvent to \
             `routing_finished` so the router actually learns from it."
        );
    }

    /// #3445 regression (source-scrape pin): the client-initiated SUBSCRIBE
    /// driver must emit a `NetEventLog::subscribe_timeout` telemetry event on
    /// the branch where every candidate peer timed out without a terminal
    /// reply. Before the fix this branch returned an `OperationError` with no
    /// telemetry, so a timed-out subscribe left a `subscribe_request` on the
    /// dashboard with no paired outcome (the River container contract showed
    /// 196 requests and 0 outcomes — all silent timeouts).
    ///
    /// This guards against a future migration silently dropping the call, the
    /// telemetry-counter-rot failure mode from
    /// `.claude/rules/bug-prevention-patterns.md`.
    #[test]
    fn drive_client_subscribe_inner_emits_timeout_telemetry_on_exhaustion() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "async fn drive_client_subscribe_inner(");

        // The timeout-exhausted branch is identified by its terminal cause
        // string; the telemetry emission must appear before that return.
        let timeout_return = body
            .find("timed out after {} rounds")
            .expect("timeout-exhausted branch must exist");
        let before_timeout_return = &body[..timeout_return];
        assert!(
            before_timeout_return.contains("NetEventLog::subscribe_timeout("),
            "the subscribe timeout-exhausted branch must emit \
             NetEventLog::subscribe_timeout(..) before returning the \
             OperationError; otherwise a timed-out subscribe is invisible on \
             the telemetry dashboard (#3445)."
        );
        // It must actually be registered into the event pipeline, not built
        // and dropped.
        let emit_pos = before_timeout_return
            .rfind("NetEventLog::subscribe_timeout(")
            .unwrap();
        assert!(
            before_timeout_return[emit_pos..].contains("register_events("),
            "the subscribe_timeout event must be handed to \
             op_manager.ring.register_events(..) so it reaches the telemetry \
             pipeline (#3445)."
        );
    }

    /// Issue #4350 pin: the renewal driver must (a) establish a task budget
    /// (`renewal_deadline`) from `Ring::RENEWAL_TASK_BUDGET` on the renewal
    /// path, (b) clamp EACH attempt's timeout to the budget remaining until
    /// that deadline (so retries — not just the first attempt — can't outlive
    /// the outer cancel), and (c) feed that per-attempt `attempt_timeout` into
    /// the `tokio::time::timeout` wrapping `send_to_and_await`. Non-renewal
    /// paths keep `OPERATION_TTL`. A regression that hardcoded `OPERATION_TTL`
    /// for renewals, or that used a fixed per-attempt timeout instead of the
    /// remaining budget, would let a slow peer's reply be killed by the 25 s
    /// outer cancel in `recover_orphaned_subscriptions`, re-introducing the
    /// discarded-reply drops. The behavioural effect is covered by
    /// `op_ctx::tests::renewal_per_attempt_timeout_fires_before_outer_cancel`.
    #[test]
    fn renewal_driver_clamps_attempt_timeout_to_remaining_budget() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "async fn drive_client_subscribe_inner(");

        // (a) The renewal task budget is established from the config-tied
        // constant and gated on the renewal path.
        assert!(
            body.contains("let renewal_deadline =")
                && body.contains("is_renewal.then(")
                && body.contains("crate::ring::Ring::RENEWAL_TASK_BUDGET"),
            "drive_client_subscribe_inner must establish a renewal task \
             deadline from Ring::RENEWAL_TASK_BUDGET on the is_renewal path \
             (issue #4350)."
        );
        // (b) Each attempt's timeout is the remaining budget, capped at the
        // per-attempt ceiling — not a fixed constant — and non-renewal keeps
        // OPERATION_TTL.
        assert!(
            body.contains("saturating_duration_since")
                && body.contains("crate::ring::Ring::RENEWAL_PER_ATTEMPT_TIMEOUT")
                && body.contains("crate::ring::Ring::RENEWAL_MIN_ATTEMPT_BUDGET")
                && body.contains("None => OPERATION_TTL"),
            "each renewal attempt must clamp its timeout to the remaining \
             budget (min RENEWAL_PER_ATTEMPT_TIMEOUT, floor \
             RENEWAL_MIN_ATTEMPT_BUDGET), with OPERATION_TTL on the non-renewal \
             path (issue #4350)."
        );
        // (c) The per-attempt round-trip must be wrapped in the computed
        // `attempt_timeout`, not a hardcoded constant.
        let timeout_pos = body
            .find("ctx.send_to_and_await(current_target_addr")
            .expect("send_to_and_await call site must exist");
        let before = &body[..timeout_pos];
        let wrap_pos = before
            .rfind("tokio::time::timeout(")
            .expect("send_to_and_await must be wrapped in tokio::time::timeout");
        assert!(
            before[wrap_pos..].contains("attempt_timeout"),
            "the per-attempt send_to_and_await must be wrapped in \
             tokio::time::timeout(attempt_timeout, ..), not a hardcoded \
             OPERATION_TTL (issue #4350)."
        );
    }

    /// Truncate the source string at the `#[cfg(test)]` marker so the
    /// pin tests never see code or comments inside the test module
    /// (avoids false positives where a test asserts a substring that
    /// also appears in a sibling test).
    fn production_source(full: &str) -> &str {
        let cutoff = full
            .find("#[cfg(test)]")
            .expect("file must have a #[cfg(test)] section");
        &full[..cutoff]
    }

    /// Walk brace depth from the opening `{` of the named fn to the
    /// matching `}`. Returns the body slice (excluding the braces).
    /// Robust to nearby section comments being renamed.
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

    /// Pin (telemetry accuracy + #3932 ordering): `start_relay_subscribe`
    /// must record `record_relayed_subscribe` AFTER the inflight guard (with
    /// `RelaySubscribeDedupGuard` covering the admission gate between dedup
    /// insert and inflight guard construction) and gate it on
    /// `!originator_loopback` (a client-originated SUBSCRIBE is mapped to
    /// `upstream_addr=own_addr` and would otherwise be counted as a relay).
    #[test]
    fn start_relay_subscribe_records_after_guard_and_excludes_loopback() {
        let full = include_str!("op_ctx_task.rs");
        let src = production_source(full);
        let body = extract_fn_body(src, "pub(crate) async fn start_relay_subscribe(");
        let guard_pos = body
            .find("let guard = RelaySubscribeInflightGuard {")
            .expect("guard construction must exist");
        let record_pos = body
            .find("record_relayed_subscribe()")
            .expect("must record the relayed SUBSCRIBE counter");
        assert!(
            record_pos > guard_pos,
            "record_relayed_subscribe must come AFTER the inflight guard (#3932)"
        );
        assert!(
            body.contains("if !originator_loopback"),
            "record_relayed_subscribe must be gated on !originator_loopback"
        );
    }

    // ---- #3808: inter-attempt retry pacing (jitter + delay) ----

    /// The jittered delay must always stay within the ±20% band around
    /// `RETRY_BASE_DELAY` the retry/backoff rule mandates: never below
    /// 0.8× (could degenerate to a spin loop) and strictly below 1.2×
    /// (the half-open `random_range` upper bound). Sampled across many
    /// seeds so a bad jitter formula can't slip through on one lucky seed.
    #[test]
    fn jittered_retry_delay_stays_within_plus_minus_20_percent() {
        let lo = RETRY_BASE_DELAY.mul_f64(0.8);
        let hi = RETRY_BASE_DELAY.mul_f64(1.2);
        for seed in 0..256u64 {
            let _guard = GlobalRng::seed_guard(seed);
            for _ in 0..32 {
                let d = jittered_retry_delay();
                assert!(
                    d >= lo,
                    "delay {d:?} below 0.8× base {lo:?} (seed {seed}) — \
                     would weaken the spin-loop guard"
                );
                assert!(
                    d < hi,
                    "delay {d:?} at/above 1.2× base {hi:?} (seed {seed})"
                );
            }
        }
    }

    /// The delay must be bounded well under the 1s plain-`sleep` cap the
    /// retry/backoff rule sets for non-interruptible sleeps. A regression
    /// that bumped `RETRY_BASE_DELAY` past ~830ms would silently violate
    /// that exemption; pin the worst case here.
    #[test]
    fn jittered_retry_delay_under_one_second_cap() {
        for seed in 0..64u64 {
            let _guard = GlobalRng::seed_guard(seed);
            for _ in 0..32 {
                assert!(
                    jittered_retry_delay() < Duration::from_secs(1),
                    "inter-attempt delay must stay under the 1s plain-sleep cap"
                );
            }
        }
    }

    /// Under a fixed seed the jitter is deterministic (it routes through
    /// `GlobalRng`, not `rand::thread_rng()`), so the simulation harness
    /// reproduces identical pacing across runs. Guards against a
    /// regression to non-deterministic randomness.
    #[test]
    fn jittered_retry_delay_is_deterministic_under_seed() {
        let first = {
            let _guard = GlobalRng::seed_guard(0xC0FFEE);
            [jittered_retry_delay(), jittered_retry_delay()]
        };
        let second = {
            let _guard = GlobalRng::seed_guard(0xC0FFEE);
            [jittered_retry_delay(), jittered_retry_delay()]
        };
        assert_eq!(first, second, "jitter must be GlobalRng-deterministic");
    }

    /// Source-scrape pin: every `advance_to_next_peer` success arm in the
    /// driver loop MUST pace the next attempt via `sleep_before_retry`
    /// before its `continue`. This is the #3808 DoS guard — a retry path
    /// that skips the delay re-opens the topology-wide spin loop. The
    /// count is tied to the three terminal-outcome arms (wire_error,
    /// timeout, not_found) that advance and retry.
    #[test]
    fn every_retry_advance_paces_before_continue() {
        let src = include_str!("op_ctx_task.rs");
        let body = extract_fn_body(src, "async fn drive_client_subscribe_inner(");
        let advance_arms = body.matches("current_target_addr = next_addr;").count();
        let paced = body.matches("sleep_before_retry().await;").count();
        assert_eq!(
            advance_arms, 3,
            "expected 3 advance-and-retry arms (wire_error, timeout, not_found)"
        );
        assert_eq!(
            paced, advance_arms,
            "every advance-and-retry arm must call sleep_before_retry() \
             before continue (#3808 spin-loop guard)"
        );
    }
}

/// Driver-level tests for the originator SUBSCRIBE's per-attempt route
/// labelling (#5657): the real `drive_client_subscribe_inner` against a
/// scripted event loop. SUBSCRIBE sends each attempt straight to its target
/// (`send_to_and_await`), so the target the loop observes IS the attempted peer.
#[cfg(test)]
mod route_attempt_driver_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        Answer, Step, failed_addrs, op_manager_with_peers, recorded_sources, serve_attempts,
    };
    use parking_lot::Mutex;

    fn not_found(msg: &NetMessage, instance_id: ContractInstanceId) -> NetMessage {
        NetMessage::from(SubscribeMsg::Response {
            id: *msg.id(),
            instance_id,
            result: SubscribeMsgResult::NotFound,
            hop_count: 1,
        })
    }

    fn run_subscribe(
        op_manager: &Arc<OpManager>,
        instance_id: ContractInstanceId,
        is_renewal: bool,
        first_hop: PeerKeyLocation,
    ) -> impl std::future::Future<Output = Result<DriverOutcome, OpError>> + '_ {
        drive_client_subscribe_inner(
            op_manager,
            instance_id,
            Transaction::new::<SubscribeMsg>(),
            is_renewal,
            InterestOwner::Clients,
            Some(first_hop),
            &[],
        )
    }

    /// A full-length timeout is labelled immediately against its target; the
    /// NotFounds that follow are ambiguous (nothing in the op proved the
    /// contract exists) and are not trained. No extra exhaustion event.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn timeout_is_labelled_ambiguous_not_founds_are_not() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("sub-attempts", 3).await;
        let instance_id = ContractInstanceId::new([47u8; 32]);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let seen = targets.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |i, msg, target| {
                seen.lock()
                    .push(target.expect("subscribe attempts carry a target"));
                Step {
                    // SUBSCRIBE never reads the hop registry; leave it empty to
                    // prove attribution does not depend on it.
                    hop: None,
                    answer: if i == 0 {
                        Answer::Never
                    } else {
                        Answer::Reply(not_found(msg, instance_id))
                    },
                }
            },
        );

        let outcome = run_subscribe(&op_manager, instance_id, false, peers[0].clone())
            .await
            .expect("driver returns an outcome");
        assert!(matches!(outcome, DriverOutcome::Publish(Err(_))));
        let targets = targets.lock().clone();
        assert!(targets.len() >= 2, "several attempts must have been made");
        assert_eq!(failed_addrs(&op_manager), targets[..1].to_vec());
    }

    /// A local callback drop blames nobody, a disconnect of the TARGET blames
    /// it, and a disconnect reported for a different peer blames nobody.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn only_a_dropped_connection_to_the_target_blames_it() {
        let (op_manager, rx, peers, _guards) = op_manager_with_peers("sub-disconnect", 4).await;
        let instance_id = ContractInstanceId::new([48u8; 32]);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let seen = targets.clone();
        let bystander: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |i, msg, target| {
                let target = target.expect("subscribe attempts carry a target");
                seen.lock().push(target);
                let answer = match i {
                    0 => Answer::DropWaiter,
                    1 => Answer::PeerDisconnectedFor(target),
                    2 => Answer::PeerDisconnectedFor(bystander),
                    _ => Answer::Reply(not_found(msg, instance_id)),
                };
                Step { hop: None, answer }
            },
        );
        let _outcome = run_subscribe(&op_manager, instance_id, false, peers[0].clone())
            .await
            .expect("driver returns an outcome");
        let targets = targets.lock().clone();
        assert!(targets.len() >= 3, "{targets:?}");
        assert_eq!(
            failed_addrs(&op_manager),
            targets[1..2].to_vec(),
            "only the attempt whose own target disconnected is labelled"
        );
    }

    /// A `Subscribed` carries no state, so it is never existence proof
    /// (#5657): a NotFound followed by a subscription labels nothing at the
    /// originator, and the NotFound is dropped untrained instead.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn subscribed_reply_is_not_existence_proof() {
        let (op_manager, rx, peers, _guards) =
            op_manager_with_peers("sub-subscribed-not-proof", 3).await;
        let instance_id = ContractInstanceId::new([55u8; 32]);
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |i, msg, _| {
                if !is_request(msg) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                Step {
                    hop: None,
                    answer: Answer::Reply(if i == 0 {
                        not_found(msg, instance_id)
                    } else {
                        subscribed(msg, instance_id)
                    }),
                }
            },
        );
        let outcome = run_subscribe(&op_manager, instance_id, false, peers[0].clone())
            .await
            .expect("driver returns an outcome");
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "the second attempt subscribes"
        );
        let failures = failed_addrs(&op_manager);
        assert!(failures.is_empty(), "{failures:?}");
        assert_eq!(op_manager.ring.untrained_not_found_count(), 1);
    }

    /// Relay side: the greedy hop's NotFound is not settled as a failure by a
    /// consulted host's `Subscribed`, which carries no state (#5657).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_subscribed_reply_is_not_existence_proof() {
        let label = "sub-relay-subscribed-not-proof";
        let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 4).await;
        let instance_id = ContractInstanceId::new([57u8; 32]);
        let upstream = peers[0].socket_addr().unwrap();
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let greedy = op_manager
            .ring
            .k_closest_potentially_hosting(
                crate::router::dataset::DecisionLog::Unlogged,
                &instance_id,
                [own, upstream].as_slice(),
                1,
            )
            .into_iter()
            .next()
            .expect("a greedy candidate");
        let host = peers[1..]
            .iter()
            .find(|p| p.socket_addr() != greedy.socket_addr())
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
        // The consulted host becomes a live capture once the relay's own
        // selection (which lists it as an alternative, and so closes any
        // earlier capture of it) is logged: the consult must then close it.
        let (recorder, _dir, path) = crate::ring::candidate_log_wiring_tests::recorder();
        let _log = crate::router::dataset::force_candidate_log(recorder.clone(), 1.0);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let seen = targets.clone();
        let (live_recorder, live_host) = (recorder.clone(), host.clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                if !is_request(msg) || target == Some(upstream) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                let mut seen = seen.lock();
                seen.push(target);
                let answer = if seen.len() == 1 {
                    live_recorder.record_decision(
                        crate::ring::candidate_log_wiring_tests::live_capture(
                            &live_host,
                            crate::node::network_status::OpType::Subscribe,
                            crate::ring::Location::from(&instance_id),
                        ),
                    );
                    Answer::Reply(not_found(msg, instance_id))
                } else {
                    Answer::Reply(subscribed(msg, instance_id))
                };
                Step { hop: None, answer }
            },
        );
        let _relay_result = drive_relay_subscribe(
            &op_manager,
            Transaction::new::<SubscribeMsg>(),
            instance_id,
            3,
            VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
            false,
            upstream,
            false,
        )
        .await;
        let targets = targets.lock().clone();
        assert_eq!(
            targets.len(),
            2,
            "{label}: greedy then consult: {targets:?}"
        );
        let failures = failed_addrs(&op_manager);
        assert!(failures.is_empty(), "{label}: {failures:?}");
        let lines =
            crate::ring::candidate_log_wiring_tests::lines_through_sentinel(&recorder, &path);
        let consults: Vec<&serde_json::Value> = lines
            .iter()
            .filter(|line| line["reason"] == "terminal_consult")
            .collect();
        assert_eq!(consults.len(), 1, "{lines:?}");
        assert_eq!(consults[0]["op"], "SUBSCRIBE");
        assert_eq!(
            consults[0]["selected"],
            serde_json::json!([crate::router::dataset::peer_hash(&host)])
        );
    }

    fn subscribed(msg: &NetMessage, instance_id: ContractInstanceId) -> NetMessage {
        NetMessage::from(SubscribeMsg::Response {
            id: *msg.id(),
            instance_id,
            result: SubscribeMsgResult::Subscribed {
                key: freenet_stdlib::prelude::ContractKey::from_id_and_code(
                    instance_id,
                    freenet_stdlib::prelude::CodeHash::new([9u8; 32]),
                ),
            },
            hop_count: 1,
        })
    }

    fn is_request(msg: &NetMessage) -> bool {
        matches!(
            msg,
            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
        )
    }

    /// #5657 item 9: a renewal NotFound is not even held as ambiguous: the
    /// renewer hosts the contract and is in the visited bloom, so its
    /// NotFounds are structural. The same script on a non-renewal holds the
    /// NotFound and drops it untrained (a `Subscribed` is not existence
    /// proof). Neither labels anything.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn renewal_not_found_then_subscribed_labels_nothing() {
        for (label, is_renewal) in [
            ("sub-renewal-nf-then-subscribed", true),
            ("sub-plain-nf-then-subscribed", false),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([50u8; 32]);
            let targets = Arc::new(Mutex::new(Vec::new()));
            let seen = targets.clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Subscribe,
                move |i, msg, target| {
                    if !is_request(msg) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    seen.lock().push(target);
                    Step {
                        hop: None,
                        answer: Answer::Reply(if i == 0 {
                            not_found(msg, instance_id)
                        } else {
                            subscribed(msg, instance_id)
                        }),
                    }
                },
            );
            let outcome = run_subscribe(&op_manager, instance_id, is_renewal, peers[0].clone())
                .await
                .expect("driver returns an outcome");
            assert!(
                matches!(outcome, DriverOutcome::Publish(Ok(_))),
                "{label}: the second attempt subscribes"
            );
            let failures = failed_addrs(&op_manager);
            assert!(failures.is_empty(), "{label}: {failures:?}");
            assert_eq!(
                op_manager.ring.untrained_not_found_count(),
                if is_renewal { 0 } else { 1 },
                "{label}: only a non-renewal NotFound is held as ambiguous"
            );
        }
    }

    fn wrong_key(msg: &NetMessage, instance_id: ContractInstanceId) -> NetMessage {
        let other = ContractInstanceId::new([0xEEu8; 32]);
        assert_ne!(other, instance_id);
        NetMessage::from(SubscribeMsg::Response {
            id: *msg.id(),
            instance_id,
            result: SubscribeMsgResult::Subscribed {
                key: freenet_stdlib::prelude::ContractKey::from_id_and_code(
                    other,
                    freenet_stdlib::prelude::CodeHash::new([9u8; 32]),
                ),
            },
            hop_count: 1,
        })
    }

    /// A `Subscribed` naming another contract is the peer's own fault, so it is
    /// labelled `WrongReply` on the originator path even for a renewal, where
    /// a NotFound stays exempt.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_wrong_key_reply_is_labelled_even_on_renewal() {
        for (label, is_renewal) in [("sub-wk-renewal", true), ("sub-wk-plain", false)] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([52u8; 32]);
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Subscribe,
                move |i, msg, _| Step {
                    hop: None,
                    answer: Answer::Reply(if i == 0 {
                        wrong_key(msg, instance_id)
                    } else {
                        subscribed(msg, instance_id)
                    }),
                },
            );
            let _ = run_subscribe(&op_manager, instance_id, is_renewal, peers[0].clone())
                .await
                .expect("driver returns an outcome");
            let failures = failed_addrs(&op_manager);
            assert_eq!(
                failures.len(),
                1,
                "{label}: wrong-key reply labelled: {failures:?}"
            );
            assert_eq!(
                op_manager.ring.wrong_reply_route_failure_count(
                    crate::node::network_status::OpType::Subscribe
                ),
                1,
                "{label}: labelled as WrongReply"
            );
        }
    }

    /// Relay side of the same rule: a renewal's wrong-key reply is labelled,
    /// a renewal's NotFound is not.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_wrong_key_reply_is_labelled_on_renewal_but_not_found_is_not() {
        for (label, wrong, is_renewal) in [
            ("sub-relay-wk-renewal", true, true),
            ("sub-relay-wk-plain", true, false),
            ("sub-relay-nf-renewal", false, true),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([53u8; 32]);
            let upstream = peers[0].socket_addr().unwrap();
            let sent_upstream: std::sync::Arc<std::sync::Mutex<Vec<NetMessage>>> =
                std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let sent_upstream_in = sent_upstream.clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Subscribe,
                move |_, msg, target| {
                    if target == Some(upstream) {
                        sent_upstream_in.lock().unwrap().push(msg.clone());
                    }
                    if !is_request(msg) || target == Some(upstream) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    Step {
                        hop: None,
                        answer: Answer::Reply(if wrong {
                            wrong_key(msg, instance_id)
                        } else {
                            not_found(msg, instance_id)
                        }),
                    }
                },
            );
            let _relay_result = drive_relay_subscribe(
                &op_manager,
                Transaction::new::<SubscribeMsg>(),
                instance_id,
                3,
                VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
                is_renewal,
                upstream,
                false,
            )
            .await;
            // Let the stubbed event loop record the relay's last send.
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            let failures = failed_addrs(&op_manager);
            if wrong {
                assert!(!failures.is_empty(), "{label}: wrong-key reply labelled");
                assert!(
                    op_manager.ring.wrong_reply_route_failure_count(
                        crate::node::network_status::OpType::Subscribe
                    ) >= 1,
                    "{label}: labelled as WrongReply"
                );
                assert!(!failures.contains(&upstream), "{label}: {failures:?}");
                // The relay answers upstream with NotFound, never the
                // downstream's `Subscribed` for another contract.
                let sent = sent_upstream.lock().unwrap();
                let results: Vec<_> = sent
                    .iter()
                    .filter_map(|m| match m {
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                            result,
                            ..
                        })) => Some(result.clone()),
                        _ => None,
                    })
                    .collect();
                assert!(
                    !results.is_empty()
                        && results
                            .iter()
                            .all(|r| matches!(r, SubscribeMsgResult::NotFound)),
                    "{label}: upstream must get NotFound, got {results:?}"
                );
            } else {
                assert!(failures.is_empty(), "{label}: {failures:?}");
            }
        }
    }

    /// #5657 item 4, relay side: `relay_subscribe_forward_once`'s send-failure
    /// arm blames only a disconnect of its own hop. A local callback drop and a
    /// disconnect of some other peer label nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_send_failure_blames_only_a_disconnect_of_its_hop() {
        for (label, case) in [
            ("sub-relay-drop", 0u8),
            ("sub-relay-other-disconnect", 1),
            ("sub-relay-own-disconnect", 2),
        ] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([51u8; 32]);
            let upstream = peers[0].socket_addr().unwrap();
            let bystander: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
            let downstream = Arc::new(Mutex::new(None));
            let seen = downstream.clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Subscribe,
                move |_, msg, target| {
                    if !is_request(msg) || target == Some(upstream) {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    }
                    let target = target.expect("relay forwards carry a target");
                    *seen.lock() = Some(target);
                    Step {
                        hop: None,
                        answer: match case {
                            0 => Answer::DropWaiter,
                            1 => Answer::PeerDisconnectedFor(bystander),
                            _ => Answer::PeerDisconnectedFor(target),
                        },
                    }
                },
            );
            let _relay_result = drive_relay_subscribe(
                &op_manager,
                Transaction::new::<SubscribeMsg>(),
                instance_id,
                3,
                VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
                false,
                upstream,
                false,
            )
            .await;
            let forwarded = downstream.lock().expect("the relay forwarded downstream");
            let expected = if case == 2 { vec![forwarded] } else { vec![] };
            assert_eq!(failed_addrs(&op_manager), expected, "{label}");
            let expected_sources: Vec<_> = expected
                .iter()
                .map(|a| (Some(*a), crate::router::dataset::RouteSource::Relay))
                .collect();
            assert_eq!(
                recorded_sources(&op_manager),
                expected_sources,
                "{label}: a relay's labels are relay observations"
            );
        }
    }

    /// #5657 F: a renewal labels neither its timeouts (the deadline is the
    /// renewal's own clamped budget, below `OPERATION_TTL`) nor its NotFounds
    /// (structural: the renewer hosts the contract and is in the visited
    /// bloom). The same script on a non-renewal labels the timeout.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn renewal_labels_neither_budget_timeouts_nor_not_founds() {
        for (label, is_renewal) in [("sub-renewal", true), ("sub-not-renewal", false)] {
            let (op_manager, rx, peers, _guards) = op_manager_with_peers(label, 3).await;
            let instance_id = ContractInstanceId::new([49u8; 32]);
            let served = serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Subscribe,
                move |i, msg, _| Step {
                    hop: None,
                    answer: if i == 0 {
                        Answer::Never
                    } else {
                        Answer::Reply(not_found(msg, instance_id))
                    },
                },
            );
            let _outcome = run_subscribe(&op_manager, instance_id, is_renewal, peers[0].clone())
                .await
                .expect("driver returns an outcome");
            assert!(
                served.load(std::sync::atomic::Ordering::SeqCst) >= 1,
                "{label}"
            );
            let failures = failed_addrs(&op_manager);
            if is_renewal {
                assert!(failures.is_empty(), "{label}: {failures:?}");
            } else {
                assert_eq!(failures.len(), 1, "{label}: the timeout is labelled");
            }
        }
    }

    /// Source pin (relay side): `relay_subscribe_forward_once` labels a
    /// downstream NotFound, timeout and send failure through the relay's
    /// recorder and never records a NotFound as a success (#5657); a
    /// `Subscribed` reply is never existence proof; both the greedy forward
    /// and the consult forward share the one recorder created in
    /// `drive_relay_subscribe`.
    #[test]
    fn relay_subscribe_labels_downstream_outcomes_through_the_recorder() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let src = include_str!("op_ctx_task.rs");
        let forward = production_fn_body(src, "async fn relay_subscribe_forward_once(");
        let not_found = forward
            .find("result: SubscribeMsgResult::NotFound,")
            .expect("NotFound arm");
        let not_found_arm = &forward[not_found..];
        let not_found_arm = &not_found_arm[..not_found_arm
            .find("SubscribeForwardOutcome::NotFound {")
            .expect("NotFound arm returns")];
        assert!(
            not_found_arm.contains("AttemptFailure::NotFound,")
                && not_found_arm.contains("!is_renewal,"),
            "a downstream NotFound goes to the recorder, unattributable for renewals"
        );
        assert!(
            !not_found_arm.contains("RouteOutcome::SuccessUntimed"),
            "a downstream NotFound must not be recorded as a success"
        );
        let send_failure = forward
            .find("AttemptFailure::SendFailure,")
            .expect("send-failure label");
        assert!(
            forward[send_failure..send_failure + 120].contains("own_hop_disconnected,")
                && forward.contains("OpError::PeerDisconnected { peer } if *peer == next_addr"),
            "a relay send failure is attributable only to a disconnect of its own hop"
        );
        assert!(forward.contains("AttemptFailure::Timeout,"));
        assert!(
            !crate::contract::source_pin_util::strip_comments(forward)
                .contains("contract_exists()"),
            "a Subscribed carries no state, so it is never existence proof (#5657)"
        );

        let driver = production_fn_body(src, "async fn drive_relay_subscribe(");
        assert_eq!(
            driver.matches("RouteAttemptRecorder::new(").count(),
            1,
            "one recorder per relay search"
        );
        assert!(driver.contains("AttemptOrigin::Relay"));
        assert_eq!(
            driver.matches("&mut recorder,").count(),
            2,
            "both the greedy forward and the consult forward must share it"
        );
    }

    /// Source pin: a wrong-key reply stays attributable on both paths, so the
    /// renewal exemption (`!is_renewal`) applies only to NotFound.
    #[test]
    fn wrong_key_label_is_not_gated_on_renewal() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let src = include_str!("op_ctx_task.rs");
        let fwd = production_fn_body(src, "async fn relay_subscribe_forward_once(");
        let at = fwd
            .find("AttemptFailure::WrongReply,")
            .expect("relay WrongReply");
        let call = &fwd[at..at + 200.min(fwd.len() - at)];
        assert!(
            !call.contains("is_renewal"),
            "relay WrongReply gated on renewal"
        );
        let body = production_fn_body(src, "async fn drive_client_subscribe_inner(");
        assert!(
            body.contains("wrong_key || !is_renewal,"),
            "originator WrongReply must stay attributable on renewals"
        );
    }

    /// Source pin: the subscribe driver labels every non-success arm through
    /// its recorder, gates the wire-error label on `PeerDisconnected`, and
    /// never treats a `Subscribed` reply as existence proof.
    #[test]
    fn subscribe_driver_routes_every_attempt_through_the_recorder() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let body = production_fn_body(
            include_str!("op_ctx_task.rs"),
            "async fn drive_client_subscribe_inner(",
        );
        // Each non-success arm hands its outcome to the recorder exactly once,
        // with the attributability decided by the named gate.
        for (failure, gate_arg, gate_def) in [
            (
                "AttemptFailure::SendFailure,",
                "own_target_disconnected,",
                "OpError::PeerDisconnected { peer } if *peer == current_target_addr",
            ),
            (
                "AttemptFailure::Timeout,",
                "full_length_deadline,",
                "let full_length_deadline = attempt_timeout >= OPERATION_TTL;",
            ),
            // The label is `NotFound`, or `WrongReply` for a reply naming another
            // contract; both go through this one call.
            ("AttemptFailure::NotFound", "!is_renewal,", "!is_renewal,"),
        ] {
            assert_eq!(
                body.matches(failure).count(),
                1,
                "`{failure}` must be recorded exactly once in the driver"
            );
            let at = body.find(failure).unwrap();
            let after = &body[at..at + 200.min(body.len() - at)];
            assert!(
                after.contains(gate_arg),
                "`{failure}` must pass `{gate_arg}` as its attributability"
            );
            assert!(body.contains(gate_def), "missing gate `{gate_def}`");
        }
        assert!(
            !crate::contract::source_pin_util::strip_comments(body).contains("contract_exists()"),
            "a Subscribed carries no state, so it is never existence proof (#5657)"
        );
    }
}

/// #2524: a subscription answered over the bootstrap-gateway fallback is
/// provisional (the gateway cannot register a requester that is not its ring
/// connection, so it sends us no UPDATE) and is renewed through the ring as
/// soon as the node has a ring connection. The hop side keeps answering such a
/// requester `Subscribed`: refusing it breaks the bootstrap path (#4361).
#[cfg(test)]
mod bootstrap_subscription_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::route_attempt::driver_test_support::{
        Answer, LocalStore, Step, op_manager_with_gateway, op_manager_with_peers_and_store,
        serve_attempts,
    };
    use parking_lot::Mutex;

    fn contract(instance_id: ContractInstanceId) -> freenet_stdlib::prelude::ContractKey {
        freenet_stdlib::prelude::ContractKey::from_id_and_code(
            instance_id,
            freenet_stdlib::prelude::CodeHash::new([9u8; 32]),
        )
    }

    fn store_contract(store: &LocalStore, key: freenet_stdlib::prelude::ContractKey) {
        *store.lock() = Some((
            key,
            freenet_stdlib::prelude::WrappedState::new(vec![1, 2, 3]),
        ));
    }

    fn subscribed(msg: &NetMessage, key: freenet_stdlib::prelude::ContractKey) -> NetMessage {
        NetMessage::from(SubscribeMsg::Response {
            id: *msg.id(),
            instance_id: *key.id(),
            result: SubscribeMsgResult::Subscribed { key },
            hop_count: 1,
        })
    }

    /// Answer every outbound SUBSCRIBE request `Subscribed` (the body then
    /// lands locally, as host-formation's fetch would), recording each
    /// request's target and each response's (target, result).
    #[derive(Default)]
    struct Seen {
        request_targets: Vec<std::net::SocketAddr>,
        responses: Vec<(std::net::SocketAddr, SubscribeMsgResult)>,
    }

    fn serve(
        op_manager: &Arc<OpManager>,
        rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        store: LocalStore,
        key: freenet_stdlib::prelude::ContractKey,
    ) -> Arc<Mutex<Seen>> {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let record = seen.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                let target = target.expect("subscribe traffic carries a target");
                let answer = match msg {
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) => {
                        record.lock().request_targets.push(target);
                        store_contract(&store, key);
                        Answer::Reply(subscribed(msg, key))
                    }
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result,
                        ..
                    })) => {
                        record.lock().responses.push((target, result.clone()));
                        Answer::DropWaiter
                    }
                    _ => Answer::DropWaiter,
                };
                Step { hop: None, answer }
            },
        );
        seen
    }

    async fn subscribe(
        op_manager: &Arc<OpManager>,
        instance_id: ContractInstanceId,
        is_renewal: bool,
    ) {
        let outcome = drive_client_subscribe_inner(
            op_manager,
            instance_id,
            Transaction::new::<SubscribeMsg>(),
            is_renewal,
            InterestOwner::Clients,
            None,
            &[],
        )
        .await
        .expect("driver returns an outcome");
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "subscribe must succeed: {outcome:?}"
        );
    }

    fn add_ring_peer(op_manager: &OpManager, port: u16) -> std::net::SocketAddr {
        let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.3),
            addr,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        addr
    }

    /// (a) An empty-ring node subscribes through its configured gateway
    /// (bootstrap fallback). Once the node has a ring connection, that
    /// subscription is due for renewal straight away, and the renewal goes to
    /// the ring peer and clears the provisional mark. Before #2524 it waited
    /// until the lease neared expiry (~6 of its 8 minutes) with no UPDATEs.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn bootstrap_subscription_is_renewed_through_the_ring_once_connected() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-provisional", gateway).await;
        let instance_id = ContractInstanceId::new([62u8; 32]);
        let key = contract(instance_id);
        let seen = serve(&op_manager, rx, store, key);
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());

        subscribe(&op_manager, instance_id, false).await;
        assert_eq!(
            seen.lock().request_targets,
            vec![gateway_addr],
            "an empty-ring node subscribes through the bootstrap gateway"
        );
        assert!(op_manager.ring.is_subscribed(&key));

        let ring_peer = add_ring_peer(&op_manager, 31001);
        assert!(
            op_manager.ring.contracts_needing_renewal().contains(&key),
            "a subscription answered by a non-ring gateway must be due for renewal \
             as soon as the node has a ring connection, not when its lease nears \
             expiry (#2524)"
        );

        subscribe(&op_manager, instance_id, true).await;
        assert_eq!(
            seen.lock().request_targets.last(),
            Some(&ring_peer),
            "the renewal goes through the ring"
        );
        assert!(
            !op_manager.ring.contracts_needing_renewal().contains(&key),
            "once a ring peer answered, the lease is ordinary again"
        );
    }

    /// Measurement for (a) through the REAL renewal loop
    /// (`Ring::recover_orphaned_subscriptions`, spawned with the ring and
    /// parked until the first ring connection): virtual time from the node's
    /// first ring connection until its bootstrap subscription is re-sent to a
    /// ring peer. Before #2524 that waited for the lease's renewal window,
    /// ~6 minutes after subscribing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn bootstrap_subscription_reaches_the_ring_soon_after_first_connection() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-renewal-loop", gateway).await;
        let instance_id = ContractInstanceId::new([66u8; 32]);
        let key = contract(instance_id);
        let seen = serve(&op_manager, rx, store, key);
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert_eq!(seen.lock().request_targets, vec![gateway_addr]);

        let connected_at = tokio::time::Instant::now();
        let ring_peer = add_ring_peer(&op_manager, 31001);
        // The 8-minute subscription lease.
        let limit = std::time::Duration::from_secs(8 * 60);
        while !seen.lock().request_targets.contains(&ring_peer) {
            assert!(
                connected_at.elapsed() < limit,
                "the bootstrap subscription never reached a ring peer within the lease"
            );
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        let delay = connected_at.elapsed();
        eprintln!("first ring connection -> ring re-subscribe: {delay:?}");
        // Loop start jitter (2-5 s) + spawn jitter (0-15 s) + the 1 s poll is
        // at most 21 s; the bound leaves headroom over that maximum so the
        // test does not hinge on the jitter draw, while staying an order of
        // magnitude under the ~6-minute wait it guards against.
        assert!(
            delay <= std::time::Duration::from_secs(30),
            "re-subscribe through the ring took {delay:?} after the first ring connection"
        );
    }

    /// A provisional lease whose renewal is root-satisfied (this node is the
    /// body-holding subscription root, so the renewal sends nothing) stops
    /// being due: a root has no upstream to register with. Left provisional it
    /// would be due on every tick and take ordinary renewals' batch slots.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn root_satisfied_renewal_clears_the_provisional_mark() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-root-satisfied", gateway).await;
        let instance_id = ContractInstanceId::new([67u8; 32]);
        let key = contract(instance_id);
        let seen = serve(&op_manager, rx, store, key);
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));

        // Become the root: host the body, and connect only to a peer farther
        // from the contract than we are. A neighbour's ring location is
        // derived from its address, so pick the address accordingly.
        op_manager.ring.host_contract(
            key,
            3,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        let contract_location = crate::ring::Location::from(&key);
        let own_distance = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract_location);
        let far_peer = (1..=250u8)
            .map(|i| std::net::SocketAddr::from(([10, i, 0, 1], 31002)))
            .find(|addr| {
                crate::ring::Location::from_address(addr).distance(contract_location) > own_distance
            })
            .expect("an address farther from the contract than this node");
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&far_peer),
            far_peer,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        assert!(op_manager.ring.is_subscription_root(&key));
        assert!(op_manager.ring.contracts_needing_renewal().contains(&key));

        let outcome = run_renewal_subscribe(
            op_manager.clone(),
            instance_id,
            Transaction::new::<SubscribeMsg>(),
        )
        .await;
        assert!(matches!(outcome, RenewalOutcome::Success), "{outcome:?}");
        assert_eq!(
            seen.lock().request_targets,
            vec![gateway_addr],
            "a root-satisfied renewal sends nothing"
        );
        assert!(!op_manager.ring.is_subscription_provisional(&key));
        assert!(
            !op_manager.ring.contracts_needing_renewal().contains(&key),
            "a root-satisfied provisional lease must stop being due"
        );
    }

    /// The bootstrap gateway attempt fails (send failure, timeout, or NotFound),
    /// the node meanwhile gets a ring connection, and the retry through that
    /// ring peer subscribes: the lease is NOT provisional, because the peer
    /// that answered holds us as a ring connection. One case per retry arm of
    /// the driver, each of which must reset the bootstrap bit.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn ring_retry_after_failed_gateway_attempt_is_not_provisional() {
        for (label, case) in [
            ("sub-gateway-wire-error-then-ring", 0u8),
            ("sub-gateway-timeout-then-ring", 1),
            ("sub-gateway-not-found-then-ring", 2),
        ] {
            let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
            let gateway = PeerKeyLocation::new(
                crate::transport::TransportKeypair::new().public().clone(),
                gateway_addr,
            );
            let (op_manager, rx, _guards, store) = op_manager_with_gateway(label, gateway).await;
            let instance_id = ContractInstanceId::new([72u8; 32]);
            let key = contract(instance_id);
            let ring_peer: std::net::SocketAddr = "127.0.0.1:31001".parse().unwrap();
            let targets = Arc::new(Mutex::new(Vec::new()));
            let record = targets.clone();
            let node = op_manager.clone();
            serve_attempts(
                op_manager.clone(),
                rx,
                crate::message::TransactionType::Subscribe,
                move |_, msg, target| {
                    let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) = msg
                    else {
                        return Step {
                            hop: None,
                            answer: Answer::DropWaiter,
                        };
                    };
                    let target = target.expect("requests carry a target");
                    record.lock().push(target);
                    let answer = if target == gateway_addr {
                        // The node joins while the gateway attempt fails.
                        add_ring_peer(&node, 31001);
                        match case {
                            0 => Answer::PeerDisconnectedFor(gateway_addr),
                            1 => Answer::Never,
                            _ => Answer::Reply(NetMessage::from(SubscribeMsg::Response {
                                id: *msg.id(),
                                instance_id: *key.id(),
                                result: SubscribeMsgResult::NotFound,
                                hop_count: 1,
                            })),
                        }
                    } else {
                        store_contract(&store, key);
                        Answer::Reply(subscribed(msg, key))
                    };
                    Step { hop: None, answer }
                },
            );
            subscribe(&op_manager, instance_id, false).await;
            assert_eq!(
                targets.lock().clone(),
                vec![gateway_addr, ring_peer],
                "{label}: gateway first, then the ring retry"
            );
            assert!(
                !op_manager.ring.is_subscription_provisional(&key),
                "{label}: a subscription answered by a ring peer must not be provisional"
            );
        }
    }

    /// Sample, once per virtual second for `total`, when the renewal loop last
    /// considered `key`'s provisional lease; return each distinct evaluation
    /// time, in order.
    async fn observe_provisional_evaluations(
        op_manager: &OpManager,
        key: &freenet_stdlib::prelude::ContractKey,
        total: std::time::Duration,
    ) -> Vec<tokio::time::Instant> {
        let mut seen = Vec::new();
        let until = tokio::time::Instant::now() + total;
        while tokio::time::Instant::now() < until {
            if let Some(at) = op_manager.ring.provisional_attempted_at(key)
                && seen.last() != Some(&at)
            {
                seen.push(at);
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        seen
    }

    /// An observation window that ends before a lease taken at its start nears
    /// expiry (6 of its 8 minutes). From then on an unrefreshed lease is due on
    /// every tick by the ordinary near-expiry rule, as on main, which the
    /// provisional cadence does not change.
    const BEFORE_NEAR_EXPIRY: std::time::Duration = std::time::Duration::from_secs(330);

    /// The loop evaluated the lease at least `min` times, never twice within
    /// the provisional retry interval.
    fn assert_retried_at_the_cadence(
        label: &str,
        evaluations: &[tokio::time::Instant],
        min: usize,
    ) {
        assert!(
            evaluations.len() >= min,
            "{label}: expected at least {min} evaluations, saw {}",
            evaluations.len()
        );
        for pair in evaluations.windows(2) {
            assert!(
                pair[1] - pair[0] >= crate::ring::PROVISIONAL_RETRY_INTERVAL,
                "{label}: evaluated again after {:?}, inside the retry interval",
                pair[1] - pair[0]
            );
        }
    }

    /// A provisional lease whose renewal completes locally (no network round
    /// trip: here the node has a ring connection but has lost its own address,
    /// as a node mid-rejoin) KEEPS its mark, so the early renewal still runs
    /// once the node can route again, and costs at most one renewal-loop
    /// evaluation per retry interval meanwhile.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn locally_completed_renewal_keeps_the_mark_at_the_cadence() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-local-complete", gateway).await;
        let instance_id = ContractInstanceId::new([70u8; 32]);
        let key = contract(instance_id);
        let seen = serve(&op_manager, rx, store, key);
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));

        let ring_peer = add_ring_peer(&op_manager, 31001);
        op_manager.ring.connection_manager.clear_own_addr_for_test();
        let evaluations =
            observe_provisional_evaluations(&op_manager, &key, BEFORE_NEAR_EXPIRY).await;
        assert!(
            !seen.lock().request_targets.contains(&ring_peer),
            "the renewals completed locally, nothing reached the ring"
        );
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "a locally completed renewal must keep the mark"
        );
        assert_retried_at_the_cadence("local completion", &evaluations, 3);
    }

    /// A provisional lease the renewal loop's reconcile gate suppresses (in use
    /// only through a downstream subscriber that is not strictly farther from
    /// the key, here one we cannot resolve) KEEPS its mark, so the early
    /// renewal runs once the suppression lifts, and costs at most one
    /// evaluation per retry interval meanwhile.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn gate_suppressed_provisional_lease_keeps_its_mark_at_the_cadence() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-gate-suppressed", gateway).await;
        let instance_id = ContractInstanceId::new([71u8; 32]);
        let key = contract(instance_id);
        let seen = serve(&op_manager, rx, store, key);
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));
        // In use (so `contracts_needing_renewal` emits it) but not wanted by
        // the strict reconcile gate: no local client, and the only downstream
        // subscriber does not resolve to a strictly-farther connected peer.
        let _ = op_manager.ring.add_downstream_subscriber(
            &key,
            crate::ring::interest::PeerKey::from(
                crate::transport::TransportKeypair::new().public().clone(),
            ),
        );
        assert!(op_manager.ring.contracts_needing_renewal().contains(&key));
        assert!(!op_manager.reconcile_wants_renewal(&key));

        let ring_peer = add_ring_peer(&op_manager, 31001);
        let evaluations =
            observe_provisional_evaluations(&op_manager, &key, BEFORE_NEAR_EXPIRY).await;
        assert!(
            !seen.lock().request_targets.contains(&ring_peer),
            "a gate-suppressed renewal is not sent"
        );
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "a gate-suppressed provisional lease must keep its mark"
        );
        assert_retried_at_the_cadence("gate suppression", &evaluations, 3);
    }

    /// Codex's scenario: an unrepaired provisional lease kept alive by other
    /// `ring.subscribe` calls (host-formation does this on every downstream
    /// renewal) keeps its mark well past a lease duration, so the renewal loop
    /// keeps attempting the upstream re-subscribe through the ring at the
    /// retry cadence. The first ring peer that answers `Subscribed` repairs it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn kept_alive_provisional_lease_keeps_retrying_until_repaired() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-kept-alive", gateway).await;
        let instance_id = ContractInstanceId::new([73u8; 32]);
        let key = contract(instance_id);
        let ring_peer: std::net::SocketAddr = "127.0.0.1:31001".parse().unwrap();
        let ring_answers = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ring_requests = Arc::new(Mutex::new(Vec::new()));
        let (answers, record) = (ring_answers.clone(), ring_requests.clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) = msg
                else {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                };
                let ok =
                    target != Some(ring_peer) || answers.load(std::sync::atomic::Ordering::SeqCst);
                if target == Some(ring_peer) {
                    record.lock().push(tokio::time::Instant::now());
                }
                let answer = if ok {
                    store_contract(&store, key);
                    Answer::Reply(subscribed(msg, key))
                } else {
                    Answer::Reply(NetMessage::from(SubscribeMsg::Response {
                        id: *msg.id(),
                        instance_id: *key.id(),
                        result: SubscribeMsgResult::NotFound,
                        hop_count: 1,
                    }))
                };
                Step { hop: None, answer }
            },
        );
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));
        assert_eq!(add_ring_peer(&op_manager, 31001), ring_peer);

        // Twelve minutes, well past one 8-minute lease, with host-formation
        // refreshing the lease every minute and every ring attempt failing.
        let started = tokio::time::Instant::now();
        let mut evaluations = Vec::new();
        for _ in 0..12 {
            op_manager.ring.subscribe(key);
            evaluations.extend(
                observe_provisional_evaluations(
                    &op_manager,
                    &key,
                    std::time::Duration::from_secs(60),
                )
                .await,
            );
            evaluations.dedup();
        }
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "an unrepaired mark must not age out while the lease is kept alive"
        );
        assert_retried_at_the_cadence("kept alive", &evaluations, 3);
        let lease = std::time::Duration::from_secs(8 * 60);
        assert!(
            ring_requests.lock().iter().any(|at| *at - started > lease),
            "the upstream re-subscribe is still attempted after a lease duration: {:?}",
            ring_requests.lock()
        );

        // The ring peer starts answering: the next attempt repairs the lease.
        ring_answers.store(true, std::sync::atomic::Ordering::SeqCst);
        for _ in 0..(10 * 60) {
            if !op_manager.ring.is_subscription_provisional(&key) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        assert!(
            !op_manager.ring.is_subscription_provisional(&key),
            "a Subscribed from the ring peer repairs the lease"
        );
    }

    /// A failed early renewal through the ring keeps the provisional mark and
    /// puts the contract in the subscription backoff; the renewal loop then
    /// attempts it again.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn failed_ring_renewal_keeps_the_mark_and_enters_backoff() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-renewal-fails", gateway).await;
        let instance_id = ContractInstanceId::new([68u8; 32]);
        let key = contract(instance_id);
        let ring_peer: std::net::SocketAddr = "127.0.0.1:31001".parse().unwrap();
        // The gateway subscribes us; the ring peer answers every renewal NotFound.
        let ring_requests = Arc::new(Mutex::new(Vec::new()));
        let record = ring_requests.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                let answer = match msg {
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) => {
                        if target == Some(ring_peer) {
                            record.lock().push(tokio::time::Instant::now());
                            Answer::Reply(NetMessage::from(SubscribeMsg::Response {
                                id: *msg.id(),
                                instance_id: *key.id(),
                                result: SubscribeMsgResult::NotFound,
                                hop_count: 1,
                            }))
                        } else {
                            store_contract(&store, key);
                            Answer::Reply(subscribed(msg, key))
                        }
                    }
                    _ => Answer::DropWaiter,
                };
                Step { hop: None, answer }
            },
        );
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));

        assert_eq!(add_ring_peer(&op_manager, 31001), ring_peer);
        let attempts = |n: usize| {
            let ring_requests = ring_requests.clone();
            async move {
                for _ in 0..(5 * 60) {
                    if ring_requests.lock().len() >= n {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                panic!("fewer than {n} renewal attempts reached the ring peer");
            }
        };
        attempts(1).await;
        // Let the failed renewal task finish and record its outcome.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "a failed renewal must keep the mark"
        );
        assert!(
            !op_manager.ring.can_request_subscription(&key),
            "a failed renewal puts the contract in the subscription backoff"
        );
        // `can_request_subscription` above is the backoff check. The gap to
        // the next attempt is not asserted here: it is set by the provisional
        // retry cadence (pinned by `assert_retried_at_the_cadence` elsewhere),
        // not by the backoff.
        attempts(2).await;
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "still provisional after the second failure"
        );
    }

    /// A ring upstream that answers `Subscribed` and then drops before
    /// finalization may never have registered us (a hop answers before it
    /// registers the requester), so the lease IS provisional and is
    /// re-subscribed through the ring early.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn ring_upstream_dropping_before_finalize_is_provisional() {
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("sub-ring-upstream-drops", 3).await;
        let instance_id = ContractInstanceId::new([69u8; 32]);
        let key = contract(instance_id);
        let cm = op_manager.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                let answer = match msg {
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) => {
                        let target = target.expect("requests carry a target");
                        // The upstream answers, then its connection drops.
                        assert!(
                            cm.ring
                                .connection_manager
                                .prune_alive_connection(target)
                                .is_some()
                        );
                        store_contract(&store, key);
                        Answer::Reply(subscribed(msg, key))
                    }
                    _ => Answer::DropWaiter,
                };
                Step { hop: None, answer }
            },
        );
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscribed(&key));
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "a ring upstream that dropped before finalize may not have registered us"
        );
    }

    /// A provisional node that forwards a downstream's subscribe, answered by
    /// a ring upstream (which registers it as its downstream), has its lease
    /// repaired by that host-formation.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn forwarded_subscribe_answered_over_the_ring_repairs_the_lease() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-forward-repairs", gateway).await;
        // The hop admits the contract into its hosting cache before it
        // registers the downstream, so the body it fetches needs code on disk.
        let container = crate::operations::test_utils::make_test_contract(b"sub-bootstrap-repair");
        let key = container.key();
        let instance_id = *key.id();
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            "sub-bootstrap-forward-repairs",
            Some(container),
        );
        let downstream: std::net::SocketAddr = "127.0.0.1:31001".parse().unwrap();
        let upstream: std::net::SocketAddr = "127.0.0.1:31002".parse().unwrap();
        let forwarded_to = Arc::new(Mutex::new(Vec::new()));
        let record = forwarded_to.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) = msg
                else {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                };
                let target = target.expect("requests carry a target");
                if target != gateway_addr {
                    // Only a ring answer brings the body, so the hop below
                    // forwards instead of answering from a local copy.
                    record.lock().push(target);
                    store_contract(&store, key);
                }
                Step {
                    hop: None,
                    answer: Answer::Reply(subscribed(msg, key)),
                }
            },
        );
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));

        assert_eq!(add_ring_peer(&op_manager, 31001), downstream);
        assert_eq!(add_ring_peer(&op_manager, 31002), upstream);
        let _result = drive_relay_subscribe(
            &op_manager,
            Transaction::new::<SubscribeMsg>(),
            instance_id,
            3,
            VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
            false,
            downstream,
            false,
        )
        .await;
        assert_eq!(
            forwarded_to.lock().clone(),
            vec![upstream],
            "the hop forwards the downstream's subscribe over the ring"
        );
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        assert!(
            !op_manager.ring.is_subscription_provisional(&key),
            "a ring upstream answering a forwarded subscribe repairs the lease"
        );
    }

    /// An already-provisional lease whose ring renewal is answered by a peer
    /// that then drops before finalization is not repaired: it keeps its mark.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn provisional_lease_keeps_its_mark_when_the_ring_responder_drops() {
        let gateway_addr: std::net::SocketAddr = "127.0.0.1:31000".parse().unwrap();
        let gateway = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            gateway_addr,
        );
        let (op_manager, rx, _guards, store) =
            op_manager_with_gateway("sub-bootstrap-responder-drops", gateway).await;
        let instance_id = ContractInstanceId::new([74u8; 32]);
        let key = contract(instance_id);
        let node = op_manager.clone();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let record = targets.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) = msg
                else {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                };
                let target = target.expect("requests carry a target");
                record.lock().push(target);
                if target != gateway_addr {
                    // The ring responder answers, then its connection drops.
                    assert!(
                        node.ring
                            .connection_manager
                            .prune_alive_connection(target)
                            .is_some()
                    );
                }
                store_contract(&store, key);
                Step {
                    hop: None,
                    answer: Answer::Reply(subscribed(msg, key)),
                }
            },
        );
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());
        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscription_provisional(&key));

        let ring_peer = add_ring_peer(&op_manager, 31001);
        subscribe(&op_manager, instance_id, true).await;
        assert_eq!(targets.lock().last(), Some(&ring_peer));
        assert!(
            op_manager.ring.is_subscription_provisional(&key),
            "a responder that dropped before finalize does not repair the lease"
        );
    }

    /// (b) A subscription answered by a ring connection is NOT renewed early.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn ring_subscription_is_not_renewed_early() {
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("sub-ring-not-provisional", 3).await;
        let instance_id = ContractInstanceId::new([63u8; 32]);
        let key = contract(instance_id);
        let _seen = serve(&op_manager, rx, store, key);
        op_manager
            .ring
            .add_client_subscription(&instance_id, crate::client_events::ClientId::next());

        subscribe(&op_manager, instance_id, false).await;
        assert!(op_manager.ring.is_subscribed(&key));
        assert!(!op_manager.ring.is_subscription_provisional(&key));
        assert!(
            !op_manager.ring.contracts_needing_renewal().contains(&key),
            "a fresh lease answered by a ring peer waits for its renewal window"
        );
    }

    /// Run the hop driver for a request from `requester`, return its answers.
    async fn run_hop(
        op_manager: &Arc<OpManager>,
        rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        store: LocalStore,
        key: freenet_stdlib::prelude::ContractKey,
        requester: std::net::SocketAddr,
        originator_loopback: bool,
    ) -> Vec<(std::net::SocketAddr, SubscribeMsgResult)> {
        let seen = serve(op_manager, rx, store, key);
        let _result = drive_relay_subscribe(
            op_manager,
            Transaction::new::<SubscribeMsg>(),
            *key.id(),
            3,
            VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
            false,
            requester,
            originator_loopback,
        )
        .await;
        // The answer is fire-and-forget: let the scripted loop drain it.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        seen.lock().responses.clone()
    }

    /// (c) The gateway keeps answering `Subscribed` to a requester it reaches
    /// only over a transient link, on a local hit and after forwarding. That is
    /// the bootstrap path of an empty-ring node (#4361); answering NotFound
    /// would fail its subscribe outright.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn gateway_answers_a_transient_bootstrapping_requester_subscribed() {
        for (label, locally_stored) in [
            ("sub-transient-requester-local-hit", true),
            ("sub-transient-requester-forward", false),
        ] {
            let (op_manager, rx, _peers, _guards, store) =
                op_manager_with_peers_and_store(label, 3).await;
            let key = contract(ContractInstanceId::new([64u8; 32]));
            if locally_stored {
                store_contract(&store, key);
            }
            let requester: std::net::SocketAddr = "127.0.0.1:40000".parse().unwrap();
            assert!(
                op_manager
                    .ring
                    .connection_manager
                    .try_register_transient(requester, None)
            );
            let responses = run_hop(&op_manager, rx, store, key, requester, false).await;
            assert!(
                matches!(
                    responses.as_slice(),
                    [(to, SubscribeMsgResult::Subscribed { .. })] if *to == requester
                ),
                "{label}: {responses:?}"
            );
        }
    }

    /// (d) Originator loopback: a SUBSCRIBE the node routes to itself
    /// (`originator_loopback = true`) is still answered `Subscribed`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_loopback_is_answered_subscribed() {
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("sub-loopback-local-hit", 3).await;
        let key = contract(ContractInstanceId::new([65u8; 32]));
        store_contract(&store, key);
        let own = op_manager.ring.connection_manager.get_own_addr().unwrap();
        let responses = run_hop(&op_manager, rx, store, key, own, true).await;
        assert!(
            matches!(
                responses.as_slice(),
                [(to, SubscribeMsgResult::Subscribed { .. })] if *to == own
            ),
            "{responses:?}"
        );
    }
}

/// ANT-2026-QLQ8OSNJ: the SUBSCRIBE relay clamps the hops-to-live a sender
/// writes to this node's own limit before it forwards. Drives the real
/// `start_relay_subscribe` against a stubbed event loop.
#[cfg(test)]
mod relay_htl_clamp_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use std::time::Duration;

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relay_subscribe_clamps_an_oversized_wire_htl() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-subscribe-htl-clamp", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, _target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    htl, ..
                })) = &msg
                {
                    log.lock().push(*htl);
                }
                held.push(reply_tx);
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        let upstream: std::net::SocketAddr = "10.0.0.42:31337".parse().unwrap();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            ContractInstanceId::new([0x5a; 32]),
            usize::MAX,
            VisitedPeers::new(&tx),
            false,
            upstream,
            false,
        )
        .await
        .expect("the relay starts");
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !forwarded.lock().is_empty() {
                break;
            }
        }

        let max_htl = op_manager.ring.max_hops_to_live;
        assert_eq!(
            forwarded.lock().first().copied(),
            Some(max_htl - 1),
            "a wire HTL above max_hops_to_live must be clamped before it is \
             decremented and forwarded"
        );
    }
}

/// Relay admission and overload tests for `start_relay_subscribe` and
/// `drive_relay_subscribe`.
#[cfg(test)]
mod relay_subscribe_admission_tests {
    use super::*;
    use crate::node::WaiterReply;
    use crate::operations::relay_admission::{PER_SOURCE_CAP, Refusal};
    use crate::operations::route_attempt::driver_test_support::{
        op_manager_with_peers_and_store, overload_relay_lane,
    };
    use freenet_stdlib::prelude::{CodeHash, ContractKey, WrappedState};
    use std::net::SocketAddr;
    use std::time::Duration;

    fn upstream() -> SocketAddr {
        "10.0.0.88:31337".parse().unwrap()
    }

    /// When a remote source has filled `PER_SOURCE_CAP`, `start_relay_subscribe`
    /// refuses the request, removes the dedup entry, answers `NotFound` with
    /// clamped `hop_count`, and forwards nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_subscribe_refused_at_per_source_cap_answers_not_found_and_cleans_up() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-admission-refused", 3).await;
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under per-source cap")
            })
            .collect();

        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x88; 32]);

        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            usize::MAX,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("refusal returns Ok");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            !op_manager.active_relay_subscribe_txs.contains(&tx),
            "refused subscribe must remove tx from active_relay_subscribe_txs"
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
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                )
            })
            .collect();
        assert!(
            forwarded.is_empty(),
            "refused subscribe must not forward downstream: {forwarded:?}"
        );
        let replies: Vec<_> = msgs
            .iter()
            .filter_map(|(m, target)| {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    instance_id: got_id,
                    result,
                    hop_count,
                })) = m
                    && *id == tx
                    && *target == Some(upstream())
                {
                    Some((
                        *got_id,
                        matches!(result, SubscribeMsgResult::NotFound),
                        *hop_count,
                    ))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            replies,
            vec![(instance_id, true, 0)],
            "refused subscribe must answer NotFound with clamped hop_count"
        );
        drop(held);
    }

    /// An admitted `start_relay_subscribe` holds its permit while awaiting
    /// downstream and releases it on exit.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_subscribe_holds_permit_until_exit() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-admission-hold", 2).await;
        let forward_reply_tx = Arc::new(parking_lot::Mutex::new(None));
        let slot = forward_reply_tx.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, _target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    *slot.lock() = Some(reply_tx);
                } else {
                    held.push(reply_tx);
                }
            }
        });

        let held: Vec<_> = (0..(PER_SOURCE_CAP - 1))
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("under per-source cap")
            })
            .collect();

        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x89; 32]);
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("admitted subscribe starts");

        for _ in 0..60 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if forward_reply_tx.lock().is_some() {
                break;
            }
        }
        assert!(
            forward_reply_tx.lock().is_some(),
            "admitted subscribe must forward downstream"
        );
        assert_eq!(
            op_manager
                .relay_driver_admission
                .try_admit(upstream())
                .err(),
            Some(Refusal::SourceAtCap),
            "in-flight subscribe driver must hold its admission permit"
        );

        // Answer downstream so the driver exits and drops its guard.
        let reply_tx = forward_reply_tx.lock().take().expect("forward waiter");
        reply_tx
            .try_send(WaiterReply::Reply(NetMessage::from(
                SubscribeMsg::Response {
                    id: tx,
                    instance_id,
                    result: SubscribeMsgResult::NotFound,
                    hop_count: 2,
                },
            )))
            .expect("send downstream reply");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            op_manager
                .relay_driver_admission
                .try_admit(upstream())
                .is_ok(),
            "permit must be released when subscribe driver exits"
        );
        drop(held);
    }

    /// When the relay contract-handler lane is overloaded, a remote
    /// `drive_relay_subscribe` answers `NotFound` immediately instead of
    /// sleeping `CONTRACT_WAIT_TIMEOUT_MS` (2 s) and forwarding downstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_answers_not_found_immediately_on_overloaded_relay_lane() {
        let label = "relay-sub-overloaded-lane";
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 3).await;
        overload_relay_lane(label);

        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x8a; 32]);

        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Far less than CONTRACT_WAIT_TIMEOUT_MS (2000 ms).
        tokio::time::sleep(Duration::from_millis(100)).await;

        let msgs = sent.lock();
        let forwarded: Vec<_> = msgs
            .iter()
            .filter(|(m, _)| {
                matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                )
            })
            .collect();
        assert!(
            forwarded.is_empty(),
            "overloaded relay lane must not forward subscribe downstream"
        );
        let got_not_found = msgs.iter().any(|(m, target)| {
            matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    instance_id: got_id,
                    result: SubscribeMsgResult::NotFound,
                    ..
                })) if *id == tx && *got_id == instance_id && *target == Some(upstream())
            )
        });
        assert!(
            got_not_found,
            "overloaded relay lane must answer NotFound immediately: {:?}",
            *msgs
        );
    }

    /// Run a remote `start_relay_subscribe` for a contract whose state is on
    /// disk, from the ring peer `peers[0]`, and return the node, the contract
    /// key and the Subscribe messages the node sent (with their targets).
    async fn local_hit_subscribe(
        label: &str,
        with_code: bool,
    ) -> (
        Arc<OpManager>,
        ContractKey,
        std::net::SocketAddr,
        Vec<(NetMessage, Option<std::net::SocketAddr>)>,
    ) {
        local_hit_subscribe_with(label, with_code, false, false).await
    }

    /// [`local_hit_subscribe`]; with `late_overload` the relay lane starts
    /// refusing AFTER the local lookup was answered, so the admission query
    /// that follows it is the one refused.
    ///
    /// With `blocked_announce` the node-event channel is full, so any hosting
    /// announcement waits (up to 30s) until it is drained.
    async fn local_hit_subscribe_with(
        label: &str,
        with_code: bool,
        late_overload: bool,
        blocked_announce: bool,
    ) -> (
        Arc<OpManager>,
        ContractKey,
        std::net::SocketAddr,
        Vec<(NetMessage, Option<std::net::SocketAddr>)>,
    ) {
        let (op_manager, mut rx, _peers, _guards, store) = if blocked_announce {
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store_on(
                label,
                3,
                Some(1),
            )
            .await
        } else {
            op_manager_with_peers_and_store(label, 3).await
        };
        let container = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let key = container.key();
        *store.lock() = Some((key, WrappedState::new(vec![5u8; 64])));
        if with_code {
            crate::operations::route_attempt::driver_test_support::set_stored_contract(
                label,
                Some(container),
            );
        }
        let key_loc = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location")
            .distance(key_loc);
        // Keep the requester farther from the key than `own` to pin the
        // non-deferred local-hit admission arm.
        let requester = (30100u16..31000)
            .map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)))
            .find(|addr| crate::ring::Location::from_address(addr).distance(key_loc) > own_dist)
            .expect("an address farther from the key");
        let req_kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&requester),
            requester,
            req_kp.public().clone(),
            false,
        ));
        if blocked_announce {
            // Fill the one-slot node-event channel with another contract's
            // announcement so this contract's announcement has to wait.
            let filler = crate::operations::test_utils::make_test_contract(b"local-hit-filler");
            let _timed_out = tokio::time::timeout(
                Duration::from_secs(1),
                crate::operations::announce_contract_hosted(&op_manager, &filler.key()),
            )
            .await;
        }
        if late_overload {
            crate::operations::route_attempt::driver_test_support::slow_gets(
                label,
                Duration::from_secs(1),
            );
            let lane = label.to_string();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                overload_relay_lane(&lane);
            });
        }
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        let tx = Transaction::new::<SubscribeMsg>();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                // Only this request's own messages: a local hit may also start
                // a prompt re-root of its own (#6841), a separate transaction.
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_)))
                    && *crate::message::MessageStats::id(&msg) == tx
                {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            *key.id(),
            5,
            VisitedPeers::new(&tx),
            false,
            requester,
            false,
        )
        .await
        .expect("subscribe starts");
        tokio::time::sleep(Duration::from_secs(3)).await;
        let msgs = sent.lock().clone();
        (op_manager, key, requester, msgs)
    }

    fn sent_subscribed_to(
        msgs: &[(NetMessage, Option<std::net::SocketAddr>)],
        target: std::net::SocketAddr,
    ) -> bool {
        msgs.iter().any(|(m, t)| {
            *t == Some(target)
                && matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result: SubscribeMsgResult::Subscribed { .. },
                        ..
                    }))
                )
        })
    }

    fn forwarded_request_count(msgs: &[(NetMessage, Option<std::net::SocketAddr>)]) -> usize {
        msgs.iter()
            .filter(|(m, _)| {
                matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                )
            })
            .count()
    }

    /// Positive control: state AND code on disk, so the local hit hosts the
    /// contract, registers the requester and answers `Subscribed` without
    /// forwarding.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_hit_with_admissible_copy_answers_subscribed_and_registers() {
        let (op_manager, key, requester, msgs) =
            local_hit_subscribe("relay-local-hit-admitted", true).await;
        assert!(sent_subscribed_to(&msgs, requester), "{msgs:?}");
        assert_eq!(forwarded_request_count(&msgs), 0);
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        assert_eq!(op_manager.ring.subscribe_unadmitted_totals(), [0, 0, 0]);
    }

    /// A local copy without code is not a local hit: it is a miss and the
    /// subscribe routes onward like any miss. The node does not tell the
    /// requester it is subscribed and registers nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn state_without_code_is_a_local_miss_and_routes_onward() {
        let (op_manager, key, requester, msgs) =
            local_hit_subscribe("relay-local-hit-no-code", false).await;
        assert!(
            !sent_subscribed_to(&msgs, requester),
            "requester must not be told Subscribed by a node that registered nothing: {msgs:?}"
        );
        assert!(
            forwarded_request_count(&msgs) >= 1,
            "the subscribe must continue toward the key: {msgs:?}"
        );
        assert!(!op_manager.ring.has_downstream_subscribers(&key));
        assert!(!op_manager.ring.contract_in_use(&key));
        assert!(!op_manager.ring.is_hosting_contract(&key));
    }

    /// Lane overload on a local hit answers `NotFound` and does not forward
    /// (the overload rule), and is counted under its own cause.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn overloaded_lane_on_a_local_hit_answers_not_found_without_forwarding() {
        let label = "relay-local-hit-overloaded";
        overload_relay_lane(label);
        let (op_manager, key, requester, msgs) = local_hit_subscribe(label, true).await;
        assert!(!sent_subscribed_to(&msgs, requester), "{msgs:?}");
        assert_eq!(forwarded_request_count(&msgs), 0, "{msgs:?}");
        assert!(
            msgs.iter().any(|(m, t)| *t == Some(requester)
                && matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result: SubscribeMsgResult::NotFound,
                        ..
                    }))
                )),
            "{msgs:?}"
        );
        assert!(!op_manager.ring.has_downstream_subscribers(&key));
        // The lookup itself was refused, so no held contract is known: not counted.
        assert_eq!(op_manager.ring.subscribe_unadmitted_totals(), [0, 0, 0]);
    }

    /// A first admission on a local hit must not hold the reply behind the
    /// hosting announcement: with the node-event channel full (the announce
    /// waits up to 30s) the requester is still answered `Subscribed` and
    /// registered within the first seconds.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_hit_first_admission_replies_before_a_blocked_announce() {
        let (op_manager, key, requester, msgs) =
            local_hit_subscribe_with("relay-local-hit-blocked-announce", true, false, true).await;
        assert!(
            sent_subscribed_to(&msgs, requester),
            "Subscribed must be sent while the announce is still blocked: {msgs:?}"
        );
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        assert!(op_manager.ring.is_hosting_contract(&key));
    }

    /// The same when the lane refuses the admission query that follows a
    /// successful lookup: the arm in the local hit itself answers `NotFound`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn lane_refusing_the_admission_query_on_a_local_hit_answers_not_found() {
        let (op_manager, key, requester, msgs) =
            local_hit_subscribe_with("relay-local-hit-late-overload", true, true, false).await;
        assert!(!sent_subscribed_to(&msgs, requester), "{msgs:?}");
        assert_eq!(forwarded_request_count(&msgs), 0, "{msgs:?}");
        assert!(
            msgs.iter().any(|(m, t)| *t == Some(requester)
                && matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result: SubscribeMsgResult::NotFound,
                        ..
                    }))
                )),
            "{msgs:?}"
        );
        assert!(!op_manager.ring.has_downstream_subscribers(&key));
        assert_eq!(op_manager.ring.subscribe_unadmitted_totals(), [1, 0, 0]);
    }

    /// The forwarded path fetches the code when only the state is on disk,
    /// then registers: the code arrives (as the sub-op GET would deliver it)
    /// after the responder's `Subscribed`, so a finalize that checked only the
    /// state would register nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn forwarded_subscribe_fetches_missing_code_then_registers() {
        use crate::message::MessageStats;
        use crate::operations::route_attempt::driver_test_support::{
            Answer, Step, serve_attempts, set_stored_contract,
        };
        let label = "relay-fwd-fetches-code";
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        let container = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let key = container.key();
        *store.lock() = Some((key, WrappedState::new(vec![5u8; 64])));
        let requester = peers[0].socket_addr().expect("peer addr");
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, target| {
                log.lock().push((msg.clone(), target));
                let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) = msg
                else {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                };
                let code = container.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    set_stored_contract(label, Some(code));
                });
                Step {
                    hop: None,
                    answer: Answer::Reply(NetMessage::from(SubscribeMsg::Response {
                        id: *msg.id(),
                        instance_id: *key.id(),
                        result: SubscribeMsgResult::Subscribed { key },
                        hop_count: 1,
                    })),
                }
            },
        );
        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            *key.id(),
            5,
            VisitedPeers::new(&tx),
            false,
            requester,
            false,
        )
        .await
        .expect("subscribe starts");
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "the fetched code must let the node host the contract"
        );
        assert!(
            op_manager.ring.has_downstream_subscribers(&key),
            "the requester must be registered once the code arrived"
        );
        assert!(
            sent_subscribed_to(&sent.lock().clone(), requester),
            "the requester is answered Subscribed"
        );
    }

    /// Drive `host_recovered_contract` with state on disk, with or without
    /// code, and return the messages sent plus the node.
    async fn recovered(
        label: &str,
        with_code: bool,
    ) -> (
        Arc<OpManager>,
        ContractKey,
        std::net::SocketAddr,
        Vec<(NetMessage, Option<std::net::SocketAddr>)>,
    ) {
        let (op_manager, mut rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 2).await;
        let container = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let key = container.key();
        *store.lock() = Some((key, WrappedState::new(vec![6u8; 64])));
        if with_code {
            crate::operations::route_attempt::driver_test_support::set_stored_contract(
                label,
                Some(container),
            );
        }
        let requester = peers[0].socket_addr().expect("peer addr");
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });
        let mut recorder = crate::operations::subscribe::UnadmittedRecorder::new(&op_manager);
        host_recovered_contract(
            &op_manager,
            Transaction::new::<SubscribeMsg>(),
            key,
            requester,
            1,
            &mut recorder,
        )
        .await
        .expect("recovery answers");
        drop(recorder);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let msgs = sent.lock().clone();
        (op_manager, key, requester, msgs)
    }

    /// A recovered contract that cannot be hosted is answered `NotFound`, and
    /// nothing is registered, so the recovery re-roots nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn recovery_that_cannot_host_answers_not_found() {
        let (op_manager, key, requester, msgs) = recovered("relay-recovery-no-code", false).await;
        assert!(!sent_subscribed_to(&msgs, requester), "{msgs:?}");
        assert!(
            msgs.iter().any(|(m, t)| *t == Some(requester)
                && matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result: SubscribeMsgResult::NotFound,
                        ..
                    }))
                )),
            "{msgs:?}"
        );
        assert!(!op_manager.ring.has_downstream_subscribers(&key));
    }

    /// Positive control for the recovery tests: with code it answers
    /// `Subscribed` and registers the requester.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn recovery_that_can_host_answers_subscribed() {
        let (op_manager, key, requester, msgs) = recovered("relay-recovery-code", true).await;
        assert!(sent_subscribed_to(&msgs, requester), "{msgs:?}");
        assert!(op_manager.ring.has_downstream_subscribers(&key));
    }

    /// Originator loopback bypasses `relay_driver_admission` and queries the
    /// contract handler on `Priority::ClientLocal`, so a full relay lane or
    /// saturated admission cap cannot block the node's own local subscribe.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_subscribe_loopback_bypasses_admission_and_relay_lane_overload() {
        let label = "relay-sub-loopback-bypass";
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 2).await;
        overload_relay_lane(label);

        let container =
            crate::operations::test_utils::make_test_contract(b"relay-sub-loopback-bypass");
        let key = container.key();
        // The local hit admits the contract into the hosting cache, which needs
        // its code on disk.
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            "relay-sub-loopback-bypass",
            Some(container),
        );
        let instance_id = *key.id();
        *store.lock() = Some((key, WrappedState::new(vec![0x22u8; 32])));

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

        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            own_addr,
            true,
        )
        .await
        .expect("loopback subscribe starts");

        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            0,
            "loopback subscribe must not hit relay_driver_admission"
        );
        let got_subscribed = sent.lock().iter().any(|(m, target)| {
            matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    result: SubscribeMsgResult::Subscribed { key: got_key },
                    ..
                })) if *id == tx && *got_key == key && *target == Some(own_addr)
            )
        });
        assert!(
            got_subscribed,
            "loopback subscribe must succeed locally through overloaded relay lane: {:?}",
            *sent.lock()
        );
        drop(own_held);
    }

    /// A duplicate `SubscribeMsg::Request` is rejected at the dedup gate
    /// before touching `relay_driver_admission`, so it takes no slot and does
    /// not bump `refused_total`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_subscribe_duplicate_takes_no_permit() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-dup-no-permit", 2).await;
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, _msg, _target)) = rx.recv().await {
                held.push(reply_tx);
            }
        });

        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(upstream())
                    .expect("fill cap")
            })
            .collect();

        let tx = Transaction::new::<SubscribeMsg>();
        assert!(op_manager.active_relay_subscribe_txs.insert(tx));
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            ContractInstanceId::new([0x8d; 32]),
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("duplicate subscribe returns Ok");

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            0,
            "duplicate subscribe must not hit relay_driver_admission"
        );
        assert!(op_manager.active_relay_subscribe_txs.contains(&tx));
        drop(held);
    }

    /// Ordering pin: `start_relay_subscribe` must check dedup, then take the
    /// admission permit BEFORE bumping `RELAY_SUBSCRIBE_INFLIGHT` /
    /// `RELAY_SUBSCRIBE_SPAWNED_TOTAL`, constructing `RelaySubscribeInflightGuard`,
    /// recording `record_relayed_subscribe`, and spawning the driver.
    #[test]
    fn start_relay_subscribe_admission_precedes_counters_guard_and_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let cutoff = src.find("\n#[cfg(test)]").expect("test cutoff");
        let prod = &src[..cutoff];
        let start = prod
            .find("pub(crate) async fn start_relay_subscribe(")
            .expect("start_relay_subscribe");
        let end = prod[start..]
            .find("\n/// Pre-spawn RAII guard")
            .expect("end of start_relay_subscribe")
            + start;
        let body = &prod[start..end];

        let dedup = body
            .find("active_relay_subscribe_txs.insert(incoming_tx)")
            .expect("dedup");
        let dedup_guard = body
            .find("RelaySubscribeDedupGuard::new")
            .expect("dedup guard");
        let admit = body
            .find(".try_admit_logged(upstream_addr, \"subscribe\")")
            .expect("admit");
        let inflight = body
            .find("RELAY_SUBSCRIBE_INFLIGHT.fetch_add")
            .expect("inflight");
        let spawned = body
            .find("RELAY_SUBSCRIBE_SPAWNED_TOTAL.fetch_add")
            .expect("spawned");
        let guard = body
            .find("let guard = RelaySubscribeInflightGuard {")
            .expect("guard");
        let attr = body.find("record_relayed_subscribe()").expect("attr");
        let spawn = body
            .find("GlobalExecutor::spawn(run_relay_subscribe(")
            .expect("spawn");

        assert!(dedup < dedup_guard && dedup_guard < admit);
        assert!(admit < inflight && inflight < spawned && spawned < guard);
        assert!(guard < attr && attr < spawn);
    }

    /// If the relay lane becomes overloaded mid-wait (while waiting on an
    /// in-flight PUT after poll 1 returns `Missing`), poll 3 of
    /// `wait_for_inflight_put_for_relay` still detects `HandlerOverloaded` so
    /// `drive_relay_subscribe` answers `NotFound` instead of forwarding.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn wait_for_inflight_put_for_relay_detects_overload_on_later_poll() {
        let label = "relay-sub-overload-poll3";
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 2).await;
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x8e; 32]);
        // Hold an in-flight PUT guard so `drive_relay_subscribe` enters the
        // wait path rather than forwarding immediately (#6513).
        let _put_guard = op_manager.track_inflight_put(instance_id);
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Let polls 1 and 2 finish as Missing and enter the 2 s wait.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            sent.lock().is_empty(),
            "should still be waiting on poll 2/3"
        );

        // Now overload the relay lane and wake the waiter before the 2 s timeout.
        overload_relay_lane(label);
        op_manager.notify_contract_stored(&ContractKey::from_id_and_code(
            instance_id,
            CodeHash::new([0x8e; 32]),
        ));
        tokio::time::sleep(Duration::from_millis(50)).await;

        let msgs = sent.lock();
        assert!(
            !msgs.iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
            )),
            "later-poll HandlerOverloaded must not forward downstream: {:?}",
            *msgs
        );
        assert!(
            msgs.iter().any(|(m, target)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    result: SubscribeMsgResult::NotFound,
                    ..
                })) if *id == tx && *target == Some(upstream())
            )),
            "later-poll HandlerOverloaded must answer NotFound: {:?}",
            *msgs
        );
    }

    type SentSubMessages = Arc<parking_lot::Mutex<Vec<(NetMessage, Option<SocketAddr>)>>>;

    enum TestHandlerMode {
        DropResponder,
        DropChannel,
        HoldSilent,
    }

    async fn build_with_handler(
        id: &str,
        mode: TestHandlerMode,
    ) -> (Arc<OpManager>, SentSubMessages, Box<dyn std::any::Any>) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let crate::node::EventLoopNotificationsReceiver {
            notifications_receiver,
            mut op_execution_receiver,
        } = notification_rx;
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        match mode {
            TestHandlerMode::DropChannel => {
                drop(ch_channel);
            }
            TestHandlerMode::DropResponder => {
                tokio::spawn(async move {
                    while let Ok((ev_id, _event, _priority)) = ch_channel.recv_from_sender().await {
                        ch_channel.drop_waiting_response(ev_id);
                    }
                });
            }
            TestHandlerMode::HoldSilent => {
                tokio::spawn(async move {
                    while ch_channel.recv_from_sender().await.is_ok() {
                        // Intentionally keep waiting_responses open until timeout.
                    }
                });
            }
        }
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = op_execution_receiver.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:12000".parse().unwrap());
        let kp = crate::transport::TransportKeypair::new();
        let peer_addr: SocketAddr = "127.0.0.1:30100".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.25),
            peer_addr,
            kp.public().clone(),
            false,
        ));
        let guards: Box<dyn std::any::Any> = Box::new((
            notifications_receiver,
            result_router_rx,
            wait_for_event,
            task_monitor,
        ));
        (op_manager, sent, guards)
    }

    /// When the relay contract handler drops a waiter (`NoEvHandlerResponse`),
    /// `has_contract_for_relay` maps it to `HandlerOverloaded` and the relay
    /// answers `NotFound` immediately without forwarding downstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_relay_subscribe_answers_not_found_on_handler_drop() {
        let (op_manager, sent, _guards) =
            build_with_handler("relay-sub-handler-drop-nf", TestHandlerMode::DropResponder).await;
        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x8f; 32]);
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let msgs = sent.lock();
        assert!(
            !msgs.iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
            )),
            "NoEvHandlerResponse must not forward downstream: {:?}",
            *msgs
        );
        assert!(
            msgs.iter().any(|(m, target)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    instance_id: got_id,
                    result: SubscribeMsgResult::NotFound,
                    ..
                })) if *id == tx && *got_id == instance_id && *target == Some(upstream())
            )),
            "NoEvHandlerResponse must answer NotFound immediately: {:?}",
            *msgs
        );
    }

    /// When the contract-handler channel closes (`ChannelDropped`),
    /// `drive_relay_subscribe` returns `Err` and `run_relay_subscribe` sends
    /// a compensating `NotFound` upstream rather than hanging for `OPERATION_TTL`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_relay_subscribe_sends_compensating_not_found_on_closed_handler_channel() {
        let (op_manager, sent, _guards) =
            build_with_handler("relay-sub-handler-closed-nf", TestHandlerMode::DropChannel).await;
        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x92; 32]);
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let msgs = sent.lock();
        assert!(
            msgs.iter().any(|(m, target)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    instance_id: got_id,
                    result: SubscribeMsgResult::NotFound,
                    ..
                })) if *id == tx && *got_id == instance_id && *target == Some(upstream())
            )),
            "closed handler channel must trigger compensating NotFound from run_relay_subscribe: {:?}",
            *msgs
        );
    }

    /// When the contract handler holds the responder open past the timeout
    /// (`ContractError::HandlerTimeout`), `has_contract_for_relay` maps it to
    /// `LocalContractWait::HandlerOverloaded` for remote relays
    /// (`!originator_loopback`) and propagates `Err(OpError::ContractError(HandlerTimeout))`
    /// for local loopback (`originator_loopback == true`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn has_contract_for_relay_maps_handler_timeout_by_loopback_mode() {
        let (op_manager, _sent, _guards) =
            build_with_handler("relay-sub-handler-timeout", TestHandlerMode::HoldSilent).await;
        let instance_id = ContractInstanceId::new([0x93; 32]);

        let relay_start = tokio::time::Instant::now();
        let relay_res = super::super::has_contract_for_relay(&op_manager, instance_id, false).await;
        let relay_elapsed = relay_start.elapsed();
        assert!(
            relay_elapsed >= crate::config::OPERATION_TTL,
            "relay check must actually hit HandlerTimeout, elapsed {relay_elapsed:?}"
        );
        assert!(
            matches!(
                relay_res,
                Ok(super::super::LocalContractWait::HandlerOverloaded)
            ),
            "remote relay HandlerTimeout must map to HandlerOverloaded, got {}",
            match relay_res {
                Ok(super::super::LocalContractWait::Found(_)) => "Ok(Found)".to_string(),
                Ok(super::super::LocalContractWait::Missing) => "Ok(Missing)".to_string(),
                Ok(super::super::LocalContractWait::HandlerOverloaded) =>
                    "Ok(HandlerOverloaded)".to_string(),
                Err(err) => format!("Err({err})"),
            }
        );

        let loopback_start = tokio::time::Instant::now();
        let loopback_res =
            super::super::has_contract_for_relay(&op_manager, instance_id, true).await;
        let loopback_elapsed = loopback_start.elapsed();
        assert!(
            loopback_elapsed >= crate::config::OPERATION_TTL,
            "loopback check must actually hit HandlerTimeout, elapsed {loopback_elapsed:?}"
        );
        assert!(
            matches!(
                loopback_res,
                Err(crate::operations::OpError::ContractError(
                    crate::contract::ContractError::HandlerTimeout(_)
                ))
            ),
            "originator loopback HandlerTimeout must propagate Err(HandlerTimeout), got {}",
            match loopback_res {
                Ok(super::super::LocalContractWait::Found(_)) => "Ok(Found)".to_string(),
                Ok(super::super::LocalContractWait::Missing) => "Ok(Missing)".to_string(),
                Ok(super::super::LocalContractWait::HandlerOverloaded) =>
                    "Ok(HandlerOverloaded)".to_string(),
                Err(err) => format!("Err({err})"),
            }
        );
    }

    /// `handle_unsubscribe_inbound` is gated by `relay_driver_admission`: a
    /// remote source already at `PER_SOURCE_CAP` is refused before touching
    /// the contract handler.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn handle_unsubscribe_inbound_respects_relay_driver_admission() {
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store("relay-unsub-admission", 1).await;
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        let peer_key = crate::ring::interest::PeerKey::from(peers[0].pub_key.clone());

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x90; 32]),
            CodeHash::new([0x91; 32]),
        );
        *store.lock() = Some((key, WrappedState::new(vec![0x33u8; 16])));
        let _ = op_manager
            .ring
            .add_downstream_subscriber(&key, peer_key.clone());
        assert!(op_manager.ring.has_downstream_subscribers(&key));

        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(peer_addr)
                    .expect("fill cap")
            })
            .collect();

        let tx = Transaction::new::<SubscribeMsg>();
        super::super::handle_unsubscribe_inbound(&op_manager, tx, *key.id(), Some(peer_addr)).await;

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "unsubscribe from saturated source must be refused by relay_driver_admission"
        );
        assert!(
            op_manager.ring.has_downstream_subscribers(&key),
            "refused unsubscribe must not touch downstream state"
        );

        // Once a permit frees up, unsubscribe succeeds normally.
        drop(held);
        super::super::handle_unsubscribe_inbound(&op_manager, tx, *key.id(), Some(peer_addr)).await;
        assert!(
            !op_manager.ring.has_downstream_subscribers(&key),
            "admitted unsubscribe must remove downstream subscriber"
        );
    }

    /// A remote subscribe whose `upstream_addr` equals `own_addr` (with
    /// `originator_loopback = false`) must still be subject to
    /// `relay_driver_admission` and relay-lane overload shedding.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn start_relay_subscribe_non_loopback_matching_own_addr_is_not_exempt() {
        let label = "relay-sub-non-loopback-own-addr";
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 2).await;
        overload_relay_lane(label);

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x93; 32]),
            CodeHash::new([0x94; 32]),
        );
        let instance_id = *key.id();
        *store.lock() = Some((key, WrappedState::new(vec![0x44u8; 32])));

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

        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let tx_refused = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx_refused,
            instance_id,
            5,
            VisitedPeers::new(&tx_refused),
            false,
            own_addr,
            false,
        )
        .await
        .expect("refused subscribe returns Ok");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "non-loopback subscribe matching own_addr must still hit relay_driver_admission"
        );

        // Free admission and verify the overloaded relay lane still sheds it
        // rather than bypassing on Priority::ClientLocal.
        drop(own_held);
        let tx_shed = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx_shed,
            instance_id,
            5,
            VisitedPeers::new(&tx_shed),
            false,
            own_addr,
            false,
        )
        .await
        .expect("admitted subscribe starts");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let msgs = sent.lock();
        assert!(
            !msgs.iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { id, .. }))
                    if *id == tx_shed
            )),
            "non-loopback subscribe matching own_addr must not forward on overloaded relay lane: {:?}",
            *msgs
        );
        assert!(
            msgs.iter().any(|(m, target)| *target == Some(own_addr)
                && matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        id,
                        result: SubscribeMsgResult::NotFound,
                        ..
                    })) if *id == tx_shed
                )),
            "non-loopback subscribe matching own_addr must shed on overloaded relay lane to Some(own_addr): {:?}",
            *msgs
        );
    }

    /// `handle_unsubscribe_inbound` with a remote `Some(addr)` source that
    /// matches `own_addr` is still subject to `relay_driver_admission` AND runs
    /// its local contract lookup on `Priority::NetworkRelay` (only `None` is
    /// loopback).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn handle_unsubscribe_inbound_remote_matching_own_addr_is_not_exempt() {
        let label = "relay-unsub-own-addr-remote";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(label, 1).await;
        overload_relay_lane(label);
        let peer_addr = peers[0].socket_addr().expect("peer addr");
        let peer_key = crate::ring::interest::PeerKey::from(peers[0].pub_key.clone());
        // Simulate `own_addr == peer_addr` while `peers[0]` is a real connected
        // downstream subscriber so reverting to `source_addr == get_own_addr()`
        // would both bypass admission and remove the subscriber via ClientLocal.
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(peer_addr);
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x95; 32]),
            CodeHash::new([0x96; 32]),
        );
        *store.lock() = Some((key, WrappedState::new(vec![0x55u8; 16])));
        let _ = op_manager
            .ring
            .add_downstream_subscriber(&key, peer_key.clone());
        assert!(op_manager.ring.has_downstream_subscribers(&key));

        let held: Vec<_> = (0..PER_SOURCE_CAP)
            .map(|_| {
                op_manager
                    .relay_driver_admission
                    .try_admit(peer_addr)
                    .expect("fill peer_addr cap")
            })
            .collect();

        let tx = Transaction::new::<SubscribeMsg>();
        super::super::handle_unsubscribe_inbound(&op_manager, tx, *key.id(), Some(peer_addr)).await;

        assert_eq!(
            op_manager.relay_driver_admission.refused_total(),
            1,
            "remote unsubscribe matching own_addr must not bypass relay_driver_admission"
        );
        drop(held);

        // Once admitted, an overloaded relay lane must still shed the
        // `has_contract_for_relay` lookup on `Priority::NetworkRelay` rather
        // than bypassing on `ClientLocal` and removing `peer_key`.
        let tx2 = Transaction::new::<SubscribeMsg>();
        super::super::handle_unsubscribe_inbound(&op_manager, tx2, *key.id(), Some(peer_addr))
            .await;
        assert!(
            op_manager.ring.has_downstream_subscribers(&key),
            "admitted remote unsubscribe matching own_addr must shed on overloaded relay lane"
        );
    }

    /// `finalize_host_subscribe` with `requester_addr == own_addr` and
    /// `originator_loopback == false` must query the contract handler on
    /// `Priority::NetworkRelay`, so an overloaded relay lane prevents local
    /// subscription registration instead of bypassing on `ClientLocal`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn finalize_host_subscribe_non_loopback_matching_own_addr_uses_relay_lane() {
        let label = "finalize-host-sub-own-addr-non-lb";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(label, 1).await;
        overload_relay_lane(label);

        let own_addr = op_manager
            .ring
            .connection_manager
            .get_own_addr()
            .expect("own addr");
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x97; 32]),
            CodeHash::new([0x98; 32]),
        );
        *store.lock() = Some((key, WrappedState::new(vec![0x66u8; 16])));

        let tx = Transaction::new::<SubscribeMsg>();
        super::super::finalize_host_subscribe(
            &op_manager,
            key,
            own_addr,
            None,
            None,
            false,
            &tx,
            " (non-loopback own_addr test)",
        )
        .await;

        assert!(
            !op_manager.ring.is_subscribed(&key),
            "non-loopback finalize_host_subscribe matching own_addr must shed on overloaded relay lane"
        );
    }

    /// Regression test for #6513: an intermediate relay hop with NO in-flight
    /// PUT for `instance_id` must forward `SubscribeMsg::Request` downstream
    /// immediately rather than sleeping `CONTRACT_WAIT_TIMEOUT_MS` (2 s).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_forwards_immediately_without_inflight_put() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-no-inflight-put-fast", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        let instance_id = ContractInstanceId::new([0x99; 32]);
        // Hold an in-flight PUT for an UNRELATED contract to verify per-contract
        // isolation: only a PUT for `instance_id` itself may trigger the wait.
        let _unrelated_put = op_manager.track_inflight_put(ContractInstanceId::new([0x9a; 32]));
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Advance far less than CONTRACT_WAIT_TIMEOUT_MS (2000 ms).
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            !forwarded.lock().is_empty(),
            "relay subscribe with no in-flight PUT must forward immediately without sleeping \
             CONTRACT_WAIT_TIMEOUT_MS (2 s)"
        );
        assert_eq!(
            op_manager.contract_waiters_count(),
            0,
            "fast path without an in-flight PUT must not allocate a contract_waiters entry"
        );
    }

    /// Regression test for #6513: when a PUT for `instance_id` IS in flight,
    /// `drive_relay_subscribe` waits for `notify_contract_stored` (up to
    /// `CONTRACT_WAIT_TIMEOUT_MS`) and fulfills locally without forwarding.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_waits_for_inflight_put_and_fulfills_locally() {
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("relay-sub-waits-inflight-put", 3).await;
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let container =
            crate::operations::test_utils::make_test_contract(b"relay-sub-waits-inflight-put");
        let key = container.key();
        // The local hit admits the contract into the hosting cache, which needs
        // its code on disk.
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            "relay-sub-waits-inflight-put",
            Some(container),
        );
        let instance_id = *key.id();
        let put_guard = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Subscribe must wait while the PUT for `instance_id` is in flight.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            sent.lock().is_empty(),
            "relay subscribe must wait for in-flight PUT instead of forwarding early: {:?}",
            *sent.lock()
        );

        // Complete the PUT locally within CONTRACT_WAIT_TIMEOUT_MS while the
        // outer PUT guard is STILL held: proves `notifier` wakes the waiter
        // without relying on `done_rx` closing (#6513).
        *store.lock() = Some((key, WrappedState::new(vec![0x77u8; 32])));
        op_manager.notify_contract_stored(&key);
        tokio::time::sleep(Duration::from_millis(50)).await;

        {
            let msgs = sent.lock();
            assert!(
                !msgs.iter().any(|(m, _)| matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                )),
                "relay subscribe fulfilled by in-flight PUT must not forward downstream: {:?}",
                *msgs
            );
            assert!(
                msgs.iter().any(|(m, target)| {
                    *target == Some(upstream())
                        && matches!(
                            m,
                            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                                id,
                                result: SubscribeMsgResult::Subscribed { key: got_key },
                                ..
                            })) if *id == tx && *got_key == key
                        )
                }),
                "relay subscribe must answer Subscribed via notifier even while outer PUT guard is still held: {:?}",
                *msgs
            );
        }
        drop(put_guard);
    }

    /// Boundary test for #6513: if an in-flight PUT fails or is cancelled and
    /// drops its guard without storing the contract, a waiting relay subscribe
    /// wakes immediately and forwards downstream instead of waiting out the
    /// remaining `CONTRACT_WAIT_TIMEOUT_MS`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_wakes_and_forwards_when_inflight_put_drops_without_storing() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-put-drop-wakes", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let instance_id = ContractInstanceId::new([0x9d; 32]);
        let put_guard = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            forwarded.lock().is_empty(),
            "should still be waiting while PUT guard is held"
        );

        // Simulate PUT error/cancel: drop guard without storing or notifying.
        drop(put_guard);
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            !forwarded.lock().is_empty(),
            "dropping the last in-flight PUT guard must wake waiting subscribe immediately \
             (total elapsed 150 ms << CONTRACT_WAIT_TIMEOUT_MS)"
        );
    }

    /// Boundary test for #6513: once an in-flight PUT guard has dropped, a
    /// subsequent relay subscribe for the same contract does not wait.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_does_not_wait_after_inflight_put_guard_dropped() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-after-put-drop", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let instance_id = ContractInstanceId::new([0x9e; 32]);
        let put_guard = op_manager.track_inflight_put(instance_id);
        drop(put_guard);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !forwarded.lock().is_empty(),
            "subsequent subscribe after dropped PUT guard must forward immediately"
        );
    }

    /// Boundary test for #6513: with two concurrent in-flight PUTs for the same
    /// contract, dropping the first guard does not wake or short-circuit a
    /// waiting relay subscribe while the second PUT is still in flight.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_concurrent_inflight_puts_keep_waiting_until_last_drops() {
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("relay-sub-concurrent-puts", 3).await;
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let container =
            crate::operations::test_utils::make_test_contract(b"relay-sub-concurrent-puts");
        let key = container.key();
        // The local hit admits the contract into the hosting cache, which needs
        // its code on disk.
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            "relay-sub-concurrent-puts",
            Some(container),
        );
        let instance_id = *key.id();
        let g1 = op_manager.track_inflight_put(instance_id);
        let g2 = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(50)).await;
        // First PUT fails and drops its guard; second PUT is still running.
        drop(g1);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            sent.lock().is_empty(),
            "dropping one of two concurrent PUT guards must not end the wait: {:?}",
            *sent.lock()
        );

        // Second PUT succeeds and stores the contract while `g2` is still held,
        // proving `notifier` wakes the waiter even before `g2` drops.
        *store.lock() = Some((key, WrappedState::new(vec![0x88u8; 32])));
        op_manager.notify_contract_stored(&key);
        tokio::time::sleep(Duration::from_millis(50)).await;

        {
            let msgs = sent.lock();
            assert!(
                !msgs.iter().any(|(m, _)| matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                )),
                "must not forward once second concurrent PUT stores: {:?}",
                *msgs
            );
            assert!(
                msgs.iter().any(|(m, target)| {
                    *target == Some(upstream())
                        && matches!(
                            m,
                            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                                id,
                                result: SubscribeMsgResult::Subscribed { key: got_key },
                                ..
                            })) if *id == tx && *got_key == key
                        )
                }),
                "must fulfill locally once second concurrent PUT stores: {:?}",
                *msgs
            );
        }
        drop(g2);
    }

    /// End-to-end wiring test for #6513: a real `put::put_contract` call
    /// suspended in the contract handler holds the in-flight PUT tracker so a
    /// concurrent `start_relay_subscribe` waits for it and fulfills locally
    /// once `PutResponse` completes.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_waits_for_real_put_contract_and_fulfills_locally() {
        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, RelatedContracts,
            WrappedContract,
        };

        let config_args = crate::config::ConfigArgs {
            id: Some("relay-sub-real-put-contract".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let crate::node::EventLoopNotificationsReceiver {
            notifications_receiver,
            mut op_execution_receiver,
        } = notification_rx;
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();

        let (put_started_tx, put_started_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_put_tx, release_put_rx) = tokio::sync::oneshot::channel::<()>();
        let stored_slot: Arc<parking_lot::Mutex<Option<(ContractKey, WrappedState)>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let stored_for_handler = stored_slot.clone();

        tokio::spawn(async move {
            let mut put_started_tx = Some(put_started_tx);
            let mut release_put_rx = Some(release_put_rx);
            let mut deferred_put: Option<(_, ContractKey, WrappedState)> = None;
            loop {
                tokio::select! {
                    _ = async {
                        if let Some(rx) = release_put_rx.as_mut() {
                            if rx.await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }, if deferred_put.is_some() => {
                        release_put_rx = None;
                        if let Some((ev_id, key, state)) = deferred_put.take() {
                            *stored_for_handler.lock() = Some((key, state.clone()));
                            if ch_channel
                                .send_to_sender(
                                    ev_id,
                                    ContractHandlerEvent::PutResponse {
                                        new_value: Ok(state),
                                        state_changed: true,
                                    },
                                )
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    res = ch_channel.recv_from_sender() => {
                        let Ok((ev_id, event, _priority)) = res else {
                            break;
                        };
                        #[allow(clippy::wildcard_enum_match_arm)]
                        match event {
                            ContractHandlerEvent::PutQuery { key, state, .. } => {
                                deferred_put = Some((ev_id, key, state));
                                if let Some(tx) = put_started_tx.take() {
                                    tx.send(()).expect("put_started_rx alive");
                                }
                            }
                            ContractHandlerEvent::GetQuery { instance_id, .. } => {
                                let found = stored_for_handler
                                    .lock()
                                    .as_ref()
                                    .filter(|(k, _)| *k.id() == instance_id)
                                    .cloned();
                                let resp = match found {
                                    Some((key, state)) => ContractHandlerEvent::GetResponse {
                                        key: Some(key),
                                        response: Ok(StoreResponse {
                                            state: Some(state),
                                            // Code on disk: the local hit admits the
                                            // contract into the hosting cache.
                                            contract: Some(
                                                crate::operations::test_utils::make_test_contract(
                                                    b"stored-code",
                                                ),
                                            ),
                                        }),
                                    },
                                    None => ContractHandlerEvent::GetResponse {
                                        key: None,
                                        response: Ok(StoreResponse {
                                            state: None,
                                            contract: None,
                                        }),
                                    },
                                };
                                if ch_channel.send_to_sender(ev_id, resp).await.is_err() {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = op_execution_receiver.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:12100".parse().unwrap());
        let kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.35),
            "127.0.0.1:30200".parse().unwrap(),
            kp.public().clone(),
            false,
        ));
        let _guards: Box<dyn std::any::Any> = Box::new((
            notifications_receiver,
            result_router_rx,
            wait_for_event,
            task_monitor,
        ));

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![
                0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
            ])),
            Parameters::from(vec![1, 2, 3]),
        )));
        let key = contract.key();
        let instance_id = *key.id();

        let op_for_put = op_manager.clone();
        let put_task = tokio::spawn(async move {
            crate::operations::put::put_contract(
                &op_for_put,
                key,
                WrappedState::new(vec![0x42u8; 16]),
                RelatedContracts::default(),
                &contract,
                crate::contract::Priority::NetworkRelay,
                crate::contract::PutOrigin::RelayedPutStore,
            )
            .await
        });

        put_started_rx.await.expect("put_contract reached handler");
        assert!(
            op_manager.has_inflight_put(&instance_id),
            "suspended put_contract must mark instance_id as in-flight"
        );

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            sent.lock().is_empty(),
            "subscribe must wait while real put_contract is suspended: {:?}",
            *sent.lock()
        );

        // Release put_contract; it stores, calls notify_contract_stored, and
        // drops its guard.
        release_put_tx
            .send(())
            .expect("handler still awaiting release gate");
        put_task
            .await
            .expect("put task join")
            .expect("put_contract succeeds");
        assert!(
            !op_manager.has_inflight_put(&instance_id),
            "completed put_contract must clear in-flight tracker"
        );

        tokio::time::sleep(Duration::from_millis(50)).await;
        let msgs = sent.lock();
        assert!(
            !msgs.iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
            )),
            "subscribe must not forward once real put_contract completes: {:?}",
            *msgs
        );
        assert!(
            msgs.iter().any(|(m, target)| {
                *target == Some(upstream())
                    && matches!(
                        m,
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                            id,
                            result: SubscribeMsgResult::Subscribed { key: got_key },
                            ..
                        })) if *id == tx && *got_key == key
                    )
            }),
            "subscribe must fulfill locally once real put_contract completes: {:?}",
            *msgs
        );
    }

    /// Boundary test for #6513: a hung in-flight PUT held past
    /// `CONTRACT_WAIT_TIMEOUT_MS` (2 s) must not stall relay SUBSCRIBE
    /// indefinitely; once the timeout expires, SUBSCRIBE forwards downstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_times_out_and_forwards_when_inflight_put_hangs() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-hung-put-timeout", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let instance_id = ContractInstanceId::new([0xa1; 32]);
        let _hung_guard = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Still waiting just before CONTRACT_WAIT_TIMEOUT_MS.
        tokio::time::sleep(Duration::from_millis(
            crate::operations::subscribe::CONTRACT_WAIT_TIMEOUT_MS - 100,
        ))
        .await;
        assert!(
            forwarded.lock().is_empty(),
            "must remain waiting before CONTRACT_WAIT_TIMEOUT_MS elapses"
        );

        // Once the deadline expires, SUBSCRIBE must forward downstream.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !forwarded.lock().is_empty(),
            "must forward downstream after CONTRACT_WAIT_TIMEOUT_MS elapses"
        );
    }

    /// Regression test for #6513: when PUT gen 1 drops without storing (e.g.
    /// `RequestCodeHash -> NeedCode`) and PUT gen 2 immediately takes over,
    /// `wait_for_inflight_put_for_relay` follows gen 2 under the same deadline
    /// and fulfills locally instead of forwarding prematurely.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_follows_sequential_replacement_put_under_single_deadline() {
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("relay-sub-replacement-put", 3).await;
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let container =
            crate::operations::test_utils::make_test_contract(b"relay-sub-replacement-put");
        let key = container.key();
        // The local hit admits the contract into the hosting cache, which needs
        // its code on disk.
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            "relay-sub-replacement-put",
            Some(container),
        );
        let instance_id = *key.id();
        let gen1_guard = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(sent.lock().is_empty());

        // Gen 1 drops without storing, and gen 2 starts immediately (sequential
        // turnover, new watch sender).
        drop(gen1_guard);
        let gen2_guard = op_manager.track_inflight_put(instance_id);

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            sent.lock().is_empty(),
            "subscribe must continue waiting for replacement PUT gen 2: {:?}",
            *sent.lock()
        );

        // Gen 2 stores the contract while its guard is still held.
        *store.lock() = Some((key, WrappedState::new(vec![0x55u8; 32])));
        op_manager.notify_contract_stored(&key);
        tokio::time::sleep(Duration::from_millis(50)).await;

        {
            let msgs = sent.lock();
            assert!(
                !msgs.iter().any(|(m, _)| matches!(
                    m,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                )),
                "must not forward when replacement PUT gen 2 stores: {:?}",
                *msgs
            );
            assert!(
                msgs.iter().any(|(m, target)| {
                    *target == Some(upstream())
                        && matches!(
                            m,
                            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                                id,
                                result: SubscribeMsgResult::Subscribed { key: got_key },
                                ..
                            })) if *id == tx && *got_key == key
                        )
                }),
                "must fulfill locally once replacement PUT gen 2 stores: {:?}",
                *msgs
            );
        }
        drop(gen2_guard);
    }

    /// Regression test for #6513: sequential replacement PUTs must share a
    /// SINGLE `CONTRACT_WAIT_TIMEOUT_MS` (2 s) deadline rather than resetting
    /// the budget on each generation turnover. Gen 1 holds for 1500 ms and
    /// drops; gen 2 immediately takes over and stays held; subscribe must time
    /// out and forward by 2100 ms total (600 ms into gen 2), proving the
    /// deadline did NOT reset to 1500 + 2000 = 3500 ms.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_replacement_put_shares_single_deadline() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-replacement-single-deadline", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let instance_id = ContractInstanceId::new([0xa9; 32]);
        let gen1_guard = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Burn 1500 ms of the 2000 ms budget on gen 1, then replace with gen 2.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(
            forwarded.lock().is_empty(),
            "must still be waiting on gen 1 at 1500 ms"
        );
        drop(gen1_guard);
        let _gen2_guard = op_manager.track_inflight_put(instance_id);

        // At 1800 ms total (300 ms into gen 2), remaining budget is ~200 ms.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            forwarded.lock().is_empty(),
            "must still be waiting on gen 2 at 1800 ms total (< 2000 ms)"
        );

        // At 2100 ms total (600 ms into gen 2), the shared 2000 ms deadline has
        // elapsed even though gen 2 is still held.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !forwarded.lock().is_empty(),
            "subscribe must time out and forward at 2100 ms total rather than resetting the 2 s \
             deadline when gen 2 replaced gen 1"
        );
    }

    /// Boundary test for #6513: with two concurrent PUT guards, dropping the
    /// first keeps waiting, and dropping the second without storing wakes the
    /// waiting subscribe promptly and forwards downstream.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_concurrent_puts_both_drop_wakes_and_forwards() {
        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-concurrent-both-drop", 3).await;
        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let instance_id = ContractInstanceId::new([0xa4; 32]);
        let g1 = op_manager.track_inflight_put(instance_id);
        let g2 = op_manager.track_inflight_put(instance_id);

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(g1);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            forwarded.lock().is_empty(),
            "must keep waiting while second guard is held"
        );

        drop(g2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !forwarded.lock().is_empty(),
            "dropping the last guard without storing must wake and forward promptly (200 ms << 2 s)"
        );
    }

    /// Regression test for #6513: if a PUT starts and finishes storing while
    /// poll 1's `GetQuery` is suspended in the contract handler (so poll 1
    /// returns `Missing` and `inflight_puts` is already empty when poll 1
    /// resumes), `contract_store_seq` triggers poll 2 with 0 ms sleep and
    /// fulfills locally.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_poll1_race_finds_contract_stored_during_poll1() {
        use crate::contract::{ContractHandlerEvent, StoreResponse};

        let config_args = crate::config::ConfigArgs {
            id: Some("relay-sub-poll1-race".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let crate::node::EventLoopNotificationsReceiver {
            notifications_receiver,
            mut op_execution_receiver,
        } = notification_rx;
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();

        let (poll1_arrived_tx, poll1_arrived_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_poll1_tx, release_poll1_rx) = tokio::sync::oneshot::channel::<()>();
        let stored_slot: Arc<parking_lot::Mutex<Option<(ContractKey, WrappedState)>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let stored_for_handler = stored_slot.clone();

        tokio::spawn(async move {
            let mut poll1_arrived_tx = Some(poll1_arrived_tx);
            let mut release_poll1_rx = Some(release_poll1_rx);
            let mut poll_count = 0usize;
            while let Ok((ev_id, event, _priority)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::GetQuery { instance_id, .. } = event {
                    poll_count += 1;
                    if poll_count == 1 {
                        if let Some(tx) = poll1_arrived_tx.take() {
                            if tx.send(()).is_err() {
                                break;
                            }
                        }
                        if let Some(rx) = release_poll1_rx.take() {
                            if rx.await.is_err() {
                                break;
                            }
                        }
                        // Poll 1 observed storage BEFORE the PUT committed.
                        if ch_channel
                            .send_to_sender(
                                ev_id,
                                ContractHandlerEvent::GetResponse {
                                    key: None,
                                    response: Ok(StoreResponse {
                                        state: None,
                                        contract: None,
                                    }),
                                },
                            )
                            .await
                            .is_err()
                        {
                            break;
                        }
                    } else {
                        let found = stored_for_handler
                            .lock()
                            .as_ref()
                            .filter(|(k, _)| *k.id() == instance_id)
                            .cloned();
                        let resp = match found {
                            Some((key, state)) => ContractHandlerEvent::GetResponse {
                                key: Some(key),
                                response: Ok(StoreResponse {
                                    state: Some(state),
                                    // Code on disk: the local hit admits the
                                    // contract into the hosting cache.
                                    contract: Some(
                                        crate::operations::test_utils::make_test_contract(
                                            b"stored-code",
                                        ),
                                    ),
                                }),
                            },
                            None => ContractHandlerEvent::GetResponse {
                                key: None,
                                response: Ok(StoreResponse {
                                    state: None,
                                    contract: None,
                                }),
                            },
                        };
                        if ch_channel.send_to_sender(ev_id, resp).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(32);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:24960".parse().unwrap());
        let kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.35),
            "127.0.0.1:24961".parse().unwrap(),
            kp.public().clone(),
            false,
        ));
        let _keep_alive = (notifications_receiver, wait_for_event, result_router_rx);

        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = sent.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = op_execution_receiver.recv().await {
                if matches!(msg, NetMessage::V1(NetMessageV1::Subscribe(_))) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xa5; 32]),
            CodeHash::new([0xa6; 32]),
        );
        let instance_id = *key.id();
        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        // Wait until Poll 1 is suspended in the handler (started with no PUT).
        poll1_arrived_rx.await.expect("poll 1 reached handler");

        // A PUT starts, commits, notifies, and drops its guard ALL while Poll 1
        // is still in flight.
        {
            let _g = op_manager.track_inflight_put(instance_id);
            *stored_slot.lock() = Some((key, WrappedState::new(vec![0x99u8; 16])));
            op_manager.notify_contract_stored(&key);
        }
        assert!(!op_manager.has_inflight_put(&instance_id));

        // Release Poll 1 returning Missing; Poll 2 must catch the stored copy.
        release_poll1_tx
            .send(())
            .expect("handler still awaiting release_poll1_rx");
        tokio::time::sleep(Duration::from_millis(50)).await;

        let msgs = sent.lock();
        assert!(
            !msgs.iter().any(|(m, _)| matches!(
                m,
                NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
            )),
            "poll 2 must find contract stored during poll 1 without forwarding: {:?}",
            *msgs
        );
        assert!(
            msgs.iter().any(|(m, target)| {
                *target == Some(upstream())
                    && matches!(
                        m,
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                            id,
                            result: SubscribeMsgResult::Subscribed { key: got_key },
                            ..
                        })) if *id == tx && *got_key == key
                    )
            }),
            "poll 2 must fulfill locally: {:?}",
            *msgs
        );
        assert_eq!(
            op_manager.contract_waiters_count(),
            0,
            "poll 1 race catch-up must not allocate a contract_waiters entry"
        );
    }

    /// Failure-path wiring test for #6513: when a real `put::put_contract`
    /// suspended in the contract handler fails (`PutResponse { new_value: Err }`),
    /// its guard drops and wakes a waiting relay subscribe promptly instead of
    /// sleeping `CONTRACT_WAIT_TIMEOUT_MS`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_wakes_and_forwards_when_real_put_contract_errors() {
        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, RelatedContracts,
            WrappedContract,
        };

        let config_args = crate::config::ConfigArgs {
            id: Some("relay-sub-real-put-err".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let crate::node::EventLoopNotificationsReceiver {
            notifications_receiver,
            mut op_execution_receiver,
        } = notification_rx;
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();

        let (put_started_tx, put_started_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_put_tx, release_put_rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            let mut put_started_tx = Some(put_started_tx);
            let mut release_put_rx = Some(release_put_rx);
            let mut deferred_put: Option<_> = None;
            loop {
                tokio::select! {
                    _ = async {
                        if let Some(rx) = release_put_rx.as_mut() {
                            if rx.await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }, if deferred_put.is_some() => {
                        release_put_rx = None;
                        if let Some(ev_id) = deferred_put.take() {
                            if ch_channel
                                .send_to_sender(
                                    ev_id,
                                    ContractHandlerEvent::PutResponse {
                                        new_value: Err(
                                            crate::contract::ExecutorError::other(
                                                anyhow::anyhow!(
                                                    "simulated put validation failure"
                                                ),
                                            ),
                                        ),
                                        state_changed: false,
                                    },
                                )
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    res = ch_channel.recv_from_sender() => {
                        let Ok((ev_id, event, _priority)) = res else {
                            break;
                        };
                        #[allow(clippy::wildcard_enum_match_arm)]
                        match event {
                            ContractHandlerEvent::PutQuery { .. } => {
                                deferred_put = Some(ev_id);
                                if let Some(tx) = put_started_tx.take() {
                                    if tx.send(()).is_err() {
                                        break;
                                    }
                                }
                            }
                            ContractHandlerEvent::GetQuery { .. } => {
                                let send_res = ch_channel
                                    .send_to_sender(
                                        ev_id,
                                        ContractHandlerEvent::GetResponse {
                                            key: None,
                                            response: Ok(StoreResponse {
                                                state: None,
                                                contract: None,
                                            }),
                                        },
                                    )
                                    .await;
                                if send_res.is_err() {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(32);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:24962".parse().unwrap());
        let kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.35),
            "127.0.0.1:24963".parse().unwrap(),
            kp.public().clone(),
            false,
        ));
        let _keep_alive = (notifications_receiver, wait_for_event, result_router_rx);

        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = op_execution_receiver.recv().await {
                if matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    log.lock().push((msg, target));
                }
                held.push(reply_tx);
            }
        });

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![
                0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01,
            ])),
            Parameters::from(vec![4, 5, 6]),
        )));
        let key = contract.key();
        let instance_id = *key.id();

        let op_for_put = op_manager.clone();
        let put_task = tokio::spawn(async move {
            crate::operations::put::put_contract(
                &op_for_put,
                key,
                WrappedState::new(vec![0x42u8; 16]),
                RelatedContracts::default(),
                &contract,
                crate::contract::Priority::NetworkRelay,
                crate::contract::PutOrigin::RelayedPutStore,
            )
            .await
        });

        put_started_rx.await.expect("put_contract reached handler");
        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            upstream(),
            false,
        )
        .await
        .expect("subscribe starts");

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(forwarded.lock().is_empty());

        release_put_tx
            .send(())
            .expect("handler still awaiting release_put_rx");
        let put_res = put_task.await.expect("put task join");
        assert!(put_res.is_err(), "simulated put failure must return Err");
        assert!(!op_manager.has_inflight_put(&instance_id));

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !forwarded.lock().is_empty(),
            "failing put_contract must wake subscribe promptly to forward (150 ms << 2 s)"
        );
    }

    #[test]
    fn handle_unsubscribe_inbound_transient_sender_logs_debug_not_warn() {
        let _lock = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("build test runtime")
            .block_on(async {
                let (op_manager, _rx, _peers, _guards, store) =
                    op_manager_with_peers_and_store("relay-unsub-transient", 0).await;

                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new([0x92; 32]),
                    CodeHash::new([0x93; 32]),
                );
                *store.lock() = Some((key, WrappedState::new(vec![0x44u8; 16])));

                let transient_addr: SocketAddr = "198.51.100.240:9401".parse().unwrap();
                let unknown_addr: SocketAddr = "198.51.100.240:9402".parse().unwrap();
                op_manager
                    .ring
                    .connection_manager
                    .register_transient(
                        transient_addr,
                        Some(crate::ring::Location::from_address(&transient_addr)),
                    )
                    .expect("register transient peer");
                assert!(
                    op_manager
                        .ring
                        .connection_manager
                        .is_transient(transient_addr)
                );

                let (logs, guard) = crate::util::test_log_capture::install();
                let tx_transient = Transaction::new::<SubscribeMsg>();
                super::super::handle_unsubscribe_inbound(
                    &op_manager,
                    tx_transient,
                    *key.id(),
                    Some(transient_addr),
                )
                .await;
                let tx_unknown = Transaction::new::<SubscribeMsg>();
                super::super::handle_unsubscribe_inbound(
                    &op_manager,
                    tx_unknown,
                    *key.id(),
                    Some(unknown_addr),
                )
                .await;
                drop(guard);

                let captured = logs.lock().unwrap();
                assert!(
                    captured.iter().any(|line| {
                        line.starts_with("DEBUG ")
                            && line.contains("Unsubscribe from transient connection")
                            && line.contains(&transient_addr.to_string())
                    }),
                    "transient sender must log DEBUG instead of WARN; captured: {captured:?}"
                );
                assert!(
                    !captured.iter().any(|line| {
                        line.starts_with("WARN ")
                            && line.contains("could not resolve sender peer")
                            && line.contains(&transient_addr.to_string())
                    }),
                    "transient sender must NOT log unresolvable-sender WARN; captured: {captured:?}"
                );
                assert!(
                    !captured.iter().any(|line| {
                        line.contains("propagating unsubscribe upstream")
                            && line.contains(&tx_transient.to_string())
                    }),
                    "transient sender must return early without running upstream collapse; captured: {captured:?}"
                );
                assert!(
                    captured.iter().any(|line| {
                        line.contains("propagating unsubscribe upstream")
                            && line.contains(&tx_unknown.to_string())
                    }),
                    "unknown non-transient sender must reach upstream collapse check; captured: {captured:?}"
                );
                assert!(
                    captured.iter().any(|line| {
                        line.starts_with("WARN ")
                            && line.contains(
                                "could not resolve sender peer, downstream entry not removed",
                            )
                            && line.contains(&unknown_addr.to_string())
                    }),
                    "unknown non-transient sender must still log WARN; captured: {captured:?}"
                );
            });
    }
}

/// #6782: an originator SUBSCRIBE for a key the network just reported
/// NotFound is answered locally for a growing window instead of walking the
/// network again. Driven through the real `drive_client_subscribe_inner` and
/// `run_executor_subscribe` (the delegate path the incident came through)
/// against a scripted event loop.
#[cfg(test)]
mod not_found_backoff_driver_tests {
    use super::*;
    use crate::message::MessageStats;
    use crate::operations::not_found_backoff::{
        ARMED_BASE_WINDOW, ARMING_RECORDS, FOLLOWER_WAIT_MAX, Flight, MAX_WINDOW, NotFoundBackoff,
    };
    use crate::operations::route_attempt::driver_test_support::{
        Answer, Step, op_manager_with_peers_and_store, overload_client_lane, serve_attempts,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// How the scripted network answers a SUBSCRIBE request.
    #[derive(Clone, Copy, Debug)]
    enum Net {
        NotFound,
        Subscribed,
        /// A `Subscribed` naming another contract.
        WrongKey,
        /// No reply: the attempt times out.
        Silent,
    }

    fn reply(msg: &NetMessage, instance_id: ContractInstanceId, net: Net) -> Answer {
        let result = match net {
            Net::NotFound => SubscribeMsgResult::NotFound,
            Net::Subscribed => SubscribeMsgResult::Subscribed {
                key: freenet_stdlib::prelude::ContractKey::from_id_and_code(
                    instance_id,
                    freenet_stdlib::prelude::CodeHash::new([9u8; 32]),
                ),
            },
            Net::WrongKey => SubscribeMsgResult::Subscribed {
                key: freenet_stdlib::prelude::ContractKey::from_id_and_code(
                    ContractInstanceId::new([0xeeu8; 32]),
                    freenet_stdlib::prelude::CodeHash::new([9u8; 32]),
                ),
            },
            Net::Silent => return Answer::Never,
        };
        Answer::Reply(NetMessage::from(SubscribeMsg::Response {
            id: *msg.id(),
            instance_id,
            result,
            hop_count: 1,
        }))
    }

    /// Serve SUBSCRIBE requests as `script(request_index)` says and count
    /// the requests (only requests: anything else the driver sends is
    /// dropped and not counted).
    fn serve<F>(
        op_manager: &Arc<OpManager>,
        rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
        instance_id: ContractInstanceId,
        script: F,
    ) -> Arc<AtomicUsize>
    where
        F: Fn(usize) -> Net + Send + 'static,
    {
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, _| {
                if !matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. }))
                ) {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                }
                let i = counter.fetch_add(1, Ordering::SeqCst);
                Step {
                    hop: None,
                    answer: reply(msg, instance_id, script(i)),
                }
            },
        );
        requests
    }

    /// A network whose answer the test can change between requests.
    fn switchable(start: Net) -> (Arc<parking_lot::Mutex<Net>>, impl Fn(usize) -> Net + Send) {
        let mode = Arc::new(parking_lot::Mutex::new(start));
        let read = mode.clone();
        (mode, move |_| *read.lock())
    }

    async fn client_subscribe(
        op_manager: &Arc<OpManager>,
        instance_id: ContractInstanceId,
    ) -> DriverOutcome {
        drive_client_subscribe_inner(
            op_manager,
            instance_id,
            Transaction::new::<SubscribeMsg>(),
            false,
            InterestOwner::Clients,
            None,
            &[],
        )
        .await
        .expect("driver returns an outcome")
    }

    /// Network requests made by one call of `f`.
    async fn requests_of<F: std::future::Future>(
        requests: &AtomicUsize,
        f: F,
    ) -> (usize, F::Output) {
        let before = requests.load(Ordering::SeqCst);
        let out = f.await;
        (requests.load(Ordering::SeqCst) - before, out)
    }

    fn remaining(op_manager: &OpManager, id: &ContractInstanceId) -> Option<Duration> {
        op_manager
            .ring
            .not_found_backoff()
            .remaining(id, tokio::time::Instant::now())
    }

    /// Arm `instance_id` with real searches: `ARMING_RECORDS` client
    /// SUBSCRIBEs one second apart, each of which must reach the network
    /// (nothing is suppressed before the key arms).
    async fn arm_with_searches(
        op_manager: &Arc<OpManager>,
        requests: &AtomicUsize,
        instance_id: ContractInstanceId,
    ) {
        for i in 0..ARMING_RECORDS {
            if i > 0 {
                tokio::time::advance(Duration::from_secs(1)).await;
            }
            assert_eq!(
                remaining(op_manager, &instance_id),
                None,
                "search {} is not suppressed",
                i + 1
            );
            let (n, _) = requests_of(requests, client_subscribe(op_manager, instance_id)).await;
            assert!(n >= 1, "search {} reached the network", i + 1);
        }
        assert!(
            remaining(op_manager, &instance_id).is_some(),
            "the {}th record armed the key",
            ARMING_RECORDS
        );
    }

    /// Record the NotFounds that arm `instance_id` directly, now.
    fn arm_directly(op_manager: &OpManager, instance_id: ContractInstanceId) {
        for _ in 0..ARMING_RECORDS {
            op_manager
                .ring
                .not_found_backoff()
                .record_not_found_with_jitter(instance_id, tokio::time::Instant::now(), 1.0);
        }
    }

    /// The incident shape: a delegate asks for a contract that was never
    /// PUT, again and again. Only the first request (and the first one after
    /// each window) walks the network; the rest are answered locally, the
    /// window grows, and the decision is counted.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn repeated_subscribes_for_a_missing_key_walk_the_network_once_per_window() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-repeat", 4).await;
        let instance_id = ContractInstanceId::new([0x67u8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);

        let (first, outcome) = requests_of(
            &requests,
            run_executor_subscribe(
                op_manager.clone(),
                instance_id,
                Transaction::new::<SubscribeMsg>(),
            ),
        )
        .await;
        assert!(outcome.is_err(), "missing contract: subscribe fails");
        assert!(
            first >= 2,
            "the first request searches the network: {first}"
        );
        assert_eq!(
            remaining(&op_manager, &instance_id),
            None,
            "record 1: not armed"
        );
        // Records 2 and 3 also walk; the third arms the key.
        tokio::time::advance(Duration::from_secs(1)).await;
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert_eq!(n, first, "record 2 walks");
        tokio::time::advance(Duration::from_secs(1)).await;
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert_eq!(n, first, "record 3 walks and arms");

        // Three more requests, two seconds apart, all inside the first window
        // (at least 8 s).
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(2)).await;
            let (n, outcome) = requests_of(
                &requests,
                run_executor_subscribe(
                    op_manager.clone(),
                    instance_id,
                    Transaction::new::<SubscribeMsg>(),
                ),
            )
            .await;
            assert!(outcome.is_err());
            assert_eq!(
                n, 0,
                "a repeat inside the window must not touch the network"
            );
        }
        assert_eq!(op_manager.ring.not_found_backoff().suppressed_total(), 3);

        // Past the (jittered, at most 1.2 x 10 s) first window the next
        // request searches again and the window doubles.
        tokio::time::advance(NotFoundBackoff::base_window(1).mul_f64(1.2)).await;
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert_eq!(n, first, "after the window the network is searched again");
        let left = remaining(&op_manager, &instance_id).expect("NotFound recorded again");
        assert!(
            left >= NotFoundBackoff::base_window(2).mul_f64(0.8),
            "second window doubled: {left:?}"
        );
        // The client is told plainly, without waiting.
        let (n, outcome) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert_eq!(n, 0);
        let DriverOutcome::Publish(Err(err)) = outcome else {
            panic!("expected a NotFound error, got {outcome:?}");
        };
        assert!(err.to_string().contains("not found"), "{err}");
    }

    /// The 2026-12-10 incident, replayed against the real gate and records for
    /// an hour of virtual time. One client loops forever: a delegate GET
    /// (4 attempts in about 4.5 s), then about 23 SUBSCRIBEs 1 to 2 s apart,
    /// a cycle of about 65 s, never a PUT. The SUBSCRIBEs go through the real
    /// driver; the GET leg applies the same gate and the same
    /// `record_if_conclusive` call the GET driver does, with its 4 attempts
    /// all NotFound (the SUBSCRIBE and GET drivers share this one cache, and
    /// the GET drivers have their own driver tests in the get module).
    ///
    /// Before #6807 every request walked: about 27 network walks per 65 s
    /// cycle, 1495 an hour. Armed suppression must arm within the first
    /// cycle, climb to `MAX_WINDOW` and stay there.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_incident_loop_arms_in_the_first_cycle_and_settles_at_the_cap() {
        use crate::operations::not_found_backoff::{
            AbsenceEvidence, record_if_conclusive, suppress_if_recently_not_found,
        };
        // Seeded jitter: the walk counts below are reproducible.
        let _seed = crate::config::GlobalRng::seed_guard(0x6817);
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-incident", 4).await;
        let instance_id = ContractInstanceId::new([0x7cu8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);
        let start = tokio::time::Instant::now();
        let hour = Duration::from_secs(3600);
        let mut walks = 0u32;
        let mut get_walks = 0u32;
        let mut walk_times: Vec<Duration> = Vec::new();
        let mut armed_at: Option<Duration> = None;
        let mut max_window = Duration::ZERO;
        let mut cycle = 0u32;
        while start.elapsed() < hour {
            let cycle_start = tokio::time::Instant::now();
            // The delegate GET: gated, then 4 conclusive NotFound attempts
            // taking about 4.5 s. This applies the GET drivers' gate and
            // recording call directly; that the real GET drivers make both
            // calls is covered by the GET driver tests in the get module.
            if suppress_if_recently_not_found(&op_manager, instance_id)
                .await
                .is_none()
            {
                let mut evidence = AbsenceEvidence::default();
                for _ in 0..4 {
                    evidence.attempt_sent();
                    evidence.not_found_reply();
                }
                tokio::time::advance(Duration::from_millis(4500)).await;
                record_if_conclusive(&op_manager, instance_id, &evidence);
                walks += 1;
                get_walks += 1;
                walk_times.push(start.elapsed());
            }
            // About 23 SUBSCRIBEs, 1 and 2 s apart alternately.
            for i in 0..23u32 {
                let (n, _) = requests_of(
                    &requests,
                    run_executor_subscribe(
                        op_manager.clone(),
                        instance_id,
                        Transaction::new::<SubscribeMsg>(),
                    ),
                )
                .await;
                if n > 0 {
                    walks += 1;
                    walk_times.push(start.elapsed());
                }
                tokio::time::advance(Duration::from_secs(1 + u64::from(i % 2))).await;
            }
            if let Some(left) = remaining(&op_manager, &instance_id) {
                max_window = max_window.max(left);
                armed_at.get_or_insert(start.elapsed());
            }
            if cycle == 0 {
                assert!(
                    remaining(&op_manager, &instance_id).is_some()
                        || op_manager.ring.not_found_backoff().suppressed_total() > 0,
                    "armed within the first cycle"
                );
            }
            // Pad the cycle to the incident's ~65 s.
            let used = cycle_start.elapsed();
            if used < Duration::from_secs(65) {
                tokio::time::advance(Duration::from_secs(65) - used).await;
            }
            cycle += 1;
        }
        let first_cycle_walks = walk_times
            .iter()
            .filter(|t| **t < Duration::from_secs(65))
            .count();
        // Steady state: the last 40 minutes, once the window has reached the
        // cap (it takes 10+20+40+80+160 s of windows to climb there).
        let steady: Vec<_> = walk_times
            .iter()
            .filter(|t| **t >= Duration::from_secs(1200))
            .collect();
        let steady_span = (hour - Duration::from_secs(1200)).as_secs_f64();
        let steady_per_hour = steady.len() as f64 * 3600.0 / steady_span;
        eprintln!(
            "INCIDENT_LOOP walks_per_hour={walks} (GET {get_walks}) first_cycle_walks={first_cycle_walks} \
             steady_walks_per_hour={steady_per_hour:.1} max_window_seen={max_window:?} cycles={cycle}"
        );
        assert!(first_cycle_walks <= 8, "{first_cycle_walks}");
        assert!(
            steady.len() >= 5,
            "the loop still reaches the network about once per window, not never: {}",
            steady.len()
        );
        assert!(
            max_window >= MAX_WINDOW.mul_f64(0.8),
            "the window reached the cap: {max_window:?}"
        );
        // A walk at most every 0.8 x MAX_WINDOW once at the cap.
        let gaps_ok = steady
            .windows(2)
            .all(|w| *w[1] - *w[0] >= MAX_WINDOW.mul_f64(0.8));
        assert!(gaps_ok, "steady-state walks closer than 0.8 x the cap");
        assert!(
            steady_per_hour <= 3600.0 / (MAX_WINDOW.as_secs_f64() * 0.8) + 1.0,
            "{steady_per_hour}"
        );
        assert!(walks <= 40, "{walks} walks an hour, against 1495 before");
    }

    /// The follower's shared answer (`answer_follower_from_leader`) and the
    /// cases where it must NOT answer: each returns None, counts nothing and
    /// leaves the follower to walk.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_follower_shares_only_a_record_made_after_it_joined() {
        use crate::operations::not_found_backoff::answer_follower_from_leader;
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("nf-backoff-follower-share", 4).await;
        let backoff = op_manager.ring.not_found_backoff();
        let id = ContractInstanceId::new([0x7eu8; 32]);
        let now = || tokio::time::Instant::now();

        // No record at all: walks.
        let mark = backoff.mark();
        assert_eq!(
            answer_follower_from_leader(&op_manager, id, mark).await,
            None
        );

        // A record that predates the join (same instant, earlier in the
        // sequence): walks.
        backoff.record_not_found_with_jitter(id, now(), 1.0);
        let mark = backoff.mark();
        assert_eq!(
            answer_follower_from_leader(&op_manager, id, mark).await,
            None
        );
        assert_eq!(backoff.suppressed_total(), 0);

        // A record after the join, key unarmed: shared, no strike.
        let strikes_before = remaining(&op_manager, &id);
        backoff.record_not_found_with_jitter(id, now(), 1.0);
        assert_eq!(strikes_before, None);
        assert_eq!(
            answer_follower_from_leader(&op_manager, id, mark).await,
            Some(Duration::ZERO),
            "unarmed: shared with no window"
        );
        assert_eq!(backoff.suppressed_total(), 1);

        // The store holds a copy: the entry is cleared and the follower walks.
        let contract = crate::operations::test_utils::make_test_contract(&[5u8; 8]);
        let held = *contract.key().id();
        let mark = backoff.mark();
        backoff.record_not_found_with_jitter(held, now(), 1.0);
        *store.lock() = Some((
            contract.key(),
            freenet_stdlib::prelude::WrappedState::new(vec![1]),
        ));
        assert_eq!(
            answer_follower_from_leader(&op_manager, held, mark).await,
            None
        );
        assert!(!backoff.recorded_since(&held, 0), "Held clears the entry");
        *store.lock() = None;

        // The store does not answer: walks.
        let label = "nf-backoff-follower-share";
        let mark = backoff.mark();
        backoff.record_not_found_with_jitter(id, now(), 1.0);
        overload_client_lane(label);
        assert_eq!(
            answer_follower_from_leader(&op_manager, id, mark).await,
            None
        );
        assert_eq!(backoff.suppressed_total(), 1, "nothing more was counted");
    }

    /// A success, PUT or clear that lands while the follower's store query is
    /// in flight removes the record it was about to share: it walks and
    /// counts nothing.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_clear_during_the_followers_store_query_makes_it_walk() {
        use crate::operations::not_found_backoff::answer_follower_from_leader;
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-follower-clear", 4).await;
        let backoff = op_manager.ring.not_found_backoff();
        let id = ContractInstanceId::new([0x7fu8; 32]);
        let mark = backoff.mark();
        backoff.record_not_found_with_jitter(id, tokio::time::Instant::now(), 1.0);
        // The first branch passes its pre-check and parks on the store query;
        // the second then runs (one thread) and clears before the store
        // answers.
        let (answer, ()) =
            tokio::join!(answer_follower_from_leader(&op_manager, id, mark), async {
                backoff.clear(&id)
            });
        assert_eq!(answer, None, "the record was gone after the query");
        assert_eq!(backoff.suppressed_total(), 0);
    }

    /// A search that is not all NotFound proves nothing and records nothing:
    /// timeouts, a wrong-key reply, or one NotFound among timeouts.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_search_that_is_not_all_not_found_records_nothing() {
        for (label, script) in [
            ("nf-backoff-silent", (|_| Net::Silent) as fn(usize) -> Net),
            ("nf-backoff-wrongkey", |_| Net::WrongKey),
            ("nf-backoff-mixed", |i| {
                if i == 0 { Net::NotFound } else { Net::Silent }
            }),
            ("nf-backoff-mixed-wrongkey", |i| {
                if i == 0 { Net::WrongKey } else { Net::NotFound }
            }),
        ] {
            let (op_manager, rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store(label, 4).await;
            let instance_id = ContractInstanceId::new([0x70u8; 32]);
            let requests = serve(&op_manager, rx, instance_id, script);
            let (n, outcome) =
                requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
            assert!(n >= 2, "{label}: searched");
            assert!(
                matches!(outcome, DriverOutcome::Publish(Err(_))),
                "{label}: {outcome:?}"
            );
            assert_eq!(
                remaining(&op_manager, &instance_id),
                None,
                "{label}: recorded"
            );
            assert_eq!(
                op_manager.ring.not_found_backoff().inconclusive_total(),
                1,
                "{label}: the exhausted search is counted as inconclusive"
            );
            let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
            assert!(n >= 1, "{label}: the next request searches again");
            assert_eq!(op_manager.ring.not_found_backoff().suppressed_total(), 0);
        }
    }

    /// A PUT from this node's own client ends the backoff for the key before
    /// the PUT is driven, so the client's next request for it searches at
    /// once.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_put_ends_the_backoff() {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-put", 4).await;
        let contract = crate::operations::test_utils::make_test_contract(&[4u8; 8]);
        let instance_id = *contract.key().id();
        arm_directly(&op_manager, instance_id);
        assert!(remaining(&op_manager, &instance_id).is_some());
        crate::operations::put::op_ctx_task::start_client_put(
            op_manager.clone(),
            Transaction::new::<crate::operations::put::PutMsg>(),
            contract,
            freenet_stdlib::prelude::RelatedContracts::default(),
            freenet_stdlib::prelude::WrappedState::new(vec![1]),
            10,
            false,
            false,
            None,
        )
        .await
        .expect("the PUT is started");
        assert_eq!(
            remaining(&op_manager, &instance_id),
            None,
            "start_client_put must clear the backoff"
        );
    }

    /// A node with no peer to ask never walks, so it learns nothing about
    /// the network: nothing is recorded and no flight is left behind.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_node_with_no_peers_records_nothing() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-isolated", 0).await;
        let instance_id = ContractInstanceId::new([0x6cu8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);
        for round in 0..2 {
            let (n, outcome) = requests_of(
                &requests,
                drive_client_subscribe_inner(
                    &op_manager,
                    instance_id,
                    Transaction::new::<SubscribeMsg>(),
                    false,
                    InterestOwner::Clients,
                    None,
                    &[],
                ),
            )
            .await;
            assert_eq!(n, 0, "round {round}: nothing to send to");
            assert!(
                !matches!(outcome, Ok(DriverOutcome::Publish(Ok(_)))),
                "round {round}: {outcome:?}"
            );
            assert_eq!(remaining(&op_manager, &instance_id), None);
            assert_eq!(op_manager.ring.not_found_backoff().suppressed_total(), 0);
            assert_eq!(op_manager.ring.not_found_backoff().flights().in_flight(), 0);
        }
    }

    /// A copy of the contract arriving locally (a local PUT, a GET, an
    /// UPDATE fetch) ends the backoff at once: the next SUBSCRIBE goes to
    /// the network without waiting out the window.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_copy_ends_the_backoff_immediately() {
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("nf-backoff-local", 4).await;
        let contract = crate::operations::test_utils::make_test_contract(&[3u8; 8]);
        let key = contract.key();
        let instance_id = *key.id();
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);

        arm_with_searches(&op_manager, &requests, instance_id).await;
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert_eq!(n, 0, "suppressed while the contract is unknown");

        *store.lock() = Some((
            key,
            freenet_stdlib::prelude::WrappedState::new(vec![1, 2, 3]),
        ));
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(
            n >= 1,
            "a local copy proves the contract exists: search again"
        );
    }

    /// The local store not answering (here: the client lane refuses the
    /// query for overload) says nothing about the contract, so the gate lets
    /// the request through rather than treating the error as "not held".
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_local_store_that_does_not_answer_fails_open() {
        let label = "nf-backoff-store-error";
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 4).await;
        let instance_id = ContractInstanceId::new([0x71u8; 32]);
        arm_directly(&op_manager, instance_id);
        assert!(
            crate::operations::not_found_backoff::suppress_if_recently_not_found(
                &op_manager,
                instance_id
            )
            .await
            .is_some(),
            "the store answered 'absent': suppressed"
        );
        overload_client_lane(label);
        assert_eq!(
            crate::operations::not_found_backoff::suppress_if_recently_not_found(
                &op_manager,
                instance_id
            )
            .await,
            None,
            "a refused store lookup must not suppress"
        );
        assert_eq!(op_manager.ring.not_found_backoff().suppressed_total(), 1);
    }

    /// The contract is PUT elsewhere after this node recorded it missing.
    /// This node keeps answering NotFound until its window ends, and finds
    /// the contract on the first request after that: so the longest it can
    /// miss a contract that now exists is `MAX_WINDOW`, even after many
    /// strikes.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_contract_put_elsewhere_is_found_at_most_max_window_after_the_last_not_found() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-remote", 4).await;
        let instance_id = ContractInstanceId::new([0x68u8; 32]);
        let (mode, script) = switchable(Net::NotFound);
        let requests = serve(&op_manager, rx, instance_id, script);

        // Drive the window to its cap: walk, wait out the window, repeat. The
        // first two records suppress nothing and the third arms (10 s), all
        // inside the arming span; each later record doubles the window, and
        // the cap is reached on the eighth.
        arm_with_searches(&op_manager, &requests, instance_id).await;
        for _ in 0..6 {
            tokio::time::advance(MAX_WINDOW).await;
            let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
            assert!(n >= 1);
        }
        tokio::time::advance(MAX_WINDOW).await;
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(n >= 1);
        let left = remaining(&op_manager, &instance_id).expect("recorded");
        assert!(left <= MAX_WINDOW, "never more than the cap: {left:?}");
        assert!(
            left >= MAX_WINDOW.mul_f64(0.8),
            "capped window reached: {left:?}"
        );

        // Another node PUTs the contract now.
        *mode.lock() = Net::Subscribed;
        tokio::time::advance(left - Duration::from_secs(1)).await;
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert_eq!(n, 0, "still inside the window: answered locally");
        tokio::time::advance(Duration::from_secs(1)).await;
        let (n, outcome) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(n >= 1, "the window has ended: the network is searched");
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "and the contract is found: {outcome:?}"
        );
        assert_eq!(remaining(&op_manager, &instance_id), None);
    }

    /// A successful SUBSCRIBE forgets the key: later NotFounds count from
    /// zero (nothing suppressed until it re-arms) and the first window is
    /// the armed base window, not a doubled one.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_successful_subscribe_resets_arming_and_the_window() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-reset", 4).await;
        let instance_id = ContractInstanceId::new([0x69u8; 32]);
        let (mode, script) = switchable(Net::NotFound);
        let requests = serve(&op_manager, rx, instance_id, script);

        arm_with_searches(&op_manager, &requests, instance_id).await;
        let _ = client_subscribe(&op_manager, instance_id).await;
        tokio::time::advance(ARMED_BASE_WINDOW.mul_f64(1.2)).await;
        let _ = client_subscribe(&op_manager, instance_id).await;
        assert!(
            remaining(&op_manager, &instance_id).expect("armed")
                >= NotFoundBackoff::base_window(2).mul_f64(0.8),
            "a later window has doubled"
        );
        tokio::time::advance(MAX_WINDOW).await;

        *mode.lock() = Net::Subscribed;
        let (n, outcome) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(n >= 1);
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "{outcome:?}"
        );

        *mode.lock() = Net::NotFound;
        tokio::time::advance(Duration::from_secs(1)).await;
        arm_with_searches(&op_manager, &requests, instance_id).await;
        let left = remaining(&op_manager, &instance_id).expect("armed again");
        assert!(
            left <= ARMED_BASE_WINDOW.mul_f64(1.2),
            "the success cleared the strikes: the first armed window, not a doubled one: {left:?}"
        );
    }

    /// Concurrent SUBSCRIBEs for one missing key walk the network once.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn concurrent_subscribes_for_one_key_are_coalesced() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-concurrent", 4).await;
        let instance_id = ContractInstanceId::new([0x6cu8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);

        // Measure one walk on a different key first.
        let other = ContractInstanceId::new([0x6au8; 32]);
        let (one_walk, _) = requests_of(&requests, client_subscribe(&op_manager, other)).await;
        assert!(one_walk >= 2);

        // A fresh, unarmed key: the leader's record suppresses nothing, so
        // the followers share its answer (`answer_follower_from_leader`).
        let before = requests.load(Ordering::SeqCst);
        let outcomes =
            futures::future::join_all((0..5).map(|_| client_subscribe(&op_manager, instance_id)))
                .await;
        for outcome in &outcomes {
            assert!(
                matches!(outcome, DriverOutcome::Publish(Err(_))),
                "{outcome:?}"
            );
        }
        assert_eq!(
            requests.load(Ordering::SeqCst) - before,
            one_walk,
            "five concurrent requests cost one walk"
        );
        assert_eq!(op_manager.ring.not_found_backoff().flights().in_flight(), 0);
    }

    /// When the in-flight SUBSCRIBE ends without recording anything (it was
    /// cancelled, errored, or its search was inconclusive), the waiting
    /// SUBSCRIBEs each walk the network, in parallel, rather than queueing
    /// behind one another.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn waiters_walk_in_parallel_when_the_leader_recorded_nothing() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-leader-gone", 4).await;
        let instance_id = ContractInstanceId::new([0x6du8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);
        let other = ContractInstanceId::new([0x6eu8; 32]);
        let (one_walk, _) = requests_of(&requests, client_subscribe(&op_manager, other)).await;

        let Flight::Leader(lease) = op_manager
            .ring
            .not_found_backoff()
            .flights()
            .join(instance_id)
        else {
            panic!("no flight in progress yet");
        };
        let waiters =
            futures::future::join_all((0..3).map(|_| client_subscribe(&op_manager, instance_id)));
        let before = requests.load(Ordering::SeqCst);
        let release = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(
                requests.load(Ordering::SeqCst),
                before,
                "waiters wait while the flight runs"
            );
            drop(lease);
        };
        let (outcomes, ()) = tokio::join!(waiters, release);
        assert_eq!(outcomes.len(), 3);
        assert_eq!(
            requests.load(Ordering::SeqCst) - before,
            3 * one_walk,
            "each waiter walked: none was held behind another's NotFound"
        );
    }

    /// A waiter does not wait for ever: after `FOLLOWER_WAIT_MAX` it walks
    /// the network itself.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_waiter_walks_after_the_wait_bound() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-wait-bound", 4).await;
        let instance_id = ContractInstanceId::new([0x6fu8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);
        let Flight::Leader(_lease) = op_manager
            .ring
            .not_found_backoff()
            .flights()
            .join(instance_id)
        else {
            panic!("no flight in progress yet");
        };
        let start = tokio::time::Instant::now();
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(n >= 1, "walked although the flight never ended");
        assert!(start.elapsed() >= FOLLOWER_WAIT_MAX);
    }

    /// A waiter cancelled while it waits leaves nothing behind: once the
    /// flight ends, the next SUBSCRIBE leads a fresh one.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_cancelled_waiter_leaves_nothing_behind() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-cancel", 4).await;
        let instance_id = ContractInstanceId::new([0x72u8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);
        let flights = op_manager.ring.not_found_backoff().flights();
        let Flight::Leader(lease) = flights.join(instance_id) else {
            panic!("no flight in progress yet");
        };
        let cancelled = tokio::time::timeout(
            Duration::from_secs(1),
            client_subscribe(&op_manager, instance_id),
        )
        .await;
        assert!(cancelled.is_err(), "the waiter was still waiting");
        assert_eq!(flights.in_flight(), 1, "only the leader's flight");
        drop(lease);
        assert_eq!(flights.in_flight(), 0);
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(n >= 1);
        assert_eq!(
            flights.in_flight(),
            0,
            "the new flight ended with its request"
        );
    }

    /// A contract held locally exists, so SUBSCRIBEs for it are not
    /// serialized behind an in-flight one: with another SUBSCRIBE for the key
    /// holding the flight, a new one still goes out at once instead of
    /// waiting for it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn subscribes_for_a_locally_held_contract_do_not_wait_for_an_in_flight_one() {
        let (op_manager, rx, _peers, _guards, store) =
            op_manager_with_peers_and_store("nf-backoff-held", 4).await;
        let contract = crate::operations::test_utils::make_test_contract(&[4u8; 8]);
        let key = contract.key();
        let instance_id = *key.id();
        *store.lock() = Some((key, freenet_stdlib::prelude::WrappedState::new(vec![7])));
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);

        let Flight::Leader(_lease) = op_manager
            .ring
            .not_found_backoff()
            .flights()
            .join(instance_id)
        else {
            panic!("no flight in progress yet");
        };
        let start = tokio::time::Instant::now();
        let (n, _) = requests_of(&requests, client_subscribe(&op_manager, instance_id)).await;
        assert!(n >= 1, "the request went out");
        assert!(
            start.elapsed() < FOLLOWER_WAIT_MAX,
            "without waiting for the flight: {:?}",
            start.elapsed()
        );
        assert_eq!(op_manager.ring.not_found_backoff().suppressed_total(), 0);
    }

    /// Renewals are sent by a node that holds the contract, so they are
    /// neither suppressed nor recorded.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn renewals_are_not_gated() {
        let (op_manager, rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("nf-backoff-renewal", 4).await;
        let instance_id = ContractInstanceId::new([0x6bu8; 32]);
        let requests = serve(&op_manager, rx, instance_id, |_| Net::NotFound);
        let renew = || {
            drive_client_subscribe_inner(
                &op_manager,
                instance_id,
                Transaction::new::<SubscribeMsg>(),
                true,
                InterestOwner::Clients,
                None,
                &[],
            )
        };
        let (n, _) = requests_of(&requests, renew()).await;
        assert!(n >= 1);
        assert_eq!(
            remaining(&op_manager, &instance_id),
            None,
            "a renewal NotFound is not recorded"
        );
        // Even with the key recorded by a client subscribe, a renewal still goes out.
        let _ = client_subscribe(&op_manager, instance_id).await;
        let (n, _) = requests_of(&requests, renew()).await;
        assert!(n >= 1, "a renewal is never suppressed");
    }

    use crate::operations::test_utils::pick_addr_with_dist as pick_addr_with_dist_sub;

    /// Regression test (#6841 Part 2): `run_renewal_subscribe` must pass the
    /// most-keyward routable co-host (`neighbor_hosting`) as `first_hop`
    /// instead of `None` so router latency preference for another peer cannot
    /// steer renewals away from the keyward co-host.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_renewal_subscribe_targets_most_keyward_hosting_neighbor() {
        use crate::message::NeighborHostingMessage;
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("renewal-keyward-first-hop-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x5a; 32]);
        let contract = crate::ring::Location::from(&instance_id);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        // Both peers are strictly closer than `own`, so `descended_k_closest`
        // keeps both. Warm the router to prefer `fast_closer` (0.6 * own_dist),
        // while `cohost_closer` (0.2 * own_dist) is advertised in neighbor_hosting.
        let cohost_addr = pick_addr_with_dist_sub(contract, 10, 32001, |d| d < own_dist * 0.25);
        let fast_addr = pick_addr_with_dist_sub(contract, 11, 32002, |d| {
            d >= own_dist * 0.5 && d < own_dist * 0.8
        });
        let cohost_kp = crate::transport::TransportKeypair::new();
        let fast_kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&cohost_addr),
            cohost_addr,
            cohost_kp.public().clone(),
            false,
        ));
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&fast_addr),
            fast_addr,
            fast_kp.public().clone(),
            false,
        ));
        let cohost_pkl = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(cohost_addr)
            .unwrap();
        let fast_pkl = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(fast_addr)
            .unwrap();
        {
            let mut router = op_manager.ring.router.write();
            for _ in 0..60 {
                router.add_event(crate::router::RouteEvent {
                    peer: fast_pkl.clone(),
                    contract_location: contract,
                    outcome: crate::router::RouteOutcome::Success {
                        time_to_response_start: Duration::from_millis(2),
                        payload_size: 1024,
                        payload_transfer_time: Duration::ZERO,
                    },
                    op_type: Some(crate::node::network_status::OpType::Subscribe),
                });
                router.add_event(crate::router::RouteEvent {
                    peer: cohost_pkl.clone(),
                    contract_location: contract,
                    outcome: crate::router::RouteOutcome::Failure,
                    op_type: Some(crate::node::network_status::OpType::Subscribe),
                });
            }
        }
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x11; 32]));
        op_manager.neighbor_hosting.handle_message(
            cohost_kp.public(),
            NeighborHostingMessage::HostingAnnounce {
                added: vec![instance_id],
                removed: Vec::new(),
                is_response: false,
            },
        );

        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let targets_log = targets.clone();
        tokio::spawn(async move {
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    targets_log.lock().push(target);
                    if reply_tx
                        .send(crate::node::WaiterReply::Reply(NetMessage::from(
                            SubscribeMsg::Response {
                                id,
                                instance_id,
                                result: SubscribeMsgResult::Subscribed { key },
                                hop_count: 1,
                            },
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let outcome = run_renewal_subscribe(
            op_manager.clone(),
            instance_id,
            Transaction::new::<SubscribeMsg>(),
        )
        .await;
        assert!(matches!(outcome, RenewalOutcome::Success), "{outcome:?}");
        assert_eq!(
            targets.lock().as_slice(),
            &[Some(cohost_addr)],
            "renewal must target the most-keyward hosting neighbor first"
        );
    }

    /// Regression test (#6841 Part 3): a relay holding an unlinked local copy
    /// (e.g. a Tier-0 GET cache, not subscribed and not root) must NOT trap
    /// a strictly-closer requester's subscribe when a strictly-closer routable
    /// peer exists: it forwards keyward first, and falls back to hosting the
    /// local copy only when the keyward search returns NotFound.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_defers_unlinked_local_hit_when_requester_and_peer_closer() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::WrappedState;

        for fallback_not_found in [false, true] {
            let id = if fallback_not_found {
                "relay-sub-defer-unlinked-fallback-6841"
            } else {
                "relay-sub-defer-unlinked-forward-6841"
            };
            let (op_manager, mut rx, _peers, _guards, store) =
                op_manager_with_peers_and_store(id, 0).await;
            let container = crate::operations::test_utils::make_test_contract(id.as_bytes());
            let key = container.key();
            crate::operations::route_attempt::driver_test_support::set_stored_contract(
                id,
                Some(container),
            );
            let instance_id = *key.id();
            let contract = crate::ring::Location::from(&key);
            let own_dist = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .unwrap()
                .distance(contract)
                .as_f64();

            let requester_addr =
                pick_addr_with_dist_sub(contract, 10, 32101, |d| d < own_dist * 0.7);
            let closer_peer_addr =
                pick_addr_with_dist_sub(contract, 11, 32102, |d| d < own_dist * 0.4);
            let req_kp = crate::transport::TransportKeypair::new();
            let closer_kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&requester_addr),
                requester_addr,
                req_kp.public().clone(),
                false,
            ));
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&closer_peer_addr),
                closer_peer_addr,
                closer_kp.public().clone(),
                false,
            ));

            *store.lock() = Some((key, WrappedState::new(vec![7; 32])));
            op_manager.ring.host_contract(
                key,
                32,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::Other,
            );
            assert!(!op_manager.ring.is_subscribed(&key));
            assert!(!op_manager.ring.is_subscription_root(&key));

            let forwarded_requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let responses = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let fwd_log = forwarded_requests.clone();
            let resp_log = responses.clone();
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Some((reply_tx, msg, target)) = rx.recv().await {
                    match msg {
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                            id,
                            ..
                        })) => {
                            fwd_log.lock().push(target);
                            let result = if fallback_not_found {
                                SubscribeMsgResult::NotFound
                            } else {
                                SubscribeMsgResult::Subscribed { key }
                            };
                            if reply_tx
                                .send(crate::node::WaiterReply::Reply(NetMessage::from(
                                    SubscribeMsg::Response {
                                        id,
                                        instance_id,
                                        result,
                                        hop_count: 1,
                                    },
                                )))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                            result,
                            ..
                        })) => {
                            resp_log.lock().push((
                                target,
                                matches!(result, SubscribeMsgResult::Subscribed { .. }),
                            ));
                            held.push(reply_tx);
                        }
                        _ => held.push(reply_tx),
                    }
                }
            });

            let tx = Transaction::new::<SubscribeMsg>();
            start_relay_subscribe(
                op_manager.clone(),
                tx,
                instance_id,
                5,
                VisitedPeers::new(&tx),
                false,
                requester_addr,
                false,
            )
            .await
            .expect("relay subscribe starts");

            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            assert_eq!(
                forwarded_requests.lock().as_slice(),
                &[Some(closer_peer_addr)],
                "unlinked farther relay must forward keyward instead of trapping closer requester (fallback={fallback_not_found})"
            );
            assert_eq!(
                responses.lock().as_slice(),
                &[(Some(requester_addr), true)],
                "requester must receive Subscribed whether from upstream or local fallback (fallback={fallback_not_found})"
            );
            assert!(
                op_manager.ring.has_downstream_subscribers(&key),
                "deferred fallback/forward must register requester as downstream (fallback={fallback_not_found})"
            );
        }
    }

    /// Regression test (#6841): `run_renewal_subscribe` must exclude downstream
    /// subscribers from the keyward co-host `first_hop` selection so a host
    /// never renews through its own downstream subscriber (R -> D -> R cycle).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_renewal_subscribe_skips_downstream_subscriber_peer() {
        use crate::message::NeighborHostingMessage;
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("renewal-skip-downstream-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x5b; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x15; 32]));
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let downstream_addr = pick_addr_with_dist_sub(contract, 12, 32011, |d| d < own_dist * 0.2);
        let upstream_addr = pick_addr_with_dist_sub(contract, 13, 32012, |d| {
            d >= own_dist * 0.4 && d < own_dist * 0.7
        });
        let ds_kp = crate::transport::TransportKeypair::new();
        let up_kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&downstream_addr),
            downstream_addr,
            ds_kp.public().clone(),
            false,
        ));
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&upstream_addr),
            upstream_addr,
            up_kp.public().clone(),
            false,
        ));

        op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Subscribe,
            crate::ring::HostingCause::Other,
        );
        assert!(!matches!(
            op_manager.ring.add_downstream_subscriber(
                &key,
                crate::ring::interest::PeerKey(ds_kp.public().clone())
            ),
            crate::ring::AddSubscriberOutcome::Rejected
        ));
        // Both peers announce hosting the contract; downstream_addr is closer
        // but must be skipped as our own downstream subscriber.
        for kp in [&ds_kp, &up_kp] {
            op_manager.neighbor_hosting.handle_message(
                kp.public(),
                NeighborHostingMessage::HostingAnnounce {
                    added: vec![instance_id],
                    removed: Vec::new(),
                    is_response: false,
                },
            );
        }

        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let targets_log = targets.clone();
        tokio::spawn(async move {
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    targets_log.lock().push(target);
                    if reply_tx
                        .send(crate::node::WaiterReply::Reply(NetMessage::from(
                            SubscribeMsg::Response {
                                id,
                                instance_id,
                                result: SubscribeMsgResult::Subscribed { key },
                                hop_count: 1,
                            },
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let outcome = run_renewal_subscribe(
            op_manager.clone(),
            instance_id,
            Transaction::new::<SubscribeMsg>(),
        )
        .await;
        assert!(matches!(outcome, RenewalOutcome::Success), "{outcome:?}");
        assert_eq!(
            targets.lock().as_slice(),
            &[Some(upstream_addr)],
            "renewal must skip downstream subscriber even when it is closest co-host"
        );
    }

    /// Negative-path coverage for `defer_unlinked_local_hit` (#6841): when any
    /// of the deferral preconditions fails (loopback, subscribed, subscription
    /// root, requester farther than self, or no strictly-closer routable peer),
    /// `drive_relay_subscribe` serves the local hit immediately without
    /// forwarding keyward.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_does_not_defer_local_hit_on_negative_conditions() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::WrappedState;

        #[derive(Clone, Copy)]
        enum Case {
            Loopback,
            HtlZero,
            Subscribed,
            SubscriptionRoot,
            RequesterFarther,
            NoCloserPeer,
            OnlyTransientCloserPeer,
        }

        for case in [
            Case::Loopback,
            Case::HtlZero,
            Case::Subscribed,
            Case::SubscriptionRoot,
            Case::RequesterFarther,
            Case::NoCloserPeer,
            Case::OnlyTransientCloserPeer,
        ] {
            let label = match case {
                Case::Loopback => "relay-sub-nodefer-loopback",
                Case::HtlZero => "relay-sub-nodefer-htl-zero",
                Case::Subscribed => "relay-sub-nodefer-subscribed",
                Case::SubscriptionRoot => "relay-sub-nodefer-root",
                Case::RequesterFarther => "relay-sub-nodefer-req-far",
                Case::NoCloserPeer => "relay-sub-nodefer-no-closer",
                Case::OnlyTransientCloserPeer => "relay-sub-nodefer-transient",
            };
            let (op_manager, mut rx, _peers, _guards, store) =
                op_manager_with_peers_and_store(label, 0).await;
            let container = crate::operations::test_utils::make_test_contract(b"neg-defer-6841");
            let key = container.key();
            crate::operations::route_attempt::driver_test_support::set_stored_contract(
                label,
                Some(container),
            );
            let instance_id = *key.id();
            let contract = crate::ring::Location::from(&key);
            let own_dist = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .unwrap()
                .distance(contract)
                .as_f64();

            let requester_addr = match case {
                Case::RequesterFarther => {
                    pick_addr_with_dist_sub(contract, 10, 32201, |d| d > own_dist)
                }
                Case::Loopback
                | Case::HtlZero
                | Case::Subscribed
                | Case::SubscriptionRoot
                | Case::NoCloserPeer
                | Case::OnlyTransientCloserPeer => {
                    pick_addr_with_dist_sub(contract, 10, 32201, |d| d < own_dist * 0.7)
                }
            };
            let req_kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&requester_addr),
                requester_addr,
                req_kp.public().clone(),
                false,
            ));

            match case {
                Case::SubscriptionRoot | Case::NoCloserPeer => {
                    // Add only a farther peer (so node is subscription root / has no closer peer).
                    let farther_addr =
                        pick_addr_with_dist_sub(contract, 11, 32202, |d| d > own_dist);
                    let f_kp = crate::transport::TransportKeypair::new();
                    assert!(op_manager.ring.connection_manager.add_connection(
                        crate::ring::Location::from_address(&farther_addr),
                        farther_addr,
                        f_kp.public().clone(),
                        false,
                    ));
                }
                Case::OnlyTransientCloserPeer => {
                    let closer_addr =
                        pick_addr_with_dist_sub(contract, 11, 32202, |d| d < own_dist * 0.3);
                    let c_kp = crate::transport::TransportKeypair::new();
                    assert!(op_manager.ring.connection_manager.add_connection(
                        crate::ring::Location::from_address(&closer_addr),
                        closer_addr,
                        c_kp.public().clone(),
                        false,
                    ));
                    assert!(op_manager.ring.connection_manager.try_register_transient(
                        closer_addr,
                        Some(crate::ring::Location::from_address(&closer_addr)),
                    ));
                }
                Case::Loopback | Case::HtlZero | Case::Subscribed | Case::RequesterFarther => {
                    let closer_addr =
                        pick_addr_with_dist_sub(contract, 11, 32202, |d| d < own_dist * 0.3);
                    let c_kp = crate::transport::TransportKeypair::new();
                    assert!(op_manager.ring.connection_manager.add_connection(
                        crate::ring::Location::from_address(&closer_addr),
                        closer_addr,
                        c_kp.public().clone(),
                        false,
                    ));
                }
            }

            *store.lock() = Some((key, WrappedState::new(vec![7; 32])));
            op_manager.ring.host_contract(
                key,
                32,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::Other,
            );
            if matches!(case, Case::Subscribed) {
                let _ = op_manager.ring.subscribe(key);
                let closer_kp = op_manager
                    .ring
                    .connection_manager
                    .get_connections_by_location()
                    .values()
                    .flatten()
                    .find(|c| c.location.socket_addr() != Some(requester_addr))
                    .expect("closer peer connected")
                    .location
                    .pub_key
                    .clone();
                op_manager.interest_manager.register_peer_interest(
                    &key,
                    crate::ring::interest::PeerKey(closer_kp),
                    None,
                    true,
                );
            }

            let forwarded_requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let responses = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let fwd_log = forwarded_requests.clone();
            let resp_log = responses.clone();
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Some((reply_tx, msg, target)) = rx.recv().await {
                    match msg {
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                            ..
                        })) => {
                            fwd_log.lock().push(target);
                            held.push(reply_tx);
                        }
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                            result,
                            ..
                        })) => {
                            resp_log.lock().push((
                                target,
                                matches!(result, SubscribeMsgResult::Subscribed { .. }),
                            ));
                            held.push(reply_tx);
                        }
                        _ => held.push(reply_tx),
                    }
                }
            });

            let tx = Transaction::new::<SubscribeMsg>();
            let loopback = matches!(case, Case::Loopback);
            let htl = if matches!(case, Case::HtlZero) { 0 } else { 5 };
            start_relay_subscribe(
                op_manager.clone(),
                tx,
                instance_id,
                htl,
                VisitedPeers::new(&tx),
                false,
                requester_addr,
                loopback,
            )
            .await
            .expect("relay subscribe starts");

            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            assert!(
                forwarded_requests.lock().is_empty(),
                "negative case {label} must not forward before serving local hit: {:?}",
                *forwarded_requests.lock()
            );
            assert_eq!(
                responses.lock().as_slice(),
                &[(Some(requester_addr), true)],
                "negative case {label} must serve Subscribed from local hit"
            );
        }
    }

    /// Regression test (#6841): when a deferred unlinked local-hit forward
    /// fails (`SubscribeForwardOutcome::Failed`, e.g. dropped/errored send) it
    /// must still fall back to hosting the local copy (or reply `NotFound` if
    /// fallback hits `LaneOverload`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_deferred_local_hit_falls_back_on_forward_failed_and_overload() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::WrappedState;

        for overloaded in [false, true] {
            let id = if overloaded {
                "relay-sub-defer-failed-overload-6841"
            } else {
                "relay-sub-defer-failed-fallback-6841"
            };
            let (op_manager, mut rx, _peers, _guards, store) =
                op_manager_with_peers_and_store(id, 0).await;
            let container = crate::operations::test_utils::make_test_contract(id.as_bytes());
            let key = container.key();
            crate::operations::route_attempt::driver_test_support::set_stored_contract(
                id,
                Some(container),
            );
            let instance_id = *key.id();
            let contract = crate::ring::Location::from(&key);
            let own_dist = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .unwrap()
                .distance(contract)
                .as_f64();

            let requester_addr =
                pick_addr_with_dist_sub(contract, 14, 32301, |d| d < own_dist * 0.7);
            let closer_peer_addr =
                pick_addr_with_dist_sub(contract, 15, 32302, |d| d < own_dist * 0.4);
            let req_kp = crate::transport::TransportKeypair::new();
            let closer_kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&requester_addr),
                requester_addr,
                req_kp.public().clone(),
                false,
            ));
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&closer_peer_addr),
                closer_peer_addr,
                closer_kp.public().clone(),
                false,
            ));

            *store.lock() = Some((key, WrappedState::new(vec![7; 32])));
            if !overloaded {
                op_manager.ring.host_contract(
                    key,
                    32,
                    crate::ring::AccessType::Get,
                    crate::ring::HostingCause::Other,
                );
            }
            let forwarded_requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let responses = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let fwd_log = forwarded_requests.clone();
            let resp_log = responses.clone();
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Some((reply_tx, msg, target)) = rx.recv().await {
                    match msg {
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                            ..
                        })) => {
                            fwd_log.lock().push(target);
                            if overloaded {
                                // Trigger lane overload once the deferred forward is in flight,
                                // so fallback `try_host_local_subscribe_hit` hits `LaneOverload`.
                                crate::operations::route_attempt::driver_test_support::overload_relay_lane(id);
                            }
                            // Drop `reply_tx` without replying so `send_to_and_await`
                            // fails -> `SubscribeForwardOutcome::Failed`.
                            drop(reply_tx);
                        }
                        NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                            result,
                            ..
                        })) => {
                            resp_log.lock().push((
                                target,
                                matches!(result, SubscribeMsgResult::Subscribed { .. }),
                            ));
                            held.push(reply_tx);
                        }
                        _ => held.push(reply_tx),
                    }
                }
            });

            let tx = Transaction::new::<SubscribeMsg>();
            start_relay_subscribe(
                op_manager.clone(),
                tx,
                instance_id,
                5,
                VisitedPeers::new(&tx),
                false,
                requester_addr,
                false,
            )
            .await
            .expect("relay subscribe starts");

            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            assert_eq!(
                forwarded_requests.lock().as_slice(),
                &[Some(closer_peer_addr)]
            );
            assert_eq!(
                responses.lock().as_slice(),
                &[(Some(requester_addr), !overloaded)],
                "failed deferred forward must fall back to local hit (overloaded={overloaded})"
            );
            assert_eq!(
                op_manager.ring.has_downstream_subscribers(&key),
                !overloaded,
                "deferred fallback registration must match admission outcome (overloaded={overloaded})"
            );
        }
    }

    /// Regression test (#6841): `drive_relay_subscribe` (normal relay forward,
    /// without a local copy) must prefer a strictly-closer peer over a farther
    /// peer that the router has learned to prefer.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_prefers_descended_closer_over_warmer_farther() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("relay-sub-descent-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x71; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x21; 32]));
        let contract = crate::ring::Location::from(&instance_id);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let requester_addr = pick_addr_with_dist_sub(contract, 10, 32401, |d| d > own_dist * 1.1);
        let closer_addr = pick_addr_with_dist_sub(contract, 11, 32402, |d| d < own_dist * 0.4);
        let farther_addr = pick_addr_with_dist_sub(contract, 12, 32403, |d| d > own_dist * 1.3);
        for addr in [requester_addr, closer_addr, farther_addr] {
            let kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }

        let closer_pkl = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(closer_addr)
            .unwrap();
        let farther_pkl = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(farther_addr)
            .unwrap();
        crate::operations::test_utils::warm_router_to_prefer_farther_peer(
            &op_manager.ring,
            contract,
            &farther_pkl,
            &[&closer_pkl],
            crate::node::network_status::OpType::Subscribe,
        );
        let undescended = op_manager.ring.k_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            &instance_id,
            [requester_addr].as_slice(),
            3,
        );
        assert_eq!(
            undescended.first().and_then(|p| p.socket_addr()),
            Some(farther_addr),
            "precondition: without descent, router puts warmed farther peer first"
        );

        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let fwd_log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    fwd_log.lock().push(target);
                    if reply_tx
                        .send(crate::node::WaiterReply::Reply(NetMessage::from(
                            SubscribeMsg::Response {
                                id,
                                instance_id,
                                result: SubscribeMsgResult::Subscribed { key },
                                hop_count: 1,
                            },
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                } else {
                    held.push(reply_tx);
                }
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            false,
            requester_addr,
            false,
        )
        .await
        .expect("relay subscribe starts");

        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            forwarded.lock().as_slice(),
            &[Some(closer_addr)],
            "relay subscribe must forward to strictly-closer peer over warmed farther peer"
        );
    }

    /// Regression test (#6841): both client initial selection (`prepare_initial_request`)
    /// and retry selection (`advance_to_next_peer`) must use keyward descent so
    /// a router-preferred farther peer is never picked while any strictly-closer
    /// unvisited peer exists.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_client_subscribe_and_retry_prefer_descended_closer_over_warmer_farther() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("client-sub-descent-retry-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x72; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x22; 32]));
        let contract = crate::ring::Location::from(&instance_id);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        // MAX_BREADTH is 3, so connect 3 closer peers up front and connect a 4th
        // closer peer right before the 3rd fails so `advance_to_next_peer` must
        // call `fresh_candidates` (`descended_k_closest_potentially_hosting`).
        let closer_1 = pick_addr_with_dist_sub(contract, 10, 32501, |d| d < own_dist * 0.25);
        let closer_2 = pick_addr_with_dist_sub(contract, 11, 32502, |d| {
            d >= own_dist * 0.25 && d < own_dist * 0.45
        });
        let closer_3 = pick_addr_with_dist_sub(contract, 12, 32503, |d| {
            d >= own_dist * 0.45 && d < own_dist * 0.65
        });
        let closer_4 = pick_addr_with_dist_sub(contract, 13, 32504, |d| {
            d >= own_dist * 0.65 && d < own_dist * 0.85
        });
        let farther_addr = pick_addr_with_dist_sub(contract, 14, 32505, |d| d > own_dist * 1.2);

        for addr in [closer_1, closer_2, closer_3, farther_addr] {
            let kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }
        let p1 = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(closer_1)
            .unwrap();
        let p2 = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(closer_2)
            .unwrap();
        let p3 = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(closer_3)
            .unwrap();
        let p_far = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(farther_addr)
            .unwrap();
        crate::operations::test_utils::warm_router_to_prefer_farther_peer(
            &op_manager.ring,
            contract,
            &p_far,
            &[&p1, &p2, &p3],
            crate::node::network_status::OpType::Subscribe,
        );
        let undescended = op_manager.ring.k_closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            &instance_id,
            [].as_slice(),
            3,
        );
        assert_eq!(
            undescended.first().and_then(|p| p.socket_addr()),
            Some(farther_addr),
            "precondition: without descent, router puts warmed farther peer first"
        );

        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let targets_log = targets.clone();
        let op_mgr_spawn = op_manager.clone();
        tokio::spawn(async move {
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    targets_log.lock().push(target);
                    if target == Some(closer_3) {
                        // Connect closer_4 before returning NotFound so the retry
                        // round sees both {closer_4, farther_addr} after closer_1..3
                        // are in `visited`.
                        let kp4 = crate::transport::TransportKeypair::new();
                        assert!(op_mgr_spawn.ring.connection_manager.add_connection(
                            crate::ring::Location::from_address(&closer_4),
                            closer_4,
                            kp4.public().clone(),
                            false,
                        ));
                        let p4 = op_mgr_spawn
                            .ring
                            .connection_manager
                            .get_peer_by_addr(closer_4)
                            .unwrap();
                        crate::operations::test_utils::warm_router_to_prefer_farther_peer(
                            &op_mgr_spawn.ring,
                            contract,
                            &p_far,
                            &[&p4],
                            crate::node::network_status::OpType::Subscribe,
                        );
                    }
                    let result = if target == Some(closer_4) {
                        SubscribeMsgResult::Subscribed { key }
                    } else {
                        SubscribeMsgResult::NotFound
                    };
                    if reply_tx
                        .send(crate::node::WaiterReply::Reply(NetMessage::from(
                            SubscribeMsg::Response {
                                id,
                                instance_id,
                                result,
                                hop_count: 1,
                            },
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let outcome = drive_client_subscribe_inner(
            &op_manager,
            instance_id,
            Transaction::new::<SubscribeMsg>(),
            false,
            crate::operations::subscribe::InterestOwner::Clients,
            None,
            &[],
        )
        .await
        .expect("client subscribe succeeds");
        assert!(
            matches!(outcome, DriverOutcome::Publish(Ok(_))),
            "{outcome:?}"
        );
        let recorded = targets.lock().clone();
        assert_eq!(
            recorded.len(),
            4,
            "expected 3 initial-breadth attempts + 1 retry: {recorded:?}"
        );
        assert_eq!(
            recorded[3],
            Some(closer_4),
            "retry must pick descended closer_4 over warmed farther peer: {recorded:?}"
        );
        assert!(
            !recorded.contains(&Some(farther_addr)),
            "farther peer must never be chosen while closer peers remain: {recorded:?}"
        );
    }

    /// Regression test (#6841): when a deferred keyward forward stalls silently,
    /// its 5 s timeout expires well inside the 20 s renewal budget and falls
    /// back to hosting the local copy and registering the requester.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_deferred_local_hit_timeout_falls_back_within_renewal_budget() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::WrappedState;

        let id = "relay-sub-defer-timeout-fallback-6841";
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(id, 0).await;
        let container = crate::operations::test_utils::make_test_contract(id.as_bytes());
        let key = container.key();
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            id,
            Some(container),
        );
        let instance_id = *key.id();
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let requester_addr = pick_addr_with_dist_sub(contract, 16, 32601, |d| d < own_dist * 0.7);
        let closer_peer_addr = pick_addr_with_dist_sub(contract, 17, 32602, |d| d < own_dist * 0.4);
        for addr in [requester_addr, closer_peer_addr] {
            let kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }
        *store.lock() = Some((key, WrappedState::new(vec![7; 32])));
        op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );

        let forwarded_requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let responses = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let fwd_log = forwarded_requests.clone();
        let resp_log = responses.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                match msg {
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request { .. })) => {
                        fwd_log.lock().push(target);
                        // Hold `reply_tx` silently to force the deferred forward timeout.
                        held.push(reply_tx);
                    }
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                        result,
                        ..
                    })) => {
                        resp_log.lock().push((
                            target,
                            matches!(result, SubscribeMsgResult::Subscribed { .. }),
                        ));
                        held.push(reply_tx);
                    }
                    _ => held.push(reply_tx),
                }
            }
        });

        let tx = Transaction::new::<SubscribeMsg>();
        start_relay_subscribe(
            op_manager.clone(),
            tx,
            instance_id,
            5,
            VisitedPeers::new(&tx),
            true,
            requester_addr,
            false,
        )
        .await
        .expect("relay subscribe starts");

        // Advance paused virtual time by 6s (> 5s deferred forward timeout,
        // well under the 20s renewal budget).
        tokio::time::sleep(Duration::from_secs(6)).await;

        assert_eq!(
            forwarded_requests.lock().as_slice(),
            &[Some(closer_peer_addr)]
        );
        assert_eq!(
            responses.lock().as_slice(),
            &[(Some(requester_addr), true)],
            "timed-out deferred forward must fall back and answer Subscribed within 6s"
        );
        assert!(
            op_manager.ring.has_downstream_subscribers(&key),
            "requester must be registered as downstream after timeout fallback"
        );
        let failures =
            crate::operations::route_attempt::driver_test_support::failed_addrs(&op_manager);
        assert!(
            failures.is_empty(),
            "5s deferred local-hit timeout must not record a peer route failure: {:?}",
            failures
        );
    }

    /// Regression test (#6841): when `run_renewal_subscribe`'s directed co-host
    /// `first_hop` stalls, its attempt is capped below the renewal budget and
    /// falls back to descended ring alternatives rather than a warmed farther peer.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_renewal_subscribe_falls_back_to_descended_ring_when_cohost_stalls() {
        use crate::message::NeighborHostingMessage;
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("renewal-fallback-descended-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x73; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x23; 32]));
        let contract = crate::ring::Location::from(&instance_id);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let cohost_addr = pick_addr_with_dist_sub(contract, 18, 32701, |d| d < own_dist * 0.25);
        let ring_closer = pick_addr_with_dist_sub(contract, 19, 32702, |d| {
            d >= own_dist * 0.4 && d < own_dist * 0.7
        });
        let farther_addr = pick_addr_with_dist_sub(contract, 20, 32703, |d| d > own_dist * 1.2);
        let cohost_kp = crate::transport::TransportKeypair::new();
        for (addr, kp) in [
            (cohost_addr, &cohost_kp),
            (ring_closer, &crate::transport::TransportKeypair::new()),
            (farther_addr, &crate::transport::TransportKeypair::new()),
        ] {
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }

        let ring_closer_pkl = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(ring_closer)
            .unwrap();
        let farther_pkl = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(farther_addr)
            .unwrap();
        crate::operations::test_utils::warm_router_to_prefer_farther_peer(
            &op_manager.ring,
            contract,
            &farther_pkl,
            &[&ring_closer_pkl],
            crate::node::network_status::OpType::Subscribe,
        );
        op_manager.neighbor_hosting.handle_message(
            cohost_kp.public(),
            NeighborHostingMessage::HostingAnnounce {
                added: vec![instance_id],
                removed: Vec::new(),
                is_response: false,
            },
        );

        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let targets_log = targets.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    targets_log.lock().push(target);
                    if target == Some(cohost_addr) {
                        // Stall the preferred co-host so the half-budget timeout fires.
                        held.push(reply_tx);
                    } else if reply_tx
                        .send(crate::node::WaiterReply::Reply(NetMessage::from(
                            SubscribeMsg::Response {
                                id,
                                instance_id,
                                result: SubscribeMsgResult::Subscribed { key },
                                hop_count: 1,
                            },
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                } else {
                    held.push(reply_tx);
                }
            }
        });

        let outcome = run_renewal_subscribe(
            op_manager.clone(),
            instance_id,
            Transaction::new::<SubscribeMsg>(),
        )
        .await;
        assert!(matches!(outcome, RenewalOutcome::Success), "{outcome:?}");
        assert_eq!(
            targets.lock().as_slice(),
            &[Some(cohost_addr), Some(ring_closer)],
            "stalled co-host renewal must fall back to descended closer ring peer within budget"
        );
    }

    /// Regression test (#6841): `run_renewal_subscribe` must exclude connected
    /// downstream subscribers not only from `first_hop` co-host selection,
    /// but also from descended ring fallback and retries when `first_hop`
    /// returns `NotFound`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_renewal_subscribe_ring_fallback_skips_downstream_subscriber_peer() {
        use crate::message::NeighborHostingMessage;
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("renewal-ring-skip-downstream-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x5e; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x18; 32]));
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        // `downstream_addr` is closest in the ring (non-cohost) so ring
        // selection would pick it first unless downstream exclusion reaches
        // `prepare_initial_request` and `advance_to_next_peer`.
        let downstream_addr = pick_addr_with_dist_sub(contract, 30, 32701, |d| d < own_dist * 0.2);
        let cohost_addr = pick_addr_with_dist_sub(contract, 31, 32702, |d| {
            d >= own_dist * 0.3 && d < own_dist * 0.5
        });
        let fallback_addr = pick_addr_with_dist_sub(contract, 32, 32703, |d| {
            d >= own_dist * 0.6 && d < own_dist * 0.8
        });
        let ds_kp = crate::transport::TransportKeypair::new();
        let cohost_kp = crate::transport::TransportKeypair::new();
        let fb_kp = crate::transport::TransportKeypair::new();
        for (addr, kp) in [
            (downstream_addr, &ds_kp),
            (cohost_addr, &cohost_kp),
            (fallback_addr, &fb_kp),
        ] {
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }

        op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Subscribe,
            crate::ring::HostingCause::Other,
        );
        assert!(!matches!(
            op_manager.ring.add_downstream_subscriber(
                &key,
                crate::ring::interest::PeerKey(ds_kp.public().clone())
            ),
            crate::ring::AddSubscriberOutcome::Rejected
        ));
        op_manager.neighbor_hosting.handle_message(
            cohost_kp.public(),
            NeighborHostingMessage::HostingAnnounce {
                added: vec![instance_id],
                removed: Vec::new(),
                is_response: false,
            },
        );

        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let targets_log = targets.clone();
        tokio::spawn(async move {
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    targets_log.lock().push(target);
                    let result = if target == Some(cohost_addr) {
                        SubscribeMsgResult::NotFound
                    } else {
                        SubscribeMsgResult::Subscribed { key }
                    };
                    if reply_tx
                        .send(crate::node::WaiterReply::Reply(NetMessage::from(
                            SubscribeMsg::Response {
                                id,
                                instance_id,
                                result,
                                hop_count: 1,
                            },
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let outcome = run_renewal_subscribe(
            op_manager.clone(),
            instance_id,
            Transaction::new::<SubscribeMsg>(),
        )
        .await;
        assert!(matches!(outcome, RenewalOutcome::Success), "{outcome:?}");
        assert_eq!(
            targets.lock().as_slice(),
            &[Some(cohost_addr), Some(fallback_addr)],
            "renewal ring fallback must skip downstream subscriber and pick fallback_addr"
        );
    }

    /// Regression test (#6841): when a renewal's only other connected peer is
    /// an excluded downstream subscriber, the directed co-host gets the full
    /// 15 s `RENEWAL_PER_ATTEMPT_TIMEOUT` instead of being cut off at 10 s.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_renewal_subscribe_single_peer_uses_full_15s_attempt_budget() {
        use crate::message::NeighborHostingMessage;
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, mut rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("renewal-single-peer-15s-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x5f; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x19; 32]));
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let downstream_addr = pick_addr_with_dist_sub(contract, 33, 32801, |d| d < own_dist * 0.3);
        let cohost_addr = pick_addr_with_dist_sub(contract, 34, 32802, |d| d < own_dist * 0.5);
        let ds_kp = crate::transport::TransportKeypair::new();
        let cohost_kp = crate::transport::TransportKeypair::new();
        for (addr, kp) in [(downstream_addr, &ds_kp), (cohost_addr, &cohost_kp)] {
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }

        op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Subscribe,
            crate::ring::HostingCause::Other,
        );
        assert!(!matches!(
            op_manager.ring.add_downstream_subscriber(
                &key,
                crate::ring::interest::PeerKey(ds_kp.public().clone())
            ),
            crate::ring::AddSubscriberOutcome::Rejected
        ));
        op_manager.neighbor_hosting.handle_message(
            cohost_kp.public(),
            NeighborHostingMessage::HostingAnnounce {
                added: vec![instance_id],
                removed: Vec::new(),
                is_response: false,
            },
        );

        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let targets_log = targets.clone();
        tokio::spawn(async move {
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                if let NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id, ..
                })) = msg
                {
                    targets_log.lock().push(target);
                    // Reply after 11s (> 10s half-budget cap, < 15s single-peer cap).
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(11)).await;
                        let _send_res = reply_tx
                            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                                SubscribeMsg::Response {
                                    id,
                                    instance_id,
                                    result: SubscribeMsgResult::Subscribed { key },
                                    hop_count: 1,
                                },
                            )))
                            .await;
                    });
                }
            }
        });

        let outcome = run_renewal_subscribe(
            op_manager.clone(),
            instance_id,
            Transaction::new::<SubscribeMsg>(),
        )
        .await;
        assert!(
            matches!(outcome, RenewalOutcome::Success),
            "single routable co-host must get full 15s attempt cap even when an excluded downstream peer is connected: {outcome:?}"
        );
        assert_eq!(targets.lock().as_slice(), &[Some(cohost_addr)]);
    }

    /// Regression test (#6841): `register_host` on an unlinked local hit calls
    /// `ring.subscribe(key)` (so renewals can later link it) without setting
    /// any `is_upstream` peer in `interest_manager`. A subsequent relay
    /// `Subscribe::Request` after a strictly-closer peer connects must still
    /// see `!has_connected_upstream_interest` and defer keyward rather than
    /// short-circuiting on `ring.is_subscribed(&key)`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_subscribe_unlinked_local_hit_with_prior_downstream_still_defers() {
        use crate::operations::subscribe::SubscribeMsgResult;
        use freenet_stdlib::prelude::WrappedState;

        let id = "relay-sub-unlinked-prior-downstream-6841";
        let (op_manager, mut rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(id, 0).await;
        let container = crate::operations::test_utils::make_test_contract(id.as_bytes());
        let key = container.key();
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            id,
            Some(container),
        );
        let instance_id = *key.id();
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let req1_addr = pick_addr_with_dist_sub(contract, 35, 32901, |d| {
            d > own_dist * 0.6 && d < own_dist * 0.8
        });
        let req1_kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&req1_addr),
            req1_addr,
            req1_kp.public().clone(),
            false,
        ));

        *store.lock() = Some((key, WrappedState::new(vec![9; 32])));
        op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );

        let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let fwd_log = forwarded.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply_tx, msg, target)) = rx.recv().await {
                match msg {
                    NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Request {
                        id, ..
                    })) => {
                        fwd_log.lock().push(target);
                        if reply_tx
                            .send(crate::node::WaiterReply::Reply(NetMessage::from(
                                SubscribeMsg::Response {
                                    id,
                                    instance_id,
                                    result: SubscribeMsgResult::Subscribed { key },
                                    hop_count: 1,
                                },
                            )))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    _ => held.push(reply_tx),
                }
            }
        });

        // First relay subscribe arrives when no closer peer exists -> hosted as
        // an unlinked local hit via `register_host(..., upstream_peer: None)`,
        // which calls `ring.subscribe(key)` without any `is_upstream` peer.
        start_relay_subscribe(
            op_manager.clone(),
            Transaction::new::<SubscribeMsg>(),
            instance_id,
            5,
            VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
            false,
            req1_addr,
            false,
        )
        .await
        .expect("first relay subscribe starts");
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            op_manager.ring.is_subscribed(&key),
            "register_host sets ring.is_subscribed on unlinked local hit"
        );
        assert!(
            !crate::operations::subscribe::has_connected_upstream_interest(&op_manager, &key),
            "unlinked local hit must have no connected upstream interest"
        );
        assert!(forwarded.lock().is_empty());

        // Now a second closer requester and a strictly closer peer connect.
        let req2_addr = pick_addr_with_dist_sub(contract, 36, 32902, |d| {
            d > own_dist * 0.4 && d < own_dist * 0.55
        });
        let closer_addr = pick_addr_with_dist_sub(contract, 37, 32903, |d| d < own_dist * 0.2);
        for addr in [req2_addr, closer_addr] {
            let kp = crate::transport::TransportKeypair::new();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }

        start_relay_subscribe(
            op_manager.clone(),
            Transaction::new::<SubscribeMsg>(),
            instance_id,
            5,
            VisitedPeers::new(&Transaction::new::<SubscribeMsg>()),
            false,
            req2_addr,
            false,
        )
        .await
        .expect("second relay subscribe starts");
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            forwarded.lock().as_slice(),
            &[Some(closer_addr)],
            "second subscribe must still defer and forward to closer_addr despite ring.is_subscribed"
        );
    }

    /// Regression test (#6841): a peer that is both `is_upstream = true` in
    /// `interest_manager` and a lease-valid downstream subscriber in
    /// `downstream_subscribers` is a mutual A<->B cycle, not an independent
    /// upstream link, so `has_connected_upstream_interest` must ignore it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn has_connected_upstream_interest_excludes_mutual_downstream_subscriber() {
        use freenet_stdlib::prelude::{CodeHash, ContractKey};

        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("sub-mutual-downstream-6841", 0).await;
        let instance_id = ContractInstanceId::new([0x6a; 32]);
        let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0x21; 32]));
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        let mutual_addr = pick_addr_with_dist_sub(contract, 38, 32911, |d| d < own_dist * 0.4);
        let real_up_addr = pick_addr_with_dist_sub(contract, 39, 32912, |d| d < own_dist * 0.3);
        let mutual_kp = crate::transport::TransportKeypair::new();
        let real_up_kp = crate::transport::TransportKeypair::new();
        for (addr, kp) in [(mutual_addr, &mutual_kp), (real_up_addr, &real_up_kp)] {
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            ));
        }

        op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Subscribe,
            crate::ring::HostingCause::Other,
        );
        let mutual_pk = crate::ring::interest::PeerKey(mutual_kp.public().clone());
        assert!(!matches!(
            op_manager
                .ring
                .add_downstream_subscriber(&key, mutual_pk.clone()),
            crate::ring::AddSubscriberOutcome::Rejected
        ));
        op_manager
            .interest_manager
            .register_peer_interest(&key, mutual_pk, None, true);
        assert!(
            !crate::operations::subscribe::has_connected_upstream_interest(&op_manager, &key),
            "mutual downstream subscriber must not satisfy upstream interest check"
        );

        op_manager.interest_manager.register_peer_interest(
            &key,
            crate::ring::interest::PeerKey(real_up_kp.public().clone()),
            None,
            true,
        );
        assert!(
            crate::operations::subscribe::has_connected_upstream_interest(&op_manager, &key),
            "non-downstream connected upstream peer must satisfy upstream interest check"
        );
    }

    /// Regression test (#6841): when a non-root node hosts a contract locally
    /// and every connected peer is an excluded downstream subscriber,
    /// `run_renewal_subscribe` must return `Failed` rather than `Success` via
    /// the isolated-node `LocallyComplete` fallback.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn run_renewal_subscribe_all_downstream_peers_reports_failed_not_success() {
        use freenet_stdlib::prelude::WrappedState;

        let id = "renewal-all-downstream-6841";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(id, 0).await;
        let container = crate::operations::test_utils::make_test_contract(id.as_bytes());
        let key = container.key();
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            id,
            Some(container),
        );
        let instance_id = *key.id();
        let contract = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap()
            .distance(contract)
            .as_f64();

        // Closer downstream subscriber makes this node non-root while leaving
        // zero non-excluded remote peers.
        let ds_addr = pick_addr_with_dist_sub(contract, 40, 32913, |d| d < own_dist * 0.3);
        let ds_kp = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&ds_addr),
            ds_addr,
            ds_kp.public().clone(),
            false,
        ));
        *store.lock() = Some((key, WrappedState::new(vec![1; 16])));
        op_manager.ring.host_contract(
            key,
            16,
            crate::ring::AccessType::Subscribe,
            crate::ring::HostingCause::Other,
        );
        assert!(!matches!(
            op_manager.ring.add_downstream_subscriber(
                &key,
                crate::ring::interest::PeerKey(ds_kp.public().clone()),
            ),
            crate::ring::AddSubscriberOutcome::Rejected
        ));

        let outcome =
            run_renewal_subscribe(op_manager, instance_id, Transaction::new::<SubscribeMsg>())
                .await;
        assert!(
            matches!(outcome, RenewalOutcome::Failed { .. }),
            "all-downstream renewal must report Failed instead of LocallyComplete Success: {outcome:?}"
        );
    }
}
